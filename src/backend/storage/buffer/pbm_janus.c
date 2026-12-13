/*-------------------------------------------------------------------------
 *
 * pbm_janus.c
 *	  JANUS: the buffer pool in two regions.
 *
 * Every page belongs to one of two regions, according to the kind of access
 * that brought it in:
 *
 *	S (scan):  its block group had a registered sequential or bitmap scan.
 *	P (point): everything else.
 *
 * janus_is_s[NBuffers] holds the region.  It is written when a page is loaded
 * (pin and mapping partition lock held), when a page is demoted from S to P
 * (pin held, under meta->slock) and when a page leaves the pool (buffer header
 * lock held, no other pin).  It is read without any lock (atomic entries,
 * pbm_janus_is_s()): a stale value only means one choice in the wrong region.
 *
 * Rule of the scan region: the one of PBM-G (pbm_evict.c).
 *
 * Rule of the point region: a CLOCK hand (the one of the clock sweep) with the
 * usage_count of CLOCK collects a window of up to PBM_JANUS_WINDOW candidates
 * with usage_count 0, and the one whose predicted time to the next access is
 * the largest (the lowest predicted access frequency) is the victim.  A dirty
 * candidate is passed over once when a clean one exists.
 *
 * Target of S: the policy leaves a ghost of every page it evicts (one entry per
 * hash slot and region: a fingerprint of the tag and the eviction count of the
 * region).  A miss on a ghost no older than NBuffers evictions of its region
 * says that region was too small: the target moves towards it.
 *
 * Background writer: it runs the rule of the point region ahead of the hand
 * and writes only the page the rule would evict in each window, so it does not
 * clean pages that are not about to leave.
 *
 * src/backend/storage/buffer/pbm_janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"

#include <math.h>

pg_atomic_uint32 *janus_is_s = NULL;

/* Ghosts: NBuffers entries for each region, (fingerprint << 32) | stamp */
static pg_atomic_uint64 *janus_ghost = NULL;

#define JANUS_GHOST_SEED	UINT64CONST(0x4A414E5553)

/* A candidate of the point region */
typedef struct JanusCand
{
	BufferDesc *buf;
	BufferTag	tag;
	bool		valid;			/* the buffer holds a page */
	bool		dirty;
	bool		deferred;
	uint64		pred;			/* PBM_NOT_REQUESTED = no prediction */
	uint64		last;			/* last access, 0 = never */
} JanusCand;

void
pbm_janus_shmem_request(void)
{
	ShmemRequestStruct(.name = "PBM JANUS Regions",
					   .size = mul_size(sizeof(pg_atomic_uint32), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_is_s);
	ShmemRequestStruct(.name = "PBM JANUS Ghosts",
					   .size = mul_size(2 * sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_ghost);
}

void
pbm_janus_shmem_init(void)
{
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_is_s[i], 0);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);
	pg_atomic_write_u64(&pbm->janus_target_x16,
						(uint64) NBuffers * 16 * PBM_JANUS_TARGET_PCT / 100);
}

/*
 * The region of a page that was just loaded: S if its block group has a
 * registered scan.  A new block of the relation (extension) is not part of any
 * scan, so it goes to P.
 */
void
pbm_janus_on_load(BufferDesc *buf, PbmBlockGroup *group, bool is_extend)
{
	Assert(!pbm_janus_is_s(buf->buf_id));

	if (!is_extend && group != &pbm->overflow_group &&
		pg_atomic_read_u32(&group->nscans) > 0)
	{
		pbm_janus_set_s(buf->buf_id, true);
		pg_atomic_fetch_add_u32(&pbm->janus_s_count, 1);
	}
}

/*
 * Demotion: a hit on a page of S whose block group no scan wants any more (an
 * index scan reading it, for instance) moves it to P.
 */
void
pbm_janus_on_hit(BufferDesc *buf)
{
	PbmBufferMeta *meta;
	PbmBlockGroup *group;
	bool		demoted = false;

	if (!pbm_janus_is_s(buf->buf_id))
		return;

	meta = pbm_buffer_meta(buf);
	group = meta->bg;			/* stable: the caller holds a pin */
	if (group == NULL || group == &pbm->overflow_group ||
		pg_atomic_read_u32(&group->nscans) != 0)
		return;

	SpinLockAcquire(&meta->slock);
	if (pbm_janus_is_s(buf->buf_id))
	{
		pbm_janus_set_s(buf->buf_id, false);
		demoted = true;
	}
	SpinLockRelease(&meta->slock);

	if (demoted)
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
}

/* The page leaves the pool (buffer header lock held) */
void
pbm_janus_on_remove(BufferDesc *buf)
{
	if (pbm_janus_is_s(buf->buf_id))
	{
		pbm_janus_set_s(buf->buf_id, false);
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
	}
}

static inline uint64
janus_ghost_fingerprint(const BufferTag *tag)
{
	uint32		fp = (uint32) hash_bytes_extended((const unsigned char *) tag,
												  sizeof(BufferTag),
												  JANUS_GHOST_SEED);

	return (uint64) (fp | 1) << 32; /* never 0, the empty entry */
}

/* The page is being evicted by the replacement policy (header lock held) */
void
pbm_janus_on_victim(BufferDesc *buf, uint32 hashcode)
{
	int			region = pbm_janus_is_s(buf->buf_id) ? 1 : 0;
	uint32		stamp;

	stamp = (uint32) pg_atomic_fetch_add_u64(&pbm->janus_evict_count[region], 1);
	pg_atomic_write_u64(&janus_ghost[(int64) region * NBuffers +
									 hashcode % NBuffers],
						janus_ghost_fingerprint(&buf->tag) | stamp);
}

/* Move the target of S by 'delta' sixteenths of a buffer, within 1% and 99% */
static void
janus_adjust_target(int64 delta)
{
	int64		low = (int64) NBuffers * 16 / 100;
	int64		high = (int64) NBuffers * 16 * 99 / 100;
	uint64		old = pg_atomic_read_u64(&pbm->janus_target_x16);
	uint64		new;

	do
	{
		new = (uint64) Max(low, Min(high, (int64) old + delta));
	} while (new != old &&
			 !pg_atomic_compare_exchange_u64(&pbm->janus_target_x16, &old, new));
}

/* A page is about to be read: was it evicted from a region not long ago? */
void
pbm_janus_on_miss(const BufferTag *tag, uint32 hashcode)
{
	uint64		fp = janus_ghost_fingerprint(tag);

	for (int region = 0; region < 2; region++)
	{
		pg_atomic_uint64 *slot = &janus_ghost[(int64) region * NBuffers +
											  hashcode % NBuffers];
		uint64		entry = pg_atomic_read_u64(slot);
		uint32		age;

		if ((entry & ~UINT64CONST(0xFFFFFFFF)) != fp)
			continue;
		age = (uint32) pg_atomic_read_u64(&pbm->janus_evict_count[region]) -
			(uint32) entry;
		/* only the one who empties the entry counts the hit */
		if (age > (uint32) NBuffers ||
			!pg_atomic_compare_exchange_u64(slot, &entry, 0))
			continue;

		janus_adjust_target(region == 1 ?
							(int64) rint(16 * PBM_JANUS_SCAN_WEIGHT) : -16);
	}
}

/* Fill a candidate from a buffer whose header state was just read */
static void
janus_cand_init(JanusCand *c, BufferDesc *buf, uint64 state, uint64 now)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);

	c->buf = buf;
	c->valid = (state & BM_TAG_VALID) != 0;
	c->dirty = (state & BM_DIRTY) != 0;
	c->deferred = false;
	c->pred = PBM_NOT_REQUESTED;
	c->last = 0;

	if (c->valid)
	{
		/* not pinned: a torn tag only makes pbm_try_pin() fail */
		c->tag = buf->tag;
		c->deferred = meta->janus_deferred;
		c->pred = pbm_janus_predict(meta, now, &c->last);
		if (c->last == PBM_NOT_REQUESTED)
			c->last = 0;
	}
}

/* Should 'a' be evicted before 'b'? */
static inline bool
janus_cand_before(const JanusCand *a, const JanusCand *b)
{
	if (a->pred != b->pred)
		return a->pred > b->pred;
	return a->last < b->last;
}

/* Index of the best candidate (of the clean ones only, if asked), or -1 */
static int
janus_best(const JanusCand *cands, int n, bool clean_only)
{
	int			best = -1;

	for (int i = 0; i < n; i++)
	{
		if (clean_only && cands[i].dirty)
			continue;
		if (best < 0 || janus_cand_before(&cands[i], &cands[best]))
			best = i;
	}
	return best;
}

/* Window of the background writer, built from the buffers ahead of the hand */
static JanusCand bgw_window[PBM_JANUS_WINDOW];
static int	bgw_n = 0;

/* The background writer moved back to the hand: forget the window */
void
pbm_janus_bgw_reset(void)
{
	bgw_n = 0;
}

/*
 * The next buffer ahead of the hand.  When it completes a window of candidates,
 * return the one the rule of the point region would evict, else -1.  The
 * deferral of a dirty page is taken into account but left to the eviction.
 */
int
pbm_janus_bgw_feed(int buf_id)
{
	BufferDesc *buf = GetBufferDescriptor(buf_id);
	uint64		state;
	int			best;

	if (pbm_janus_is_s(buf_id))
		return -1;
	state = pg_atomic_read_u64(&buf->state);
	if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
		BUF_STATE_GET_USAGECOUNT(state) != 0)
		return -1;

	janus_cand_init(&bgw_window[bgw_n++], buf, state, pbm_now_ns());
	if (bgw_n < PBM_JANUS_WINDOW)
		return -1;

	best = janus_best(bgw_window, bgw_n, false);
	if (bgw_window[best].dirty && !bgw_window[best].deferred)
	{
		int			clean = janus_best(bgw_window, bgw_n, true);

		if (clean >= 0)
			best = clean;
	}
	bgw_n = 0;
	return bgw_window[best].buf->buf_id;
}

/*
 * Pin the victim of the window: the candidate with the largest predicted time.
 * A dirty one is passed over once, when a clean candidate exists.  Candidates
 * that can no longer be pinned are dropped and the next best is tried.
 */
static BufferDesc *
janus_pick(JanusCand *cands, int n, uint64 *buf_state)
{
	bool		passed = false; /* a dirty one was passed over */
	bool		clean_only = false;

	while (n > 0)
	{
		int			i = janus_best(cands, n, clean_only);
		JanusCand  *c;

		if (i < 0)				/* no clean candidate left */
		{
			clean_only = false;
			continue;
		}
		c = &cands[i];

		if (!passed && c->valid && c->dirty && !c->deferred)
		{
			int			clean = janus_best(cands, n, true);

			if (clean >= 0)
			{
				PbmBufferMeta *meta = pbm_buffer_meta(c->buf);
				bool		mine = false;

				SpinLockAcquire(&meta->slock);
				if (!meta->janus_deferred)
				{
					meta->janus_deferred = true;
					mine = true;
				}
				SpinLockRelease(&meta->slock);

				if (mine)
				{
					passed = true;
					cands[i] = cands[--n];	/* not evicted this time */
					clean_only = true;
					continue;
				}
				/* someone else passed it over already: it goes now */
			}
		}

		if (pbm_try_pin(c->buf, c->valid ? &c->tag : NULL, buf_state))
			return c->buf;
		cands[i] = cands[--n];
	}
	return NULL;
}

/*
 * Victim of the point region, pinned but not tracked, or NULL when a whole
 * turn of the hand finds no candidate.
 */
BufferDesc *
pbm_janus_get_point(uint64 *buf_state)
{
	JanusCand	cands[PBM_JANUS_WINDOW];
	int			n = 0;
	int64		npos = 0;		/* positions since the window was empty */
	int			trycounter = NBuffers;
	uint64		now = pbm_now_ns();

	for (;;)
	{
		uint32		id = StrategyClockTick();
		BufferDesc *buf = GetBufferDescriptor(id);
		bool		stop = false;

		npos++;

		if (pbm_janus_is_s(id))
			stop = (--trycounter <= 0);
		else
		{
			uint64		old_state = pg_atomic_read_u64(&buf->state);

			/* the same steps as the clock sweep of StrategyGetBuffer() */
			for (;;)
			{
				uint64		state = old_state;

				if (BUF_STATE_GET_REFCOUNT(state) != 0)
				{
					stop = (--trycounter <= 0);
					break;
				}
				if (unlikely(state & BM_LOCKED))
				{
					old_state = WaitBufHdrUnlocked(buf);
					continue;
				}
				if (BUF_STATE_GET_USAGECOUNT(state) != 0)
				{
					state -= BUF_USAGECOUNT_ONE;
					if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
													   state))
					{
						trycounter = NBuffers;
						break;
					}
				}
				else
				{
					bool		seen = false;

					for (int i = 0; i < n && !seen; i++)
						seen = (cands[i].buf == buf);
					if (!seen)
						janus_cand_init(&cands[n++], buf, state, now);
					stop = (--trycounter <= 0);
					break;
				}
			}
		}

		if (n == PBM_JANUS_WINDOW || (n > 0 && (stop || npos >= (int64) 64 * PBM_JANUS_WINDOW)))
		{
			buf = janus_pick(cands, n, buf_state);
			if (buf != NULL)
				return buf;
			/* every candidate was taken by someone else: keep going */
			n = 0;
			npos = 0;
		}
		if (stop)
			return NULL;
	}
}

/*
 * Neither region gave a victim: the clock sweep of StrategyGetBuffer() over all
 * the buffers.
 */
BufferDesc *
pbm_janus_get_any(uint64 *buf_state)
{
	int			trycounter = NBuffers;

	for (;;)
	{
		BufferDesc *buf = GetBufferDescriptor(StrategyClockTick());
		uint64		old_state = pg_atomic_read_u64(&buf->state);

		for (;;)
		{
			uint64		state = old_state;

			if (BUF_STATE_GET_REFCOUNT(state) != 0)
			{
				if (--trycounter == 0)
					elog(ERROR, "no unpinned buffers available");
				break;
			}
			if (unlikely(state & BM_LOCKED))
			{
				old_state = WaitBufHdrUnlocked(buf);
				continue;
			}
			if (BUF_STATE_GET_USAGECOUNT(state) != 0)
			{
				state -= BUF_USAGECOUNT_ONE;
				if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
												   state))
				{
					trycounter = NBuffers;
					break;
				}
			}
			else
			{
				state += BUF_REFCOUNT_ONE;
				if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
												   state))
				{
					*buf_state = state;
					return buf;
				}
			}
		}
	}
}

/*-------------------------------------------------------------------------
 *
 * pbm_janus.c
 *	  EXP-20 JANUS: the buffer pool in two regions.
 *
 * With pbm_janus on (and pbm_enabled), every page belongs to one of two
 * regions, according to the kind of access that brought it in:
 *
 *	S (scan):  its block group had a registered sequential or bitmap scan.
 *	P (point): everything else.
 *
 * janus_is_s[NBuffers] holds the region.  It is written when a page is loaded
 * (pin and mapping partition lock held), when a page is demoted from S to P
 * (pin held, under meta->slock) and when a page leaves the pool (buffer header
 * lock held, no other pin).  It is read without any lock: a stale value only
 * means one choice in the wrong region.
 *
 * Rule of the point region: a CLOCK hand (the one of the clock sweep) with the
 * usage_count of CLOCK collects a window of up to pbm_janus_window candidates
 * with usage_count 0, and the one whose predicted time to the next access is
 * the largest is the victim.
 *
 * Target of S: the policy leaves a ghost of every page it evicts (one entry per
 * hash slot and region: a fingerprint of the tag and the eviction count of the
 * region).  A miss on a ghost no older than NBuffers evictions of its region
 * says that region was too small: with pbm_janus_adapt the target moves
 * towards it.
 *
 * Background writer: with pbm_janus_bgw_align it runs the same rule ahead of
 * the hand and writes only the page the rule would evict in each window, so it
 * does not clean pages that are not about to leave.
 *
 * Nothing here is allocated or called with pbm_janus off.
 *
 * src/backend/storage/buffer/pbm_janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "lib/stringinfo.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"
#include "utils/hsearch.h"

#include <math.h>

uint8	   *janus_is_s = NULL;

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
					   .size = (Size) NBuffers,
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
	memset(janus_is_s, 0, NBuffers);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);
	pg_atomic_write_u64(&pbm->janus_target_x16,
						(uint64) NBuffers * 16 * pbm_janus_target_pct / 100);
}

/*
 * The region of a page that was just loaded: S if its block group has a
 * registered scan.  A new block of the relation (extension) is not part of any
 * scan, so it goes to P.
 */
void
pbm_janus_on_load(BufferDesc *buf, PbmBlockGroup *group, bool is_extend)
{
	Assert(janus_is_s[buf->buf_id] == 0);

	if (!is_extend && group != &pbm->overflow_group &&
		pg_atomic_read_u32(&group->nscans) > 0)
	{
		janus_is_s[buf->buf_id] = 1;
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

	if (!janus_is_s[buf->buf_id] || !pbm_janus_demote)
		return;

	meta = pbm_buffer_meta(buf);
	group = meta->bg;			/* stable: the caller holds a pin */
	if (group == NULL || group == &pbm->overflow_group ||
		pg_atomic_read_u32(&group->nscans) != 0)
		return;

	SpinLockAcquire(&meta->slock);
	if (janus_is_s[buf->buf_id])
	{
		janus_is_s[buf->buf_id] = 0;
		demoted = true;
	}
	SpinLockRelease(&meta->slock);

	if (demoted)
	{
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
		pg_atomic_fetch_add_u64(&pbm->janus_demotions, 1);
	}
}

/* The page leaves the pool (buffer header lock held) */
void
pbm_janus_on_remove(BufferDesc *buf)
{
	if (janus_is_s[buf->buf_id])
	{
		janus_is_s[buf->buf_id] = 0;
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
	}
}

/*
 * Violations of the JANUS invariants, for pbm_check_invariants().  Meant for
 * an idle server: the bits and their counter are not updated atomically.
 */
int64
pbm_janus_check_invariants(void)
{
	int64		nbad = 0;
	uint32		nbits = 0;
	HASH_SEQ_STATUS status;
	PbmBgSegment *seg;

	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *buf = GetBufferDescriptor(i);
		uint64		state = LockBufHdr(buf);

		if (janus_is_s[i])
		{
			nbits++;
			/* no S bit in a buffer without a page */
			if (BUF_STATE_GET_REFCOUNT(state) == 0 && !(state & BM_TAG_VALID))
				nbad++;
		}
		UnlockBufHdr(buf);
	}

	/* the S bits add up to the counter */
	if (nbits != pg_atomic_read_u32(&pbm->janus_s_count))
		nbad++;

	/* the target stays within 1% and 99% of the buffers */
	{
		uint64		target = pbm_janus_target_x16();

		if (target < (uint64) NBuffers * 16 / 100 ||
			target > (uint64) NBuffers * 16 * 99 / 100)
			nbad++;
	}

	/* nscans is the length of the list of scans of each block group */
	LWLockAcquire(PbmBlocksLock, LW_SHARED);
	hash_seq_init(&status, pbm_bg_map);
	while ((seg = (PbmBgSegment *) hash_seq_search(&status)) != NULL)
	{
		for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
		{
			PbmBlockGroup *bg = &seg->groups[i];
			slist_iter	iter;
			uint32		n = 0;
			uint32		counted;

			SpinLockAcquire(&bg->scan_lock);
			slist_foreach(iter, &bg->scans_list)
				n++;
			counted = pg_atomic_read_u32(&bg->nscans);
			SpinLockRelease(&bg->scan_lock);

			if (n != counted)
				nbad++;
		}
	}
	LWLockRelease(PbmBlocksLock);

	return nbad;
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
	int			region = janus_is_s[buf->buf_id];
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

		pg_atomic_fetch_add_u64(&pbm->janus_ghost_hits[region], 1);
		if (pbm_janus_adapt)
			janus_adjust_target(region == 1 ?
								(int64) rint(16 * pbm_janus_scan_weight) : -16);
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

#define JANUS_TRACE_INTERVAL_NS	UINT64CONST(10000000000)

/* One LOG line every 10 s from the background writer: the state of JANUS */
void
pbm_janus_bgw_trace(void)
{
	static uint64 last = 0;
	uint64		now = pbm_now_ns();

	if (last != 0 && now - last < JANUS_TRACE_INTERVAL_NS)
		return;
	last = now;

	elog(LOG, "JANUS s_size=%u target=" UINT64_FORMAT
		 " ghost_hits_s=" UINT64_FORMAT " ghost_hits_p=" UINT64_FORMAT
		 " evictions_s=" UINT64_FORMAT " evictions_p=" UINT64_FORMAT,
		 pg_atomic_read_u32(&pbm->janus_s_count),
		 pbm_janus_target_x16() / 16,
		 pg_atomic_read_u64(&pbm->janus_ghost_hits[1]),
		 pg_atomic_read_u64(&pbm->janus_ghost_hits[0]),
		 pg_atomic_read_u64(&pbm->janus_evict_count[1]),
		 pg_atomic_read_u64(&pbm->janus_evict_count[0]));
}

/* Window of the background writer, built from the buffers ahead of the hand */
static JanusCand bgw_window[PBM_JANUS_MAX_WINDOW];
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

	if (janus_is_s[buf_id])
		return -1;
	state = pg_atomic_read_u64(&buf->state);
	if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
		BUF_STATE_GET_USAGECOUNT(state) != 0)
		return -1;

	janus_cand_init(&bgw_window[bgw_n++], buf, state, pbm_now_ns());
	if (bgw_n < pbm_janus_window)
		return -1;

	best = janus_best(bgw_window, bgw_n, false);
	if (pbm_janus_dirty_defer && bgw_window[best].dirty &&
		!bgw_window[best].deferred)
	{
		int			clean = janus_best(bgw_window, bgw_n, true);

		if (clean >= 0)
			best = clean;
	}
	bgw_n = 0;
	return bgw_window[best].buf->buf_id;
}

/* Under pbm_debug_trace: one line per choice, checked by the test T1/T4 */
static void
janus_trace_choice(const JanusCand *cands, int n, int chosen,
				   const JanusCand *passed)
{
	StringInfoData str;

	initStringInfo(&str);
	for (int i = 0; i < n; i++)
		appendStringInfo(&str, "%s%d:" UINT64_FORMAT ":" UINT64_FORMAT ":%d:%d",
						 i ? "," : "", cands[i].buf->buf_id, cands[i].pred,
						 cands[i].last, cands[i].dirty, cands[i].deferred);
	if (passed->buf != NULL)
		elog(LOG, "PBMTRACE JP chosen=%d tag=%u.%u passed=%d:" UINT64_FORMAT ":" UINT64_FORMAT ":%u.%u cands=%s",
			 cands[chosen].buf->buf_id, cands[chosen].tag.relNumber,
			 cands[chosen].tag.blockNum, passed->buf->buf_id, passed->pred,
			 passed->last, passed->tag.relNumber, passed->tag.blockNum, str.data);
	else
		elog(LOG, "PBMTRACE JP chosen=%d tag=%u.%u passed=-1 cands=%s",
			 cands[chosen].buf->buf_id, cands[chosen].tag.relNumber,
			 cands[chosen].tag.blockNum, str.data);
	pfree(str.data);
}

/*
 * Pin the victim of the window: the candidate with the largest predicted time.
 * A dirty one is passed over once, when a clean candidate exists.  Candidates
 * that can no longer be pinned are dropped and the next best is tried.
 */
static BufferDesc *
janus_pick(JanusCand *cands, int n, uint64 *buf_state)
{
	JanusCand	passed = {0};
	bool		clean_only = false; /* a dirty one was passed over */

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

		if (pbm_janus_dirty_defer && passed.buf == NULL && c->valid && c->dirty && !c->deferred)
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
					pg_atomic_fetch_add_u64(&pbm->janus_deferrals, 1);
					passed = *c;
					cands[i] = cands[--n];	/* not evicted this time */
					clean_only = true;
					continue;
				}
				/* someone else passed it over already: it goes now */
			}
		}

		if (pbm_try_pin(c->buf, c->valid ? &c->tag : NULL, buf_state))
		{
			if (unlikely(pbm_debug_trace))
				janus_trace_choice(cands, n, i, &passed);
			return c->buf;
		}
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
	JanusCand	cands[PBM_JANUS_MAX_WINDOW];
	int			window = pbm_janus_window;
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

		if (janus_is_s[id])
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

		if (n == window || (n > 0 && (stop || npos >= (int64) 64 * window)))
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

/* Target size of the scan region, in 1/16 of a buffer */
uint64
pbm_janus_target_x16(void)
{
	if (pbm_janus_adapt)
		return pg_atomic_read_u64(&pbm->janus_target_x16);
	return (uint64) NBuffers * 16 * pbm_janus_target_pct / 100;
}

/*
 * Neither region gave a victim: the clock sweep of StrategyGetBuffer() over all
 * the buffers.
 */
BufferDesc *
pbm_janus_get_any(uint64 *buf_state)
{
	int			trycounter = NBuffers;

	pg_atomic_fetch_add_u64(&pbm->janus_fallbacks, 1);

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

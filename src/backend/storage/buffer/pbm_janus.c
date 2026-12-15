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
 * candidate is passed over once when an eligible clean one exists (an empty
 * buffer, a clean one with no predicted reuse, or a clean one with a finite
 * prediction at least half as far away as the dirty one's finite prediction,
 * or at least twice as far away as the observed age of an unpredicted dirty
 * one).  The window closes early once it holds two or more candidates with a
 * single access (no prediction: the first ones to go) and at least one of them
 * is clean.
 *
 * First visits of the point region: before the window, one page is tried
 * directly, the one admitted to P about K = max(1, NBuffers / 64) admissions
 * ago, if it is still clean, unpinned and was never accessed again.  A ring of
 * K buffer ids holds the last admissions to P (not the extensions, the private
 * strategy rings, the pages of S or the demotions), and every buffer keeps the
 * number of its admission, so that a reused buffer is never taken for the page
 * it held before.  The ring only holds hints: everything is checked under the
 * buffer header lock.  A page that comes back to P soon after its eviction
 * from P (a ghost of P, see below) keeps its slot in the ring, but its
 * admission number is zeroed: zero means no suggestion (or a suppressed one),
 * so that page goes through the clock step and the window like any other.
 *
 * Clock step of the point region: every selection starts by moving the hand
 * one position, before the first visits are tried.  It ages the page found
 * there as CLOCK does, and takes it only if it was already at usage_count 0,
 * is clean and was accessed only once.  Without it the hand stands still while
 * the direct choices succeed, and a page protected from them would stay in the
 * pool with no new access.
 *
 * Target of S: the policy leaves a ghost of every page it evicts (one entry per
 * hash slot and region: a fingerprint of the tag and the eviction count of the
 * region).  A miss on a ghost no older than NBuffers evictions of its region
 * says that region was too small: the target moves towards it.
 *
 * Background writer: the one of CLOCK, unchanged (BgBufferSync).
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

/*
 * First visits: count of the admissions to P (the n-th one is admission number
 * n) and the ring of the buffer ids (buf_id + 1, 0 = none) of the last K, the
 * n-th one at (n - 1) % K.  janus_admit[buf_id] is the admission number of the
 * page in the buffer (0 = none): set when the page is loaded (pinned), cleared
 * when it leaves the pool (buffer header lock held).
 */
typedef struct JanusFirst
{
	pg_atomic_uint64 count;
	pg_atomic_uint32 ids[FLEXIBLE_ARRAY_MEMBER];
} JanusFirst;

static JanusFirst *janus_first = NULL;
static pg_atomic_uint64 *janus_admit = NULL;

#define JANUS_FIRST_K	((uint32) Max(1, NBuffers / 64))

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
	ShmemRequestStruct(.name = "PBM JANUS First Visits",
					   .size = add_size(offsetof(JanusFirst, ids),
										mul_size(sizeof(pg_atomic_uint32), JANUS_FIRST_K)),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_first);
	ShmemRequestStruct(.name = "PBM JANUS Admissions",
					   .size = mul_size(sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_admit);
}

void
pbm_janus_shmem_init(void)
{
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_is_s[i], 0);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);
	pg_atomic_init_u64(&janus_first->count, 0);
	for (uint32 i = 0; i < JANUS_FIRST_K; i++)
		pg_atomic_init_u32(&janus_first->ids[i], 0);
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u64(&janus_admit[i], 0);
	pg_atomic_write_u64(&pbm->janus_target_x16,
						(uint64) NBuffers * 16 * PBM_JANUS_TARGET_PCT / 100);
}

/*
 * The region of a page that was just loaded (pinned): S if its block group has
 * a registered scan.  A new block of the relation (extension) or a page loaded
 * through a private strategy ring (VACUUM, BULKWRITE) is isolated from S and
 * from the first-visit ring (janus_admit stays 0, janus_first->count does not
 * advance).  Any other page read into P gets the next admission number and
 * enters the ring of the first visits.
 */
void
pbm_janus_on_load(BufferDesc *buf, PbmBlockGroup *group,
				  bool is_extend, bool private_ring)
{
	Assert(!pbm_janus_is_s(buf->buf_id));

	pg_atomic_write_u64(&janus_admit[buf->buf_id], 0);

	if (is_extend || private_ring)
		return;

	if (group != &pbm->overflow_group &&
		pg_atomic_read_u32(&group->nscans) > 0)
	{
		pbm_janus_set_s(buf->buf_id, true);
		pg_atomic_fetch_add_u32(&pbm->janus_s_count, 1);
	}
	else
	{
		uint64		n = pg_atomic_fetch_add_u64(&janus_first->count, 1) + 1;

		pg_atomic_write_u64(&janus_admit[buf->buf_id], n);
		pg_atomic_write_u32(&janus_first->ids[(n - 1) % JANUS_FIRST_K],
							(uint32) buf->buf_id + 1);
	}
}

/*
 * Is the page of the buffer still in its first burst, that is, were fewer than
 * PBM_JANUS_BURST pages admitted to P after it?  Never for a page without an
 * admission number (scan region, extension, recent return).  The count is
 * shared and changes on every admission, so it is read only for a page with a
 * number; an old value of it just looks like "still in the burst".
 */
bool
pbm_janus_in_first_burst(int buf_id)
{
	uint64		n = pg_atomic_read_u64(&janus_admit[buf_id]);

	return n != 0 &&
		pg_atomic_read_u64(&janus_first->count) < n + PBM_JANUS_BURST;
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
	pg_atomic_write_u64(&janus_admit[buf->buf_id], 0);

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

/*
 * A page is about to be read: was it evicted from a region not long ago?
 * Returns true when this backend consumed a recent ghost of P (a ghost of S
 * neither grants nor cancels it).
 */
bool
pbm_janus_on_miss(const BufferTag *tag, uint32 hashcode)
{
	uint64		fp = janus_ghost_fingerprint(tag);
	bool		p_return = false;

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

		if (region == 0)
			p_return = true;
		janus_adjust_target(region == 1 ?
							(int64) rint(16 * PBM_JANUS_SCAN_WEIGHT) : -16);
	}
	return p_return;
}

/*
 * A page that came back to P soon after its eviction from P was just admitted
 * to 'buf' (pinned by the caller): it is not a first visit to take directly.
 * Its slot in the ring stays (it may already hold a later admission); only its
 * admission number is zeroed, which no suggestion ever matches.
 */
void
pbm_janus_on_return(BufferDesc *buf)
{
	pg_atomic_write_u64(&janus_admit[buf->buf_id], 0);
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

/*
 * Can clean candidate 'b' replace a dirty victim whose minimum acceptable
 * predicted time to next access is 'min_pred' (PBM_NOT_REQUESTED when the
 * dirty victim itself has no predicted reuse)?
 */
static inline bool
janus_clean_replaces(const JanusCand *b, uint64 min_pred)
{
	if (b->dirty)
		return false;
	if (!b->valid || b->pred == PBM_NOT_REQUESTED)
		return true;
	return min_pred != PBM_NOT_REQUESTED && b->pred >= min_pred;
}

/*
 * Index of the best candidate (of the eligible clean ones only, if asked),
 * or -1.
 */
static int
janus_best(const JanusCand *cands, int n, bool clean_only, uint64 min_pred)
{
	int			best = -1;

	for (int i = 0; i < n; i++)
	{
		if (clean_only && !janus_clean_replaces(&cands[i], min_pred))
			continue;
		if (best < 0 || janus_cand_before(&cands[i], &cands[best]))
			best = i;
	}
	return best;
}

/*
 * Pin the victim of the window: the candidate with the largest predicted time.
 * A dirty one is passed over once, when an eligible clean candidate exists
 * (empty, unpredicted, or with predicted time at least half of the dirty one's
 * finite prediction, or at least twice the observed age of an unpredicted
 * dirty one).  Candidates that can no longer be pinned are dropped and the
 * next best is tried.
 */
static BufferDesc *
janus_pick(JanusCand *cands, int n, uint64 now, uint64 *buf_state)
{
	bool		passed = false; /* a dirty one was passed over */
	bool		clean_only = false;
	uint64		min_pred = 0;

	while (n > 0)
	{
		int			i = janus_best(cands, n, clean_only, min_pred);
		JanusCand  *c;

		if (i < 0)				/* no eligible clean candidate left */
		{
			clean_only = false;
			continue;
		}
		c = &cands[i];

		if (!passed && c->valid && c->dirty && !c->deferred)
		{
			uint64		floor;

			if (c->pred != PBM_NOT_REQUESTED)
				floor = c->pred / 2;
			else if (c->last != 0 && now > c->last)
			{
				uint64		age = now - c->last;

				floor = (age >= PBM_NOT_REQUESTED / 2) ?
					PBM_NOT_REQUESTED : age * 2;
			}
			else
				floor = PBM_NOT_REQUESTED;

			if (janus_best(cands, n, true, floor) >= 0)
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
					min_pred = floor;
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
 * The page admitted to P K admissions ago, pinned (not tracked) if it is still
 * there, valid, clean, not in I/O, unpinned, in P, never accessed again and
 * with a usage_count of 0 or 1; NULL otherwise.  The ring only gives a hint:
 * the admission number, checked under the buffer header lock, says whether the
 * buffer still holds that page.  Nothing is changed when the page is refused.
 */
static BufferDesc *
janus_first_visit(uint64 *buf_state)
{
	uint32		k = JANUS_FIRST_K;
	uint64		total = pg_atomic_read_u64(&janus_first->count);
	uint32		id;
	BufferDesc *buf;
	uint64		state;
	uint64		old_state;
	bool		ok;

	if (total < k)
		return NULL;
	id = pg_atomic_read_u32(&janus_first->ids[total % k]);
	if (id == 0 || id > (uint32) NBuffers)
		return NULL;
	buf = GetBufferDescriptor(id - 1);

	state = LockBufHdr(buf);
	ok = BUF_STATE_GET_REFCOUNT(state) == 0 &&
		(state & (BM_TAG_VALID | BM_VALID)) == (BM_TAG_VALID | BM_VALID) &&
		(state & (BM_DIRTY | BM_IO_IN_PROGRESS)) == 0 &&
		BUF_STATE_GET_USAGECOUNT(state) <= 1 &&
		!pbm_janus_is_s(buf->buf_id) &&
		pg_atomic_read_u64(&janus_admit[buf->buf_id]) == total - k + 1;
	if (ok)
	{
		PbmBufferMeta *meta = pbm_buffer_meta(buf);

		/* header lock, then slock: the order of pbm_on_evict() */
		SpinLockAcquire(&meta->slock);
		ok = (meta->nrecent_accesses == 1);
		SpinLockRelease(&meta->slock);
	}
	if (!ok)
	{
		UnlockBufHdr(buf);
		return NULL;
	}

	/* pin it, as pbm_try_pin() does */
	old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
	*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
	return buf;
}

/*
 * One position of the clock hand.  A free page of P with a usage_count above 0
 * loses one unit, dirty or not, and is not taken now.  One that was already at
 * 0 is pinned (not tracked) and returned if it is clean and was accessed only
 * once, whatever its admission number.  NULL otherwise: no retry, and no wait
 * for a buffer in use.
 */
static BufferDesc *
janus_clock_step(uint64 *buf_state)
{
	BufferDesc *buf = GetBufferDescriptor(StrategyClockTick());
	uint64		state;
	uint64		old_state;
	bool		ok;

	if (pbm_janus_is_s(buf->buf_id))
		return NULL;

	state = pg_atomic_read_u64(&buf->state);
	if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
		(state & (BM_TAG_VALID | BM_VALID)) != (BM_TAG_VALID | BM_VALID) ||
		(state & (BM_LOCKED | BM_IO_IN_PROGRESS)) != 0)
		return NULL;

	if (BUF_STATE_GET_USAGECOUNT(state) != 0)
	{
		/* one try: if someone else changed the buffer, leave it alone */
		pg_atomic_compare_exchange_u64(&buf->state, &state,
									   state - BUF_USAGECOUNT_ONE);
		return NULL;
	}
	if (state & BM_DIRTY)
		return NULL;

	/* that read only filtered: check whatever page is there now, locked */
	state = LockBufHdr(buf);
	ok = BUF_STATE_GET_REFCOUNT(state) == 0 &&
		(state & (BM_TAG_VALID | BM_VALID)) == (BM_TAG_VALID | BM_VALID) &&
		(state & (BM_DIRTY | BM_IO_IN_PROGRESS)) == 0 &&
		BUF_STATE_GET_USAGECOUNT(state) == 0 &&
		!pbm_janus_is_s(buf->buf_id);
	if (ok)
	{
		PbmBufferMeta *meta = pbm_buffer_meta(buf);

		/* header lock, then slock: the order of pbm_on_evict() */
		SpinLockAcquire(&meta->slock);
		ok = (meta->nrecent_accesses == 1);
		SpinLockRelease(&meta->slock);
	}
	if (!ok)
	{
		UnlockBufHdr(buf);
		return NULL;
	}

	/* pin it, as pbm_try_pin() does */
	old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
	*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
	return buf;
}

/*
 * Victim of the point region, pinned but not tracked, or NULL when a whole
 * turn of the hand finds no candidate.  One step of the hand, then the page of
 * the first visits, are tried once each, before the window.
 */
BufferDesc *
pbm_janus_get_point(uint64 *buf_state)
{
	JanusCand	cands[PBM_JANUS_WINDOW];
	int			n = 0;
	int64		npos = 0;		/* positions since the window was empty */
	int			nonce = 0;		/* candidates of the window with one access */
	bool		nonce_clean = false;	/* one of them is clean */
	int			trycounter = NBuffers;
	uint64		now;
	BufferDesc *first;

	first = janus_clock_step(buf_state);
	if (first != NULL)
		return first;
	first = janus_first_visit(buf_state);
	if (first != NULL)
		return first;

	now = pbm_now_ns();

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
					{
						JanusCand  *c = &cands[n++];

						janus_cand_init(c, buf, state, now);
						if (c->valid && c->pred == PBM_NOT_REQUESTED &&
							c->last != 0)
						{
							nonce++;
							nonce_clean |= !c->dirty;
						}
					}
					stop = (--trycounter <= 0);
					break;
				}
			}
		}

		if (n == PBM_JANUS_WINDOW || (nonce >= 2 && nonce_clean) ||
			(n > 0 && (stop || npos >= (int64) 64 * PBM_JANUS_WINDOW)))
		{
			buf = janus_pick(cands, n, now, buf_state);
			if (buf != NULL)
				return buf;
			/* every candidate was taken by someone else: keep going */
			n = 0;
			npos = 0;
			nonce = 0;
			nonce_clean = false;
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

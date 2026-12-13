/*-------------------------------------------------------------------------
 *
 * pbm_evict.c
 *	  Predictive Buffer Manager (PBM-sampling): choice of the victim buffer.
 *
 * This is PBM_EvictPage() of the original implementation (pbm.c:3459-3639 of
 * commit 4c71828), adapted to PostgreSQL 19: buffers are pinned by taking the
 * buffer header lock and bumping the refcount in one atomic step, the random
 * numbers come from a backend-local pg_prng state, and the number of
 * consecutive pinned draws is limited.  JANUS (pbm_janus.c) draws only pages
 * of its scan region here.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_evict.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/pg_prng.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"

/* A randomly chosen buffer with the estimates computed for it */
typedef struct PbmSample
{
	BufferDesc *buf;			/* the chosen buffer */
	BufferTag	tag;			/* its tag when it was sampled */
	uint64		next_access_time;	/* time to next access (not an instant) */
	uint64		last_access;
} PbmSample;

/* Backend-local random state, seeded on first use */
static pg_prng_state pbm_prng_state;
static bool pbm_prng_seeded = false;

static inline uint64
pbm_random_buffer(void)
{
	if (unlikely(!pbm_prng_seeded))
	{
		pg_prng_seed(&pbm_prng_state, pg_prng_uint64(&pg_global_prng_state));
		pbm_prng_seeded = true;
	}
	return pg_prng_uint64_range(&pbm_prng_state, 0, NBuffers - 1);
}

/*
 * Pin the buffer if it is not pinned and (when 'tag' is not NULL) still has
 * the given tag.  Takes the buffer header lock and raises the refcount in one
 * atomic step, so a buffer being modified (BM_LOCKED) is waited for.  On
 * success returns true and the new state in *new_state; the caller must
 * TrackNewBufferPin() the buffer.
 */
bool
pbm_try_pin(BufferDesc *buf, const BufferTag *tag, uint64 *new_state)
{
	uint64		state = LockBufHdr(buf);
	uint64		old_state;

	if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
		(tag != NULL && !BufferTagsEqual(&buf->tag, tag)))
	{
		UnlockBufHdr(buf);
		return false;
	}

	old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
	*new_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
	return true;
}

/*
 * Stack of empty buffers (D1 of REVIEW-5): the free list of the original
 * (p4 freelist.c:337-341, check_free_list), which the PG19 removed.  A shared
 * vector of buffer ids with a mark per buffer (no duplicates), protected by
 * pbm->empty_lock.  Entries are hints: a stacked buffer can be pinned or get a
 * page before it is popped, so pbm_empty_pop() checks it with the buffer
 * header locked (as the original does with the free list) and drops it if it
 * is no longer empty.  Never called with a buffer header lock held.
 */
void
pbm_empty_push(BufferDesc *buf)
{
	PbmBufferMeta *meta;
	uint32		n;

	meta = pbm_buffer_meta(buf);
	SpinLockAcquire(&pbm->empty_lock);
	if (!meta->in_empty_stack)
	{
		n = pg_atomic_read_u32(&pbm->nempty);
		Assert(n < (uint32) NBuffers);
		pbm_empty_ids[n] = buf->buf_id;
		meta->in_empty_stack = true;
		pg_atomic_write_u32(&pbm->nempty, n + 1);
	}
	SpinLockRelease(&pbm->empty_lock);
}

/*
 * Pop empty buffers until one is still empty and unpinned; return it pinned
 * (not yet tracked) or NULL if the stack is exhausted.
 */
static BufferDesc *
pbm_empty_pop(uint64 *buf_state)
{
	/* cheap test without the lock: nothing stacked, nothing to do */
	while (pg_atomic_read_u32(&pbm->nempty) > 0)
	{
		BufferDesc *buf;
		int32		id = -1;
		uint32		n;
		uint64		state;
		uint64		old_state;

		SpinLockAcquire(&pbm->empty_lock);
		n = pg_atomic_read_u32(&pbm->nempty);
		if (n > 0)
		{
			id = pbm_empty_ids[n - 1];
			pbm_meta[id].in_empty_stack = false;
			pg_atomic_write_u32(&pbm->nempty, n - 1);
		}
		SpinLockRelease(&pbm->empty_lock);
		if (id < 0)
			break;

		buf = GetBufferDescriptor(id);
		state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(state) != 0 || (state & BM_TAG_VALID))
		{
			UnlockBufHdr(buf);
			continue;
		}

		/* no page, so no block group */
		Assert(pbm_meta[id].bg == NULL);
		old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
		*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
		return buf;
	}
	return NULL;
}

/*
 * Victim stack: a circular vector of (buf_id, tag) shared by all backends,
 * protected by pbm->victim_lock.  It holds the other buffers of the block
 * group of each victim (the free list of the original, where
 * evict_rest_of_block_group puts them): stacked buffers are not invalidated,
 * they are just the next victims, validated when popped.  Pushing at the top
 * and popping from the top is LIFO like the free list; when the vector is full
 * the oldest entry is dropped.  Never called with a buffer header lock held.
 */
static void
pbm_stack_push(const PbmVictim *v, int n)
{
	SpinLockAcquire(&pbm->victim_lock);
	for (int i = 0; i < n; i++)
	{
		PbmBufferMeta *meta = &pbm_meta[v[i].buf_id];

		/* already stacked (the original skips buffers already on the free list) */
		if (meta->on_stack)
			continue;

		if (pbm->nvictims == PBM_VICTIMS_MAX)
		{
			/* full: forget the oldest */
			pbm_meta[pbm->victims[pbm->victim_start].buf_id].on_stack = false;
			pbm->victim_start = (pbm->victim_start + 1) % PBM_VICTIMS_MAX;
			pbm->nvictims--;
		}
		pbm->victims[(pbm->victim_start + pbm->nvictims) % PBM_VICTIMS_MAX] = v[i];
		pbm->nvictims++;
		meta->on_stack = true;
	}
	SpinLockRelease(&pbm->victim_lock);
}

/* Pop the top entry; false if the stack is empty */
static bool
pbm_stack_pop(PbmVictim *v)
{
	/* common case: nothing stacked; no need for the lock */
	if (pbm->nvictims == 0)
		return false;

	SpinLockAcquire(&pbm->victim_lock);
	if (pbm->nvictims == 0)
	{
		SpinLockRelease(&pbm->victim_lock);
		return false;
	}
	pbm->nvictims--;
	*v = pbm->victims[(pbm->victim_start + pbm->nvictims) % PBM_VICTIMS_MAX];
	pbm_meta[v->buf_id].on_stack = false;
	SpinLockRelease(&pbm->victim_lock);
	return true;
}

/*
 * Push the unpinned buffers of a block group but the victim on the stack
 * (original evict_rest_of_block_group); JANUS: only those of the scan region.  The chain is read under the group
 * lock; each buffer's tag is then read under its own header lock (the lock
 * order is header lock, then group lock, so they cannot be nested).
 */
static void
pbm_evict_rest_of_group(PbmBlockGroup *bg, const BufferDesc *victim)
{
	int32		ids[PBM_GROUP_NBLOCKS];
	PbmVictim	vics[PBM_GROUP_NBLOCKS];
	int			nids = 0;
	int			nvics = 0;
	int32		id;

	if (bg == NULL || bg == &pbm->overflow_group)
		return;

	SpinLockAcquire(&bg->buf_lock);
	id = bg->buffers_head;
	while (id >= 0 && nids < PBM_GROUP_NBLOCKS)
	{
		if (GetBufferDescriptor(id) != victim)
			ids[nids++] = id;
		id = pbm_meta[id].bg_next;
	}
	SpinLockRelease(&bg->buf_lock);

	for (int i = 0; i < nids; i++)
	{
		BufferDesc *b = GetBufferDescriptor(ids[i]);
		uint64		st;

		if (BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&b->state)) != 0)
			continue;

		st = LockBufHdr(b);
		if (BUF_STATE_GET_REFCOUNT(st) == 0 && (st & BM_TAG_VALID) &&
			pbm_janus_is_s(ids[i]))
		{
			vics[nvics].buf_id = ids[i];
			vics[nvics].tag = b->tag;
			nvics++;
		}
		UnlockBufHdr(b);
	}

	if (nvics > 0)
		pbm_stack_push(vics, nvics);
}

/*
 * Take a buffer from the victim stack: the first stacked buffer that is still
 * in the scan region, unpinned and has the tag it had when stacked; stale
 * entries are discarded.
 */
static BufferDesc *
pbm_stack_get(uint64 *buf_state)
{
	PbmVictim	v;

	while (pbm_stack_pop(&v))
	{
		BufferDesc *buf = GetBufferDescriptor(v.buf_id);

		/* a page moved to the point region since it was stacked is skipped */
		if (pbm_janus_is_s(v.buf_id) &&
			BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) == 0 &&
			pbm_try_pin(buf, &v.tag, buf_state))
			return buf;
	}
	return NULL;
}

/*
 * Heap of samples, copied from the original: a max-heap (heapify, then pop the
 * root repeatedly) ordered so that the best victim is first.
 */
static inline bool
bh_bufsamp_cmp(const PbmSample *a, const PbmSample *b)
{
	/* `a` accessed further in the future or not requested while `b` is */
	if (a->next_access_time > b->next_access_time)
		return true;

	/* if equal (usually: both not requested) evict the one accessed earlier (LRU) */
	if (a->next_access_time == b->next_access_time)
		return (a->last_access < b->last_access);

	/* `b` is further away */
	return false;
}

static inline size_t
bh_parent(size_t i)
{
	return (i - 1) / 2;
}

static inline size_t
bh_left(size_t i)
{
	return 2 * i + 1;
}

static inline size_t
bh_right(size_t i)
{
	return 2 * i + 2;
}

static inline void
bh_fix_down(size_t i, PbmSample *h, size_t n)
{
	for (;;)
	{
		size_t		l = bh_left(i);
		size_t		r = bh_right(i);
		size_t		m;			/* child to evict first */
		PbmSample	tmp;

		if (l >= n)
			return;

		if (r >= n)
			m = l;
		else if (bh_bufsamp_cmp(&h[l], &h[r]))
			m = l;
		else
			m = r;

		/* stop if the current one is already better */
		if (bh_bufsamp_cmp(&h[i], &h[m]))
			return;

		tmp = h[i];
		h[i] = h[m];
		h[m] = tmp;
		i = m;
	}
}

static inline void
bh_heapify(PbmSample *h, size_t n)
{
	/* bh_parent(0) wraps around; a round of JANUS can end with one sample */
	if (n < 2)
		return;

	for (size_t i = bh_parent(n - 1) + 1; i > 0; --i)
		bh_fix_down(i - 1, h, n);
}

static inline void
bh_pop(PbmSample *h, size_t n)
{
	h[0] = h[n - 1];
	bh_fix_down(0, h, n - 1);
}

/*
 * One draw of the scan rule: from a random buffer, the first one of the scan
 * region within PBM_JANUS_DRAW_WALK positions, or -1.
 */
static int
pbm_janus_draw_scan(void)
{
	int			id = (int) pbm_random_buffer();

	for (int i = 0; i < PBM_JANUS_DRAW_WALK; i++)
	{
		if (pbm_janus_is_s(id))
			return id;
		if (++id == NBuffers)
			id = 0;
	}
	return -1;
}

/*
 * Choose a victim of the scan region by sampling (original PBM_EvictPage,
 * drawing only pages of the region).  Returns the buffer pinned (the caller
 * must TrackNewBufferPin() it), with its state in *buf_state, or NULL if no
 * page of the region was found or every sample was pinned or changed by
 * someone else.
 */
static BufferDesc *
pbm_evict_sample(uint64 *buf_state)
{
	PbmSample	samples[PBM_EVICT_NUM_SAMPLES];
	int			n_selected = 0;
	int			n_lost = 0;		/* draws that found no page of the region */
	int64		pinned_streak = 0;

	while (n_selected + n_lost < PBM_EVICT_NUM_SAMPLES)
	{
		BufferDesc *buf;
		PbmBufferMeta *meta;
		uint64		state;
		BufferTag	tag;
		PbmBlockGroup *bgdata;
		PbmIdxRel  *iscan;
		uint64		trailing;
		uint64		now;
		bool		requested;
		bool		requested_idx = false;
		bool		requested_seq = false;
		bool		has_trailing;
		uint64		bg_next_consumption;
		uint64		idx_next_consumption;
		uint64		last_access;
		uint64		next_access;

		/*
		 * pick a random page of the scan region; pinned buffers do not count
		 * as samples, and the region may be all pinned: then give up
		 */
		{
			int			id = pbm_janus_draw_scan();

			if (id < 0)
			{
				n_lost++;
				continue;
			}
			buf = GetBufferDescriptor(id);
		}
		meta = pbm_buffer_meta(buf);

		if (BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) != 0)
		{
			if (++pinned_streak >= 2 * PBM_EVICT_NUM_SAMPLES)
				break;
			continue;
		}

		state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(state) != 0)
		{
			UnlockBufHdr(buf);
			if (++pinned_streak >= 2 * PBM_EVICT_NUM_SAMPLES)
				break;
			continue;
		}
		pinned_streak = 0;

		/* no valid page (so no block group): just use the buffer */
		if (!(state & BM_TAG_VALID))
		{
			uint64		old_state;

			Assert(meta->bg == NULL);
			old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
			*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
			return buf;
		}

		/* copy the tag and the PBM links before unlocking */
		Assert(meta->bg != NULL);
		tag = buf->tag;
		bgdata = meta->bg;
		iscan = meta->iscan;
		trailing = pg_atomic_read_u64(&meta->trailing_idx_next_access);
		UnlockBufHdr(buf);

		/* times to next access; "next access" here is a time, not an instant */
		now = pbm_now_ns();
		bg_next_consumption = pbm_bg_time_to_next(bgdata, &requested_seq, now);
		idx_next_consumption = pbm_idx_time_to_next(iscan, tag.blockNum, &requested_idx);
		last_access = pbm_buffer_last_access(meta);
		has_trailing = (trailing > now) && (trailing != PBM_NOT_REQUESTED);
		requested = (requested_idx || requested_seq);

		/* combine the estimates as the original does */
		next_access = INT64_MAX;
		if (requested_seq)
			next_access = bg_next_consumption;
		if (requested_idx)
			next_access = Min(next_access, idx_next_consumption);
		/* PBM-G: the access frequency of the buffer is not used */
		if (has_trailing)
		{
			/*
			 * The original compares the absolute instant "trailing" with
			 * relative times (a unit error of the original, kept: plan 5.6).
			 */
			next_access = Min(next_access, trailing);
			requested = true;
		}

		if (!requested)
			next_access = PBM_NOT_REQUESTED;

		/* keep it as a sample */
		samples[n_selected].buf = buf;
		samples[n_selected].tag = tag;
		samples[n_selected].next_access_time = next_access;
		samples[n_selected].last_access = last_access;
		n_selected++;
	}

	/* no page of the scan region found */
	if (n_selected == 0)
		return NULL;

	/* sort the samples: best victim first */
	bh_heapify(samples, n_selected);

	/*
	 * Walk the samples best first (the original evicts one victim per round):
	 * the first one that is still unpinned and unchanged is the victim.  Not
	 * requested samples are ordered among themselves by last access (LRU).
	 */
	while (n_selected > 0)
	{
		BufferDesc *buf = samples[0].buf;
		uint64		state = LockBufHdr(buf);

		if (BUF_STATE_GET_REFCOUNT(state) == 0 &&
			BufferTagsEqual(&buf->tag, &samples[0].tag))
		{
			uint64		old_state;
			PbmBlockGroup *bg = pbm_buffer_meta(buf)->bg;

			/* pin it: it is the victim */
			old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
			*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;

			/* PBM-G: the rest of its block group goes next */
			pbm_evict_rest_of_group(bg, buf);
			return buf;
		}

		UnlockBufHdr(buf);

		/* pinned or reused by someone else: next best */
		bh_pop(samples, n_selected);
		--n_selected;
	}

	return NULL;
}

/*
 * Victim of the scan region: the PBM-G rule (victim stack, then sampling)
 * restricted to its pages.
 */
static BufferDesc *
pbm_janus_get_scan(uint64 *buf_state)
{
	BufferDesc *buf;

	if (pg_atomic_read_u32(&pbm->janus_s_count) == 0)
		return NULL;

	buf = pbm_stack_get(buf_state);
	if (buf != NULL)
		return buf;

	return pbm_evict_sample(buf_state);
}

/*
 * Victim for StrategyGetBuffer(): empty buffers first, as the free list of the
 * original; then JANUS: the region above its share gives the victim, the other
 * one if it has none, and a plain clock sweep over all buffers if neither
 * does.  The buffer is returned pinned, but not yet tracked: the caller calls
 * TrackNewBufferPin().
 */
BufferDesc *
pbm_get_victim(uint64 *buf_state)
{
	BufferDesc *buf;
	bool		scan_first;

	buf = pbm_empty_pop(buf_state);
	if (buf != NULL)
		return buf;

	scan_first = (uint64) pg_atomic_read_u32(&pbm->janus_s_count) * 16 >
		pg_atomic_read_u64(&pbm->janus_target_x16);

	for (int attempt = 0; attempt < 2; attempt++)
	{
		if (scan_first == (attempt == 0))
			buf = pbm_janus_get_scan(buf_state);
		else
			buf = pbm_janus_get_point(buf_state);
		if (buf != NULL)
			return buf;
	}

	return pbm_janus_get_any(buf_state);
}

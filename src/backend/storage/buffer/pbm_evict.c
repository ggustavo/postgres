/*-------------------------------------------------------------------------
 *
 * pbm_evict.c
 *	  Predictive Buffer Manager (PBM-sampling): choice of the victim buffer.
 *
 * This is PBM_EvictPage() of the original implementation (pbm.c:3459-3639 of
 * commit 4c71828), adapted to PostgreSQL 19: buffers are pinned by taking the
 * buffer header lock and bumping the refcount in one atomic step, the random
 * numbers come from a backend-local pg_prng state, and the number of
 * consecutive pinned draws is limited like in the clock sweep.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_evict.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/pg_prng.h"
#include "port/pg_bitutils.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"

/* A randomly chosen buffer with the estimates computed for it */
typedef struct PbmSample
{
	BufferDesc *buf;			/* the chosen buffer */
	BufferTag	tag;			/* its tag when it was sampled */
	uint64		next_access_time;	/* time to next access (not an instant) */
	uint64		last_access;
	uint8		aut_cls;		/* EXP-15: class of the estimate (test only) */
	float		gfreq;			/* EXP-16: aged group frequency (not requested samples only) */
} PbmSample;

/* EXP-15 (test only): class and predicted time of the victim being returned */
static uint8 pbm_aut_cls = PBM_AUT_RND;
static uint64 pbm_aut_pred = PBM_NOT_REQUESTED;

/* Which estimate gave the smallest time (same combination as the sampling) */
static uint8
pbm_aut_classify(bool requested_seq, uint64 t_seq, bool requested_idx, uint64 t_idx,
				 bool use_freq, uint64 t_freq, bool has_trailing, uint64 t_trail)
{
	uint8		cls = PBM_AUT_NR;
	uint64		best = INT64_MAX;

	if (requested_seq)
	{
		cls = PBM_AUT_SEQ;
		best = t_seq;
	}
	if (requested_idx && t_idx < best)
	{
		cls = PBM_AUT_IDX;
		best = t_idx;
	}
	if (use_freq && t_freq < best)
	{
		cls = PBM_AUT_FREQ;
		best = t_freq;
	}
	if (has_trailing && t_trail < best)
		cls = PBM_AUT_TRAIL;
	if (cls == PBM_AUT_NR && (requested_idx || has_trailing))
		cls = requested_idx ? PBM_AUT_IDX : PBM_AUT_TRAIL;	/* equal to INT64_MAX */
	return cls;
}

/*
 * Trace of the eviction decisions (pbm_debug_trace, only for the replica test
 * T7 of the plan).  Every line starts with "PBMTRACE <kind> pid=<backend>".
 * A decision is the sequence of lines of one backend that ends with a "V"
 * line.  For each sample taken:
 *
 *	GE  one scan of the block group of the sample (list element and scan entry
 *	    fields) and its time; before the S line
 *	IE  one index scan entry of the relation (the fields the estimator reads)
 *	S   the sample: tag, access statistics, trailing marker, times, estimate,
 *	    and the state of the group cache and the number of GE and IE lines
 *
 * then "F" for samples that could not be taken at the end (pinned or reused),
 * "K"/"P" for the victim stack, and "V" for the victim.  Doubles are printed
 * with 17 digits, so they read back exactly.
 *
 * Tracing every decision would write gigabytes in a benchmark run, so the
 * decisions are thinned: the first 4000 are all traced; after that one in
 * 2^k, where 2^k is the largest power of two not above (decisions seen so
 * far) / 4000, so each doubling of the number of decisions adds about 4000
 * traced ones.  The decision is taken when it starts, from a shared counter
 * (decisions that find an unused buffer at the first draw are not counted).
 */
#define PBM_TRACE_FULL_DECISIONS	4000

static PbmTraceBg pbm_trbg;
static PbmTraceIdx pbm_tridx;
static bool pbm_tracing = false;	/* the current decision is traced */
static bool pbm_trace_counted = false;	/* ... and was counted in n_trace_seen */

/* Decide if the decision that starts now is traced (see the comment above) */
static void
pbm_trace_begin(void)
{
	pbm_tracing = false;
	pbm_trace_counted = false;
	if (pbm_debug_trace)
	{
		uint64		seen = pg_atomic_fetch_add_u64(&pbm->n_trace_seen, 1);
		uint64		k = (seen < PBM_TRACE_FULL_DECISIONS) ? 1 :
			((uint64) 1 << pg_leftmost_one_pos64(seen / PBM_TRACE_FULL_DECISIONS));

		pbm_trace_counted = true;
		pbm_tracing = (seen % k == 0);
	}
}

/* The decision found an unused buffer at the first draw: it does not count */
static void
pbm_trace_uncount(void)
{
	if (pbm_trace_counted)
		pg_atomic_fetch_sub_u64(&pbm->n_trace_seen, 1);
	pbm_trace_counted = false;
}

static void
pbm_trace_sample(uint64 now, BufferDesc *buf, const BufferTag *tag,
				 const PbmFreqSnap *snap, uint64 trailing,
				 uint64 t_seq, bool req_seq, uint64 t_idx, bool req_idx,
				 uint64 t_freq, int naccesses, uint64 next_access,
				 bool requested)
{
	const PbmTraceBg *g = &pbm_trbg;
	const PbmTraceIdx *x = &pbm_tridx;

	for (int i = 0; i < g->nscans; i++)
	{
		const PbmTraceScan *e = &g->scans[i];

		elog(LOG, "PBMTRACE GE pid=%d scan=%" PRIu64 " behind=%u par=%d nblocks=%u start=%u nworkers=%u chunk=%u"
			 " nalloced=%" PRIu64 " scanned=%u speed=%.17g t=%" PRIu64,
			 MyProcPid, e->scan_id, e->blocks_behind, e->is_parallel, e->nblocks, e->start_block,
			 e->nworkers, e->chunk_size, e->nalloced, e->blocks_scanned, (double) e->est_speed, e->t);
	}
	for (int i = 0; i < x->nscans; i++)
	{
		const PbmIdxSnap *e = &x->scans[i];

		elog(LOG, "PBMTRACE IE pid=%d scan=%" PRIu64 " nblocks=%u corr=%.17g rows=%.17g loops=%.17g apb=%.17g"
			 " rtpb=%.17g speed=%.17g cur=%u maxprev=%u firstcur=%u cnt_loop=%" PRIu64 " cnt_key=%" PRIu64
			 " density=%.17g total=%" PRIu64 " bucket=%" PRIu64 " bucket_cnt=%u",
			 MyProcPid, e->scan_id, e->nblocks, e->correlation, e->plan_rows, e->plan_loops,
			 e->accesses_per_block, e->rel_tuples_per_block, e->est_speed, e->cur_blk, e->max_blk_prev_key,
			 e->first_blk_cur_key, e->count_this_loop, e->count_this_key, e->tuple_density, e->total_count,
			 e->bucket_idx, e->bucket_count);
	}
	elog(LOG, "PBMTRACE S pid=%d now=%" PRIu64 " buf=%d tag=%u/%u/%u/%d/%u n=%d avg=%.17g last=%" PRIu64
		 " trailing=%" PRIu64 " t_seq=%" PRIu64 " rs=%d t_idx=%" PRIu64 " ri=%d t_freq=%" PRIu64
		 " nf=%d next=%" PRIu64 " req=%d"
		 " g_cached=%d g_empty=%d g_trunc=%d inv_in=%" PRIu64 " next_in=%" PRIu64
		 " inv_out=%" PRIu64 " next_out=%" PRIu64 " g_n=%d i_trunc=%d i_n=%d",
		 MyProcPid, now, buf->buf_id,
		 tag->spcOid, tag->dbOid, tag->relNumber, (int) tag->forkNum, tag->blockNum,
		 snap->n, snap->avg, snap->last, trailing,
		 t_seq, req_seq, t_idx, req_idx, t_freq, naccesses, next_access, requested,
		 g->cached, g->empty, g->trunc, g->invalid_at_in, g->next_access_in,
		 g->invalid_at_out, g->next_access_out, g->nscans, x->trunc, x->nscans);
}

static void
pbm_trace_victim(BufferDesc *buf, const char *reason)
{
	elog(LOG, "PBMTRACE V pid=%d buf=%d reason=%s", MyProcPid, buf->buf_id, reason);
}

/* Statistics of pbm_stats() */
static inline void
pbm_count(pg_atomic_uint64 *counter, uint64 n)
{
	if (n > 0)
		pg_atomic_fetch_add_u64(counter, n);
}

/* Victim stack traces: "K" = pushed, "P" = popped (ok) or discarded (stale) */
static void
pbm_trace_stack(const char *what, int buf_id, const BufferTag *tag, const char *result)
{
	elog(LOG, "PBMTRACE %s pid=%d buf=%d tag=%u/%u/%u/%d/%u%s%s", what, MyProcPid, buf_id,
		 tag->spcOid, tag->dbOid, tag->relNumber, (int) tag->forkNum, tag->blockNum,
		 result ? " result=" : "", result ? result : "");
}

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
 * EXP-20: one draw of rule S: from a random buffer, the first one of the scan
 * region within PBM_JANUS_DRAW_WALK positions, or -1.
 */
#define PBM_JANUS_DRAW_WALK 256

static int
pbm_janus_draw_scan(void)
{
	int			id = (int) pbm_random_buffer();

	for (int i = 0; i < PBM_JANUS_DRAW_WALK; i++)
	{
		if (janus_is_s[id])
			return id;
		if (++id == NBuffers)
			id = 0;
	}
	return -1;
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
	bool		pushed = false;
	uint32		n;

	if (!pbm_enabled || !pbm_empty_stack)
		return;

	meta = pbm_buffer_meta(buf);
	SpinLockAcquire(&pbm->empty_lock);
	if (!meta->in_empty_stack)
	{
		n = pg_atomic_read_u32(&pbm->nempty);
		Assert(n < (uint32) NBuffers);
		pbm_empty_ids[n] = buf->buf_id;
		meta->in_empty_stack = true;
		pg_atomic_write_u32(&pbm->nempty, n + 1);
		pushed = true;
	}
	SpinLockRelease(&pbm->empty_lock);

	if (pushed)
		pg_atomic_fetch_add_u64(&pbm->n_empty_pushes, 1);
}

/*
 * Pop empty buffers until one is still empty and unpinned; return it pinned
 * (not yet tracked) or NULL if the stack is exhausted.
 */
static BufferDesc *
pbm_empty_pop(uint64 *buf_state)
{
	if (!pbm_empty_stack)
		return NULL;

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
			pg_atomic_fetch_add_u64(&pbm->n_empty_discards, 1);
			if (pbm_tracing)
				elog(LOG, "PBMTRACE E pid=%d buf=%d result=discard", MyProcPid, id);
			continue;
		}

		/* no page, so no block group */
		Assert(pbm_meta[id].bg == NULL);
		old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
		*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
		pg_atomic_fetch_add_u64(&pbm->n_empty_pops, 1);

		/* not a sampling decision: the replay (T7) must ignore it */
		pbm_trace_uncount();
		if (pbm_tracing)
			elog(LOG, "PBMTRACE E pid=%d buf=%d result=ok", MyProcPid, id);
		return buf;
	}
	return NULL;
}

/*
 * Victim stack (5.7 of the plan): a circular vector of (buf_id, tag) shared
 * by all backends, protected by pbm->victim_lock.  It replaces the free list
 * of the original: stacked buffers are not invalidated, they are just
 * preferred candidates, validated when popped.  Pushing at the top and popping
 * from the top is LIFO like the free list; when the vector is full the oldest
 * entry is dropped.  Never called with a buffer header lock held.
 */
static void
pbm_stack_push(PbmVictim *v, int n)
{
	SpinLockAcquire(&pbm->victim_lock);
	for (int i = 0; i < n; i++)
	{
		PbmBufferMeta *meta = &pbm_meta[v[i].buf_id];

		/* already stacked (the original skips buffers already on the free list) */
		if (meta->on_stack)
		{
			v[i].buf_id = -1;	/* not pushed: not traced */
			continue;
		}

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

	for (int i = 0; i < n; i++)
	{
		if (v[i].buf_id < 0)
			continue;
		pbm_count(&pbm->n_stack_pushed, 1);
		if (pbm_tracing)
			pbm_trace_stack("K", v[i].buf_id, &v[i].tag, NULL);
	}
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
 * Push the unpinned buffers of a block group (all but 'except') on the stack
 * (original evict_rest_of_block_group).  The chain is read under the group
 * lock; each buffer's tag is then read under its own header lock (the lock
 * order is header lock, then group lock, so they cannot be nested).
 */
static void
pbm_evict_rest_of_group(PbmBlockGroup *bg, const BufferDesc *except,
						uint8 aut_cls, uint64 aut_pred)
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
		if (GetBufferDescriptor(id) != except)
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
			(!pbm_janus || janus_is_s[ids[i]]))
		{
			vics[nvics].buf_id = ids[i];
			vics[nvics].tag = b->tag;
			/* EXP-16 (test only): the pages of the group get the class and the
			 * prediction of the main victim */
			vics[nvics].aut_cls = aut_cls | PBM_AUT_GROUPREST;	/* EXP-18 */
			vics[nvics].aut_pred = aut_pred;
			nvics++;
		}
		UnlockBufHdr(b);
	}

	if (nvics > 0)
		pbm_stack_push(vics, nvics);
}

/*
 * Take a buffer from the victim stack: the first stacked buffer that is still
 * unpinned and has the tag it had when stacked; stale entries are discarded.
 */
static BufferDesc *
pbm_stack_get(uint64 *buf_state)
{
	PbmVictim	v;

	while (pbm_stack_pop(&v))
	{
		BufferDesc *buf = GetBufferDescriptor(v.buf_id);
		bool		ok;

		/* EXP-20: a page demoted since it was stacked is not for rule S */
		ok = ((!pbm_janus || janus_is_s[v.buf_id]) &&
			  BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) == 0 &&
			  pbm_try_pin(buf, &v.tag, buf_state));
		if (pbm_tracing)
			pbm_trace_stack("P", v.buf_id, &v.tag, ok ? "ok" : "stale");
		if (ok)
		{
			pbm_aut_cls = v.aut_cls;
			pbm_aut_pred = v.aut_pred;
			pbm_count(&pbm->n_ev_stack, 1);
			return buf;
		}
		pbm_count(&pbm->n_stack_stale, 1);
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

	if (a->next_access_time == b->next_access_time)
	{
		/* EXP-16: both not requested, the one of the group used least goes first */
		if (pbm_group_freq && a->next_access_time == PBM_NOT_REQUESTED)
		{
			if (a->gfreq != b->gfreq)
			{
				pg_atomic_fetch_add_u64(&pbm->n_gf_decisions, 1);
				return (a->gfreq < b->gfreq);
			}
			pg_atomic_fetch_add_u64(&pbm->n_gf_ties, 1);
		}

		/* if equal (usually: both not requested) evict the one accessed earlier (LRU) */
		return (a->last_access < b->last_access);
	}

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
	/* bh_parent(0) wraps around; JANUS can end a round with one sample */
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
 * Choose a victim by sampling (original PBM_EvictPage).  Returns the buffer
 * pinned (the caller must TrackNewBufferPin() it), with its state in
 * *buf_state, or NULL if every sample was pinned or changed by someone else
 * (the caller then picks a buffer at random).
 */
static BufferDesc *
pbm_evict_sample(uint64 *buf_state)
{
	PbmSample	samples[PBM_EVICT_MAX_SAMPLES];
	int			n_selected = 0;
	int64		pinned_streak = 0;
	int			n_evicted = 0;
	int			n_drawn = 0;		/* unpinned buffers drawn, for pbm_stats() */
	int			n_lost = 0;		/* EXP-20: draws that found no scan page */
	bool		round_trailing = false; /* EXP-08-PBM-VALIDADE */

	pbm_val_add(PBMV_TR_ROUNDS, 1);

	while (n_selected + n_lost < pbm_evict_num_samples)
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
		uint8		aut_cls = PBM_AUT_NR;
		int			naccesses;
		uint64		bg_next_consumption;
		uint64		idx_next_consumption;
		uint64		buffer_est_inter_access;
		uint64		last_access;
		uint64		next_access;
		PbmFreqSnap snap;

		/* pick a random buffer; pinned buffers do not count as samples */
		if (pbm_janus)
		{
			int			id = pbm_janus_draw_scan();

			if (id < 0)
			{
				n_lost++;
				continue;
			}
			buf = GetBufferDescriptor(id);
		}
		else
			buf = GetBufferDescriptor(pbm_random_buffer());
		meta = pbm_buffer_meta(buf);

		if (BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) != 0)
		{
			if (pbm_janus)
			{
				/* EXP-20: the scan region may be all pinned: give up */
				if (++pinned_streak >= 2 * pbm_evict_num_samples)
					break;
			}
			else if (++pinned_streak >= 2 * (int64) NBuffers)
				elog(ERROR, "no unpinned buffers available");
			continue;
		}

		state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(state) != 0)
		{
			UnlockBufHdr(buf);
			if (pbm_janus)
			{
				/* EXP-20: the scan region may be all pinned: give up */
				if (++pinned_streak >= 2 * pbm_evict_num_samples)
					break;
			}
			else if (++pinned_streak >= 2 * (int64) NBuffers)
				elog(ERROR, "no unpinned buffers available");
			continue;
		}
		pinned_streak = 0;
		n_drawn++;

		/* no valid page (so no block group): just use the buffer */
		if (!(state & BM_TAG_VALID))
		{
			uint64		old_state;

			Assert(meta->bg == NULL);
			old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
			*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
			pbm_count(&pbm->n_samples, n_drawn);
			pbm_count(&pbm->n_ev_invalid, 1);
			if (n_selected == 0)
				pbm_trace_uncount();
			if (pbm_tracing)
				pbm_trace_victim(buf, "invalid");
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
		bg_next_consumption = pbm_bg_time_to_next(bgdata, &requested_seq, now,
												  pbm_tracing ? &pbm_trbg : NULL);
		idx_next_consumption = pbm_idx_time_to_next(iscan, tag.blockNum, &requested_idx,
													pbm_tracing ? &pbm_tridx : NULL);
		buffer_est_inter_access = pbm_buffer_est_inter_access(meta, now, &naccesses,
															  &last_access,
															  pbm_tracing ? &snap : NULL);
		has_trailing = (trailing > now) && (trailing != PBM_NOT_REQUESTED);
		requested = (requested_idx || requested_seq);

		/* combine the estimates as the original does */
		next_access = INT64_MAX;
		if (requested_seq)
			next_access = bg_next_consumption;
		if (requested_idx)
			next_access = Min(next_access, idx_next_consumption);
		if (pbm_evict_use_freq && naccesses > 1)
		{
			next_access = Min(next_access, buffer_est_inter_access);
			/* requested, so it is not used immediately below */
			requested = true;
		}
		/* EXP-08-PBM-VALIDADE: observation only */
		pbm_val_add(PBMV_TR_SAMPLES, 1);
		if (has_trailing)
		{
			uint64		tr_val = pbm_fix_trailing_units ? trailing - now : trailing;

			pbm_val_add(PBMV_TR_SAMPLES_TRAILING, 1);
			if (!round_trailing)
			{
				round_trailing = true;
				pbm_val_add(PBMV_TR_ROUNDS_TRAILING, 1);
			}
			if (!requested || tr_val < next_access)
				pbm_val_add(PBMV_TR_SAMPLES_TRAILING_CHANGED, 1);
		}
		if (has_trailing)
		{
			/*
			 * The original compares the absolute instant "trailing" with
			 * relative times (a unit error kept by default, plan 5.6).
			 */
			next_access = Min(next_access,
							  pbm_fix_trailing_units ? trailing - now : trailing);
			requested = true;
		}

		if (!requested)
			next_access = PBM_NOT_REQUESTED;

		if (unlikely(pbm_debug_autopsy) && requested)	/* EXP-15 */
			aut_cls = pbm_aut_classify(requested_seq, bg_next_consumption,
									   requested_idx, idx_next_consumption,
									   pbm_evict_use_freq && naccesses > 1,
									   buffer_est_inter_access, has_trailing,
									   pbm_fix_trailing_units ? trailing - now : trailing);

		if (pbm_tracing)
			pbm_trace_sample(now, buf, &tag, &snap, trailing,
							 bg_next_consumption, requested_seq,
							 idx_next_consumption, requested_idx,
							 buffer_est_inter_access, naccesses, next_access,
							 requested);

		/*
		 * Not requested and no LRU tie-breaking: use it right away if it is
		 * still unpinned and unchanged.
		 */
		if (!requested && !pbm_lru_if_not_requested)
		{
			if (pbm_try_pin(buf, &tag, buf_state))
			{
				if (pbm_evict_whole_group)
					pbm_evict_rest_of_group(bgdata, buf, PBM_AUT_NR, PBM_NOT_REQUESTED);
				pbm_aut_cls = PBM_AUT_NR;	/* EXP-15 */
				pbm_aut_pred = PBM_NOT_REQUESTED;
				pbm_count(&pbm->n_samples, n_drawn);
				pbm_count(&pbm->n_ev_not_requested, 1);
				if (pbm_tracing)
					pbm_trace_victim(buf, "not_requested");
				return buf;
			}
			if (pbm_tracing)
				pbm_trace_stack("F", buf->buf_id, &tag, NULL);
			continue;
		}

		/* keep it as a sample */
		samples[n_selected].buf = buf;
		samples[n_selected].tag = tag;
		samples[n_selected].next_access_time = next_access;
		samples[n_selected].last_access = last_access;
		samples[n_selected].aut_cls = aut_cls;
		samples[n_selected].gfreq = (pbm_group_freq && next_access == PBM_NOT_REQUESTED) ?
			pbm_group_freq_aged(bgdata, now) : 0.0f;
		n_selected++;
	}

	/* EXP-20: no scan page found (bh_heapify needs at least one sample) */
	if (n_selected == 0)
	{
		pbm_count(&pbm->n_samples, n_drawn);
		return NULL;
	}

	/* sort the samples: best victim first */
	bh_heapify(samples, n_selected);

	/*
	 * Walk the samples best first.  The first pbm_evict_num_victims - 1 that
	 * are still unpinned and unchanged go to the victim stack (the whole group
	 * instead of the buffer with pbm_evict_whole_group); the next one, or the
	 * last sample left, is the victim.
	 */
	while (n_selected > 0)
	{
		BufferDesc *buf = samples[0].buf;
		uint64		state = LockBufHdr(buf);

		if (BUF_STATE_GET_REFCOUNT(state) == 0 &&
			BufferTagsEqual(&buf->tag, &samples[0].tag))
		{
			PbmBlockGroup *bg = pbm_buffer_meta(buf)->bg;
			bool		last_eviction;

			++n_evicted;
			last_eviction = (n_evicted >= pbm_evict_num_victims) || n_selected <= 1;

			if (last_eviction)
			{
				uint64		old_state;

				/* pin it: it is the victim */
				old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
				*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;

				if (pbm_evict_whole_group)
					pbm_evict_rest_of_group(bg, buf, samples[0].aut_cls,
											samples[0].next_access_time);
				pbm_aut_cls = samples[0].aut_cls;	/* EXP-15 */
				pbm_aut_pred = samples[0].next_access_time;
				pbm_count(&pbm->n_samples, n_drawn);
				pbm_count(&pbm->n_ev_best, 1);
				if (pbm_tracing)
					pbm_trace_victim(buf, "best");
				return buf;
			}

			/* not the last victim: stack it (or its group), no pin needed */
			UnlockBufHdr(buf);
			if (pbm_evict_whole_group)
				pbm_evict_rest_of_group(bg, NULL, samples[0].aut_cls,
										samples[0].next_access_time);
			else
			{
				PbmVictim	v;

				v.buf_id = buf->buf_id;
				v.tag = samples[0].tag;
				v.aut_cls = samples[0].aut_cls;
				v.aut_pred = samples[0].next_access_time;
				pbm_stack_push(&v, 1);
			}
		}
		else
		{
			UnlockBufHdr(buf);
			if (pbm_tracing)
				pbm_trace_stack("F", buf->buf_id, &samples[0].tag, NULL);
		}

		/* stacked, or pinned/reused by someone else: next best */
		bh_pop(samples, n_selected);
		--n_selected;
	}

	pbm_count(&pbm->n_samples, n_drawn);
	return NULL;
}

/*
 * EXP-20: victim of the scan region: the PBM-G rule (victim stack, then
 * sampling) restricted to its pages.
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
 * EXP-20: the region above its share gives the victim; the other one if it has
 * none, and a plain clock sweep over all buffers if neither does.
 */
static BufferDesc *
pbm_janus_get_victim(uint64 *buf_state)
{
	bool		scan_first;

	scan_first = (uint64) pg_atomic_read_u32(&pbm->janus_s_count) * 16 >
		pbm_janus_target_x16();

	for (int attempt = 0; attempt < 2; attempt++)
	{
		BufferDesc *buf;

		if (scan_first == (attempt == 0))
			buf = pbm_janus_get_scan(buf_state);
		else
			buf = pbm_janus_get_point(buf_state);
		if (buf != NULL)
			return buf;
	}

	return pbm_janus_get_any(buf_state);
}

/*
 * Victim for StrategyGetBuffer() when pbm_enabled (5.2 of the plan): sampling,
 * else a random unpinned buffer.  The buffer is returned pinned, but not yet
 * tracked: the caller calls TrackNewBufferPin().
 */
static BufferDesc *pbm_get_victim_inner(uint64 *buf_state);

BufferDesc *
pbm_get_victim(uint64 *buf_state)
{
	BufferDesc *buf;

	if (likely(!pbm_debug_autopsy))
		return pbm_get_victim_inner(buf_state);

	/* EXP-15 (test only): remember the page of the victim and why it was chosen */
	pbm_aut_cls = PBM_AUT_RND;
	pbm_aut_pred = PBM_NOT_REQUESTED;
	buf = pbm_get_victim_inner(buf_state);
	if (buf != NULL && (*buf_state & BM_TAG_VALID))
		pbm_autopsy_evict(&buf->tag, pbm_aut_cls, pbm_aut_pred);
	return buf;
}

static BufferDesc *
pbm_get_victim_inner(uint64 *buf_state)
{
	BufferDesc *buf;
	int64		pinned_streak = 0;

	pbm_trace_begin();

	/* empty buffers first, as the free list of the original */
	buf = pbm_empty_pop(buf_state);
	if (buf != NULL)
		return buf;

	/* EXP-20: JANUS chooses between its two regions */
	if (pbm_janus)
		return pbm_janus_get_victim(buf_state);

	/* buffers stacked by an earlier round (5.7 of the plan) come first */
	buf = pbm_stack_get(buf_state);
	if (buf != NULL)
		return buf;

	/* one sample is plain random eviction: skip the sampling logic */
	if (pbm_evict_num_samples > 1)
	{
		buf = pbm_evict_sample(buf_state);
		if (buf != NULL)
			return buf;
	}

	/*
	 * Every sample got pinned or reused by someone else (or there is one
	 * sample): pick any unpinned buffer at random.
	 */
	for (;;)
	{
		buf = GetBufferDescriptor(pbm_random_buffer());

		if (BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) == 0 &&
			pbm_try_pin(buf, NULL, buf_state))
		{
			pbm_count(&pbm->n_ev_random, 1);
			if (pbm_tracing)
				pbm_trace_victim(buf, "random");
			return buf;
		}

		if (++pinned_streak >= 2 * (int64) NBuffers)
			elog(ERROR, "no unpinned buffers available");
	}
}

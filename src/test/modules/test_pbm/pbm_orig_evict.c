/*-------------------------------------------------------------------------
 *
 * pbm_orig_evict.c
 *	  Victim choice of the ORIGINAL PBM-sampling implementation, copied without
 *	  any change from postgres-pbm (branch pbm_part4, commit 4c71828,
 *	  PostgreSQL 14.3), file src/backend/storage/buffer/pbm.c:
 *
 *	    lines 3316-3383  PBM_BufSample and the heap functions:
 *	                     comparison and sort                (sha256 764e5099e5f414e0)
 *	    lines 3407-3448  evict_rest_of_block_group          (sha256 acc90dad73faa092)
 *	    lines 3450-3639  PBM_EvictPage                      (sha256 5b5be74291f683c5)
 *
 *	  (bg_check_buftag, lines 3385-3405, is only used inside Assert, which is
 *	  compiled out here.)  The estimators it calls are redirected to hooks that
 *	  record their results (the #defines below); the buffer layer is simulated
 *	  by pbm_orig_env.h and the replay program.  Do not edit the copied code.
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"

/* record what the estimators return for each sample (hooks of the replay program) */
#define BlockGroupTimeToNextConsumption replay_hook_bg
#define BlockTimeToNextIndexAccess replay_hook_idx
#define est_inter_access_time replay_hook_freq

/* ---- pbm.c:3316-3383 ---- */
/* Tracking the randomly chosen buffers */
typedef struct PBM_BufSample {
	struct BufferDesc * buf; /* The chosen buffer */
	BufferTag tag; /* The tag when we choose the sample */
	unsigned long next_access_time;
	unsigned long last_access;
} PBM_BufSample;

/*
 * Heap functions for managing the list of PBM_BufSample.
 *
 * Essentially we are doing heap sort: heapify then remove max repeatedly.
 */
static inline void swap_buf_s(PBM_BufSample * a, PBM_BufSample * b) {
	PBM_BufSample temp = *a;
	*a = *b;
	*b = temp;
}
static inline bool bh_bufsamp_cmp(const PBM_BufSample * a, const PBM_BufSample * b) {
	/* `a` accessed further in future or not accessed while `b` is:
	 * `a` should be evicted first */
	if (a->next_access_time > b->next_access_time) {
		return true;
	}

	/* if equal next access (usually: both not requested), evict the one with *earlier* last_access (mimic LRU) */
	if (a->next_access_time == b->next_access_time) {
		return (a->last_access < b->last_access);
	}

	/* `b` further away, prefer evicting `b` */
	return false;
}
static inline size_t bh_parent(size_t i) { return (i-1)/2; }
static inline size_t bh_left(size_t i) { return 2*i + 1; }
static inline size_t bh_right(size_t i) { return 2*i + 2; }
static inline void bh_fix_down(size_t i, PBM_BufSample * h, size_t n) {
	for (;;) {
		size_t l = bh_left(i);
		size_t r = bh_right(i);
		size_t m; /* index of child with larger access time */

		/* Stop if no children */
		if (l >= n) return;

		/* Find child with larger access time */
		if (r >= n) m = l;
		else if (bh_bufsamp_cmp(&h[l], &h[r])) m = l;
		else m = r;

		/* Stop if current is already bigger */
		if (bh_bufsamp_cmp(&h[i], &h[m])) return;

		/* Otherwise swap down and continue from there */
		swap_buf_s(&h[i], &h[m]);

		i = m;
	}
}
static inline void bh_heapify(PBM_BufSample * h, size_t n) {
	for (size_t i = bh_parent(n-1)+1; i > 0; --i) {
		bh_fix_down(i-1, h, n);
	}
}
static inline void bh_pop(PBM_BufSample * h, size_t n) {
	h[0] = h[n-1];
	bh_fix_down(0, h, n-1);
}

/*
 * Replay adapter (not part of the copied code): record the samples as they
 * are before the heap is built, then use the heap function above.
 */
static inline void
replay_hook_heapify(PBM_BufSample *h, size_t n)
{
	for (size_t i = 0; i < n; i++)
		replay_record_sample(h[i].buf->buf_id, h[i].next_access_time, h[i].last_access);
	bh_heapify(h, n);
}
#define bh_heapify(h, n) replay_hook_heapify(h, n)

/* ---- pbm.c:3407-3448 ---- */
/*
 * Evict all buffers in the given block group, except the one we've currently
 * chosen for replacement.
 */
static void evict_rest_of_block_group(BlockGroupData *const bgdata, const BufferDesc *const buf_orig) {
	int buf_id;
	BufferDesc * buf;
	uint32 buf_state;

	bg_lock_buffers(bgdata, LW_SHARED);

	/*
	 * Add all non-pinned buffers in the block group to the free list
	 * (except the one we're currently evicting)
	 */
	buf_id = bgdata->buffers_head;
	while (buf_id >= 0) {
		buf = GetBufferDescriptor(buf_id);

		if (buf != buf_orig) {
			buf_state = pg_atomic_read_u32(&buf->state);

			/*
			 * Free the buffer if it isn't pinned.
			 *
			 * We do not invalidate the buffer, just add to the free list.
			 * It can still be used and will be skipped if it gets pinned
			 * before it is removed from the free list.
			 *
			 * Note: we do NOT need to lock the buffer header to add it
			 */
			if (BUF_STATE_GET_REFCOUNT(buf_state) == 0) {
				StrategyFreeBuffer(buf);
			}
		}

		/* Next buffer in the group */
		buf_id = buf->pbm_bgroup_next;
	}

	bg_unlock_buffers(bgdata);
}

/* ---- pbm.c:3450-3639 ---- */
/*
 * Choose a buffer to evict using the sampling-based eviction strategy.
 *
 * This will return a buffer with the header lock held.
 *
 * If selection fails because the buffers all got pinned again or evicted by
 * someone else after we sorted, this will return NULL and the caller should
 * try a different strategy. (possibly try again, or pick randomly)
 */
BufferDesc * PBM_EvictPage(uint32 * buf_state) {
	BufferDesc * buf;
	PbmBufferDescStats * buf_stats;
	IndexScanHashEntry * buf_idx_stats;
	uint32 local_buf_state;
	BlockGroupData * bgdata;
	bool requested, last_eviction;
	uint64 next_access = 0;
	uint64 now;

	int n_selected = 0;
	int n_evicted = 0;
	// array of samples
	PBM_BufSample samples[PBM_EVICT_MAX_SAMPLES];

	// find the configured number of samples
	while (n_selected < pbm_evict_num_samples) {
		int naccesses;
		bool requested_idx = false, requested_seq = false, has_trailing = false;
		uint64 bg_next_consumption, idx_next_consumption, buffer_est_inter_access, trailing_idx_next_consumption;

		/* Pick a random buffer */
		buf = GetBufferDescriptor(random() % NBuffers);
		buf_stats = get_buffer_stats(buf);
		samples[n_selected].buf = buf;

		/* If the buffer is pinned, skip it and pick another */
		local_buf_state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(local_buf_state) != 0) {
			UnlockBufHdr(buf, local_buf_state);
			continue;
		}

		/* If no cached block group, buffer is not valid so just use it. */
		if (buf_stats->pbm_bg == NULL) {
			Assert(!(local_buf_state & BM_VALID));
			Assert(!(local_buf_state & BM_TAG_VALID));
			Assert(buf->tag.blockNum == InvalidBlockNumber);

			*buf_state = local_buf_state;
			return buf;
		}

		/* Copy the tag and cached block group atomically before unlocking */
		samples[n_selected].tag = buf->tag;
		bgdata = buf_stats->pbm_bg;
		buf_idx_stats = buf_stats->pbm_iscan_stats;
#if PBM_TRACK_STATS
		trailing_idx_next_consumption = buf_stats->trailing_idx_next_access;
#endif
		UnlockBufHdr(buf, local_buf_state);

		/* Sanity checks */
		Assert(bgdata != NULL);
		Assert(bg_check_buftag(&samples[n_selected].tag, bgdata));

		/* Compute time to next access */
		/* NOTE: here "next_access" is "time to next access" NOT "next access time". */
		now = get_time_ns();

		bg_next_consumption = BlockGroupTimeToNextConsumption(bgdata, &requested_seq, now);
		idx_next_consumption = BlockTimeToNextIndexAccess(buf_idx_stats, &requested_idx,
														  samples[n_selected].tag.blockNum
#ifdef TRACE_PBM_IDX_EVICT_CALC
														  , buf->buf_id, &samples[n_selected].tag
#endif
		);
#if PBM_TRACK_STATS
		buffer_est_inter_access = est_inter_access_time(buf_stats, now, &naccesses, &samples[n_selected].last_access);
		has_trailing = (trailing_idx_next_consumption > now)
				&& (trailing_idx_next_consumption != AccessTimeNotRequested);
#endif
		requested = (requested_idx || requested_seq);

		/* Combine estimates as appropriate */
		next_access = INT64_MAX;
		if (requested_seq) {
			next_access = bg_next_consumption;
		}
		if (requested_idx) {
			next_access = Min(next_access, idx_next_consumption);
		}
#if PBM_TRACK_STATS
		if (pbm_evict_use_freq && naccesses > 1) {
			/* Only consider inter-access time if there is at least once access */
			next_access = Min(next_access, buffer_est_inter_access);
			/* Set requested so we don't re-use it immediately in next block */
			requested = true;
		}
		if (has_trailing) {
			next_access = Min(next_access, trailing_idx_next_consumption);
			requested = true;
		}
#endif

		if (!requested) next_access = AccessTimeNotRequested;
		samples[n_selected].next_access_time = next_access;

		/* If it is "not requested", AND we're not using last-access-time as a
		 * tie breaker, try to use it immediately.
		 * Need to check it is still not pinned. */
		if (!requested && !pbm_lru_if_not_requested) {
			local_buf_state = LockBufHdr(buf);
			if (BUF_STATE_GET_REFCOUNT(local_buf_state) == 0
					&& BUFFERTAGS_EQUAL(buf->tag, samples[n_selected].tag)) {
				/* Not pinned AND tag didn't change - use it without more samples */
				if (pbm_evict_whole_group) {
					evict_rest_of_block_group(bgdata, buf);
				}
				*buf_state = local_buf_state;
				return buf;
			}

			/* Got pinned - unlock and pick something else */
			UnlockBufHdr(buf, local_buf_state);
		} else {
			/* Buffer is requested and not pinned - keep it as a sample */
			n_selected += 1;
		}
	}

	/* Heapify our samples */
	bh_heapify(samples, n_selected);

	/* Select victim to evict */
	while (n_selected > 0) {
		buf = samples[0].buf;

		/* Check buffer with largest next-access time. Make sure that:
		 *  - nobody pinned it while we weren't looking (and is still using it)
		 *  - nobody evicted it while we weren't looking so it is actually a different buffer now
		 */
		local_buf_state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(local_buf_state) == 0
				&& BUFFERTAGS_EQUAL(buf->tag, samples[0].tag)) {
			/* Not pinned AND tag didn't change - evict this one */
#ifndef PBM_SAMPLING_EVICT_MULTI
			if (pbm_evict_whole_group) {
				evict_rest_of_block_group(get_buffer_stats(buf)->pbm_bg, buf);
			}
			*buf_state = local_buf_state;
			return buf;
#else
			++n_evicted;

			last_eviction = (n_evicted >= pbm_evict_num_victims);

			/* If in the free list: don't do anything
			 * Otherwise: evict the whole block group, but if this is the last
			 *     eviction, don't add current item to free list
			 */
			if (buf->freeNext == FREENEXT_NOT_IN_LIST) {
				if (pbm_evict_whole_group) {
					evict_rest_of_block_group(get_buffer_stats(buf)->pbm_bg,
											  last_eviction ? buf : NULL);
				} else if (!last_eviction) {
					StrategyFreeBuffer(buf);
				}
			}

			/* Return the current victim after enough evictions, or if we've
			 * exhausted the whole sample
			 */
			if (last_eviction || n_selected <= 1) {
				*buf_state = local_buf_state;
				return buf;
			}
#endif
		}

		/* Someone stole it - remove from the heap and pick a different one */
		UnlockBufHdr(buf, local_buf_state);

		bh_pop(samples, n_selected);
		--n_selected;
	}

	/* Too many race conditions while evicting - give up!
	 * Caller should pick something randomly */
	return NULL;
}

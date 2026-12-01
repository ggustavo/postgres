/*-------------------------------------------------------------------------
 *
 * pbm.c
 *	  Predictive Buffer Manager (PBM-sampling): GUC variables and the hooks
 *	  called from the buffer manager and from the table/index access methods.
 *
 * See storage/pbm.h.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <time.h>

#include "fmgr.h"
#include "storage/pbm_internal.h"
#include "utils/fmgrprotos.h"

/* GUC variables (defaults equal to the original implementation) */
bool		pbm_enabled = false;
int			pbm_evict_num_samples = 10;
int			pbm_evict_num_victims = 1;
double		pbm_bg_naest_max_age_s = 10.0;
bool		pbm_evict_whole_group = false;
bool		pbm_evict_use_freq = true;
bool		pbm_evict_use_idx_scan = true;
int			pbm_idx_scan_num_counts = 0;
bool		pbm_lru_if_not_requested = true;
bool		pbm_use_access_strategies = true;
bool		pbm_fix_trailing_units = false;
int			pbm_max_scans = 1024;
int			pbm_max_bg_segments = 4096;
int			pbm_max_idx_rels = 1024;
int			pbm_max_concurrent_idx_scans = 1024;
bool		pbm_debug_trace = false;

uint64		pbm_bg_naest_max_age_ns = 10 * UINT64CONST(1000000000);

/*
 * GUC assign hook: pbm_bg_naest_max_age is in seconds, the PBM clock in ns.
 */
void
assign_pbm_bg_naest_max_age(double newval, void *extra)
{
	pbm_bg_naest_max_age_ns = (uint64) (newval * 1000.0 * 1000.0 * 1000.0);
}

/*
 * Current time in nanoseconds since the postmaster started
 * (original get_time_ns(), CLOCK_MONOTONIC).
 */
uint64
pbm_now_ns(void)
{
	struct timespec now;

	clock_gettime(CLOCK_MONOTONIC, &now);
	return PBM_NS_PER_SEC * (uint64) (now.tv_sec - pbm->start_time_sec) +
		(uint64) now.tv_nsec;
}

/*-------------------------------------------------------------------------
 * Block group map
 *-------------------------------------------------------------------------
 */

/* Initialize the metadata of one block group (original InitBlockGroupData) */
void
pbm_init_block_group(PbmBlockGroup *bg)
{
	SpinLockInit(&bg->scan_lock);
	SpinLockInit(&bg->buf_lock);
	slist_init(&bg->scans_list);
	bg->buffers_head = PBM_BG_END_OF_LIST;
	/* the next access estimate starts invalid */
	pg_atomic_init_u64(&bg->est_invalid_at, 0);
	pg_atomic_init_u64(&bg->est_next_access, PBM_NOT_REQUESTED);
}

/*
 * Find the block group of the block of 'tag', creating its segment if needed
 * (original search_or_create_block_group).  Returns NULL if the map is full.
 * Takes PbmBlocksLock internally.
 */
PbmBlockGroup *
pbm_bg_get_or_create(const BufferTag *tag)
{
	const BlockNumber bgroup = PBM_BLOCK_GROUP(tag->blockNum);
	PbmBgKey	key;
	uint32		hash;
	PbmBgSegment *seg;
	bool		found;

	/* zero the whole key: it is hashed and compared as a blob */
	memset(&key, 0, sizeof(key));
	key.rlocator = BufTagGetRelFileLocator(tag);
	key.fork = BufTagGetForkNum(tag);
	key.seg = PBM_BG_SEGMENT(bgroup);

	/* pre-compute the hash since we may do two lookups */
	hash = get_hash_value(pbm_bg_map, &key);

	LWLockAcquire(PbmBlocksLock, LW_SHARED);
	seg = hash_search_with_hash_value(pbm_bg_map, &key, hash, HASH_FIND, &found);
	LWLockRelease(PbmBlocksLock);

	if (!found)
	{
		LWLockAcquire(PbmBlocksLock, LW_EXCLUSIVE);
		seg = hash_search_with_hash_value(pbm_bg_map, &key, hash, HASH_ENTER_NULL, &found);
		if (seg != NULL && !found)
		{
			/* the new segment is not reachable until we release the lock */
			for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
				pbm_init_block_group(&seg->groups[i]);

			/* not linked to the neighbours; sequential scans do that lazily */
			seg->seg_next = NULL;
			seg->seg_prev = NULL;
		}
		LWLockRelease(PbmBlocksLock);

		if (seg == NULL)
			return NULL;
	}

	return &seg->groups[bgroup % PBM_BG_SEG_SIZE];
}

/*-------------------------------------------------------------------------
 * Buffer hooks
 *-------------------------------------------------------------------------
 */

/* Reset the per-buffer statistics (original clear_buffer_stats) */
static void
pbm_clear_buffer_stats(PbmBufferMeta *meta)
{
	SpinLockAcquire(&meta->slock);
	meta->nrecent_accesses = 0;
	meta->avg_recent_inter_access = 0.0;
	meta->last_access = PBM_NOT_REQUESTED;
	SpinLockRelease(&meta->slock);

	SpinLockAcquire(&meta->idx_slock);
	for (int i = 0; i < PBM_IDX_NUM_MARKERS; i++)
	{
		meta->idx_markers[i].entry = NULL;
		meta->idx_markers[i].scan_id = 0;
	}
	SpinLockRelease(&meta->idx_slock);
	pg_atomic_write_u64(&meta->trailing_idx_next_access, PBM_NOT_REQUESTED);
}

/*
 * A shared buffer got a new tag: link it to its block group and the index scan
 * entry of its relation, and reset its statistics.  The buffer is pinned by
 * the caller, so no sampler can be looking at it.
 */
void
pbm_on_new_buffer(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	PbmBlockGroup *group;
	RelFileLocator rlocator;

	Assert(pbm_enabled);
	Assert(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) >= 1);
	Assert(buf->tag.blockNum != InvalidBlockNumber);

	/* invariant: a buffer without a valid page has no block group */
	Assert(meta->bg == NULL);
	Assert(meta->bg_next == PBM_BG_NOT_IN_LIST && meta->bg_prev == PBM_BG_NOT_IN_LIST);

	group = pbm_bg_get_or_create(&buf->tag);
	if (group == NULL)
	{
		/* block group map full: use the group without scans, do not chain */
		pg_atomic_fetch_add_u64(&pbm->n_bg_overflow, 1);
		group = &pbm->overflow_group;
	}
	else
	{
		int32		head;

		SpinLockAcquire(&group->buf_lock);
		head = group->buffers_head;
		group->buffers_head = buf->buf_id;
		meta->bg_next = head;
		meta->bg_prev = PBM_BG_END_OF_LIST;
		if (head != PBM_BG_END_OF_LIST)
			pbm_meta[head].bg_prev = buf->buf_id;
		SpinLockRelease(&group->buf_lock);
	}

	pbm_clear_buffer_stats(meta);
	rlocator = BufTagGetRelFileLocator(&buf->tag);
	meta->iscan = pbm_evict_use_idx_scan ? pbm_idxrel_get_or_create(&rlocator) : NULL;

	/* published last: samplers read it under the buffer header lock */
	meta->bg = group;
}

/*
 * The tag of a shared buffer is about to be cleared (the buffer header lock is
 * held): unlink it from its block group and forget everything about it.
 */
void
pbm_on_evict(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	PbmBlockGroup *group = meta->bg;

	Assert(pbm_enabled);
	/* invariant: a buffer with a valid tag has a block group */
	Assert(group != NULL);

	if (group != NULL && group != &pbm->overflow_group)
	{
		int32		next,
					prev;

		SpinLockAcquire(&group->buf_lock);
		next = meta->bg_next;
		prev = meta->bg_prev;
		Assert(next != PBM_BG_NOT_IN_LIST && prev != PBM_BG_NOT_IN_LIST);
		meta->bg_next = PBM_BG_NOT_IN_LIST;
		meta->bg_prev = PBM_BG_NOT_IN_LIST;
		if (next != PBM_BG_END_OF_LIST)
			pbm_meta[next].bg_prev = prev;
		if (prev != PBM_BG_END_OF_LIST)
			pbm_meta[prev].bg_next = next;
		else
			group->buffers_head = next;
		SpinLockRelease(&group->buf_lock);
	}

	meta->bg = NULL;
	meta->iscan = NULL;
	pbm_clear_buffer_stats(meta);
}

/*
 * Estimated time between accesses of a buffer from its frequency statistics
 * (original est_inter_access_time, geometric mode).  Returns
 * PBM_NOT_REQUESTED when there are not enough accesses (or the statistic is
 * disabled).  *last_access is always set; if 'snap' is not NULL it gets the
 * statistics as they were read (for the trace).
 */
uint64
pbm_buffer_est_inter_access(PbmBufferMeta *meta, uint64 now, int *n_accesses,
							uint64 *last_access, PbmFreqSnap *snap)
{
	uint64		est_inter_access,
				t_since_last;
	int			num_accesses;

	SpinLockAcquire(&meta->slock);
	num_accesses = meta->nrecent_accesses;
	*last_access = meta->last_access;
	est_inter_access = (uint64) meta->avg_recent_inter_access;
	if (snap != NULL)
	{
		snap->n = meta->nrecent_accesses;
		snap->avg = meta->avg_recent_inter_access;
		snap->last = meta->last_access;
	}
	SpinLockRelease(&meta->slock);

	/* ignore the statistics if they are disabled */
	if (!pbm_evict_use_freq)
		num_accesses = 0;

	*n_accesses = num_accesses;

	/* not enough accesses for an average (and no division by zero) */
	if (num_accesses <= 1)
		return PBM_NOT_REQUESTED;

	t_since_last = (now - *last_access);

	/* not accessed for a while: our estimate may be out of date, penalize it */
	if (t_since_last > est_inter_access)
		return (est_inter_access + t_since_last) / 2;
	else
		return est_inter_access;
}

/*
 * A backend pinned the buffer for a block (hit or miss): update its access
 * frequency statistics (original update_buffer_recent_access, geometric mode:
 * exact average of the first PBM_BUFFER_NUM_EXACT inter-access times, then an
 * exponentially weighted one).
 */
void
pbm_on_access(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	uint64		now;
	double		since_last;
	double		new_avg;

	Assert(pbm_enabled);

	now = pbm_now_ns();

	SpinLockAcquire(&meta->slock);

	/* no inter-access time without a previous access */
	if (meta->nrecent_accesses == 0)
	{
		meta->last_access = now;
		meta->nrecent_accesses = 1;
		SpinLockRelease(&meta->slock);
		return;
	}

	/* time since the previous access */
	if (now >= meta->last_access)
	{
		since_last = (double) (now - meta->last_access);
		meta->last_access = now;
	}
	else
		since_last = (double) (meta->last_access - now);

	if (meta->nrecent_accesses <= PBM_BUFFER_NUM_EXACT)
	{
		new_avg = (meta->avg_recent_inter_access * (meta->nrecent_accesses - 1) + since_last) /
			meta->nrecent_accesses;
		meta->nrecent_accesses += 1;
	}
	else
	{
		const double alpha = 1. / (PBM_BUFFER_NUM_EXACT + 1);

		new_avg = meta->avg_recent_inter_access * (1 - alpha) + since_last * alpha;
	}
	meta->avg_recent_inter_access = new_avg;

	SpinLockRelease(&meta->slock);
}

/*
 * SQL function pbm_check_invariants(): number of unpinned buffers that violate
 * "a buffer has a block group iff it has a valid tag".  Pinned buffers are
 * skipped: they may be between the tag change and the PBM hook.
 */
Datum
pbm_check_invariants(PG_FUNCTION_ARGS)
{
	int64		nbad = 0;

	if (!pbm_enabled)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pbm_enabled is off")));

	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *buf = GetBufferDescriptor(i);
		uint64		state;
		bool		tag_valid;
		bool		has_group;

		state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(state) == 0)
		{
			tag_valid = (state & BM_TAG_VALID) != 0;
			has_group = (pbm_meta[i].bg != NULL);
			if (tag_valid != has_group)
				nbad++;
		}
		UnlockBufHdr(buf);
	}

	PG_RETURN_INT64(nbad);
}

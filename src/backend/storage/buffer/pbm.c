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

#include "storage/pbm_internal.h"
#include "utils/hsearch.h"
#include "utils/resowner.h"

/*
 * GUC variables: only the sizes of the shared structures are parameters; the
 * policy itself is fixed (see pbm_internal.h for its constants).
 */
int			pbm_max_scans = 1024;
int			pbm_max_bg_segments = 4096;
int			pbm_max_idx_rels = 1024;
int			pbm_max_concurrent_idx_scans = 1024;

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
	pg_atomic_init_u32(&bg->nscans, 0);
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
	meta->janus_deferred = false;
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
pbm_on_new_buffer(BufferDesc *buf, bool is_extend, bool private_ring)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	PbmBlockGroup *group;
	RelFileLocator rlocator;

	Assert(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) >= 1);
	Assert(buf->tag.blockNum != InvalidBlockNumber);

	/* invariant: a buffer without a valid page has no block group */
	Assert(meta->bg == NULL);
	Assert(meta->bg_next == PBM_BG_NOT_IN_LIST && meta->bg_prev == PBM_BG_NOT_IN_LIST);

	group = pbm_bg_get_or_create(&buf->tag);
	if (group == NULL)
	{
		/* block group map full: use the group without scans, do not chain */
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
	meta->iscan = pbm_idxrel_get_or_create(&rlocator);

	/*
	 * Published last, under our pin: samplers read it under the buffer header
	 * lock once the refcount is back to 0 (see PbmBufferMeta.bg).
	 */
	meta->bg = group;

	/* JANUS: the region of the new page */
	pbm_janus_on_load(buf, group, is_extend, private_ring);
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

	/* invariant: a buffer with a valid tag has a block group */
	Assert(group != NULL);

	pbm_janus_on_remove(buf);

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

/* Time of the last access of a buffer (PBM_NOT_REQUESTED if none) */
uint64
pbm_buffer_last_access(PbmBufferMeta *meta)
{
	uint64		last_access;

	SpinLockAcquire(&meta->slock);
	last_access = meta->last_access;
	SpinLockRelease(&meta->slock);

	return last_access;
}

/*
 * Predicted time to the next access of a point page, for JANUS: the estimated
 * time between accesses from the frequency statistics of the original
 * (est_inter_access_time, geometric mode).  Returns PBM_NOT_REQUESTED when
 * there are not enough accesses.  *last_access is always set.
 */
uint64
pbm_janus_predict(PbmBufferMeta *meta, uint64 now, uint64 *last_access)
{
	uint64		est_inter_access,
				t_since_last;
	int			num_accesses;

	SpinLockAcquire(&meta->slock);
	num_accesses = meta->nrecent_accesses;
	*last_access = meta->last_access;
	est_inter_access = (uint64) meta->avg_recent_inter_access;
	SpinLockRelease(&meta->slock);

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
 * exponentially weighted one).  The scan region uses only the time of the
 * last access; the point region of JANUS uses the frequency.
 *
 * A further access to a page of one access while it is still in its first burst
 * (one operation reading and then updating a row, for instance) is correlated
 * with the first one and is not counted: the statistics stay as they were.
 * PinBuffer still raises the usage count of the CLOCK.
 */
void
pbm_on_access(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	uint64		now;

	now = pbm_now_ns();

	SpinLockAcquire(&meta->slock);
	if (meta->nrecent_accesses != 1 || !pbm_janus_in_first_burst(buf->buf_id))
		pbm_buffer_access_update(&meta->nrecent_accesses,
								 &meta->avg_recent_inter_access,
								 &meta->last_access, now);
	SpinLockRelease(&meta->slock);
}

/*-------------------------------------------------------------------------
 * Registry of the scans registered by this backend (cleanup on abort)
 *
 * Scans are unregistered when the executor ends them.  A scan whose
 * transaction (or subtransaction) aborts is never ended, so its entries in
 * the shared maps would stay forever.  Each registration is therefore
 * remembered by the current resource owner, like the relcache reference the
 * scan descriptor holds: the owner drops what is left when it is released.
 * Tying the entry to the owner (and not to the subtransaction) keeps a
 * cursor's scan registered while the cursor is alive, even if a
 * subtransaction in which it was fetched from aborts.
 *-------------------------------------------------------------------------
 */
static void
pbm_res_release_scan(Datum res)
{
	pbm_scan_abort_cleanup((PbmScan *) DatumGetPointer(res));
}

static void
pbm_res_release_idx(Datum res)
{
	pbm_idx_abort_cleanup((PbmIdxScan *) DatumGetPointer(res));
}

static const ResourceOwnerDesc pbm_scan_resowner_desc =
{
	.name = "PBM sequential scan",
	.release_phase = RESOURCE_RELEASE_BEFORE_LOCKS,
	.release_priority = RELEASE_PRIO_FIRST,
	.ReleaseResource = pbm_res_release_scan,
	.DebugPrint = NULL
};

static const ResourceOwnerDesc pbm_idx_resowner_desc =
{
	.name = "PBM index scan",
	.release_phase = RESOURCE_RELEASE_BEFORE_LOCKS,
	.release_priority = RELEASE_PRIO_FIRST,
	.ReleaseResource = pbm_res_release_idx,
	.DebugPrint = NULL
};

/* Make room for one more entry; may fail with out of memory, so call it first */
void
pbm_registry_reserve(void)
{
	ResourceOwnerEnlarge(CurrentResourceOwner);
}

/* Remember a registration; pbm_registry_reserve() was called before, so it cannot fail */
void
pbm_registry_add(int kind, void *ptr)
{
	ResourceOwnerRemember(CurrentResourceOwner, PointerGetDatum(ptr),
						  kind == PBM_REG_SCAN ? &pbm_scan_resowner_desc : &pbm_idx_resowner_desc);
}

/* Forget a registration (the scan was ended; same owner as when it began) */
void
pbm_registry_remove(int kind, void *ptr)
{
	ResourceOwnerForget(CurrentResourceOwner, PointerGetDatum(ptr),
						kind == PBM_REG_SCAN ? &pbm_scan_resowner_desc : &pbm_idx_resowner_desc);
}

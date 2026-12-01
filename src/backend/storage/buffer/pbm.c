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

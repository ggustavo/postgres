/*-------------------------------------------------------------------------
 *
 * pbm_index.c
 *	  Predictive Buffer Manager (PBM-sampling): index scans (5.5 of the
 *	  plan).  Only the map of index scan entries per relation exists so far.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_index.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "storage/pbm_internal.h"

/*
 * Find or create the entry of the index scans of a relation (original
 * search_or_create_idxscan_entry).  Returns NULL if the map is full or index
 * scan tracking is off.
 */
PbmIdxRel *
pbm_idxrel_get_or_create(const RelFileLocator *rlocator)
{
	PbmIdxRel  *entry;
	uint32		hash;
	bool		found;

	if (pbm_idxrel_map == NULL)
		return NULL;

	hash = get_hash_value(pbm_idxrel_map, rlocator);

	/* found most of the time: avoid the exclusive lock */
	LWLockAcquire(PbmIdxScansLock, LW_SHARED);
	entry = hash_search_with_hash_value(pbm_idxrel_map, rlocator, hash, HASH_FIND, &found);
	LWLockRelease(PbmIdxScansLock);

	if (!found)
	{
		LWLockAcquire(PbmIdxScansLock, LW_EXCLUSIVE);
		entry = hash_search_with_hash_value(pbm_idxrel_map, rlocator, hash,
											HASH_ENTER_NULL, &found);
		if (entry != NULL && !found)
		{
			dlist_init(&entry->dlist);
			LWLockInitialize(&entry->lock, pbm->tranche_idx_rel);
		}
		LWLockRelease(PbmIdxScansLock);
	}

	return entry;
}

/*
 * Time to the next access of a block by the registered index scans of the
 * relation (original BlockTimeToNextIndexAccess).  No index scan is registered
 * yet (P3): nothing is requested.
 */
uint64
pbm_idx_time_to_next(PbmIdxRel *rel, BlockNumber blk, bool *requested)
{
	*requested = false;
	return PBM_NOT_REQUESTED;
}

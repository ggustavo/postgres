/*-------------------------------------------------------------------------
 *
 * pbm_scan.c
 *	  Predictive Buffer Manager (PBM-sampling): sequential and bitmap scans
 *	  (5.3 of the plan).  Scan registration and the estimate arrive in P5.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_scan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "storage/pbm_internal.h"

/*
 * Time to the next access of a block group by the registered scans (original
 * BlockGroupTimeToNextConsumption).  No scan is registered yet (P3): nothing
 * is requested.
 */
uint64
pbm_bg_time_to_next(PbmBlockGroup *bg, bool *requested, uint64 now)
{
	*requested = false;
	return PBM_NOT_REQUESTED;
}

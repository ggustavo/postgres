/*-------------------------------------------------------------------------
 *
 * pbm_orig_update.c
 *	  Two state updates of the ORIGINAL PBM-sampling implementation, copied
 *	  without any change from postgres-pbm (branch pbm_part4, commit 4c71828),
 *	  file src/backend/storage/buffer/pbm.c:
 *
 *	    lines 1764-1774  update_scan_speed_estimate      (sha256 75dd1e2b42921ea2)
 *	    lines 3016-3064  update_buffer_recent_access     (sha256 275a6ee4921bb10c)
 *
 *	  (sha256: first 16 hex digits of the copied lines.)  Used by the unit
 *	  test of pbm_unit.c, which compares them bit for bit with the inline
 *	  functions of storage/pbm_update.h that the server runs.  Do not edit the
 *	  copied code.
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"

/* ---- pbm.c:1764-1774 ---- */
void update_scan_speed_estimate(unsigned long elapsed, uint32 blocks, ScanHashEntry * entry) {
	float speed = (float)(blocks) / (float)(elapsed);
	SharedScanStats stats = entry->data.stats;

// ### estimating speed: should do better than this. e.g. exponentially weighted average, or moving average.

	/* update shared stats with a single assignment */
	stats.blocks_scanned += blocks;
	stats.est_speed = speed;
	entry->data.stats = stats;
}

/* ---- pbm.c:3016-3064 ---- */
void update_buffer_recent_access(PbmBufferDescStats * stats, uint64 now) {
#if PBM_BUFFER_STATS_MODE == PBM_BUFFER_STATS_MODE_NRECENT
	SpinLockAcquire(&stats->slock);

	/* Shift everything left by 1 */
	for (int i = 0; i < PBM_BUFFER_NUM_RECENT_ACCESS - 1; ++i) {
		stats->recent_accesses[i] = stats->recent_accesses[i+1];
	}

	/* Most recent access ist stored at the end */
	stats->recent_accesses[PBM_BUFFER_NUM_RECENT_ACCESS - 1] = now;

	SpinLockRelease(&stats->slock);
#elif PBM_BUFFER_STATS_MODE == PBM_BUFFER_STATS_MODE_GEOMETRIC
	double since_last;
	double new_avg;

	SpinLockAcquire(&stats->slock);

	/* No inter-access times if no recent accesses */
	if (stats->nrecent_accesses == 0) {
		stats->last_access = now;
		stats->nrecent_accesses = 1;
		SpinLockRelease(&stats->slock);
		return;
	}

	/* Update inter-access time with time since last estimate */
	if (now >= stats->last_access) {
		since_last = (double)(now - stats->last_access);
		stats->last_access = now;
	} else {
		since_last = (double)(stats->last_access - now);
	}

	/* Either update exactly or geometrically depending how many recent accesses there are */
	if (stats->nrecent_accesses <= PBM_BUFFER_NUM_EXACT) {
		new_avg = (stats->avg_recent_inter_access * (stats->nrecent_accesses - 1) + since_last) / stats->nrecent_accesses;
		stats->nrecent_accesses += 1;
	} else {
		const double alpha = 1./(PBM_BUFFER_NUM_EXACT+1);
		new_avg = stats->avg_recent_inter_access * (1-alpha) + since_last * alpha;
	}
	stats->avg_recent_inter_access = new_avg;

	SpinLockRelease(&stats->slock);
#endif /* PBM_BUFFER_STATS_MODE */
}


/*-------------------------------------------------------------------------
 *
 * pbm_update.h
 *	  The arithmetic of two state updates of the PBM, as pure inline
 *	  functions without locks, clock or shared memory, so that the replay
 *	  test (src/test/modules/test_pbm) can run the very same code against the
 *	  copy of the original and compare the results bit for bit.
 *
 *	  pbm_buffer_access_update(): original update_buffer_recent_access(),
 *	  geometric mode (pbm.c, original).  The caller holds the spinlock of the
 *	  buffer statistics.
 *
 *	  pbm_seq_blocks_since(), pbm_scan_speed(): the block count and the speed
 *	  of original internal_PBM_ReportSeqScanPosition() and
 *	  update_scan_speed_estimate().
 *
 * src/include/storage/pbm_update.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_UPDATE_H
#define PBM_UPDATE_H

/* the first accesses are averaged exactly, later ones exponentially */
#ifndef PBM_BUFFER_NUM_EXACT
#define PBM_BUFFER_NUM_EXACT		4
#endif

/*
 * An access at time 'now' (ns) of a buffer whose statistics are
 * (*nrecent_accesses, *avg, *last_access).
 */
static inline void
pbm_buffer_access_update(int32 *nrecent_accesses, double *avg_recent_inter_access,
						 uint64 *last_access, uint64 now)
{
	double		since_last;
	double		new_avg;

	/* no inter-access time without a previous access */
	if (*nrecent_accesses == 0)
	{
		*last_access = now;
		*nrecent_accesses = 1;
		return;
	}

	/* time since the previous access */
	if (now >= *last_access)
	{
		since_last = (double) (now - *last_access);
		*last_access = now;
	}
	else
		since_last = (double) (*last_access - now);

	if (*nrecent_accesses <= PBM_BUFFER_NUM_EXACT)
	{
		new_avg = (*avg_recent_inter_access * (*nrecent_accesses - 1) + since_last) /
			*nrecent_accesses;
		*nrecent_accesses += 1;
	}
	else
	{
		const double alpha = 1. / (PBM_BUFFER_NUM_EXACT + 1);

		new_avg = *avg_recent_inter_access * (1 - alpha) + since_last * alpha;
	}
	*avg_recent_inter_access = new_avg;
}

/*
 * Blocks consumed between the last reported position and 'pos'; *wrapped is
 * set when the scan went around to the start of the relation.
 */
static inline uint32
pbm_seq_blocks_since(uint32 pos, uint32 last_pos, uint32 nblocks, bool *wrapped)
{
	if (pos > last_pos)
		return pos - last_pos;
	*wrapped = true;
	return pos + nblocks - last_pos;
}

/* Speed (blocks per ns) of the last interval only, no smoothing (as the original) */
static inline float
pbm_scan_speed(uint32 blocks, uint64 elapsed)
{
	return (float) blocks / (float) elapsed;
}

#endif							/* PBM_UPDATE_H */

/*-------------------------------------------------------------------------
 *
 * pbm_update.h
 *	  The arithmetic of two state updates of the PBM, as pure inline
 *	  functions without locks, clock or shared memory, so that a replay test
 *	  can run the very same code against the copy of the original and
 *	  compare the results bit for bit.
 *
 *	  pbm_buffer_access_update(): original update_buffer_recent_access(),
 *	  geometric mode (pbm.c, original).  The caller holds the spinlock of the
 *	  buffer statistics.
 *
 *	  pbm_seq_blocks_since(), pbm_scan_speed(): the block count and the speed
 *	  of original internal_PBM_ReportSeqScanPosition() and
 *	  update_scan_speed_estimate().
 *
 *	  pbm_idx_*(), pbm_bitmap_passed(), pbm_par_*(): the arithmetic and
 *	  decisions of the position reports of index, bitmap and parallel scans
 *	  (original PBM_ReportIndexScanPosition(),
 *	  internal_PBM_ReportBitmapScanPosition(),
 *	  internal_PBM_ParallelWorker_ReportSeqScanPosition()); the port wraps
 *	  them with its atomics, locks and clock.
 *
 * src/include/storage/pbm_update.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_UPDATE_H
#define PBM_UPDATE_H

/* Block groups: 2^PBM_BLOCK_GROUP_SHIFT blocks (128 blocks = 1 MiB) */
#ifndef PBM_BLOCK_GROUP_SHIFT
#define PBM_BLOCK_GROUP_SHIFT 7
#endif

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

/*-------------------------------------------------------------------------
 * Index scans (original PBM_ReportIndexScanPosition)
 *-------------------------------------------------------------------------
 */

/* update the speed every 512 tuples, and at tuples 10 and 100 at the start */
static inline bool
pbm_idx_speed_due(uint64 cur_cnt)
{
	return cur_cnt % 512 == 0 || cur_cnt == 100 || cur_cnt == 10;
}

/* tuples per ns of the last interval */
static inline double
pbm_idx_speed(uint64 tuples_elapsed, uint64 t_elapsed)
{
	return (double) tuples_elapsed / (double) t_elapsed;
}

/* the heap block went back: a new key of the index */
static inline bool
pbm_idx_new_key(BlockNumber blk, BlockNumber prev)
{
	return blk < prev;
}

/* number of blocks of the range of the previous key */
static inline uint64
pbm_idx_prev_range(BlockNumber prev, BlockNumber prev_first)
{
	return (prev - prev_first) + 1;
}

/* new tuple density after a key of prev_count tuples over prev_range blocks */
static inline double
pbm_idx_density(double density, uint64 prev_count, uint64 prev_range)
{
	if (prev_count > 4)
	{
		double		prev_density = (double) prev_count / (double) prev_range;

		if (density == 0.)
			return prev_density;
		return density * 0.8 + prev_density * 0.2;
	}
	return density;
}

/*-------------------------------------------------------------------------
 * Bitmap scans (original internal_PBM_ReportBitmapScanPosition)
 *-------------------------------------------------------------------------
 */

/* Bitmap scans: block groups the bitmap will visit, with the number of blocks in each */
typedef struct PbmBmGroup
{
	uint32		group;
	uint32		nblocks;
} PbmBmGroup;

/* still in the first group of the bitmap: nothing has been passed yet */
static inline bool
pbm_bitmap_nothing_passed(const PbmBmGroup *groups, int len, BlockNumber bg)
{
	return len == 0 || bg == groups[0].group;
}

/*
 * Number of blocks of the groups before block group 'bg', from the current
 * index i; returns the new index.
 */
static inline int
pbm_bitmap_passed(const PbmBmGroup *groups, int len, int i, BlockNumber bg, uint32 *cnt)
{
	*cnt = 0;
	while (i < len && bg > groups[i].group)
	{
		*cnt += groups[i].nblocks;
		i += 1;
	}
	return i;
}

/*-------------------------------------------------------------------------
 * Participants of a parallel sequential scan
 * (original internal_PBM_ParallelWorker_ReportSeqScanPosition)
 *-------------------------------------------------------------------------
 */
/*
 * The participant moved to new_page at time cur_time.  Updates its own state;
 * returns the position of the previous report and the blocks since then in
 * *last_reported and *blocks_elapsed, and in *delta_speed the change of the
 * participant's speed (the caller adds it to the overall speed when the
 * function returns true).
 */
static inline bool
pbm_par_worker_report(BlockNumber *last_reported_pos, BlockNumber *scanned_since,
					  uint64 *last_report_time, float *worker_speed,
					  uint64 cur_time, BlockNumber new_page,
					  BlockNumber *last_reported, BlockNumber *blocks_elapsed,
					  float *delta_speed)
{
	uint64		t_elapsed = cur_time - *last_report_time;
	bool		changed = false;

	*delta_speed = 0.0f;
	*last_reported = *last_reported_pos;
	*blocks_elapsed = ++(*scanned_since);

	/* update the participant's data */
	*last_report_time = cur_time;
	*last_reported_pos = new_page;
	*scanned_since = 0;

	/* only update the speed of the participant if enough blocks have passed */
	if (*blocks_elapsed >= (1 << PBM_BLOCK_GROUP_SHIFT))
	{
		float		speed = (float) (*blocks_elapsed) / (float) (t_elapsed);
		float		old_speed = *worker_speed;

		/* only update the overall speed if it changed at least 10% */
		float		rel_diff = (old_speed == 0.0f ? 0.f : (speed - old_speed) / old_speed);

		if (old_speed == 0.0f || rel_diff > 0.1 || rel_diff < -0.1)
		{
			*delta_speed = speed - old_speed;
			*worker_speed = speed;
			changed = true;
		}
	}
	return changed;
}

/*
 * Block groups [*lo, *hi) that a participant leaves behind when it moves from
 * last_reported to cur_page.  A group can be split between two chunks: leave
 * it to the participant that has its first block, unless the previous report
 * ended in the middle of it; hi + 1 because the range is open at the end.
 */
static inline void
pbm_par_removal_range(BlockNumber last_reported, BlockNumber cur_page,
					  BlockNumber nblocks, uint32 *lo, uint32 *hi)
{
	const BlockNumber last_in_rel = (((nblocks) - 1) >> PBM_BLOCK_GROUP_SHIFT) + 1;

	*lo = last_reported >> PBM_BLOCK_GROUP_SHIFT;
	if (last_reported != (*lo << PBM_BLOCK_GROUP_SHIFT))
	{
		*lo += 1;

		/* wrap around */
		if (*lo >= last_in_rel)
			*lo = 0;
	}
	*hi = (cur_page >> PBM_BLOCK_GROUP_SHIFT) + 1;
}

/* the leader publishes the overall speed, or the initial one while it is 0 */
static inline float
pbm_par_leader_speed(float overall_speed, float initial_speed)
{
	return (overall_speed == 0.f) ? initial_speed : overall_speed;
}

#endif							/* PBM_UPDATE_H */

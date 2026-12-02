/*-------------------------------------------------------------------------
 *
 * pbm_orig_est.c
 *	  Estimators of the ORIGINAL PBM-sampling implementation, copied without
 *	  any change from postgres-pbm (branch pbm_part4, commit 4c71828,
 *	  PostgreSQL 14.3), file src/backend/storage/buffer/pbm.c:
 *
 *	    lines 2342-2474  ScanTimeToNextConsumption,
 *	                     BlockGroupTimeToNextConsumption   (sha256 dbaa72bee8b6e8e6)
 *	    lines 2476-2759  idx_scan_est_lambda, idx_seq_next_access,
 *	                     BlockTimeToNextIndexAccess        (sha256 de5c710360e02a19)
 *	    lines 3065-3120  est_inter_access_time             (sha256 02de1d0e1c03a84d)
 *
 *	  (sha256: first 16 hex digits of the copied lines, as in the original
 *	  file.)  Only the types they use are adapted, in pbm_orig_env.h.  Do not
 *	  edit the copied code.
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"

/* ---- pbm.c:2342-2474 ---- */
/*
 * Estimate when the specific scan will reach the relevant block group.
 */
unsigned long ScanTimeToNextConsumption(const BlockGroupScanListElem *const bg_scan) {
	ScanHashEntry * s_data = bg_scan->scan_entry;
	ParallelBlockTableScanDesc pscan = s_data->data.pbscan;
	const BlockNumber blocks_behind = GROUP_TO_FIRST_BLOCK(bg_scan->blocks_behind);
	BlockNumber blocks_remaining;
	SharedScanStats stats;
	long res;

	// read stats from the struct
	stats = s_data->data.stats;

	if (pscan == NULL || blocks_behind >= s_data->data.pseq.nalloced) {
		/*
		 * Estimate time to next access time for:
		 *  - non-parallel sequential scans
		 *  - bitmap scans (parallel and non-parallel)
		 *  - parallel sequential scans where the block group has not been
		 *  	"allocated" to a worker yet, and we can use the over-all
		 *  	progress of the scan instead of needing to guess where its
		 *  	position within a chunk.
		 */
		// First: estimate distance (# blocks) to the block based on # of blocks scanned and position
		// 		of the block group in the scan
		// Then: distance/speed = time to next access (estimate)
		if (blocks_behind < stats.blocks_scanned) {
			// ### consider: if we've already been passed, then maybe this is "not requested" anymore?
			blocks_remaining = 0;
		} else {
			blocks_remaining = blocks_behind - stats.blocks_scanned;
		}

		res = (long) ((float) blocks_remaining / stats.est_speed);
	} else {
		/*
		 * Parallel sequential scan where the block is within one of the allocated chunks
		 *
		 * blocks_behind and nalloced are both relative to the start position, so
		 * using their difference and the chunk size we can figure out which chunk
		 * the block is in, and where it is in the chunk. (note: this might be off
		 * when chunk size decreases, which will cause blocks in the second half
		 * of a larger chunk to appear to be sooner than they should be. This seems
		 * not worth correcting)
		 */
		uint64 nalloced = s_data->data.pseq.nalloced;
		uint32 chunk_size = s_data->data.pseq.chunk_size;
		uint32 nworkers = s_data->data.pseq.nworkers;
		float worker_speed;

		uint32 n_alloced_past = nalloced - blocks_behind;
		uint32 n_chunks_passed = n_alloced_past / chunk_size;
		uint32 chunk_start_behind = nalloced - chunk_size * (n_chunks_passed + 1);
		uint32 blks_since_chunk_start = blocks_behind - chunk_start_behind;

		/*
		 * Blocks from the start of the chunk: we don't know how far the worker
		 * is through the chunk, but it is between 0 and blks_since_start. On
		 * average it is half way, so use that as our guess.
		 */
		blocks_remaining = blks_since_chunk_start / 2;

		/*
		 * Scan speed: we are now considering just one worker, so its speed is lower.
		 * Assume each worker goes at the same rate and just take the average.
		 */
		worker_speed = stats.est_speed / (float)nworkers;

		/* Calculate the result */
		res = (long) ((float) blocks_remaining / worker_speed);
	}
	return res;
}

/*
 * Estimate the time to next access of a block group based on the tracked metadata.
 */
unsigned long BlockGroupTimeToNextConsumption(BlockGroupData *const bgdata, bool *requestedPtr, unsigned long now) {
	unsigned long min_next_access = AccessTimeNotRequested;
	slist_iter iter;
	unsigned long bg_est_invalid_at;
	unsigned long bg_est_next_access;

	Assert(bgdata != NULL);

	// Initially assume not requested
	*requestedPtr = false;

	/* If there is an estimate and it is recent enough, use it directly */
	bg_est_invalid_at = bgdata->est_invalid_at;
	bg_est_next_access = bgdata->est_next_access;
	if (now <= bg_est_invalid_at) {
		*requestedPtr = (bg_est_next_access != AccessTimeNotRequested);
		/* Return value is *time to next access*, NOT *next access time* */
		if (bg_est_next_access <= now) return 1;
		else return bg_est_next_access - now;
	}

	// Lock the scan list before we start
	bg_lock_scans(bgdata, LW_SHARED);

	// not requested if there are no scans
	if (slist_is_empty(&bgdata->scans_list)) {
		bg_unlock_scans(bgdata);
		return AccessTimeNotRequested;
	}

	// loop over the scans and check the next access time estimate from that scan
	slist_foreach(iter, &bgdata->scans_list) {
		BlockGroupScanListElem * it = slist_container(BlockGroupScanListElem, slist, iter.cur);

		const unsigned long time_to_next_access = ScanTimeToNextConsumption(it);

		if (time_to_next_access != AccessTimeNotRequested
				&& time_to_next_access < min_next_access) {
			min_next_access = time_to_next_access;
			*requestedPtr = true;
		}
	}
	bg_unlock_scans(bgdata);

	if (false == *requestedPtr) {
		min_next_access = AccessTimeNotRequested;
		bgdata->est_next_access = AccessTimeNotRequested;
	} else {
		bgdata->est_next_access = now + min_next_access;
	}

	bgdata->est_invalid_at = now + pbm_bg_naest_max_age_ns;

	return min_next_access;
}

/* ---- pbm.c:2476-2759 ---- */
/* Calculate `lambda`/"rate" parameter for access distribution of an index scan. */
double idx_scan_est_lambda(const uint64 blk_idx, const IndexScanStatsEntry * stats_entry) {
	double est_lambda;

	if (pbm_idx_scan_num_counts > 0) {
		bool sane = true;
		/* Extract stats from the entry */
		const uint64 nblocks = stats_entry->nblocks;
		const uint64 cur_bucket_accesses = stats_entry->counts[blk_idx];
		const uint64 cur_total_accesses = stats_entry->total_count;
		const double est_speed = stats_entry->est_speed;  /* tuples / nanosecond */

		const uint64 blocks_in_bucket = nblocks / pbm_idx_scan_num_counts
										+ (blk_idx < (nblocks % pbm_idx_scan_num_counts) ? 1 : 0);

// ### remove broken debugging code...
//#ifdef TRACE_PBM_IDX_EVICT_CALC
//		if (0 == buf->buf_id) {
//				elog(WARNING, "BlockTimeToNextIndexAccess(0): scan=%lu, blk=%u, nblocks=%lu, per_block=%f, "
//							  "cur_accesses=%lu, total=%lu, speed=%f, in_bucket=%lu"
//					, stats_entry->id, blk, nblocks, stats_entry->accesses_per_block
//					, cur_bucket_accesses, cur_total_accesses, est_speed, blocks_in_bucket
//				);
//			}
//#endif

		/* Estimate remaining # of block accesses */
		const double est_cur_block_accesses
				= (double) cur_bucket_accesses / (double) blocks_in_bucket;
		const double est_remaining_block_accesses
				= stats_entry->accesses_per_block - (double) est_cur_block_accesses;

		/* Estimate total accesses remaining */
		const double est_final_total_accesses = stats_entry->plan_rows * stats_entry->plan_loops;
		const double est_remaining_total_accesses
				= est_final_total_accesses - (double) cur_total_accesses;

		/* Sanity checks... */
		Assert(blocks_in_bucket > 0);
		sane = (est_remaining_total_accesses > 0) && (est_remaining_block_accesses > 0);

		if (sane) {
			/* Estimate # of accesses before this block is accessed again (units = tuples) */
			const double est_remaining_tuples_to_next_block_access
					= est_remaining_total_accesses / est_remaining_block_accesses;

			/* Estimate the "rate" for this block (=1/time_to_next_access) */
			est_lambda = est_speed / est_remaining_tuples_to_next_block_access;
		} else {
			/* If sanity checks fail, ignore counts and just use over-all average inter-access */
			est_lambda = est_speed / (double) nblocks;
		}
	} else {
		/* If not using the inverse frequency counts, just use the average inter-access time. */
		est_lambda = stats_entry->est_speed / stats_entry->nblocks;
	}

	return est_lambda;
}

/*
 * Estimate when a specific index will next reach this block for a "sequential index scan"
 */
uint64 idx_seq_next_access(const BlockNumber blk, const IndexScanStatsEntry *const entry) {
	const BlockNumber idx_cur_blk = entry->cur_blk;
	const BlockNumber max_blk_prev_key = entry->max_blk_prev_key;
	const BlockNumber first_blk_cur_key = entry->first_blk_cur_key;
	const uint64 idx_count_this_loop = entry->count_this_loop;
	const uint64 idx_count_this_key = entry->count_this_key;
	double tup_density = entry->tuple_density;
	double rel_tuples_per_block = entry->rel_tuples_per_block;

	/* Scan hasn't actually started yet, have no idea about what it's doing yet */
	if (idx_cur_blk == InvalidBlockNumber) {
		return AccessTimeNotRequested;
	}

#ifdef TRACE_PBM_IDX_EVICT_CALC
	if (0 == blk % 10000) {
		elog(WARNING, //"scan=%lu: "
					  //"correlation=%f,  "
					  "blk=%u, density=%f, "
					  "\n\t\t\t\t\t\t[first_cur=%u, idx_cur=%u, max_pre=%u], "
		, blk, tup_density
		, first_blk_cur_key, idx_cur_blk, max_blk_prev_key
		);
	}
#endif

	/* Before anything related to the current key: not likely to be accessed again by this scan. */
	if (blk < first_blk_cur_key) { /* includes first_blk_cir_key == InvalidBlockNumber */
		return AccessTimeNotRequested;
	}

	/* Calculate average # of tuples per block accessed for one key if not already estimated. */
	if (tup_density == 0.) {
		if (idx_count_this_key > 4) {
			tup_density = (double) idx_count_this_key / (idx_cur_blk - first_blk_cur_key);
		} else {
			/* Not enough information yet, make an arbitrary guess. */
			tup_density = 5.;
		}
	}

	if (first_blk_cur_key <= blk && blk < idx_cur_blk) {
		/* Won't be accessed again by this key, but could be by the next one.*/

		BlockNumber blk_dist;

		/* Compare tuples/block for one key to the over-all tuples/block.
		 * if high, assume we won't wrap back around to this block */
		if (tup_density > 0.5 * rel_tuples_per_block) {
			return AccessTimeNotRequested;
		}
		/* ### really should do something more sophisticated, maybe try to estimate
		 * what portion of leading blocks will get re-scanned. */

		/* Guess that we'll "wrap around" back to it with the next key. */
		blk_dist = (blk - first_blk_cur_key) + (max_blk_prev_key - idx_cur_blk);

		/* estimate # of blocks -> # of tuples, then divide by speed to get time */
		return (uint64)((tup_density * (double)blk_dist) / entry->est_speed);

	} else if (idx_cur_blk <= blk && max_blk_prev_key == InvalidBlockNumber) {
		/* Block is in the future and we either haven't wrapped around yet, or
		 * never will because this is "sequential". */

		BlockNumber blk_dist = (blk - idx_cur_blk);

		/* Guess distance somewhere between what it would be if we continued at current rate,
		 * or fully scan every block in between first. */
		double tups_direct = tup_density * (double)blk_dist;
		double tups_slow = rel_tuples_per_block * (double)blk_dist;

		//### very simplistic: just the average unless this seems like a true-sequential scan
		double tups_guess = (tup_density * 0.5 > rel_tuples_per_block)
				? tups_slow
				: (tups_direct + tups_slow) / 2.;

		return (uint64) (tups_guess / entry->est_speed);

	} else if (idx_cur_blk <= blk && blk <= max_blk_prev_key) { /* also: max_blk_prev_key != InvalidBlockNumber */
		/* Likely to be accessed again by this key */

		BlockNumber blk_dist = (blk - idx_cur_blk);

		/* estimate # of blocks -> # of tuples, then divide by speed to get time */
		return (uint64)((tup_density * (double)blk_dist) / entry->est_speed);

	} else { /* blk > max_blk_prev_key */
		/* Blocks not likely to be accessed for this key, but maybe later keys */

		/* Estimate # of tuples until we reach the block */
		double dist_tups = 0.;

		/* from current position to prev_max_blk at the current rate */
		if (max_blk_prev_key > idx_cur_blk) {
			dist_tups += tup_density * (double) (max_blk_prev_key - idx_cur_blk);
		}

		/*
		 * Then estimate everything between:
		 *
		 * The scan will go forwards, then jump backwards when it gets to a new key in the range.
		 * If we assume each segment is roughly the same length, we can estimate how many times
		 * we'll see each block before the specified one.
		 *
		 * 1. For blocks between prev_first_blk and prev_max_blk: prev_first_blk probably will never
		 *    be accessed again, and prev_max_blk will probably need to read every tuple before the
		 *    new block is accessed. If the range of blocks shifts by roughly the same amount each
		 *    time it jumps back, then between this range the blocks will *on average* need to access
		 *    half their tuples.
		 * 2. Then between prev_max_blk and `blk`, some of them will access every block and some of them
		 *    not. We estimate that the range of blocks accessed less than their full count is the same
		 *    as the current range between prev_first_blk and prev_max_blk, and with the same assumption
		 *    about uniform shifts the number we would over-count is the same as what is calculated in
		 *    step 1.
		 * 3. Thus step 1 and the over-counting of step 2 cancel out, so we count the blocks between
		 *    prev_max and `blk` and assume that every tuple will be accessed (on average).
		 */
		dist_tups += rel_tuples_per_block * (double)(blk - max_blk_prev_key);

		/* Check for end of the scan: if the distance is too far we assume the scan won't get that far.
		 * allow a slightly larger range in case of bad estimates. */
		if ((double)idx_count_this_loop + dist_tups > entry->plan_rows * 1.1) {
			return AccessTimeNotRequested;
		}

		/* Finally, divide tuples by speed to get estimated time. */
		return (uint64)(dist_tups / entry->est_speed);
	}
}

/*
 * Estimate the average time to next access of the index scans on the buffer.
 */
unsigned long BlockTimeToNextIndexAccess(IndexScanHashEntry *const stats, bool * requested, const BlockNumber blk
#ifdef TRACE_PBM_IDX_EVICT_CALC
						   , const int buf_id, struct buftag* rel
#endif
) {
	const uint64 b_idx = pbm_idx_scan_num_counts > 0 ? blk % pbm_idx_scan_num_counts : blk;
	double lambda = 0.;
	bool has_lambda = false;
	uint64 seq_idx_next = AccessTimeNotRequested;

	*requested = false;

	/* Ignore if disabled. */
	if (!pbm_evict_use_idx_scan) {
		return AccessTimeNotRequested;
	}

	/* Check all index scans interested in this buffer */
	LOCK_GUARD_V2(&stats->lock, LW_SHARED) {
		dlist_iter it;

		/* Compute the distribution for each scan and combine the results */
		dlist_foreach(it, &stats->dlist) {
			IndexScanStatsEntry * entry = dlist_container(IndexScanStatsEntry, dlist, it.cur);
			double est_lambda;

			/* This could happen for an initially small table which doesn't use
			 * all buckets and is inserted into during the scan. Ignore this? */
			if (blk >= entry->nblocks) continue;

			/* If index correlation is high, treat it as sequential. Otherwise,
			 * assume a geometric distribution. */
			if (entry->correlation > 0.9) {
				uint64 this_idx_next = idx_seq_next_access(blk, entry);

				if (this_idx_next != AccessTimeNotRequested) {
					*requested = true;
					seq_idx_next = Min(seq_idx_next, this_idx_next);
				}

				// TODO should consider negative correlation => backwards sequential...
			} else {
				/* Uncorrelated index scan case: */
				/* We are assuming geometric distribution, so with multiple scans
				 * the rate of the minimum is the sum of the individual rates
				 * https://en.wikipedia.org/wiki/Exponential_distribution
				 */
				est_lambda = idx_scan_est_lambda(b_idx, entry);
				lambda += est_lambda;
				has_lambda = true;
				*requested = true;
			}

//#ifdef TRACE_PBM_IDX_EVICT_CALC
//			if (0 == buf_id) {
//				elog(WARNING, "BlockTimeToNextIndexAccess(0): scan=%lu, "
//							  "correlation=%f, idx_cur_blk=%u, blk=%u, seq_next=%lu, est_lambda=%f, lambda=%f"
//					, entry->id, entry->correlation, entry->cur_blk, blk, seq_idx_next, est_lambda, lambda
//				);
//			}
//#endif
		}
	}
#ifdef TRACE_PBM_IDX_EVICT_CALC
//	if (0 == buf_id) {
	if (0 == blk % 10000 && rel->rnode.relNode > 12345) {
		elog(WARNING, "BlockTimeToNextIndexAccess(0) final: "
					  "blk=%u, " "rel=%u, "   // " rel={fork=%u, spc=%u, db=%u, rel=%u}, "
					  "seq_next=%lu, "
					  "requested?=%s, lambda=%e, NAT=%lu"
		    , blk, rel->rnode.relNode   //, rel->forkNum, rel->rnode.spcNode, rel->rnode.dbNode, rel->rnode.relNode  //, rel->blockNum
			, seq_idx_next
			, (*requested ? "y" : "n")
	        , lambda, has_lambda ? (uint64)(1. / lambda) : AccessTimeNotRequested
		);
	}
#endif

	/* For geometric distribution: expected value is 1/lambda.
	 * Also consider estimate based on "sequential indexes" */
	if (!*requested) {
		return AccessTimeNotRequested;
	} else if (has_lambda) {
		return Min((uint64)(1. / lambda), seq_idx_next);
	} else {
		return seq_idx_next;
	}
}

/* ---- pbm.c:3065-3120 ---- */
uint64 est_inter_access_time(PbmBufferDescStats * stats, uint64 now, int * n_accesses, uint64 * last_access) {
	uint64 est_inter_access, t_since_last;
	int num_accesses;
#if PBM_BUFFER_STATS_MODE == PBM_BUFFER_STATS_MODE_NRECENT
	uint64 min_access = 0;
	num_accesses = PBM_BUFFER_NUM_RECENT_ACCESS;

	SpinLockAcquire(&stats->slock);
	/* Find min access and count how many times are actually valid */
	for (int i = 0; i < PBM_BUFFER_NUM_RECENT_ACCESS; ++i) {
		if (stats->recent_accesses[i] == AccessTimeNotRequested) {
			--num_accesses;
		}
		else {
			min_access = stats->recent_accesses[i];
			break;
		}
	}
	last_access = stats->recent_accesses[PBM_BUFFER_NUM_RECENT_ACCESS - 1];
	SpinLockRelease(&stats->slock);
#elif PBM_BUFFER_STATS_MODE == PBM_BUFFER_STATS_MODE_GEOMETRIC
	SpinLockAcquire(&stats->slock);

	num_accesses = stats->nrecent_accesses;
	*last_access = stats->last_access;
	est_inter_access = (uint64)stats->avg_recent_inter_access;

	SpinLockRelease(&stats->slock);
#endif /* PBM_BUFFER_STATS_MODE */

	/* Ignore the stats if it is disabled */
	if (!pbm_evict_use_freq) num_accesses = 0;

	*n_accesses = num_accesses;

	/* It is possible we haven't accessed the buffer enough to estimate the
	 * average inter-access time yet.
	 * Make sure this is signaled to caller and we don't divide by 0. */
	if (num_accesses <= 1) {
		return AccessTimeNotRequested;
	}

	/* Compute time since last access */
	t_since_last = (now - *last_access);
#if PBM_BUFFER_STATS_MODE == PBM_BUFFER_STATS_MODE_NRECENT
	est_inter_access = (last_access - min_access) / (num_accesses - 1);
#endif

	/* If we don't access the buffer for a while, apply a penalty as our estimates
	 * may be out of date. */
	if (t_since_last > est_inter_access) {
		return (est_inter_access + t_since_last) / 2;
	} else {
		return est_inter_access;
	}
}

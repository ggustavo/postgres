/*-------------------------------------------------------------------------
 *
 * pbm_orig_report.c
 *	  The position reports of the ORIGINAL PBM-sampling implementation for
 *	  parallel sequential, bitmap and index scans, copied without any change
 *	  from postgres-pbm (branch pbm_part4, commit 4c71828), file
 *	  src/backend/storage/buffer/pbm.c:
 *
 *	    lines 667-785  internal_PBM_ParallelWorker_ReportSeqScanPosition (sha256 a7dc2659e7ee5aa1)
 *	    lines 997-1048  internal_PBM_ReportBitmapScanPosition (sha256 83c0e2a7e84d2601)
 *	    lines 2869-2903  remove_bitmap_scan_from_block_range (sha256 233b8b8383ce59be)
 *	    lines 1224-1314  PBM_ReportIndexScanPosition (sha256 e18315b4b6c9ebb7)
 *
 *	  (sha256: first 16 hex digits of the copied lines.)  update_scan_speed_estimate
 *	  (pbm.c:1764-1774) is in pbm_orig_update.c.  Used by the unit test of
 *	  pbm_unit.c.  The only code that is not copied is the adapter below
 *	  (clock, stubs of the block group maps).  Do not edit the copied code.
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"
#include "pbm_orig_report.h"

/* adapters (not copied): the clock is set by the test, the shared maps are stubs */
#undef get_time_ns
#define get_time_ns() report_now_ns

unsigned long report_now_ns = 0;
int			report_bg_removed = 0;
uint32		report_lo = 0;
uint32		report_hi = 0;
PbmOrigShared *pbm = NULL;

BlockGroupData *
bgit_advance_to(pbm_bg_iterator *it, BlockNumber bg)
{
	(void) it;
	(void) bg;
	return NULL;
}

bool
block_group_delete_scan(ScanId id, BlockGroupData *data)
{
	(void) id;
	(void) data;
	report_bg_removed++;
	return false;
}

void
remove_seq_scan_from_range_circular(pbm_bg_iterator *bg_it, const ScanHashEntry *scan_entry, uint32 lo, uint32 hi)
{
	(void) bg_it;
	(void) scan_entry;
	report_lo = lo;
	report_hi = hi;
}

void
index_scan_buf_marker(struct IndexScanDescData *scandesc, IndexScanStatsEntry *stats)
{
	(void) scandesc;
	(void) stats;
}

extern void update_scan_speed_estimate(unsigned long elapsed, uint32 blocks, ScanHashEntry *entry);

/* ---- pbm.c:667-785 ---- */
void internal_PBM_ParallelWorker_ReportSeqScanPosition(struct HeapScanDescData *scan, ParallelBlockTableScanDesc pbscan,
													   BlockNumber cur_page, BlockNumber new_page) {
	ParallelBlockTableScanWorkerData * pbscanwork = scan->rs_parallelworkerdata;
	BlockNumber last_reported, blocks_elapsed;
	bool is_leader = (scan->pbmSharedScanData != NULL);

	BlockNumber nblocks = pbscan->pbmSharedScanData->data.nblocks;
	BlockNumber last_in_rel = BLOCK_GROUP(nblocks - 1) + 1;
	BlockNumber lo, hi;

	unsigned long cur_time = get_time_ns();
	unsigned long t_elapsed = cur_time - pbscanwork->pbm_last_report_time;

	last_reported = pbscanwork->pbm_last_reported_pos;
	blocks_elapsed = ++pbscanwork->pbm_scanned_since_last_report;

	/* Update worker data */
	pbscanwork->pbm_last_report_time = cur_time;
	pbscanwork->pbm_last_reported_pos = new_page;
	pbscanwork->pbm_scanned_since_last_report = 0;

	/* Atomically update global # of blocks scanned */
	pbscan->pbm_nscanned += blocks_elapsed;

	/* Only update local speed if enough blocks have passed */
	if (blocks_elapsed >= 1 << PBM_BLOCK_GROUP_SHIFT) {
		float speed = (float)(blocks_elapsed) / (float)(t_elapsed);
		float old_speed = pbscanwork->pbm_worker_speed;

		/* Only update over-all speed if it changed at least 10% */
		float rel_diff = (old_speed == 0.0f ? 0.f : (speed - old_speed) / old_speed );
		if (old_speed == 0.0f || rel_diff > 0.1 || rel_diff < -0.1) {
			float delta_speed = speed - old_speed;
			pbscanwork->pbm_worker_speed = speed;

			/* Atomically update global speed. Global speed is sum of
			 * the workers, since they are processing in parallel */
			SpinLockAcquire(&pbscan->pbm_speed_lk);
			pbscan->pbm_est_scan_speed += delta_speed;
			SpinLockRelease(&pbscan->pbm_speed_lk);
		}
	}

	/*
	 * Leader should also: update global stats
	 */
	if (is_leader) {
		uint64 nalloced = pg_atomic_read_u64(&pbscan->phs_nallocated);

		SharedScanStats stats = {
			.est_speed = pbscan->pbm_est_scan_speed,
			.blocks_scanned = pbscan->pbm_nscanned,
		};
		if (stats.est_speed == 0.f) {
			stats.est_speed = pbm->initial_est_speed;
		}

		scan->pbmSharedScanData->data.stats = stats;

		/* Sequential-scan-only fields */
		scan->pbmSharedScanData->data.pseq.nalloced = nalloced;
		scan->pbmSharedScanData->data.pseq.chunk_size = pbscanwork->phsw_chunk_size;

#if defined(TRACE_PBM) && defined(TRACE_PBM_REPORT_PROGRESS)
		elog(INFO, "ReportParallelSeqScanPosition(%lu) (last=%u, cur=%u, next=%u) leader updating stats: "
				   "nalloced=%lu, speed=%f, scanned=%u"
			, scan->scanId, last_reported, cur_page, new_page
			, nalloced, stats.est_speed, stats.blocks_scanned
		);
#endif
	}

#if PBM_USE_PQ
	PQ_RefreshRequestedBuckets();
#endif /* PBM_USE_PQ */

	/*
	 * Unregister the scan from the block groups we have passed
	 *
	 * Want to remove: blocks [last_reported, cur_pos]
	 *
	 * We remove at the level of block *groups*, not blocks. It is possible
	 * for a group to be split between multiple "chunks" of the parallel
	 * scan, so it will be the first of one chunk and last of another.
	 *
	 * In this case, we want to remove when it is the last chunk, not first,
	 * since when we reach the last block it is likely whoever is responsible
	 * for the other part already did it since it was the start of their
	 * chunk.
	 *
	 * Use BLOCK_GROUP(cur_pos) + 1 for the end (since range is open on the
	 * right)
	 *
	 * For start: use BLOCK_GROUP(last_reported) IF last_reported is the
	 * 		first in the group, otherwise + 1 to leave that group for the
	 * 		other worker.
	 */

	lo = BLOCK_GROUP(last_reported);
	if (last_reported != GROUP_TO_FIRST_BLOCK(lo)) {
		lo += 1;

		/* handle wrap-around */
		if (lo >= last_in_rel) {
			lo = 0;
		}
	}

	/* hi + 1 because we want to remove inclusively */
	hi = BLOCK_GROUP(cur_page) + 1;

#if defined(TRACE_PBM) && defined(TRACE_PBM_REPORT_PROGRESS)
	elog(INFO, "ReportParallelSeqScanPosition(%lu) (last=%u, cur=%u, next=%u) from random worker, pscan=%p before removing scan, lo=%u, hi=%u"
		, pbscan->pbmSharedScanData->id, last_reported, cur_page, new_page, pbscan, lo, hi
	);
#endif

	remove_seq_scan_from_range_circular(&scan->pbmLocalScanStats.bg_it, pbscan->pbmSharedScanData, lo, hi);
}

/* ---- pbm.c:997-1048 ---- */
extern void internal_PBM_ReportBitmapScanPosition(struct BitmapHeapScanState *const scan, const BlockNumber pos) {
	const ScanId id = scan->scanId;
	unsigned long curTime, elapsed;
	ScanHashEntry *const scan_entry = scan->pbmSharedScanData;
	bgcnt_vec *const v = &scan->pbmLocalScanData.block_groups;
	int i = scan->pbmLocalScanData.vec_idx;
	const BlockNumber bg = BLOCK_GROUP(pos);
	BlockNumber cnt = 0;

#if defined(TRACE_PBM) && defined (TRACE_PBM_BITMAP_PROGRESS)
	elog(INFO, "PBM_ReportBitmapScanPosition(%lu): pos=%u bg=%u   is_registered=%s",
		 id, pos, bg, (scan->pbmSharedScanData != NULL ? "true" : "false"));
#endif // TRACE_PBM && TRACE_PBM_BITMAP_PROGRESS

	/* This is the first time reporting progress, and we haven't actually done
	 * anything yet so SKIP
	 *
	 * Note: this is an uncommon case so we don't bother to check it in pbm_inline.h
	 */
	if (v->len == 0 || bg == v->items[0].block_group) {
		Assert(0 == i);
		return;
	}

	/* Sanity checks */
	Assert(pos != InvalidBlockNumber);
	Assert(bg > v->items[i].block_group);
	Assert(scan_entry != NULL);

	/* Update processing speed estimates. */
	curTime = get_time_ns();
	elapsed = curTime - scan->pbmLocalScanData.last_report_time;
	cnt = 0;
	/* Count number of blocks that have been passed */
	while (bg > v->items[i].block_group) {
		cnt += v->items[i].blk_cnt;
		i += 1;
	}
	update_scan_speed_estimate(elapsed, cnt, scan_entry);

	/* Update data stored locally in the scan. */
	scan->pbmLocalScanData.last_report_time = curTime;
	scan->pbmLocalScanData.last_pos = pos;

#if PBM_USE_PQ
	PQ_RefreshRequestedBuckets();
#endif /* PBM_USE_PQ */

	/* Remove the scan reference from the processed block group(s) and update index */
	i = remove_bitmap_scan_from_block_range(id, &scan->pbmLocalScanData, bg);
	scan->pbmLocalScanData.vec_idx = i;
}

/* ---- pbm.c:2869-2903 ---- */
int remove_bitmap_scan_from_block_range(const ScanId id, struct PBM_LocalBitmapScanState *const scan_state,
										const BlockNumber bg_hi) {
	pbm_bg_iterator bg_it = scan_state->bg_it;
	const bgcnt_vec *const v = &scan_state->block_groups;
	int i;

	/* Remove scan from the relevant block groups */
	for (i = scan_state->vec_idx; bg_hi > v->items[i].block_group; ++i) {
		const BlockNumber blk = v->items[i].block_group;
		BlockGroupData * data;
		bool deleted;

		/* Don't go past the end of the list */
		if (i >= v->len) {
			break;
		}

		/* Advance segment iterator to the next needed segment if applicable */
		data = bgit_advance_to(&bg_it, blk);

		/* Delete scan from the group and refresh the group if applicable */
		deleted = block_group_delete_scan(id, data);
#if PBM_USE_PQ
		if (deleted) {
			RefreshBlockGroup(data);
		}
#endif /* PBM_USE_PQ */
		/* Scan was deleted - invalidate next access estimate */
		if (deleted) {
			data->est_invalid_at = 0;
		}
	}

	return i;
}

/* ---- pbm.c:1224-1314 ---- */
void PBM_ReportIndexScanPosition(struct IndexScanDescData * scandesc) {
	IndexScanStatsEntry * pbm_stats;
	BlockNumber cur_cnt;
	BlockNumber blk = ItemPointerGetBlockNumber(&scandesc->xs_heaptid);
	bool is_leader_or_not_parallel = false;

	if (NULL != scandesc->parallel_scan && NULL != scandesc->parallel_scan->pbm_stats) {
		/* Registered parallel scan */
		pbm_stats = scandesc->parallel_scan->pbm_stats;
		is_leader_or_not_parallel = (NULL != scandesc->pbm_stats);
	} else if (NULL != scandesc->pbm_stats) {
		/* Registered non-parallel scan */
		pbm_stats = scandesc->pbm_stats;
		is_leader_or_not_parallel = true;
	} else {
		/* Otherwise, not registered at all */
		return;
	}

	Assert(NULL != pbm_stats);

#if defined(TRACE_PBM_INDEX_PROGRESS)
	if (pbm_stats->dbg_times_reported < 40 || pbm_stats->dbg_times_reported % 10000 == 0) {
		elog(WARNING, "PBM_ReportIndexScanPosition(%lu) report time %d @ blk %u, speed=%f, leader?=%s",
			 pbm_stats->id, pbm_stats->dbg_times_reported, ItemPointerGetBlockNumber(&scandesc->xs_heaptid), pbm_stats->est_speed
			 , (is_leader_or_not_parallel?"y":"n")
		);
	}
	pbm_stats->dbg_times_reported += 1;
#endif /* TRACE_PBM_INDEX_PROGRESS */

	/* Update scan stats */
	cur_cnt = (pbm_stats->total_count += 1);
	if (pbm_idx_scan_num_counts > 0) {
		pbm_stats->counts[blk % pbm_idx_scan_num_counts] += 1;
	}

	/* Update seq-idx-specific stats */
	if (is_leader_or_not_parallel) {
		_Atomic(BlockNumber) prev = atomic_exchange(&pbm_stats->cur_blk, blk);
		if (blk < prev) {
			_Atomic(BlockNumber) prev_first;
			_Atomic(uint64) prev_count;
			uint64 prev_range;

			/* New key, update tracking accordingly */
			/* Track previous block range */
			pbm_stats->max_blk_prev_key = prev;
			prev_first = atomic_exchange(&pbm_stats->first_blk_cur_key, blk);
			prev_range = (prev - prev_first) + 1;
			prev_count = atomic_exchange(&pbm_stats->count_this_key, 0);

			if (prev_count > 4) {
				double prev_density = (double) prev_count / (double) prev_range;
				if (pbm_stats->tuple_density == 0.) {
					pbm_stats->tuple_density = prev_density;
				} else {
					pbm_stats->tuple_density = pbm_stats->tuple_density * 0.8 + prev_density * 0.2;
				}
			}
		}
	}
	pbm_stats->count_this_loop += 1;
	pbm_stats->count_this_key += 1;

	/* Update speed estimate if appropriate:
	 * every ~500 blocks or specific milestones at the start of the scan */
	if (cur_cnt % 512 == 0 || cur_cnt == 100 || cur_cnt == 10) {
		unsigned long t, t_elapsed;
		uint64 tuples_elapsed;
		SpinLockAcquire(&pbm_stats->stats_lock);
		if (cur_cnt > pbm_stats->last_stats_update_count) {
			t = get_time_ns();
			t_elapsed = (t - pbm_stats->last_stats_update_t);

			tuples_elapsed = (cur_cnt - pbm_stats->last_stats_update_count);

			pbm_stats->est_speed = (double) (tuples_elapsed) / (double) (t_elapsed);
			pbm_stats->last_stats_update_count = cur_cnt;
			pbm_stats->last_stats_update_t = t;
		}
		SpinLockRelease(&pbm_stats->stats_lock);
	}

	/* Trailing index scans:
	 * Write and check index scan markers on the buffer if appropriate. */
// TODO: should only consider this if the index orders the tuples (btrees)
	if (pbm_stats->plan_rows >= PBM_TRAILING_IDX_MIN_ROWS) {
		index_scan_buf_marker(scandesc, pbm_stats);
	}
}

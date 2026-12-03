/*-------------------------------------------------------------------------
 *
 * pbm_index.c
 *	  Predictive Buffer Manager (PBM-sampling): index scans (5.5 and 5.6 of
 *	  the plan).  Follows the original (pbm.c of commit 4c71828:
 *	  PBM_RegisterIndexScan, PBM_UnregisterIndexScan,
 *	  PBM_ReportIndexScanPosition, PBM_ReportIndexScanRescan,
 *	  idx_scan_est_lambda, idx_seq_next_access, BlockTimeToNextIndexAccess,
 *	  index_scan_buf_marker, check_trailing_scan).
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_index.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/relscan.h"
#include "catalog/pg_am_d.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "utils/rel.h"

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

		/* the map is full: this relation has no index scan entry */
		if (entry == NULL)
			pg_atomic_fetch_add_u64(&pbm->n_idxrel_overflow, 1);
	}

	return entry;
}

/*-------------------------------------------------------------------------
 * Registration
 *-------------------------------------------------------------------------
 */

/* Initialize the runtime statistics of an index scan entry (original alloc_idxscan_stats) */
static void
pbm_idxscan_zero_stats(PbmIdxScan *stats)
{
	if (pbm_idx_scan_num_counts > 0)
	{
		for (int i = 0; i < pbm_idx_scan_num_counts; i++)
			pg_atomic_init_u32(&stats->counts[i], 0);
	}
	pg_atomic_init_u64(&stats->total_count, 0);
	pg_atomic_init_u32(&stats->loop_count, 0);
	pg_atomic_init_u64(&stats->count_this_loop, 0);
	pg_atomic_init_u64(&stats->count_this_key, 0);
	pg_atomic_init_u32(&stats->cur_blk, InvalidBlockNumber);
	pg_atomic_init_u32(&stats->max_blk_prev_key, InvalidBlockNumber);
	pg_atomic_init_u32(&stats->first_blk_cur_key, InvalidBlockNumber);
	pg_atomic_init_u64(&stats->tuple_density, pbm_double_to_u64(0.));
}

/*
 * Register an index scan of the heap table 'rel' (original
 * PBM_RegisterIndexScan).  'rows', 'loops', 'idx_corr' and 'rel_tuples' are the
 * planner's estimates for the node.  Small scans are not registered.  The
 * entry is attached to 'scandesc' and, for a parallel scan, to 'pscan'.
 */
void
pbm_register_index_scan(Relation rel, double rows, double loops, double idx_corr,
						double rel_tuples, IndexScanDesc scandesc,
						ParallelIndexScanDesc pscan)
{
	const double exp_accesses = rows * loops;
	PbmIdxScan *stats;
	PbmIdxRel  *entry;
	double		accesses_per_block;
	BlockNumber nblocks;
	uint64		id;

	Assert(pbm_enabled);

	PBM_EV_BEGIN();

	/* not registered if disabled or if there will be too few accesses */
	if (!pbm_evict_use_idx_scan || exp_accesses < PBM_IDX_MIN_REGISTER_ACCESSES)
		return;

	/* only heap tables in shared buffers */
	if (rel->rd_rel->relam != HEAP_TABLE_AM_OID ||
		rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP)
		return;

	/*
	 * The original also registers when each block would be accessed less than
	 * once (PBM_IDX_MIN_BLOCK_ACCESSES), for the detection of trailing scans.
	 */
	nblocks = RelationGetNumberOfBlocks(rel);
	if (nblocks == 0)
		return;
	accesses_per_block = exp_accesses / nblocks;

	pbm_registry_reserve();

	stats = pbm_alloc_idxscan();
	if (stats == NULL)
	{
		pg_atomic_fetch_add_u64(&pbm->n_idxscan_overflow, 1);
		return;
	}

	id = pg_atomic_fetch_add_u64(&pbm->next_scan_id, 1);

	entry = pbm_idxrel_get_or_create(&rel->rd_locator);
	if (entry == NULL)
	{
		pbm_free_idxscan(stats);
		return;
	}

	stats->id = id;
	stats->plan_rows = rows;
	stats->plan_loops = loops;
	stats->nblocks = nblocks;
	stats->accesses_per_block = accesses_per_block;
	stats->correlation = idx_corr;
	stats->rel_tuples = rel_tuples;
	stats->rel_tuples_per_block = (rel_tuples <= 0. ? 1. : rel_tuples / nblocks);
	pbm_idxscan_zero_stats(stats);

	/* initial estimates */
	SpinLockInit(&stats->stats_lock);
	SpinLockInit(&stats->leading_scan_lock);
	stats->last_stats_update_count = 0;
	pg_atomic_init_u64(&stats->est_speed,
					   pbm_double_to_u64((double) pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_idx_speed))));
	stats->last_stats_update_t = pbm_now_ns();
	pg_atomic_init_u64(&stats->trailing_delay, PBM_NOT_REQUESTED);
	stats->leading_scan = NULL;
	stats->leading_scan_id = 0;
	stats->leading_scan_delay = PBM_NOT_REQUESTED;

	/* attach to the scan */
	pbm_registry_add(PBM_REG_IDX, stats, id);
	scandesc->pbm_stats = stats;
	if (pscan != NULL)
		pscan->pbm_stats = stats;

	/* EXP-08-PBM-VALIDADE: observation only */
	pbm_val_add(pscan != NULL ? PBMV_REG_IDX_PAR : PBMV_REG_IDX, 1);

	/* store the entry in the map */
	stats->rel_entry = entry;
	LWLockAcquire(&entry->lock, LW_EXCLUSIVE);
	dlist_push_head(&entry->dlist, &stats->dlist);
	LWLockRelease(&entry->lock);

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE IREG id=%" PRIu64 " rel=%u rows=%.17g loops=%.17g corr=%.17g tuples=%.17g nblocks=%u parallel=%d",
			 id, rel->rd_locator.relNumber, rows, loops, idx_corr, rel_tuples, nblocks, pscan != NULL);

	/* T1: the planner values as hexadecimal bits (exact) */
	PBM_EV("IR", "id=%" PRIu64 " rel=%u.%u.%u rows=%016" PRIx64 " loops=%016" PRIx64
		   " corr=%016" PRIx64 " tuples=%016" PRIx64 " nblocks=%u par=%d",
		   id, rel->rd_locator.spcOid, rel->rd_locator.dbOid, rel->rd_locator.relNumber,
		   pbm_double_to_u64(rows), pbm_double_to_u64(loops), pbm_double_to_u64(idx_corr),
		   pbm_double_to_u64(rel_tuples), nblocks, pscan != NULL);
}

/* Inform the leading scan that this one stops trailing it (original index_scan_unregister_leading_scan) */
static void
pbm_idx_unregister_leading_scan(PbmIdxScan *stats)
{
	SpinLockAcquire(&stats->leading_scan_lock);
	if (stats->leading_scan != NULL &&
		stats->leading_scan_id == stats->leading_scan->id &&
		stats->leading_scan_delay == pg_atomic_read_u64(&stats->leading_scan->trailing_delay))
	{
		pg_atomic_write_u64(&stats->leading_scan->trailing_delay, PBM_NOT_REQUESTED);
		stats->leading_scan = NULL;
		stats->leading_scan_delay = PBM_NOT_REQUESTED;
	}
	SpinLockRelease(&stats->leading_scan_lock);
}

/* Unregister an index scan (original PBM_UnregisterIndexScan) */
void
pbm_unregister_index_scan(IndexScanDesc scandesc)
{
	PbmIdxScan *stats = scandesc->pbm_stats;

	if (stats == NULL)
		return;

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE IUNREG id=%" PRIu64 " tuples=%" PRIu64,
			 stats->id, pg_atomic_read_u64(&stats->total_count));

	/* inform the leading scan if applicable */
	pbm_idx_unregister_leading_scan(stats);

	/* update the global speed estimate (a race only loses an update of an estimate) */
	{
		const double alpha = 0.85;
		double		old_est = (double) pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_idx_speed));
		double		est_speed = pbm_u64_to_double(pg_atomic_read_u64(&stats->est_speed));

		pg_atomic_write_u32(&pbm->initial_est_idx_speed,
							pbm_float_to_u32((float) (old_est * alpha + est_speed * (1.f - alpha))));
	}

	/* remove the stats from the relation's entry and free it */
	LWLockAcquire(&stats->rel_entry->lock, LW_EXCLUSIVE);
	dlist_delete(&stats->dlist);
	LWLockRelease(&stats->rel_entry->lock);

	scandesc->pbm_stats = NULL;
	pbm_registry_remove(stats, stats->id);
	{
		const uint64 ev_id = stats->id;

		pbm_free_idxscan(stats);
		PBM_EV("IU", "id=%" PRIu64, ev_id);	/* EXP-08-PBM-VALIDADE T1 */
	}
}

/* An aborted transaction left the entry registered: drop it (no speed update) */
void
pbm_idx_abort_cleanup(PbmIdxScan *stats, uint64 id)
{
	if (stats->id != id)
		return;

	pg_atomic_fetch_add_u64(&pbm->n_abort_cleanups, 1);
	pbm_val_add(PBMV_E1_IDX_CLEANUPS, 1);	/* EXP-08-PBM-VALIDADE */
	pbm_idx_unregister_leading_scan(stats);

	LWLockAcquire(&stats->rel_entry->lock, LW_EXCLUSIVE);
	dlist_delete(&stats->dlist);
	LWLockRelease(&stats->rel_entry->lock);

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE IUNREG id=%" PRIu64 " aborted", id);

	pbm_free_idxscan(stats);
	PBM_EV("UA", "id=%" PRIu64 " kind=idx", id);	/* EXP-08-PBM-VALIDADE T1 */
}

/*-------------------------------------------------------------------------
 * Markers on buffers: detection of trailing scans (5.5, 5.6)
 *-------------------------------------------------------------------------
 */

/* Check the markers of a buffer for a trailing scan (original check_trailing_scan) */
static void
pbm_check_trailing_scan(const PbmIdxMarker *old_mark, const PbmIdxMarker *new_mark)
{
	uint64		delta;

	/* it can only be trailing if it is the same specific tuple */
	if (old_mark->tuple != new_mark->tuple)
		return;

	/* the leading scan must not have ended or restarted */
	if (!((uint32) old_mark->entry->id == old_mark->scan_id &&
		  pg_atomic_read_u32(&old_mark->entry->loop_count) == old_mark->scan_loop_num))
		return;

	/* trailing scan detected: tell the leading scan about the delay */
	delta = new_mark->access_time - old_mark->access_time;
	pg_atomic_write_u64(&old_mark->entry->trailing_delay, delta);

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE TRAIL leader=%" PRIu64 " trailing=%" PRIu64 " delay=%" PRIu64,
			 old_mark->entry->id, new_mark->entry->id, delta);

	/* remember the leading scan to unregister later */
	SpinLockAcquire(&new_mark->entry->leading_scan_lock);
	new_mark->entry->leading_scan = old_mark->entry;
	new_mark->entry->leading_scan_id = old_mark->scan_id;
	new_mark->entry->leading_scan_delay = delta;
	SpinLockRelease(&new_mark->entry->leading_scan_lock);
}

/*
 * Write the marker of this scan on the heap buffer it just read, and check
 * whether it trails another scan (original index_scan_buf_marker).
 */
static void
pbm_index_scan_buf_marker(IndexScanDesc scandesc, PbmIdxScan *stats)
{
	Buffer		cur_buffer;
	BufferDesc *buf;
	PbmBufferMeta *meta;
	bool		has_empty_slot = false,
				has_same_idx = false;
	int			oldest_slot = 0;
	PbmIdxMarker new_mark,
				old_mark;
	PbmIdxMarker *m = NULL;
	uint64		now = pbm_now_ns();

	cur_buffer = ((IndexFetchHeapData *) scandesc->xs_heapfetch)->xs_cbuf;
	if (!BufferIsValid(cur_buffer) || BufferIsLocal(cur_buffer))
		return;

	buf = GetBufferDescriptor(cur_buffer - 1);
	meta = pbm_buffer_meta(buf);

	/* marker to write for this scan */
	new_mark.access_time = now;
	new_mark.entry = stats;
	new_mark.scan_id = (uint32) stats->id;
	new_mark.scan_loop_num = pg_atomic_read_u32(&stats->loop_count);
	new_mark.idx_rel_id = scandesc->indexRelation->rd_locator.relNumber;
	new_mark.tuple = ItemPointerGetOffsetNumber(&scandesc->xs_heaptid);

	memset(&old_mark, 0, sizeof(old_mark));
	SpinLockAcquire(&meta->idx_slock);

	/*
	 * Check for existing markers: are we following anything, and which slot
	 * do we write to?  Only one marker per index: if we see the same index we
	 * check and overwrite that one; otherwise overwrite an empty slot, or the
	 * oldest marker.
	 */
	for (int i = 0; i < PBM_IDX_NUM_MARKERS; ++i)
	{
		m = &meta->idx_markers[i];

		/* an empty slot (always at the end) */
		if (m->entry == NULL)
		{
			has_empty_slot = true;
			old_mark = *m;
			break;
		}

		/* a marker of the same index */
		if (m->idx_rel_id == new_mark.idx_rel_id)
		{
			has_same_idx = true;
			old_mark = *m;
			break;
		}

		/* otherwise the oldest marker is replaced */
		if (m->access_time < meta->idx_markers[oldest_slot].access_time)
			oldest_slot = i;
	}

	if (has_empty_slot || has_same_idx)
		*m = new_mark;
	else
		meta->idx_markers[oldest_slot] = new_mark;

	SpinLockRelease(&meta->idx_slock);

	/* the same index: is this scan trailing something? */
	if (has_same_idx)
		pbm_check_trailing_scan(&old_mark, &new_mark);

	/* if this scan is leading another one, mark the buffer */
	if (pg_atomic_read_u64(&stats->trailing_delay) != PBM_NOT_REQUESTED)
	{
		uint64		est_trailing_t = now + pg_atomic_read_u64(&stats->trailing_delay);
		uint64		cur_next_trailing_access = pg_atomic_read_u64(&meta->trailing_idx_next_access);

		/* not atomic as a whole: only an estimate */
		if (cur_next_trailing_access <= now || est_trailing_t < cur_next_trailing_access)
			pg_atomic_write_u64(&meta->trailing_idx_next_access, est_trailing_t);
	}
}

/*-------------------------------------------------------------------------
 * Progress
 *-------------------------------------------------------------------------
 */

/* The entry of the scan: from the shared descriptor if registered there, else the local one */
static PbmIdxScan *
pbm_idxscan_entry(IndexScanDesc scandesc, bool *is_leader_or_not_parallel)
{
	/* EXP-08-PBM-VALIDADE: N8, observation only */
	if (scandesc->parallel_scan != NULL)
		pbm_val_add(scandesc->parallel_scan->pbm_stats != NULL ?
					PBMV_N8_IDX_PAR_LOOKUP_OK : PBMV_N8_IDX_PAR_LOOKUP_NULL, 1);

	if (scandesc->parallel_scan != NULL && scandesc->parallel_scan->pbm_stats != NULL)
	{
		/* registered parallel scan */
		*is_leader_or_not_parallel = (scandesc->pbm_stats != NULL);
		return scandesc->parallel_scan->pbm_stats;
	}
	else if (scandesc->pbm_stats != NULL)
	{
		/* registered non-parallel scan */
		*is_leader_or_not_parallel = true;
		return scandesc->pbm_stats;
	}

	return NULL;
}

/*
 * The scan fetched a heap tuple: report progress (original
 * PBM_ReportIndexScanPosition).
 */
void
pbm_report_index_position(IndexScanDesc scandesc)
{
	PbmIdxScan *stats;
	uint64		cur_cnt;
	BlockNumber blk = ItemPointerGetBlockNumber(&scandesc->xs_heaptid);
	bool		is_leader_or_not_parallel;

	stats = pbm_idxscan_entry(scandesc, &is_leader_or_not_parallel);
	if (stats == NULL)
		return;

	PBM_EV_BEGIN();

	/* update the statistics of the scan */
	cur_cnt = pg_atomic_add_fetch_u64(&stats->total_count, 1);
	if (pbm_idx_scan_num_counts > 0)
		pg_atomic_fetch_add_u32(&stats->counts[blk % pbm_idx_scan_num_counts], 1);

	/* statistics for "sequential" index scans */
	if (is_leader_or_not_parallel)
	{
		BlockNumber prev = pg_atomic_exchange_u32(&stats->cur_blk, blk);

		if (pbm_idx_new_key(blk, prev))
		{
			BlockNumber prev_first;
			uint64		prev_count;
			uint64		prev_range;

			/* a new key: track the previous block range */
			pg_atomic_write_u32(&stats->max_blk_prev_key, prev);
			prev_first = pg_atomic_exchange_u32(&stats->first_blk_cur_key, blk);
			prev_range = pbm_idx_prev_range(prev, prev_first);
			prev_count = pg_atomic_exchange_u64(&stats->count_this_key, 0);

			if (prev_count > 4)
			{
				double		density = pbm_u64_to_double(pg_atomic_read_u64(&stats->tuple_density));

				density = pbm_idx_density(density, prev_count, prev_range);
				pg_atomic_write_u64(&stats->tuple_density, pbm_double_to_u64(density));
			}
		}
	}
	pg_atomic_fetch_add_u64(&stats->count_this_loop, 1);
	pg_atomic_fetch_add_u64(&stats->count_this_key, 1);

	/*
	 * Update the speed estimate every 512 tuples, and at tuples 10 and 100
	 * at the start of the scan.
	 */
	if (pbm_idx_speed_due(cur_cnt))
	{
		SpinLockAcquire(&stats->stats_lock);
		if (cur_cnt > stats->last_stats_update_count)
		{
			uint64		t = pbm_now_ns();
			uint64		t_elapsed = t - stats->last_stats_update_t;
			uint64		tuples_elapsed = cur_cnt - stats->last_stats_update_count;

			pg_atomic_write_u64(&stats->est_speed,
								pbm_double_to_u64(pbm_idx_speed(tuples_elapsed, t_elapsed)));
			stats->last_stats_update_count = cur_cnt;
			stats->last_stats_update_t = t;
		}
		SpinLockRelease(&stats->stats_lock);
	}

	/* trailing scans: write and check the marker on the buffer */
	if (stats->plan_rows >= PBM_TRAILING_IDX_MIN_ROWS)
		pbm_index_scan_buf_marker(scandesc, stats);

	/* EXP-08-PBM-VALIDADE T1 */
	if (unlikely(pbm_debug_events))
	{
		Buffer		cb = ((IndexFetchHeapData *) scandesc->xs_heapfetch)->xs_cbuf;

		pbm_ev_emit("IP", "id=%" PRIu64 " ld=%d blk=%u tup=%u buf=%d idx=%u",
					stats->id, is_leader_or_not_parallel, blk,
					(uint32) ItemPointerGetOffsetNumber(&scandesc->xs_heaptid),
					(BufferIsValid(cb) && !BufferIsLocal(cb)) ? (int) (cb - 1) : -1,
					scandesc->indexRelation->rd_locator.relNumber);
	}
}

/* The scan restarts (original PBM_ReportIndexScanRescan) */
void
pbm_report_index_rescan(IndexScanDesc scandesc)
{
	PbmIdxScan *stats;
	bool		dummy;

	stats = pbm_idxscan_entry(scandesc, &dummy);
	if (stats == NULL)
		return;

	pg_atomic_fetch_add_u32(&stats->loop_count, 1);
	pg_atomic_write_u64(&stats->count_this_loop, 0);
	pg_atomic_write_u64(&stats->trailing_delay, PBM_NOT_REQUESTED);
	pbm_idx_unregister_leading_scan(stats);
	/* sequential index scans */
	pg_atomic_write_u32(&stats->cur_blk, InvalidBlockNumber);
	pg_atomic_write_u32(&stats->max_blk_prev_key, InvalidBlockNumber);
	pg_atomic_write_u32(&stats->first_blk_cur_key, InvalidBlockNumber);

	PBM_EV("IC", "id=%" PRIu64, stats->id);	/* EXP-08-PBM-VALIDADE T1 */
}

/*-------------------------------------------------------------------------
 * Estimates
 *-------------------------------------------------------------------------
 */

/* "Rate" (1 / time between accesses) of a block for an uncorrelated index scan (original idx_scan_est_lambda) */
static double
pbm_idx_est_lambda(const PbmIdxSnap *entry)
{
	double		est_lambda;
	const double est_speed = entry->est_speed;	/* tuples / ns */

	if (pbm_idx_scan_num_counts > 0)
	{
		bool		sane;
		const uint64 nblocks = entry->nblocks;
		const uint64 cur_bucket_accesses = entry->bucket_count;
		const uint64 cur_total_accesses = entry->total_count;
		const uint64 blocks_in_bucket = nblocks / pbm_idx_scan_num_counts
			+ (entry->bucket_idx < (nblocks % pbm_idx_scan_num_counts) ? 1 : 0);
		double		est_cur_block_accesses;
		double		est_remaining_block_accesses;
		double		est_final_total_accesses;
		double		est_remaining_total_accesses;

		/* estimate the remaining accesses to the block */
		est_cur_block_accesses = (double) cur_bucket_accesses / (double) blocks_in_bucket;
		est_remaining_block_accesses = entry->accesses_per_block - (double) est_cur_block_accesses;

		/* estimate the total accesses remaining */
		est_final_total_accesses = entry->plan_rows * entry->plan_loops;
		est_remaining_total_accesses = est_final_total_accesses - (double) cur_total_accesses;

		sane = (est_remaining_total_accesses > 0) && (est_remaining_block_accesses > 0);

		if (sane)
		{
			/* accesses before this block is accessed again (units = tuples) */
			const double est_remaining_tuples_to_next_block_access =
				est_remaining_total_accesses / est_remaining_block_accesses;

			est_lambda = est_speed / est_remaining_tuples_to_next_block_access;
		}
		else
		{
			/* ignore the counts: use the overall average inter-access time */
			est_lambda = est_speed / (double) nblocks;
		}
	}
	else
		est_lambda = est_speed / entry->nblocks;

	return est_lambda;
}

/* When a "sequential index scan" will next reach the block (original idx_seq_next_access) */
static uint64
pbm_idx_seq_next_access(const BlockNumber blk, const PbmIdxSnap *entry)
{
	const BlockNumber idx_cur_blk = entry->cur_blk;
	const BlockNumber max_blk_prev_key = entry->max_blk_prev_key;
	const BlockNumber first_blk_cur_key = entry->first_blk_cur_key;
	const uint64 idx_count_this_loop = entry->count_this_loop;
	const uint64 idx_count_this_key = entry->count_this_key;
	double		tup_density = entry->tuple_density;
	const double rel_tuples_per_block = entry->rel_tuples_per_block;
	const double est_speed = entry->est_speed;

	/* the scan has not started: we know nothing about what it will do */
	if (idx_cur_blk == InvalidBlockNumber)
		return PBM_NOT_REQUESTED;

	/* before anything related to the current key: unlikely to be accessed again by this scan */
	if (blk < first_blk_cur_key)	/* includes first_blk_cur_key == InvalidBlockNumber */
		return PBM_NOT_REQUESTED;

	/* average # of tuples per block accessed for one key, if not estimated yet */
	if (tup_density == 0.)
	{
		if (idx_count_this_key > 4)
			tup_density = (double) idx_count_this_key / (idx_cur_blk - first_blk_cur_key);
		else
			tup_density = 5.;	/* not enough information: arbitrary guess */
	}

	if (first_blk_cur_key <= blk && blk < idx_cur_blk)
	{
		/* will not be accessed again by this key, but could be by the next one */
		BlockNumber blk_dist;

		/* high tuples/block for one key relative to the table: assume no wrap around */
		if (tup_density > 0.5 * rel_tuples_per_block)
			return PBM_NOT_REQUESTED;

		/* guess that the next key wraps around back to it */
		blk_dist = (blk - first_blk_cur_key) + (max_blk_prev_key - idx_cur_blk);

		return (uint64) ((tup_density * (double) blk_dist) / est_speed);
	}
	else if (idx_cur_blk <= blk && max_blk_prev_key == InvalidBlockNumber)
	{
		/*
		 * The block is ahead and we have not wrapped around yet, or never
		 * will because the scan is "sequential".
		 */
		BlockNumber blk_dist = (blk - idx_cur_blk);

		/* somewhere between the current rate and fully scanning every block in between */
		double		tups_direct = tup_density * (double) blk_dist;
		double		tups_slow = rel_tuples_per_block * (double) blk_dist;

		/* the average, unless this looks like a truly sequential scan */
		double		tups_guess = (tup_density * 0.5 > rel_tuples_per_block)
			? tups_slow
			: (tups_direct + tups_slow) / 2.;

		return (uint64) (tups_guess / est_speed);
	}
	else if (idx_cur_blk <= blk && blk <= max_blk_prev_key)
	{
		/* likely to be accessed again by this key */
		BlockNumber blk_dist = (blk - idx_cur_blk);

		return (uint64) ((tup_density * (double) blk_dist) / est_speed);
	}
	else
	{
		/* blk > max_blk_prev_key: not likely for this key, but maybe for later keys */
		double		dist_tups = 0.;

		/* from the current position to the previous max block at the current rate */
		if (max_blk_prev_key > idx_cur_blk)
			dist_tups += tup_density * (double) (max_blk_prev_key - idx_cur_blk);

		/*
		 * Then what is in between: the scan goes forwards and jumps back at
		 * every new key; with segments of about the same length, blocks
		 * between the previous first and max blocks are accessed half their
		 * tuples on average, and the over-count of the blocks between the
		 * previous max and 'blk' cancels it, so count all tuples of the
		 * blocks between the previous max and 'blk'.
		 */
		dist_tups += rel_tuples_per_block * (double) (blk - max_blk_prev_key);

		/* if the distance is too far the scan will not get that far (10% slack for bad estimates) */
		if ((double) idx_count_this_loop + dist_tups > entry->plan_rows * 1.1)
			return PBM_NOT_REQUESTED;

		return (uint64) (dist_tups / est_speed);
	}
}

/*
 * Time to the next access of a block by the registered index scans of its
 * relation (original BlockTimeToNextIndexAccess).  A time, not an instant.
 */
uint64
pbm_idx_time_to_next(PbmIdxRel *rel, BlockNumber blk, bool *requested, PbmTraceIdx *trace)
{
	const uint64 b_idx = pbm_idx_scan_num_counts > 0 ? blk % pbm_idx_scan_num_counts : blk;
	double		lambda = 0.;
	bool		has_lambda = false;
	uint64		seq_idx_next = PBM_NOT_REQUESTED;
	dlist_iter	it;

	*requested = false;

	if (trace != NULL)
		memset(trace, 0, offsetof(PbmTraceIdx, scans));

	/* ignored if disabled */
	if (!pbm_evict_use_idx_scan || rel == NULL)
		return PBM_NOT_REQUESTED;

	/* check all the index scans interested in the relation */
	LWLockAcquire(&rel->lock, LW_SHARED);
	dlist_foreach(it, &rel->dlist)
	{
		PbmIdxScan *e = dlist_container(PbmIdxScan, dlist, it.cur);
		PbmIdxSnap	sn;
		const PbmIdxSnap *entry = &sn;

		/* an initially small table that grew during the scan */
		if (blk >= e->nblocks)
			continue;

		/* read the fields the estimators use, once */
		sn.scan_id = e->id;
		sn.nblocks = e->nblocks;
		sn.correlation = e->correlation;
		sn.plan_rows = e->plan_rows;
		sn.plan_loops = e->plan_loops;
		sn.accesses_per_block = e->accesses_per_block;
		sn.rel_tuples_per_block = e->rel_tuples_per_block;
		sn.est_speed = pbm_u64_to_double(pg_atomic_read_u64(&e->est_speed));
		sn.cur_blk = pg_atomic_read_u32(&e->cur_blk);
		sn.max_blk_prev_key = pg_atomic_read_u32(&e->max_blk_prev_key);
		sn.first_blk_cur_key = pg_atomic_read_u32(&e->first_blk_cur_key);
		sn.count_this_loop = pg_atomic_read_u64(&e->count_this_loop);
		sn.count_this_key = pg_atomic_read_u64(&e->count_this_key);
		sn.tuple_density = pbm_u64_to_double(pg_atomic_read_u64(&e->tuple_density));
		sn.total_count = pg_atomic_read_u64(&e->total_count);
		sn.bucket_idx = b_idx;
		sn.bucket_count = (pbm_idx_scan_num_counts > 0 ? pg_atomic_read_u32(&e->counts[b_idx]) : 0);

		if (trace != NULL)
		{
			if (trace->nscans < PBM_TRACE_MAX_IDXSCANS)
				trace->scans[trace->nscans++] = sn;
			else
				trace->trunc = true;
		}

		/* high correlation: treat as sequential; otherwise assume a geometric distribution */
		if (entry->correlation > PBM_IDX_CORRELATION_LIMIT)
		{
			uint64		this_idx_next = pbm_idx_seq_next_access(blk, entry);

			if (this_idx_next != PBM_NOT_REQUESTED)
			{
				*requested = true;
				seq_idx_next = Min(seq_idx_next, this_idx_next);
			}
		}
		else
		{
			/*
			 * Geometric distribution: with several scans the rate of the
			 * minimum is the sum of the individual rates.
			 */
			lambda += pbm_idx_est_lambda(entry);
			has_lambda = true;
			*requested = true;
		}
	}
	LWLockRelease(&rel->lock);

	/* expected value of the geometric distribution is 1/lambda; also consider the sequential estimate */
	if (!*requested)
		return PBM_NOT_REQUESTED;
	else if (has_lambda)
		return Min((uint64) (1. / lambda), seq_idx_next);
	else
		return seq_idx_next;
}

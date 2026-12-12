/*-------------------------------------------------------------------------
 *
 * pbm_scan.c
 *	  Predictive Buffer Manager (PBM-sampling): sequential and bitmap scans
 *	  (5.3 of the plan).
 *
 * Registered scans are kept in the scan map; for every block group that a
 * scan will still read there is a PbmScanListElem in the scans list of the
 * group, with the distance ("blocks behind") of the group from the start of
 * the scan.  The estimate of the time to the next access of a group is the
 * minimum over the scans of the group.  The code follows the original
 * (pbm.c of commit 4c71828: PBM_RegisterSeqScan, PBM_UnregisterSeqScan,
 * internal_PBM_ReportSeqScanPosition, ScanTimeToNextConsumption,
 * BlockGroupTimeToNextConsumption), including its arithmetic.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_scan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/relscan.h"
#include "access/tableam.h"
#include "lib/stringinfo.h"
#include "nodes/tidbitmap.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "utils/rel.h"

/*-------------------------------------------------------------------------
 * Block group arithmetic
 *-------------------------------------------------------------------------
 */

static inline BlockNumber
pbm_num_block_groups(BlockNumber nblocks)
{
	return nblocks == 0 ? 0 : PBM_BLOCK_GROUP(nblocks - 1) + 1;
}

static inline BlockNumber
pbm_num_bg_segments(BlockNumber nblocks)
{
	return nblocks == 0 ? 0 : PBM_BG_SEGMENT(PBM_BLOCK_GROUP(nblocks - 1)) + 1;
}

/*-------------------------------------------------------------------------
 * Block group map: segments and iterators
 *-------------------------------------------------------------------------
 */

static void
pbm_bgit_init(PbmBgIterator *it, const RelFileLocator *rlocator, ForkNumber fork)
{
	memset(it, 0, sizeof(*it));
	it->rlocator = *rlocator;
	it->fork = fork;
}

static void
pbm_bgit_make_key(const PbmBgIterator *it, uint32 seg, PbmBgKey *key)
{
	memset(key, 0, sizeof(*key));
	key->rlocator = it->rlocator;
	key->fork = it->fork;
	key->seg = seg;
}

/* Advance to the next segment (the iterator must have its entry) */
static PbmBgSegment *
pbm_bgit_advance_one(PbmBgIterator *it)
{
	Assert(it->entry != NULL);
	it->entry = it->entry->seg_next;
	return it->entry;
}

/* Block group 'bg' of the relation, or NULL if it is not in the map */
static PbmBlockGroup *
pbm_bgit_advance_to(PbmBgIterator *it, BlockNumber bg)
{
	BlockNumber seg = PBM_BG_SEGMENT(bg);

	/* not looked up yet, or it would need to wrap around: look it up */
	if (it->entry == NULL || seg < it->entry->key.seg)
	{
		PbmBgKey	key;
		bool		found;

		pbm_bgit_make_key(it, seg, &key);
		LWLockAcquire(PbmBlocksLock, LW_SHARED);
		it->entry = hash_search(pbm_bg_map, &key, HASH_FIND, &found);
		LWLockRelease(PbmBlocksLock);

		Assert(found);
		if (!found)
			return NULL;
	}

	while (it->entry != NULL && it->entry->key.seg < seg)
		pbm_bgit_advance_one(it);

	if (it->entry == NULL)
		return NULL;
	return &it->entry->groups[bg % PBM_BG_SEG_SIZE];
}

/*
 * Make sure that every block group of the first 'nblocks' blocks of the
 * relation is in the map, and the segments are linked in order (original
 * RegisterInitBlockGroupEntries).  Returns the first segment, or NULL if the
 * map is full.
 */
static PbmBgSegment *
pbm_init_bg_segments(const RelFileLocator *rlocator, ForkNumber fork,
					 BlockNumber nblocks)
{
	PbmBgSegment *first = NULL;
	PbmBgSegment *prev = NULL;
	const BlockNumber nsegs = pbm_num_bg_segments(nblocks);
	PbmBgIterator it;
	bool		ok = true;

	pbm_bgit_init(&it, rlocator, fork);

	LWLockAcquire(PbmBlocksLock, LW_EXCLUSIVE);
	for (BlockNumber seg = 0; seg < nsegs; seg++)
	{
		PbmBgSegment *cur;
		PbmBgKey	key;
		bool		found;

		if (prev == NULL || prev->seg_next == NULL)
		{
			pbm_bgit_make_key(&it, seg, &key);
			cur = hash_search(pbm_bg_map, &key, HASH_ENTER_NULL, &found);
			if (cur == NULL)
			{
				ok = false;
				break;
			}

			if (!found)
			{
				cur->seg_next = NULL;
				cur->seg_prev = prev;
				for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
					pbm_init_block_group(&cur->groups[i]);
			}

			/*
			 * Link after initializing the groups, so that no one following
			 * the links sees an uninitialized segment.
			 */
			if (prev != NULL)
			{
				Assert(prev->seg_next == NULL);
				prev->seg_next = cur;
				cur->seg_prev = prev;
			}
			else
				first = cur;
		}
		else
			cur = prev->seg_next;

		prev = cur;
	}
	LWLockRelease(PbmBlocksLock);

	return ok ? first : NULL;
}

/*-------------------------------------------------------------------------
 * Removing scans from block groups
 *-------------------------------------------------------------------------
 */

/* Remove the scan from the list of the group; true if it was there */
static bool
pbm_bg_delete_scan(PbmScan *scan, PbmBlockGroup *bg)
{
	slist_mutable_iter iter;

	SpinLockAcquire(&bg->scan_lock);
	slist_foreach_modify(iter, &bg->scans_list)
	{
		PbmScanListElem *elem = slist_container(PbmScanListElem, snode, iter.cur);

		if (elem->scan == scan)
		{
			slist_delete_current(&iter);
			if (pbm_janus_on())	/* EXP-20 */
				pg_atomic_fetch_sub_u32(&bg->nscans, 1);
			SpinLockRelease(&bg->scan_lock);
			pbm_free_scan_elem(elem);
			return true;
		}
	}
	SpinLockRelease(&bg->scan_lock);
	return false;
}

/* Remove the scan from the block groups [lo, hi) (original remove_seq_scan_from_block_range) */
static void
pbm_remove_scan_range(PbmBgIterator *it, PbmScan *scan, uint32 lo, uint32 hi)
{
	uint32		bgnum;
	uint32		i;
	PbmBgSegment *seg;

	if (lo == hi)
		return;
	Assert(lo < hi);

	if (pbm_bgit_advance_to(it, lo) == NULL)
		return;
	seg = it->entry;

	bgnum = lo;
	i = bgnum % PBM_BG_SEG_SIZE;
	for (; seg != NULL && bgnum < hi; seg = pbm_bgit_advance_one(it))
	{
		for (; i < PBM_BG_SEG_SIZE && bgnum < hi; ++i, ++bgnum)
		{
			PbmBlockGroup *bg = &seg->groups[i];

			if (pbm_bg_delete_scan(scan, bg))
				pg_atomic_write_u64(&bg->est_invalid_at, 0);
		}
		i = 0;
	}

	if (bgnum < hi)
		elog(WARNING, "PBM: did not reach the end of the block group range: expected %u, got %u",
			 hi, bgnum);
}

/* The same for a range that wraps around the end of the relation if lo > hi */
static void
pbm_remove_scan_range_circular(PbmBgIterator *it, PbmScan *scan, uint32 lo, uint32 hi)
{
	const BlockNumber nblocks = scan->nblocks;

	if (nblocks == 0)
		return;

	if (lo <= hi)
		pbm_remove_scan_range(it, scan, lo, hi);
	else
	{
		BlockNumber upper = PBM_BLOCK_GROUP(nblocks - 1) + 1;

		pbm_remove_scan_range(it, scan, lo, upper);
		pbm_remove_scan_range(it, scan, 0, hi);
	}
}

#ifdef USE_ASSERT_CHECKING
/* The scan must not be in any block group of its relation any more */
static void
pbm_assert_scan_unregistered(PbmScan *scan)
{
	PbmBgIterator it;
	PbmBgSegment *seg;
	BlockNumber bgnum = 0;
	const BlockNumber ngroups = pbm_num_block_groups(scan->nblocks);

	pbm_bgit_init(&it, &scan->rlocator, scan->fork);
	if (ngroups == 0 || pbm_bgit_advance_to(&it, 0) == NULL)
		return;
	for (seg = it.entry; seg != NULL && bgnum < ngroups; seg = pbm_bgit_advance_one(&it))
	{
		for (int i = 0; i < PBM_BG_SEG_SIZE && bgnum < ngroups; i++, bgnum++)
		{
			PbmBlockGroup *bg = &seg->groups[i];
			slist_iter	iter;

			SpinLockAcquire(&bg->scan_lock);
			slist_foreach(iter, &bg->scans_list)
			{
				PbmScanListElem *elem = slist_container(PbmScanListElem, snode, iter.cur);

				Assert(elem->scan != scan);
			}
			SpinLockRelease(&bg->scan_lock);
		}
	}
}
#endif

/*-------------------------------------------------------------------------
 * Registration
 *-------------------------------------------------------------------------
 */

/*
 * Remove the bitmap scan from the groups of its vector from the current one
 * up to (excluding) group 'bg_hi'; returns the new current index (original
 * remove_bitmap_scan_from_block_range).
 */
static int
pbm_remove_bitmap_groups(PbmLocalScan *local, uint32 bg_hi)
{
	int			i;

	for (i = local->bm_idx; i < local->bm_len && bg_hi > local->bm_groups[i].group; ++i)
	{
		PbmBlockGroup *bg = pbm_bgit_advance_to(&local->bg_it, local->bm_groups[i].group);

		if (bg != NULL && pbm_bg_delete_scan(local->scan, bg))
			pg_atomic_write_u64(&bg->est_invalid_at, 0);
	}

	local->bm_idx = i;
	return i;
}

/* Distance of block group 'bgnum' from the start of the scan, in blocks (original InitSeqScanStatsEntry) */
static BlockNumber
pbm_blocks_behind(BlockNumber startblock, BlockNumber nblocks, BlockNumber bgnum)
{
	const BlockNumber first_block_in_group = PBM_GROUP_TO_FIRST_BLOCK(bgnum);

	if (first_block_in_group >= startblock)
		return first_block_in_group - startblock;

	/*
	 * Circular scans: we get back to the start "before" the start block.  If
	 * this is the group of the start block (and it does not start in its
	 * first block) it is both at the start and at the end; it counts as the
	 * end.
	 */
	return first_block_in_group + nblocks - startblock;
}

/*
 * Common part of the registration: create the scan entry and add the scan to
 * every block group it will read.  Returns the entry, or NULL (the scan stays
 * unregistered) for small tables and when a PBM pool is exhausted.
 */
static PbmScan *
pbm_register_common(Relation rel, BlockNumber startblock, BlockNumber nblocks,
					bool is_parallel, uint32 nworkers, PbmLocalScan *local)
{
	const BlockNumber ngroups = pbm_num_block_groups(nblocks);
	PbmScan    *scan;
	PbmBgSegment *first_seg;
	BlockNumber bgnum = 0;
	PbmScanStats stats;

	Assert(pbm_enabled);
	Assert(local->scan == NULL);
	Assert(startblock != InvalidBlockNumber);

	/* not worth it for small tables; temporary tables are not in shared buffers */
	if (ngroups <= 1 || rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP)
		return NULL;

	/* room to remember the registration, before anything is registered */
	pbm_registry_reserve();

	if (!pbm_reserve_scan_elems(ngroups))
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		return NULL;
	}

	scan = pbm_alloc_scan();
	if (scan == NULL)
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		pbm_unreserve_scan_elems(ngroups);
		return NULL;
	}

	scan->rlocator = rel->rd_locator;
	scan->fork = MAIN_FORKNUM;
	scan->start_block = startblock;
	scan->nblocks = nblocks;
	scan->is_parallel = is_parallel;
	scan->nworkers = nworkers;
	scan->chunk_size = 0;
	pg_atomic_write_u64(&scan->nalloced, 0);
	stats.blocks_scanned = 0;
	stats.est_speed = pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_speed));
	pbm_scan_stats_write(scan, stats);

	first_seg = pbm_init_bg_segments(&scan->rlocator, scan->fork, nblocks);
	if (first_seg == NULL)
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		pbm_free_scan(scan);
		pbm_unreserve_scan_elems(ngroups);
		return NULL;
	}

	/* add the scan to every block group it will read */
	for (PbmBgSegment *seg = first_seg; bgnum < ngroups; seg = seg->seg_next)
	{
		Assert(seg != NULL);

		for (int i = 0; i < PBM_BG_SEG_SIZE && bgnum < ngroups; ++bgnum, ++i)
		{
			PbmBlockGroup *bg = &seg->groups[i];
			PbmScanListElem *elem = pbm_alloc_scan_elem();

			elem->scan = scan;
			elem->blocks_behind = pbm_blocks_behind(startblock, nblocks, bgnum);

			SpinLockAcquire(&bg->scan_lock);
			slist_push_head(&bg->scans_list, &elem->snode);
			if (pbm_janus_on())	/* EXP-20 */
				pg_atomic_fetch_add_u32(&bg->nscans, 1);
			SpinLockRelease(&bg->scan_lock);

			/* invalidate the cached next access estimate */
			pg_atomic_write_u64(&bg->est_invalid_at, 0);
		}
	}

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE REG id=%" PRIu64 " rel=%u start=%u nblocks=%u parallel=%d nworkers=%u",
			 scan->id, scan->rlocator.relNumber, startblock, nblocks, is_parallel, nworkers);

	/* the scan remembers its entry and its position */
	pbm_registry_add(PBM_REG_SCAN, scan, scan->id);
	local->scan = scan;
	local->last_report_time = pbm_now_ns();
	local->last_pos = startblock;
	local->wrapped = false;
	pbm_bgit_init(&local->bg_it, &scan->rlocator, scan->fork);
	local->bg_it.entry = first_seg;

	return scan;
}

/*
 * Register a sequential scan of the main fork of 'rel' that starts at
 * 'startblock' and covers 'nblocks' blocks (original PBM_RegisterSeqScan,
 * non-parallel part).
 */
void
pbm_register_seq_scan(Relation rel, BlockNumber startblock, BlockNumber nblocks,
					  PbmLocalScan *local)
{
	PbmScan    *sc;

	PBM_EV_BEGIN();
	sc = pbm_register_common(rel, startblock, nblocks, false, 0, local);
	if (sc != NULL)
	{
		pbm_val_add(PBMV_REG_SEQ, 1);	/* EXP-08-PBM-VALIDADE */
		PBM_EV("SR", "id=%" PRIu64 " rel=%u.%u.%u start=%u nblocks=%u par=0 nw=0",
			   sc->id, sc->rlocator.spcOid, sc->rlocator.dbOid, sc->rlocator.relNumber,
			   startblock, nblocks);
	}
}

/*
 * Register a parallel sequential scan, called by the leader after the shared
 * scan descriptor is initialized (original PBM_RegisterSeqScan with a
 * parallel context).  The start block is fixed now, which the first
 * participant would do anyway.
 */
void
pbm_register_parallel_seq_scan(Relation rel, struct ParallelBlockTableScanDescData *pbscan,
							   int nworkers, PbmLocalScan *local)
{
	ParallelBlockTableScanWorkerData tmp;
	PbmScan    *scan;

	/* no range limits for the scans we know */
	if (pbscan->phs_numblock != InvalidBlockNumber)
		return;

	PBM_EV_BEGIN();

	/* EXP-08-PBM-VALIDADE: C3 (a), the original registers with the start block unset */
	if (pbscan->phs_startblock == InvalidBlockNumber)
		pbm_val_add(PBMV_C3_PAR_STARTBLOCK_UNSET, 1);

	table_block_parallelscan_startblock_init(rel, &tmp, pbscan,
											 InvalidBlockNumber, InvalidBlockNumber);

	scan = pbm_register_common(rel, pbscan->phs_startblock, pbscan->phs_nblocks,
							   true, nworkers + 1, local);
	if (scan == NULL)
		return;

	/* EXP-08-PBM-VALIDADE: C3 (b), the original does not zero these on a rescan */
	pbm_val_add(PBMV_C3_PAR_REGS, 1);
	pbm_val_add(PBMV_REG_PAR_SEQ, 1);
	if (pg_atomic_read_u32(&pbscan->pbm_nscanned) != 0 || pbscan->pbm_est_scan_speed != 0.0f)
		pbm_val_add(PBMV_C3_PAR_RESET_NONZERO, 1);

	/* a new scan: the progress and the speed start from zero */
	pg_atomic_write_u32(&pbscan->pbm_nscanned, 0);
	pbscan->pbm_est_scan_speed = 0.0f;
	pbscan->pbm_scan_id = scan->id;
	pbscan->pbm_scan = scan;

	PBM_EV("SR", "id=%" PRIu64 " rel=%u.%u.%u start=%u nblocks=%u par=1 nw=%u",
		   scan->id, scan->rlocator.spcOid, scan->rlocator.dbOid, scan->rlocator.relNumber,
		   pbscan->phs_startblock, pbscan->phs_nblocks, nworkers + 1);
}

/*
 * The scan is done (or restarted): remove it from the block groups it did
 * not pass yet, and from the scan map (original PBM_UnregisterSeqScan).
 */
void
pbm_unregister_scan(PbmLocalScan *local)
{
	PbmScan    *scan = local->scan;
	BlockNumber upper;
	BlockNumber end;
	PbmScanStats stats;
	uint64		ev_id;
	bool		ev_bm;
	bool		ev_c7 = false;

	if (scan == NULL)
		return;

	ev_id = scan->id;			/* EXP-08-PBM-VALIDADE T1 */
	ev_bm = (local->bm_groups != NULL);

	upper = (scan->nblocks > 0 ? PBM_BLOCK_GROUP(scan->nblocks - 1) + 1 : 0);
	end = (scan->start_block == 0 ? upper : PBM_BLOCK_GROUP(scan->start_block));

	if (local->bm_groups != NULL)
	{
		/* bitmap scan: the groups of the bitmap that were not passed yet */
		pbm_remove_bitmap_groups(local, PG_UINT32_MAX);
		pfree(local->bm_groups);
		local->bm_groups = NULL;
		local->bm_len = 0;
		local->bm_idx = 0;
	}
	else if (!scan->is_parallel)
	{
		pbm_val_add(PBMV_C7_SEQ_UNREGS, 1);	/* EXP-08-PBM-VALIDADE */

		/* everything before last_pos was removed when the scan passed it */
		if (scan->nblocks > 0)
		{
			const BlockNumber start = PBM_BLOCK_GROUP(local->last_pos);

			/*
			 * A scan that started in the middle of the table (synchronized
			 * scan) and has not left its first block group has start == end
			 * and would remove nothing, although its whole range is still
			 * registered (the original leaves these entries behind).  Only
			 * once it wrapped around is start == end "done".
			 */
			if (start == end && end != upper && !local->wrapped)
			{
				pbm_val_add(PBMV_C7_MIDTABLE_NOWRAP, 1);	/* EXP-08-PBM-VALIDADE: C7 acts */
					ev_c7 = true;
				pbm_remove_scan_range(&local->bg_it, scan, 0, upper);
			}
			else
				pbm_remove_scan_range_circular(&local->bg_it, scan, start, end);
		}
	}
	else if (upper > 0)
	{
		/*
		 * Parallel scan: the participants removed the groups they passed.
		 * Unlike the original, which starts after the last block the leader
		 * saw allocated, sweep every group so that nothing is left if the
		 * workers stopped early.
		 */
		pbm_remove_scan_range(&local->bg_it, scan, 0, upper);
	}

#ifdef USE_ASSERT_CHECKING
	pbm_assert_scan_unregistered(scan);
#endif

	/* update the initial speed of new scans with this scan's speed */
	stats = pbm_scan_stats_read(scan);
	LWLockAcquire(PbmScansLock, LW_EXCLUSIVE);
	if (stats.blocks_scanned > (1 << PBM_BLOCK_GROUP_SHIFT))
	{
		const float alpha = 0.85f;
		float		old_est = pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_speed));

		pg_atomic_write_u32(&pbm->initial_est_speed,
							pbm_float_to_u32(old_est * alpha + stats.est_speed * (1.f - alpha)));
	}
	LWLockRelease(PbmScansLock);

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE UNREG id=%" PRIu64 " scanned=%u", scan->id, stats.blocks_scanned);

	pbm_registry_remove(scan, scan->id);
	{
		const bool	ev_par = scan->is_parallel;

		pbm_free_scan(scan);
		local->scan = NULL;
		PBM_EV("UN", "id=%" PRIu64 " bm=%d par=%d c7=%d ck_is=%08x", ev_id, ev_bm, ev_par, ev_c7,
			   pg_atomic_read_u32(&pbm->initial_est_speed));
	}
}

/*
 * The transaction (or subtransaction) that registered the scan aborted
 * without ending it.  The local state of the scan may be gone, so remove the
 * scan from every block group of its relation and free its entry.  'id'
 * tells if the entry is still the same one.
 */
void
pbm_scan_abort_cleanup(PbmScan *scan, uint64 id)
{
	BlockNumber upper;

	if (scan->id != id)
		return;

	pg_atomic_fetch_add_u64(&pbm->n_abort_cleanups, 1);
	pbm_val_add(PBMV_E1_SCAN_CLEANUPS, 1);	/* EXP-08-PBM-VALIDADE */
	upper = (scan->nblocks > 0 ? PBM_BLOCK_GROUP(scan->nblocks - 1) + 1 : 0);
	if (upper > 0)
	{
		PbmBgIterator it;

		pbm_bgit_init(&it, &scan->rlocator, scan->fork);
		pbm_remove_scan_range(&it, scan, 0, upper);
	}

#ifdef USE_ASSERT_CHECKING
	pbm_assert_scan_unregistered(scan);
#endif

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE UNREG id=%" PRIu64 " aborted", id);

	pbm_free_scan(scan);
	PBM_EV("UA", "id=%" PRIu64 " kind=scan", id);	/* EXP-08-PBM-VALIDADE T1 */
}

/*
 * The scan consumed block 'pos', which is in a new block group (original
 * internal_PBM_ReportSeqScanPosition).
 */
void
pbm_report_seq_position_internal(PbmLocalScan *local, BlockNumber pos)
{
	PbmScan    *scan = local->scan;
	const BlockNumber prev_group = PBM_BLOCK_GROUP(local->last_pos);
	const BlockNumber cur_group = PBM_BLOCK_GROUP(pos);
	uint64		cur_time;
	uint64		elapsed;
	BlockNumber blocks;
	PbmScanStats stats;

	Assert(pos != InvalidBlockNumber);
	Assert(scan != NULL);

	PBM_EV_BEGIN();
	cur_time = pbm_now_ns();
	elapsed = cur_time - local->last_report_time;
	blocks = pbm_seq_blocks_since(pos, local->last_pos, scan->nblocks, &local->wrapped);
	local->last_report_time = cur_time;
	local->last_pos = pos;

	/* speed of the last interval only, no smoothing (as the original) */
	stats = pbm_scan_stats_read(scan);
	stats.blocks_scanned += blocks;
	stats.est_speed = pbm_scan_speed(blocks, elapsed);
	pbm_scan_stats_write(scan, stats);

	/* remove the scan from the block groups [prev_group, cur_group) */
	if (cur_group != prev_group)
		pbm_remove_scan_range_circular(&local->bg_it, scan, prev_group, cur_group);

	/* EXP-08-PBM-VALIDADE T1: ck_* = values after the event, checked at once by the replay */
	PBM_EV("SP", "id=%" PRIu64 " pos=%u ck_bs=%u ck_sp=%08x", scan->id, pos,
		   pbm_scan_stats_read(scan).blocks_scanned,
		   pbm_float_to_u32(pbm_scan_stats_read(scan).est_speed));
}

/*
 * A participant of a parallel scan consumed its first block 'pos' (original
 * PBM_InitParallelSeqScan).
 */
void
pbm_parallel_participant_init(PbmLocalScan *local,
							  struct ParallelBlockTableScanDescData *pbscan,
							  ParallelBlockTableScanWorkerData *pw, BlockNumber pos)
{
	PbmScan    *scan = pbscan->pbm_scan;

	/* the registration is gone (scan finished or restarted) */
	if (scan == NULL || scan->id != pbscan->pbm_scan_id)
		return;

	PBM_EV_BEGIN();
	pw->pbm_last_reported_pos = pos;
	pw->pbm_last_report_time = pbm_now_ns();
	pw->pbm_scanned_since_last_report = 0;
	pw->pbm_inited = true;

	/* everyone needs its own block group iterator */
	pbm_bgit_init(&local->bg_it, &scan->rlocator, scan->fork);

	/* the leader remembers the chunk size */
	if (local->scan != NULL)
		scan->chunk_size = pw->phsw_chunk_size;

	PBM_EV("PI", "id=%" PRIu64 " pos=%u ld=%d cs=%u", scan->id, pos, local->scan != NULL,
		   pw->phsw_chunk_size);
}

/*
 * A participant moved from block 'cur_page' to 'new_page' (InvalidBlockNumber
 * at the end of its share); the caller filtered out the uninteresting moves
 * (original internal_PBM_ParallelWorker_ReportSeqScanPosition).
 */
void
pbm_parallel_report_internal(PbmLocalScan *local,
							 struct ParallelBlockTableScanDescData *pbscan,
							 ParallelBlockTableScanWorkerData *pw,
							 BlockNumber cur_page, BlockNumber new_page)
{
	PbmScan    *scan = pbscan->pbm_scan;
	const bool	is_leader = (local->scan != NULL);
	BlockNumber nblocks;
	BlockNumber last_reported;
	BlockNumber blocks_elapsed;
	uint32		lo,
				hi;
	uint64		cur_time;
	float		delta_speed;
	bool		speed_changed;

	if (scan == NULL || scan->id != pbscan->pbm_scan_id)
		return;

	nblocks = scan->nblocks;

	PBM_EV_BEGIN();
	cur_time = pbm_now_ns();

	/* update the participant's data and decide about its speed */
	speed_changed = pbm_par_worker_report(&pw->pbm_last_reported_pos,
										  &pw->pbm_scanned_since_last_report,
										  &pw->pbm_last_report_time,
										  &pw->pbm_worker_speed,
										  cur_time, new_page,
										  &last_reported, &blocks_elapsed,
										  &delta_speed);

	/* total number of blocks scanned so far */
	pg_atomic_fetch_add_u32(&pbscan->pbm_nscanned, blocks_elapsed);

	if (speed_changed)
	{
		/* the overall speed is the sum of the participants' */
		SpinLockAcquire(&pbscan->pbm_speed_lk);
		pbscan->pbm_est_scan_speed += delta_speed;
		SpinLockRelease(&pbscan->pbm_speed_lk);
	}

	/* the leader also publishes the statistics of the scan */
	if (is_leader)
	{
		uint64		nalloced = pg_atomic_read_u64(&pbscan->phs_nallocated);
		PbmScanStats stats;

		stats.blocks_scanned = pg_atomic_read_u32(&pbscan->pbm_nscanned);
		stats.est_speed = pbm_par_leader_speed(pbscan->pbm_est_scan_speed,
											   pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_speed)));
		pbm_scan_stats_write(scan, stats);

		pg_atomic_write_u64(&scan->nalloced, nalloced);
		scan->chunk_size = pw->phsw_chunk_size;
	}

	/*
	 * Remove the scan from the block groups passed: blocks
	 * [last_reported, cur_page].
	 */
	pbm_par_removal_range(last_reported, cur_page, nblocks, &lo, &hi);

	pbm_remove_scan_range_circular(&local->bg_it, scan, lo, hi);

	PBM_EV("PP", "id=%" PRIu64 " cur=%u new=%u ld=%d nal=%" PRIu64 " cs=%u ck_bs=%u ck_sp=%08x",
		   scan->id, cur_page, new_page, is_leader, pg_atomic_read_u64(&pbscan->phs_nallocated),
		   pw->phsw_chunk_size, pbm_scan_stats_read(scan).blocks_scanned,
		   pbm_float_to_u32(pbm_scan_stats_read(scan).est_speed));
}

/*-------------------------------------------------------------------------
 * Bitmap scans
 *-------------------------------------------------------------------------
 */

/*
 * Register a bitmap scan of 'rel' (original PBM_RegisterBitmapScan).  The
 * block groups that the scan will visit, and the number of blocks in each,
 * are counted with an iterator of our own (for a parallel scan a second
 * shared iterator state, with its own position).  An empty bitmap is not
 * registered.
 */
void
pbm_register_bitmap_scan(Relation rel, TIDBitmap *tbm, dsa_area *dsa, bool parallel,
						 PbmLocalScan *local)
{
	const BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
	TBMIterator it;
	TBMIterateResult res;
	PbmBmGroup *vec;
	int			len = 0;
	int			cap = 4;
	BlockNumber prev_bg = InvalidBlockNumber;
	PbmScan    *scan;
	PbmBgSegment *seg;
	PbmScanStats stats;
	uint32		cnt;

	Assert(pbm_enabled);
	Assert(local->scan == NULL);

	if (rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP || nblocks == 0)
		return;

	PBM_EV_BEGIN();

	pbm_registry_reserve();

	if (parallel)
		it = tbm_begin_iterate(tbm, dsa, tbm_prepare_shared_iterate(tbm));
	else
		it = tbm_begin_iterate(tbm, NULL, InvalidDsaPointer);

	vec = palloc(sizeof(PbmBmGroup) * cap);
	while (tbm_iterate(&it, &res))
	{
		BlockNumber bg = PBM_BLOCK_GROUP(res.blockno);

		if (bg != prev_bg)
		{
			if (len >= cap)
			{
				cap *= 2;
				vec = repalloc(vec, sizeof(PbmBmGroup) * cap);
			}
			vec[len].group = bg;
			vec[len].nblocks = 1;
			len++;
			prev_bg = bg;
		}
		else
			vec[len - 1].nblocks++;
	}
	tbm_end_iterate(&it);

	/* nothing will be scanned, or a block beyond the relation (it grew): do not register */
	if (len == 0 || vec[len - 1].group >= pbm_num_block_groups(nblocks))
	{
		pfree(vec);
		return;
	}

	if (!pbm_reserve_scan_elems(len))
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		pfree(vec);
		return;
	}

	scan = pbm_alloc_scan();
	if (scan == NULL)
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		pbm_unreserve_scan_elems(len);
		pfree(vec);
		return;
	}

	scan->rlocator = rel->rd_locator;
	scan->fork = MAIN_FORKNUM;
	scan->start_block = 0;
	scan->nblocks = nblocks;
	scan->is_parallel = false;
	scan->nworkers = 0;
	scan->chunk_size = 0;
	pg_atomic_write_u64(&scan->nalloced, 0);
	stats.blocks_scanned = 0;
	stats.est_speed = pbm_u32_to_float(pg_atomic_read_u32(&pbm->initial_est_speed));
	pbm_scan_stats_write(scan, stats);

	seg = pbm_init_bg_segments(&scan->rlocator, scan->fork, nblocks);
	if (seg == NULL)
	{
		pg_atomic_fetch_add_u64(&pbm->n_scan_overflow, 1);
		pbm_free_scan(scan);
		pbm_unreserve_scan_elems(len);
		pfree(vec);
		return;
	}

	pbm_bgit_init(&local->bg_it, &scan->rlocator, scan->fork);
	local->bg_it.entry = seg;

	/* add the scan to each block group of the bitmap; "blocks behind" is the running total */
	cnt = 0;
	for (int i = 0; i < len; ++i)
	{
		const BlockNumber group_seg = PBM_BG_SEGMENT(vec[i].group);
		PbmBlockGroup *bg;
		PbmScanListElem *elem;

		while (seg->key.seg < group_seg)
			seg = seg->seg_next;

		bg = &seg->groups[vec[i].group % PBM_BG_SEG_SIZE];
		elem = pbm_alloc_scan_elem();
		elem->scan = scan;
		elem->blocks_behind = cnt;

		SpinLockAcquire(&bg->scan_lock);
		slist_push_head(&bg->scans_list, &elem->snode);
		if (pbm_janus_on())		/* EXP-20 */
			pg_atomic_fetch_add_u32(&bg->nscans, 1);
		SpinLockRelease(&bg->scan_lock);
		pg_atomic_write_u64(&bg->est_invalid_at, 0);

		cnt += vec[i].nblocks;
	}

	if (pbm_debug_trace)
		elog(LOG, "PBMTRACE REG id=%" PRIu64 " rel=%u start=0 nblocks=%u bitmap_groups=%d",
			 scan->id, scan->rlocator.relNumber, nblocks, len);

	pbm_registry_add(PBM_REG_SCAN, scan, scan->id);
	local->scan = scan;
	local->last_pos = 0;
	local->last_report_time = pbm_now_ns();
	local->bm_groups = vec;
	local->bm_len = len;
	local->bm_idx = 0;

	pbm_val_add(PBMV_REG_BITMAP, 1);	/* EXP-08-PBM-VALIDADE */

	if (unlikely(pbm_debug_events))
	{
		StringInfoData vb;

		initStringInfo(&vb);
		for (int i = 0; i < len; i++)
			appendStringInfo(&vb, "%s%u:%u", i ? "," : "", vec[i].group, vec[i].nblocks);
		pbm_ev_emit("BR", "id=%" PRIu64 " rel=%u.%u.%u nblocks=%u len=%d v=%s",
					scan->id, scan->rlocator.spcOid, scan->rlocator.dbOid, scan->rlocator.relNumber,
					nblocks, len, vb.data);
		pfree(vb.data);
	}
}

/*
 * The bitmap scan consumed block 'pos', in a new block group (original
 * internal_PBM_ReportBitmapScanPosition).
 */
void
pbm_report_bitmap_position_internal(PbmLocalScan *local, BlockNumber pos)
{
	PbmScan    *scan = local->scan;
	const BlockNumber bg = PBM_BLOCK_GROUP(pos);
	int			i = local->bm_idx;
	uint32		cnt = 0;
	uint64		cur_time;
	uint64		elapsed;
	PbmScanStats stats;

	Assert(scan != NULL);

	/* still in the first group of the bitmap: nothing has been passed yet */
	if (pbm_bitmap_nothing_passed(local->bm_groups, local->bm_len, bg))
		return;

	PBM_EV_BEGIN();
	cur_time = pbm_now_ns();
	elapsed = cur_time - local->last_report_time;

	/* number of blocks that have been passed */
	i = pbm_bitmap_passed(local->bm_groups, local->bm_len, i, bg, &cnt);

	stats = pbm_scan_stats_read(scan);
	stats.blocks_scanned += cnt;
	stats.est_speed = pbm_scan_speed(cnt, elapsed);
	pbm_scan_stats_write(scan, stats);

	local->last_report_time = cur_time;
	local->last_pos = pos;

	/* remove the scan from the groups passed */
	pbm_remove_bitmap_groups(local, bg);

	PBM_EV("BP", "id=%" PRIu64 " pos=%u ck_bs=%u ck_sp=%08x", scan->id, pos,
		   pbm_scan_stats_read(scan).blocks_scanned,
		   pbm_float_to_u32(pbm_scan_stats_read(scan).est_speed));
}

/*-------------------------------------------------------------------------
 * Estimate
 *-------------------------------------------------------------------------
 */

/*
 * Time until the scan reaches the block group of the list element (original
 * ScanTimeToNextConsumption).  Note that the original shifts the distance,
 * stored in blocks, by the block group shift once more here; we keep it
 * unless pbm_fix_scan_shift is on (EXP-16).
 */
static uint64
pbm_scan_time_to_next(const PbmScanListElem *elem, PbmTraceScan *tr)
{
	PbmScan    *s = elem->scan;
	/* EXP-16: pbm_fix_scan_shift drops the second shift (the value is already in blocks) */
	const BlockNumber blocks_behind = pbm_fix_scan_shift ? elem->blocks_behind :
		PBM_GROUP_TO_FIRST_BLOCK(elem->blocks_behind);
	BlockNumber blocks_remaining;
	PbmScanStats stats;
	long		res;
	uint64		nalloced = pg_atomic_read_u64(&s->nalloced);

	stats = pbm_scan_stats_read(s);

	if (!s->is_parallel || blocks_behind >= nalloced || s->chunk_size == 0)
	{
		/*
		 * Non-parallel scans, and parallel scans whose block group was not
		 * yet allocated to a worker: use the progress of the whole scan.
		 */
		if (blocks_behind < stats.blocks_scanned)
			blocks_remaining = 0;
		else
			blocks_remaining = blocks_behind - stats.blocks_scanned;

		res = (long) ((float) blocks_remaining / stats.est_speed);
	}
	else
	{
		/*
		 * Parallel scan, block group within an allocated chunk: guess that
		 * the worker is half way through the chunk and goes at the average
		 * speed of the workers.
		 */
		uint32		chunk_size = s->chunk_size;
		uint32		nworkers = s->nworkers;
		float		worker_speed;
		uint32		n_alloced_past = nalloced - blocks_behind;
		uint32		n_chunks_passed = n_alloced_past / chunk_size;
		uint32		chunk_start_behind = nalloced - chunk_size * (n_chunks_passed + 1);
		uint32		blks_since_chunk_start = blocks_behind - chunk_start_behind;

		blocks_remaining = blks_since_chunk_start / 2;
		worker_speed = stats.est_speed / (float) nworkers;
		res = (long) ((float) blocks_remaining / worker_speed);
	}

	if (tr != NULL)
	{
		tr->scan_id = s->id;
		tr->blocks_behind = elem->blocks_behind;
		tr->is_parallel = s->is_parallel;
		tr->nblocks = s->nblocks;
		tr->start_block = s->start_block;
		tr->nworkers = s->nworkers;
		tr->chunk_size = s->chunk_size;
		tr->nalloced = nalloced;
		tr->blocks_scanned = stats.blocks_scanned;
		tr->est_speed = stats.est_speed;
		tr->t = (uint64) res;
	}

	return (uint64) res;
}

/*
 * Time to the next access of a block group by the registered scans (original
 * BlockGroupTimeToNextConsumption).  The result is a time, not an instant;
 * *requested tells whether any scan wants the group.
 */
uint64
pbm_bg_time_to_next(PbmBlockGroup *bg, bool *requested, uint64 now, PbmTraceBg *trace)
{
	uint64		min_next_access = PBM_NOT_REQUESTED;
	slist_iter	iter;
	uint64		invalid_at;
	uint64		next_access;

	Assert(bg != NULL);

	*requested = false;

	/* a recent enough cached estimate is used directly */
	invalid_at = pg_atomic_read_u64(&bg->est_invalid_at);
	next_access = pg_atomic_read_u64(&bg->est_next_access);
	if (trace != NULL)
	{
		memset(trace, 0, offsetof(PbmTraceBg, scans));
		trace->invalid_at_in = invalid_at;
		trace->next_access_in = next_access;
	}
	if (now <= invalid_at)
	{
		if (trace != NULL)
			trace->cached = true;
		*requested = (next_access != PBM_NOT_REQUESTED);
		if (next_access <= now)
			return 1;
		return next_access - now;
	}

	SpinLockAcquire(&bg->scan_lock);

	/* not requested if there are no scans */
	if (slist_is_empty(&bg->scans_list))
	{
		SpinLockRelease(&bg->scan_lock);
		if (trace != NULL)
			trace->empty = true;
		return PBM_NOT_REQUESTED;
	}

	slist_foreach(iter, &bg->scans_list)
	{
		PbmScanListElem *elem = slist_container(PbmScanListElem, snode, iter.cur);
		PbmTraceScan *te = NULL;
		uint64		t;

		if (trace != NULL)
		{
			if (trace->nscans < PBM_TRACE_MAX_SCANS)
				te = &trace->scans[trace->nscans++];
			else
				trace->trunc = true;
		}
		t = pbm_scan_time_to_next(elem, te);

		if (t != PBM_NOT_REQUESTED && t < min_next_access)
		{
			min_next_access = t;
			*requested = true;
		}
	}
	SpinLockRelease(&bg->scan_lock);

	if (!*requested)
	{
		min_next_access = PBM_NOT_REQUESTED;
		pg_atomic_write_u64(&bg->est_next_access, PBM_NOT_REQUESTED);
	}
	else
		pg_atomic_write_u64(&bg->est_next_access, now + min_next_access);

	pg_atomic_write_u64(&bg->est_invalid_at, now + pbm_bg_naest_max_age_ns);

	if (trace != NULL)
	{
		trace->next_access_out = *requested ? now + min_next_access : PBM_NOT_REQUESTED;
		trace->invalid_at_out = now + pbm_bg_naest_max_age_ns;
	}

	return min_next_access;
}

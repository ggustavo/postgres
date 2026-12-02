/*-------------------------------------------------------------------------
 *
 * pbm_orig_report.h
 *	  Type adapters for pbm_orig_report.c (position reports of the original
 *	  for parallel sequential, bitmap and index scans) and for the unit test
 *	  of pbm_unit.c: the structures of the original (relscan.h, execnodes.h,
 *	  pbm_minimal.h, commit 4c71828) reduced to the fields that the copied
 *	  functions use, with the C11 atomics replaced by plain fields (nothing
 *	  runs concurrently here; atomic_exchange() works on plain objects with
 *	  GCC).  No logic of the original is changed.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_ORIG_REPORT_H
#define PBM_ORIG_REPORT_H

#include <stdatomic.h>


/* heap tuple identifier: only the block number is used (itemptr.h needs the backend's Datum) */
typedef struct ItemPointerData
{
	BlockNumber blkid;
	uint16		posid;
} ItemPointerData;
#define ItemPointerGetBlockNumber(p) ((p)->blkid)

#define BLOCK_GROUP(block) ((block) >> PBM_BLOCK_GROUP_SHIFT)
#define PBM_TRAILING_IDX_MIN_ROWS 128
#define pg_atomic_read_u64(p) (*(p))
typedef uint64 pg_atomic_uint64;

/* the shared state of the original; only the initial speed is read */
typedef struct PbmOrigShared
{
	float		initial_est_speed;
} PbmOrigShared;
extern PbmOrigShared *pbm;

/* ---- clock and stubs (pbm_orig_report.c) ---- */
extern unsigned long report_now_ns;
extern int	report_bg_removed;
extern uint32 report_lo;
extern uint32 report_hi;

/* ---- block group iterator and bitmap scan state (pbm_minimal.h) ---- */
typedef struct pbm_bg_iterator
{
	int			dummy;
} pbm_bg_iterator;

struct bg_ct_pair
{
	uint32		block_group;
	uint16		blk_cnt;
};

typedef struct bgcnt_vec
{
	int			len;
	int			cap;
	struct bg_ct_pair *items;
} bgcnt_vec;

struct PBM_LocalBitmapScanState
{
	unsigned long last_report_time;
	uint32		last_pos;
	bgcnt_vec	block_groups;
	int			vec_idx;
	pbm_bg_iterator bg_it;
};

struct BitmapHeapScanState
{
	ScanId		scanId;
	ScanHashEntry *pbmSharedScanData;
	struct PBM_LocalBitmapScanState pbmLocalScanData;
};

/* ---- parallel sequential scans (relscan.h, heapam.h) ---- */
typedef struct ParallelBlockTableScanWorkerData
{
	uint64		phsw_nallocated;
	uint32		phsw_chunk_remaining;
	uint32		phsw_chunk_size;
	BlockNumber pbm_last_reported_pos;
	BlockNumber pbm_scanned_since_last_report;
	unsigned long pbm_last_report_time;
	float		pbm_worker_speed;
} ParallelBlockTableScanWorkerData;

struct ParallelBlockTableScanDescData
{
	pg_atomic_uint64 phs_nallocated;
	ScanHashEntry *pbmSharedScanData;
	_Atomic(uint32) pbm_nscanned;
	slock_t		pbm_speed_lk;
	float		pbm_est_scan_speed;
};

struct HeapScanDescData
{
	ParallelBlockTableScanWorkerData *rs_parallelworkerdata;
	ScanHashEntry *pbmSharedScanData;
	struct
	{
		pbm_bg_iterator bg_it;
	}			pbmLocalScanStats;
};

/* ---- index scans (relscan.h) ---- */
struct ParallelIndexScanDescData
{
	IndexScanStatsEntry *pbm_stats;
};

struct IndexScanDescData
{
	ItemPointerData xs_heaptid;
	struct ParallelIndexScanDescData *parallel_scan;
	IndexScanStatsEntry *pbm_stats;
};

/* ---- stubs the copied functions call (pbm_orig_report.c) ---- */
extern BlockGroupData *bgit_advance_to(pbm_bg_iterator *it, BlockNumber bg);
extern bool block_group_delete_scan(ScanId id, BlockGroupData *data);
extern void remove_seq_scan_from_range_circular(pbm_bg_iterator *bg_it, const ScanHashEntry *scan_entry, uint32 lo, uint32 hi);
extern void index_scan_buf_marker(struct IndexScanDescData *scandesc, IndexScanStatsEntry *stats);

/* ---- the copied functions ---- */
extern void internal_PBM_ParallelWorker_ReportSeqScanPosition(struct HeapScanDescData *scan, ParallelBlockTableScanDesc pbscan,
															   BlockNumber cur_page, BlockNumber new_page);
extern void internal_PBM_ReportBitmapScanPosition(struct BitmapHeapScanState *const scan, const BlockNumber pos);
extern int	remove_bitmap_scan_from_block_range(const ScanId id, struct PBM_LocalBitmapScanState *const scan_state,
												const BlockNumber bg_hi);
extern void PBM_ReportIndexScanPosition(struct IndexScanDescData *scandesc);

#endif							/* PBM_ORIG_REPORT_H */

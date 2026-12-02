/*-------------------------------------------------------------------------
 *
 * pbm.h
 *	  Predictive Buffer Manager (PBM-sampling), public interface.
 *
 * This is a port of the PBM-sampling buffer replacement policy of Vanderkooy
 * (2023) / Khalaji et al. (PVLDB 18(13), 2025), original code at
 * github.com/TheoVanderkooy/postgres-pbm (branch pbm_part4, PostgreSQL 14.3).
 * It is a baseline for research, controlled by the pbm_* GUCs.  With
 * pbm_enabled = off nothing here changes the behavior of the CLOCK policy.
 *
 * src/include/storage/pbm.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_H
#define PBM_H

#include "c.h"

#include "common/relpath.h"
#include "storage/block.h"
#include "storage/relfilelocator.h"
#include "utils/relcache.h"

/* Maximum number of samples (and of victims) of one eviction round */
#define PBM_EVICT_MAX_SAMPLES 256

/* Block groups: 2^PBM_BLOCK_GROUP_SHIFT blocks (128 blocks = 1 MiB) */
#define PBM_BLOCK_GROUP_SHIFT 7

/* GUC variables */
extern PGDLLIMPORT bool pbm_enabled;
extern PGDLLIMPORT int pbm_evict_num_samples;
extern PGDLLIMPORT int pbm_evict_num_victims;
extern PGDLLIMPORT double pbm_bg_naest_max_age_s;
extern PGDLLIMPORT bool pbm_evict_whole_group;
extern PGDLLIMPORT bool pbm_evict_use_freq;
extern PGDLLIMPORT bool pbm_evict_use_idx_scan;
extern PGDLLIMPORT int pbm_idx_scan_num_counts;
extern PGDLLIMPORT bool pbm_lru_if_not_requested;
extern PGDLLIMPORT bool pbm_fix_trailing_units;
extern PGDLLIMPORT bool pbm_empty_stack;
extern PGDLLIMPORT int pbm_max_scans;
extern PGDLLIMPORT int pbm_max_bg_segments;
extern PGDLLIMPORT int pbm_max_idx_rels;
extern PGDLLIMPORT int pbm_max_concurrent_idx_scans;
extern PGDLLIMPORT bool pbm_debug_trace;

/* Derived from pbm_bg_naest_max_age_s by the GUC assign hook */
extern PGDLLIMPORT uint64 pbm_bg_naest_max_age_ns;

extern void assign_pbm_bg_naest_max_age(double newval, void *extra);

struct BufferDesc;

/*
 * Hooks of the buffer manager.  They must only be called for shared buffers
 * (never RELPERSISTENCE_TEMP) and only when pbm_enabled is on.
 *
 * pbm_on_new_buffer: a shared buffer got a new tag (BufferAlloc,
 *		ExtendBufferedRelShared); the caller holds a pin and the buffer
 *		mapping partition lock, and the buffer header lock is NOT held.
 * pbm_on_evict: the tag of a buffer is about to be cleared; the caller holds
 *		the buffer header lock.
 * pbm_on_access: a backend pinned the buffer for a block (hit or miss).
 */
extern void pbm_on_new_buffer(struct BufferDesc *buf);
extern void pbm_on_evict(struct BufferDesc *buf);
extern void pbm_on_access(struct BufferDesc *buf);

/*
 * pbm_empty_push: the buffer has no page and no pin (collision of BufferAlloc
 *		or ExtendBufferedRelShared, InvalidateBuffer); remember it so that
 *		pbm_get_victim() uses it first (the free list of the original).  Does
 *		nothing without pbm_empty_stack.  No buffer lock may be held.
 */
extern void pbm_empty_push(struct BufferDesc *buf);

/* Victim choice for StrategyGetBuffer() when pbm_enabled (pbm_evict.c) */
extern struct BufferDesc *pbm_get_victim(uint64 *buf_state);

/*
 * Scans.  The shared state lives in the PBM scan map; the scan descriptor of
 * the access method only keeps a PbmLocalScan (all NULL/zero when the scan is
 * not registered, which is always the case when pbm_enabled is off).
 */
struct PbmScan;
struct PbmBgSegment;

/* Cursor over the block group segments of one relation fork */
typedef struct PbmBgIterator
{
	RelFileLocator rlocator;
	ForkNumber	fork;
	uint32		seg;
	struct PbmBgSegment *entry;
} PbmBgIterator;

/* Bitmap scans: block groups the bitmap will visit, with the number of blocks in each */
typedef struct PbmBmGroup
{
	uint32		group;
	uint32		nblocks;
} PbmBmGroup;

typedef struct PbmLocalScan
{
	struct PbmScan *scan;		/* NULL = not registered */
	uint64		last_report_time;
	BlockNumber last_pos;
	bool		wrapped;		/* the scan went around to the start of the table */
	PbmBgIterator bg_it;

	/* bitmap scans only: the groups of the bitmap and the current one */
	PbmBmGroup *bm_groups;
	int			bm_len;
	int			bm_idx;
} PbmLocalScan;

/* Sequential scans of heap tables (pbm_scan.c) */
extern void pbm_register_seq_scan(Relation rel, BlockNumber startblock,
								  BlockNumber nblocks, PbmLocalScan *local);
struct ParallelBlockTableScanDescData;
struct ParallelBlockTableScanWorkerData;
extern void pbm_register_parallel_seq_scan(Relation rel,
										   struct ParallelBlockTableScanDescData *pbscan,
										   int nworkers, PbmLocalScan *local);
extern void pbm_parallel_participant_init(PbmLocalScan *local,
										  struct ParallelBlockTableScanDescData *pbscan,
										  struct ParallelBlockTableScanWorkerData *pw,
										  BlockNumber pos);
extern void pbm_parallel_report_internal(PbmLocalScan *local,
										 struct ParallelBlockTableScanDescData *pbscan,
										 struct ParallelBlockTableScanWorkerData *pw,
										 BlockNumber cur_page, BlockNumber new_page);
struct IndexScanDescData;
struct ParallelIndexScanDescData;
extern void pbm_register_index_scan(Relation rel, double rows, double loops,
									double idx_corr, double rel_tuples,
									struct IndexScanDescData *scandesc,
									struct ParallelIndexScanDescData *pscan);
extern void pbm_unregister_index_scan(struct IndexScanDescData *scandesc);
extern void pbm_report_index_position(struct IndexScanDescData *scandesc);
extern void pbm_report_index_rescan(struct IndexScanDescData *scandesc);

struct TIDBitmap;
struct dsa_area;
extern void pbm_register_bitmap_scan(Relation rel, struct TIDBitmap *tbm,
									 struct dsa_area *dsa, bool parallel,
									 PbmLocalScan *local);
extern void pbm_report_bitmap_position_internal(PbmLocalScan *local, BlockNumber pos);
extern void pbm_unregister_scan(PbmLocalScan *local);
extern void pbm_report_seq_position_internal(PbmLocalScan *local, BlockNumber pos);

/*
 * The scan consumed block 'pos': report only when it entered a new block
 * group (original PBM_ReportSeqScanPosition).
 */
static inline void
pbm_report_seq_position(PbmLocalScan *local, BlockNumber pos)
{
	if (local->scan == NULL)
		return;
	if ((pos >> PBM_BLOCK_GROUP_SHIFT) == (local->last_pos >> PBM_BLOCK_GROUP_SHIFT))
		return;
	pbm_report_seq_position_internal(local, pos);
}

/*
 * The bitmap scan consumed block 'pos': report only when it entered a new
 * block group (original PBM_ReportBitmapScanPosition).
 */
static inline void
pbm_report_bitmap_position(PbmLocalScan *local, BlockNumber pos)
{
	if (local->scan == NULL)
		return;
	if ((pos >> PBM_BLOCK_GROUP_SHIFT) == (local->last_pos >> PBM_BLOCK_GROUP_SHIFT))
		return;
	pbm_report_bitmap_position_internal(local, pos);
}

#endif							/* PBM_H */

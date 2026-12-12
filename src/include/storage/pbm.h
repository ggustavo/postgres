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
#include "storage/pbm_update.h"
#include "storage/relfilelocator.h"
#include "utils/relcache.h"

/* Maximum number of samples (and of victims) of one eviction round */
#define PBM_EVICT_MAX_SAMPLES 256

/* Block groups: 2^PBM_BLOCK_GROUP_SHIFT blocks (128 blocks = 1 MiB) */
#define PBM_BLOCK_GROUP_SHIFT 7

/* Largest candidate window of the JANUS point region (EXP-20) */
#define PBM_JANUS_MAX_WINDOW 64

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
extern PGDLLIMPORT bool pbm_fix_scan_shift;	/* EXP-16 */
extern PGDLLIMPORT bool pbm_group_freq;	/* EXP-16 */
extern PGDLLIMPORT int pbm_group_freq_half_life_s;	/* EXP-16 */
extern PGDLLIMPORT bool pbm_empty_stack;
extern PGDLLIMPORT bool pbm_janus;	/* EXP-20 */
extern PGDLLIMPORT bool pbm_janus_demote;
extern PGDLLIMPORT int pbm_janus_window;
extern PGDLLIMPORT bool pbm_janus_dirty_defer;
extern PGDLLIMPORT int pbm_janus_target_pct;
extern PGDLLIMPORT bool pbm_janus_adapt;
extern PGDLLIMPORT bool pbm_janus_bgw_align;
extern PGDLLIMPORT double pbm_janus_scan_weight;
extern PGDLLIMPORT int pbm_max_scans;
extern PGDLLIMPORT int pbm_max_bg_segments;
extern PGDLLIMPORT int pbm_max_idx_rels;
extern PGDLLIMPORT int pbm_max_concurrent_idx_scans;
extern PGDLLIMPORT bool pbm_debug_trace;
extern PGDLLIMPORT bool pbm_debug_events;
extern PGDLLIMPORT int pbm_debug_events_every;
extern PGDLLIMPORT bool pbm_debug_autopsy;	/* EXP-15, test version only */
extern PGDLLIMPORT uint8 pbm_aut_last_miss;	/* EXP-18 */
extern PGDLLIMPORT char *pbm_debug_trace_dir;	/* EXP-17, test version only */

/* pbm.c: EXP-17 access trace, one 24-byte record per PinBufferForBlock call */
struct SMgrRelationData;
extern void pbm_trace_access(const struct SMgrRelationData *smgr, int forkNum,
							 uint32 blockNum, bool found, bool has_strategy);

/* pbm_autopsy.c: read-miss hook (called from BufferAlloc only) */
struct buftag;
extern void pbm_autopsy_miss(const struct buftag *tag);

/* Derived from pbm_bg_naest_max_age_s by the GUC assign hook */
extern PGDLLIMPORT uint64 pbm_bg_naest_max_age_ns;

extern void assign_pbm_bg_naest_max_age(double newval, void *extra);

/*
 * EXP-08-PBM-VALIDADE (test version only, never part of the baseline):
 * counters that only observe.  They change no decision of the PBM.  They are
 * read with pbm_validade_stats().  Updated only when pbm_enabled is on.
 */
typedef enum PbmValId
{
	PBMV_E1_SCAN_CLEANUPS,		/* E1: seq/bitmap scans dropped by an aborted transaction */
	PBMV_E1_IDX_CLEANUPS,		/* E1: index scans dropped by an aborted transaction */
	PBMV_C7_SEQ_UNREGS,			/* non-parallel scans unregistered (seq and bitmap included) */
	PBMV_C7_MIDTABLE_NOWRAP,	/* C7: started mid-table, did not leave the first group: whole range removed */
	PBMV_C3_PAR_REGS,			/* C3: parallel seq scans registered */
	PBMV_C3_PAR_STARTBLOCK_UNSET,	/* C3(a): start block still unset at registration (the original registers it unset) */
	PBMV_C3_PAR_RESET_NONZERO,	/* C3(b): progress or speed of an earlier run was not zero at registration */
	PBMV_N8_IDX_PAR_INIT,		/* N8: index_parallelscan_initialize() calls (pbm_stats zeroed) */
	PBMV_N8_IDX_PAR_LOOKUP_NULL,	/* N8: parallel index report where the leader did not register (original: uninitialized pointer) */
	PBMV_N8_IDX_PAR_LOOKUP_OK,	/* parallel index reports with the entry registered */
	PBMV_REG_SEQ,
	PBMV_REG_PAR_SEQ,
	PBMV_REG_BITMAP,
	PBMV_REG_IDX,
	PBMV_REG_IDX_PAR,
	PBMV_TR_ROUNDS,				/* eviction rounds by sampling */
	PBMV_TR_SAMPLES,			/* samples evaluated (valid page) */
	PBMV_TR_SAMPLES_TRAILING,	/* samples that take the trailing branch */
	PBMV_TR_SAMPLES_TRAILING_CHANGED,	/* ... and the trailing value lowered the estimate or made it "requested" */
	PBMV_TR_ROUNDS_TRAILING,	/* rounds with at least one trailing sample */
	PBMV_EMPTY_ALLOC_COLLISION,	/* empty buffer origin: BufferAlloc collision */
	PBMV_EMPTY_EXTEND_COLLISION,	/* ExtendBufferedRelShared collision */
	PBMV_EMPTY_INVALIDATE,		/* InvalidateBuffer */
	PBMV_EMPTY_START,			/* buffers empty at start */
	PBMV_NCOUNTERS
} PbmValId;

/*
 * T3: distance in blocks from the head of the read-ahead (the farthest block
 * pinned) to (a) the block the scan consumed and (b) the position the scan
 * reported; (c) the depth: number of blocks the read stream holds ahead of the
 * consumed one, counted in blocks of the stream (not in table distance, which
 * parallel scans inflate by jumping to the next chunk).  Histograms of 21 log2 buckets (bucket 0: d = 0; bucket k: d in
 * [2^(k-1), 2^k - 1]; bucket 20: d >= 2^19), plus n, sum, max, neg (head
 * behind the reference, not counted) and inv (no head: the stream already
 * reached the end of the scan, not counted).  Kinds: serial seq, parallel seq,
 * bitmap.
 */
#define PBMV_T3_KINDS 3
#define PBMV_T3_NBUCKETS 21
#define PBMV_T3_STRIDE (PBMV_T3_NBUCKETS + 5)
#define PBMV_T3_N		PBMV_T3_NBUCKETS
#define PBMV_T3_SUM		(PBMV_T3_NBUCKETS + 1)
#define PBMV_T3_MAX		(PBMV_T3_NBUCKETS + 2)
#define PBMV_T3_NEG		(PBMV_T3_NBUCKETS + 3)
#define PBMV_T3_INV		(PBMV_T3_NBUCKETS + 4)
#define PBMV_T3_REFS 3			/* consumed block, reported position, depth in stream blocks */
#define PBMV_T3_TOTAL	(PBMV_T3_KINDS * PBMV_T3_REFS * PBMV_T3_STRIDE)

extern void pbm_val_add(PbmValId id, uint64 n);
extern void pbm_val_t3(int kind, BlockNumber head, BlockNumber consumed,
					   BlockNumber reported, BlockNumber nblocks, uint32 depth);

/*
 * EXP-08-PBM-VALIDADE, T1 (test version only): with pbm_debug_events on, every
 * input of the PBM that changes its state is written, in order, to
 * $PGDATA/pbm_events.txt (one line per event), and every pbm_debug_events_every
 * events the whole state of the PBM is written in a canonical text form.  The
 * program test_pbm_state replays the events on the original code and compares
 * the states.  Nothing here changes a decision of the PBM.
 */
extern void pbm_ev_begin(void);
extern void pbm_ev_note_time(uint64 t);
extern void pbm_ev_emit(const char *kind, const char *fmt,...) pg_attribute_printf(2, 3);
#define PBM_EV_BEGIN() \
	do { if (unlikely(pbm_debug_events)) pbm_ev_begin(); } while (0)
#define PBM_EV(kind, ...) \
	do { if (unlikely(pbm_debug_events)) pbm_ev_emit((kind), __VA_ARGS__); } while (0)

struct BufferDesc;

/*
 * EXP-20 JANUS (pbm_janus.c): the buffer pool is split in a scan region (S),
 * handled by the PBM rule, and a point region (P).  janus_is_s[buf_id] = 1
 * marks the pages of S; the vector exists only when pbm_janus_on().
 */
static inline bool
pbm_janus_on(void)
{
	return pbm_enabled && pbm_janus;
}

extern PGDLLIMPORT uint8 *janus_is_s;

/* a shared buffer was found in the pool (the caller holds a pin) */
extern void pbm_janus_on_hit(struct BufferDesc *buf);

/*
 * Hooks of the buffer manager.  They must only be called for shared buffers
 * (never RELPERSISTENCE_TEMP) and only when pbm_enabled is on.
 *
 * pbm_on_new_buffer: a shared buffer got a new tag (BufferAlloc,
 *		ExtendBufferedRelShared, which passes is_extend); the caller holds a pin and the buffer
 *		mapping partition lock, and the buffer header lock is NOT held.
 * pbm_on_evict: the tag of a buffer is about to be cleared; the caller holds
 *		the buffer header lock.
 * pbm_on_access: a backend pinned the buffer for a block (hit or miss).
 */
extern void pbm_on_new_buffer(struct BufferDesc *buf, bool is_extend);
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

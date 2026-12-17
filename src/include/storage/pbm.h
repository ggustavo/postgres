/*-------------------------------------------------------------------------
 *
 * pbm.h
 *	  Predictive Buffer Manager (PBM-sampling), public interface.
 *
 * This is a port of the PBM-sampling buffer replacement policy of Vanderkooy
 * (2023) / Khalaji et al. (PVLDB 18(13), 2025), original code at
 * github.com/TheoVanderkooy/postgres-pbm (branch pbm_part4, PostgreSQL 14.3).
 * The policy is always on and its configuration is fixed (the defaults of
 * the original); only the sizes of the shared structures are GUCs.
 *
 * src/include/storage/pbm.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_H
#define PBM_H

#include "c.h"

#include "common/relpath.h"
#include "port/atomics.h"
#include "storage/block.h"
#include "storage/pbm_update.h"
#include "storage/relfilelocator.h"
#include "utils/relcache.h"

/* PBM_BLOCK_GROUP_SHIFT (block group size) comes from pbm_update.h */

/* GUC variables */
extern PGDLLIMPORT int pbm_max_scans;
extern PGDLLIMPORT int pbm_max_bg_segments;
extern PGDLLIMPORT int pbm_max_idx_rels;
extern PGDLLIMPORT int pbm_max_concurrent_idx_scans;

struct BufferDesc;
struct buftag;

/*
 * Hooks of the buffer manager.  They must only be called for shared buffers
 * (never RELPERSISTENCE_TEMP).
 *
 * pbm_on_new_buffer: a shared buffer got a new tag (BufferAlloc, with what
 *		pbm_janus_before_load() said of the page, and ExtendBufferedRelShared,
 *		with NULL); the caller holds a pin and the buffer mapping partition
 *		lock, and the buffer header lock is NOT held.
 * pbm_on_evict: the tag of a buffer is about to be cleared; the caller holds
 *		the buffer header lock.
 * pbm_on_access: a backend pinned a page of the scan region for a block (hit
 *		or miss).
 */
typedef struct PbmLoad
{
	struct PbmBlockGroup *group;	/* block group, NULL if the map is full */
	bool		to_scan;		/* goes to the scan region of JANUS */
	bool		private_ring;	/* stays in the buffer ring of its strategy */
	bool		p_return;		/* evicted from the point region not long ago */
} PbmLoad;

extern void pbm_on_new_buffer(struct BufferDesc *buf, const PbmLoad *load);
extern void pbm_on_evict(struct BufferDesc *buf);
extern void pbm_on_access(struct BufferDesc *buf);

/*
 * pbm_empty_push: the buffer has no page and no pin (collision of BufferAlloc
 *		or ExtendBufferedRelShared, InvalidateBuffer); remember it so that
 *		pbm_get_victim() uses it first (the free list of the original).  No
 *		buffer lock may be held.
 */
extern void pbm_empty_push(struct BufferDesc *buf);

/* Victim choice for StrategyGetBuffer() (pbm_evict.c) */
extern struct BufferDesc *pbm_get_victim(uint64 *buf_state);

/*
 * JANUS (pbm_janus.c): the buffer pool is split in a scan region (S), handled
 * by the PBM-G rule, and a point region (P), handled by a CLOCK that prefers
 * the pages seen once.
 * janus_is_s[buf_id] != 0 marks the pages of S (pbm_janus_is_s()).
 *
 * pbm_janus_on_hit: a shared buffer was found in the pool (pin held).
 * pbm_janus_before_load: a page is about to be read (BufferAlloc, no lock
 * held); fills 'load'.  io_context is the IOContext of the read.
 * pbm_janus_on_victim: a page is evicted (InvalidateVictimBuffer, header lock).
 * pbm_janus_walk_init, pbm_janus_next_victim: the next victims of the point
 * region, for BgBufferSync(); they change nothing but the PbmJanusWalk.
 * pbm_janus_log_state: one LOG line with the learned weights (checkpoint).
 */
extern PGDLLIMPORT pg_atomic_uint32 *janus_is_s;

/* Region of a buffer: read without a lock, hence atomic (see pbm_janus.c) */
static inline bool
pbm_janus_is_s(int buf_id)
{
	return pg_atomic_read_u32(&janus_is_s[buf_id]) != 0;
}

static inline void
pbm_janus_set_s(int buf_id, bool is_s)
{
	pg_atomic_write_u32(&janus_is_s[buf_id], is_s ? 1 : 0);
}

extern void pbm_janus_on_hit(struct BufferDesc *buf);
extern void pbm_janus_before_load(PbmLoad *load, const struct buftag *tag,
								  uint32 hashcode, int io_context);
extern void pbm_janus_on_victim(struct BufferDesc *buf, uint32 hashcode);
extern void pbm_janus_log_state(void);

/* Rehearsal of the hand of the point region */
typedef struct PbmJanusWalk
{
	int			next;			/* next buffer to look at */
	int			left;			/* positions left in the turn */
	uint64		count;			/* admissions to P at the start */
	int			best;			/* reused page of highest score, -1 = none */
	int64		best_score;
	int			nreused;		/* reused pages and positions since the last */
	int			npos;			/* victim */
} PbmJanusWalk;

extern void pbm_janus_walk_init(PbmJanusWalk *walk, int start);
extern int	pbm_janus_next_victim(PbmJanusWalk *walk, bool *in_scan);

/*
 * Scans.  The shared state lives in the PBM scan map; the scan descriptor of
 * the access method only keeps a PbmLocalScan (all NULL/zero when the scan is
 * not registered).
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

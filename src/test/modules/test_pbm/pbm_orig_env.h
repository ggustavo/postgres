/*-------------------------------------------------------------------------
 *
 * pbm_orig_env.h
 *	  Type adapters for the code copied from the original PBM-sampling
 *	  implementation (postgres-pbm, PostgreSQL 14.3): the structures and the
 *	  few macros of the original that the copied functions use, and the hooks
 *	  with which the replay program simulates the buffer layer.  This file
 *	  only adapts types; no logic of the original is changed (the copied
 *	  functions are in pbm_orig_est.c and pbm_orig_evict.c).
 *
 *	  Definitions follow include/storage/pbm/pbm_internal.h and
 *	  include/storage/pbm/pbm_config.h of the original (commit 4c71828), with
 *	  64-bit atomics replaced by plain fields (nothing runs concurrently here).
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_ORIG_ENV_H
#define PBM_ORIG_ENV_H

#include "postgres_fe.h"

#include "lib/ilist.h"
#include "storage/block.h"

/* ---- configuration of the original (pbm_config.h) ---- */
#define PBM_EVICT_MODE_CLOCK 0
#define PBM_EVICT_MODE_PQ_SINGLE 1
#define PBM_EVICT_MODE_PQ_MULTI 2
#define PBM_EVICT_MODE_SAMPLING 3
#define PBM_EVICT_MODE PBM_EVICT_MODE_SAMPLING
#define PBM_USE_PQ false
#define PBM_TRACK_STATS true
#define PBM_BUFFER_STATS_MODE_NRECENT 0
#define PBM_BUFFER_STATS_MODE_GEOMETRIC 1
#define PBM_BUFFER_STATS_MODE PBM_BUFFER_STATS_MODE_GEOMETRIC
#define PBM_BUFFER_NUM_EXACT 4
#define PBM_SAMPLING_EVICT_MULTI
#define PBM_EVICT_MAX_SAMPLES 256
#define PBM_BLOCK_GROUP_SHIFT 7

#define GROUP_TO_FIRST_BLOCK(group) ((group) << PBM_BLOCK_GROUP_SHIFT)

static const unsigned long AccessTimeNotRequested = (unsigned long) (-1l);

/* ---- GUC variables of the original, set by the replay program ---- */
extern int	pbm_evict_num_samples;
extern int	pbm_evict_num_victims;
extern unsigned long pbm_bg_naest_max_age_ns;
extern bool pbm_evict_whole_group;
extern bool pbm_evict_use_freq;
extern bool pbm_evict_use_idx_scan;
extern int	pbm_idx_scan_num_counts;
extern bool pbm_lru_if_not_requested;

/* ---- locks: nothing runs concurrently in the replay ---- */
typedef int slock_t;
typedef int LWLock;
#define LW_SHARED 0
#define LW_EXCLUSIVE 1
#define SpinLockAcquire(l) ((void) (l))
#define SpinLockRelease(l) ((void) (l))
static inline bool
LWLockAcquire(LWLock *l, int mode)
{
	(void) l;
	(void) mode;
	return true;
}
static inline void
LWLockRelease(LWLock *l)
{
	(void) l;
}

/* pbm_internal.h:118-128 of the original */
#define LOCK_GUARD_WITH_RES(var, lock, mode) \
  for ( \
    bool (_c ## var) = true, pg_attribute_unused() (var) = LWLockAcquire((lock), (mode)); \
  	(_c ## var); \
    LWLockRelease((lock)), (_c ## var) = false)
#define LOCK_GUARD_V2(lock, mode) LOCK_GUARD_WITH_RES(_ignore_, lock, mode)
#define bg_lock_scans(bg, mode) ((void) (bg))
#define bg_unlock_scans(bg) ((void) (bg))
#define bg_lock_buffers(bg, mode) ((void) (bg))
#define bg_unlock_buffers(bg) ((void) (bg))

#undef Assert
#define Assert(c) ((void) 0)

/* ---- identifiers ---- */
typedef size_t ScanId;
typedef struct ParallelBlockTableScanDescData *ParallelBlockTableScanDesc;

typedef struct RelFileNode
{
	Oid			spcNode;
	Oid			dbNode;
	Oid			relNode;
} RelFileNode;

typedef struct BufferTag
{
	RelFileNode rnode;
	int			forkNum;
	BlockNumber blockNum;
} BufferTag;

#define BUFFERTAGS_EQUAL(a, b) \
	((a).rnode.spcNode == (b).rnode.spcNode && \
	 (a).rnode.dbNode == (b).rnode.dbNode && \
	 (a).rnode.relNode == (b).rnode.relNode && \
	 (a).forkNum == (b).forkNum && \
	 (a).blockNum == (b).blockNum)

/* ---- scans (pbm_internal.h:158-224) ---- */
typedef struct SharedScanStats
{
	BlockNumber blocks_scanned;
	float		est_speed;
} SharedScanStats;

typedef struct ScanData
{
	BlockNumber startBlock;
	BlockNumber nblocks;
	struct ParallelBlockTableScanDescData *pbscan;	/* only tested for NULL */
	SharedScanStats stats;
	union
	{
		struct
		{
			uint32		nworkers;
			uint64		nalloced;
			BlockNumber chunk_size;
		}			pseq;
	};
} ScanData;

typedef struct ScanHashEntry
{
	ScanId		id;
	ScanData	data;
} ScanHashEntry;

typedef struct BlockGroupScanListElem
{
	ScanId		scan_id;
	ScanHashEntry *scan_entry;
	BlockNumber blocks_behind;
	slist_node	slist;
} BlockGroupScanListElem;

typedef struct BlockGroupData
{
	slist_head	scans_list;
	volatile int buffers_head;
	volatile unsigned long est_next_access;
	volatile unsigned long est_invalid_at;
} BlockGroupData;

/* ---- index scans (pbm_internal.h:277-332) ---- */
typedef struct IndexScanStatsEntry
{
	ScanId		id;
	double		plan_rows;
	double		plan_loops;
	BlockNumber nblocks;
	double		accesses_per_block;
	double		correlation;
	double		rel_tuples;
	double		rel_tuples_per_block;
	dlist_node	dlist;
	uint64		total_count;
	unsigned int loop_count;
	uint64		count_this_loop;
	BlockNumber cur_blk;
	BlockNumber max_blk_prev_key;
	BlockNumber first_blk_cur_key;
	uint64		count_this_key;
	double		tuple_density;
	double		est_speed;
	uint64		trailing_delay;
	/* position reports (pbm_orig_report.c); the replay does not use them */
	slock_t		stats_lock;
	unsigned long last_stats_update_t;
	uint64		last_stats_update_count;
	uint16		counts[64];		/* pbm_idx_scan_num_counts <= 64 */
} IndexScanStatsEntry;

typedef struct IndexScanHashEntry
{
	LWLock		lock;
	dlist_head	dlist;
} IndexScanHashEntry;

/* ---- buffers ---- */
typedef struct PbmBufferDescStats
{
	struct BlockGroupData *pbm_bg;
	struct IndexScanHashEntry *pbm_iscan_stats;
	uint64		trailing_idx_next_access;
	slock_t		slock;
	double		avg_recent_inter_access;
	uint64		last_access;
	int			nrecent_accesses;
} PbmBufferDescStats;

typedef struct BufferDesc
{
	BufferTag	tag;
	int			buf_id;
	int			freeNext;
	uint32		state;
	int			pbm_bgroup_next;
	int			pbm_bgroup_prev;
} BufferDesc;
#define pg_atomic_read_u32(p) (*(p))

#define FREENEXT_NOT_IN_LIST (-2)
#define BM_VALID 1
#define BM_TAG_VALID 2
#define BUF_STATE_GET_REFCOUNT(state) ((state) & 0x3FFFF)

/* ---- the buffer layer, simulated by the replay program ---- */
extern uint32 replay_lock_buf_hdr(BufferDesc *buf);
extern int64 replay_random(void);
extern uint64 replay_now(void);
extern BufferDesc *replay_get_buffer_descriptor(int64 id);
extern PbmBufferDescStats *get_buffer_stats(const BufferDesc *const buf);
extern void StrategyFreeBuffer(BufferDesc *buf);

#define NBuffers 1000000000
#define random() replay_random()
#define get_time_ns() replay_now()
#define GetBufferDescriptor(id) replay_get_buffer_descriptor(id)
#define LockBufHdr(buf) replay_lock_buf_hdr(buf)
#define UnlockBufHdr(buf, state) ((void) (buf), (void) (state))

/* ---- the copied estimators (pbm_orig_est.c) ---- */
extern unsigned long ScanTimeToNextConsumption(const BlockGroupScanListElem *const bg_scan);
extern unsigned long BlockGroupTimeToNextConsumption(BlockGroupData *const bgdata, bool *requestedPtr, unsigned long now);
extern unsigned long BlockTimeToNextIndexAccess(IndexScanHashEntry *const stats, bool *requested, const BlockNumber blk);
extern uint64 est_inter_access_time(PbmBufferDescStats *stats, uint64 now, int *n_accesses, uint64 *last_access);
extern BufferDesc *PBM_EvictPage(uint32 *buf_state);

/* ---- hooks that wrap the estimators when called by PBM_EvictPage ---- */
extern unsigned long replay_hook_bg(BlockGroupData *const bgdata, bool *requestedPtr, unsigned long now);
extern unsigned long replay_hook_idx(IndexScanHashEntry *const stats, bool *requested, const BlockNumber blk);
extern uint64 replay_hook_freq(PbmBufferDescStats *stats, uint64 now, int *n_accesses, uint64 *last_access);
extern void replay_record_sample(int buf_id, uint64 next_access_time, uint64 last_access);

#endif							/* PBM_ORIG_ENV_H */

/*-------------------------------------------------------------------------
 *
 * pbm_internal.h
 *	  Predictive Buffer Manager (PBM-sampling): shared-memory data structures
 *	  and internal functions.  Only the files pbm*.c and the callers listed in
 *	  storage/pbm.h should include this.
 *
 * The data structures follow the original implementation (pbm_part4,
 * commit 4c71828 of TheoVanderkooy/postgres-pbm), adapted to PostgreSQL 19:
 * everything the PBM needs per buffer lives in a side vector
 * (PbmBufferMeta[NBuffers]); BufferDesc is not changed.
 *
 * src/include/storage/pbm_internal.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_INTERNAL_H
#define PBM_INTERNAL_H

#include "lib/ilist.h"
#include "port/atomics.h"
#include "storage/block.h"
#include "storage/buf_internals.h"
#include "storage/lwlock.h"
#include "storage/pbm.h"
#include "storage/pbm_update.h"
#include "storage/relfilelocator.h"
#include "storage/spin.h"
#include "utils/hsearch.h"

/*-------------------------------------------------------------------------
 * Locks and their order
 *
 * Outermost first; a lock may only be taken while holding the ones above it,
 * never the other way round.
 *
 *	buffer mapping partition lock (LWLock, bufmgr)
 *	  -> PbmBlocksLock, PbmIdxScansLock (LWLocks; taken by pbm_on_new_buffer
 *	     while the partition lock is held)
 *	PbmBlocksLock (block group map), PbmScansLock (scan map and the initial
 *	speed), PbmIdxScansLock (map of index scan entries), PbmIdxRel.lock (the
 *	index scans of one relation): leaf LWLocks, nothing but memory accesses and
 *	hash table operations on a fixed size table happen under them.
 *
 *	buffer header lock (BM_LOCKED, held by pbm_on_evict)
 *	  -> PbmBlockGroup.buf_lock, PbmBufferMeta.slock, PbmBufferMeta.idx_slock
 *	     (nothing is taken under these three but plain stores)
 *	PbmBlockGroup.scan_lock (only arithmetic and the trace buffer under it;
 *	the list element is freed after the lock is released),
 *	pbm->elem_lock, pbm->idxscan_pool_lock, pbm->victim_lock,
 *	PbmIdxScan.stats_lock, PbmIdxScan.leading_scan_lock, the speed lock of a
 *	parallel scan: leaf spinlocks.
 *
 * No LWLock is taken, and nothing that can ereport() or allocate memory is
 * called, while a spinlock or the buffer header lock is held (an Assert that
 * fails does not count).  Code that has to look at a buffer's block group chain
 * reads the chain under buf_lock, releases it, and only then takes the header
 * lock of each buffer (pbm_evict_rest_of_group), so the two are never nested
 * in the wrong order.  Nothing here runs from the completion callbacks of
 * asynchronous I/O or from a signal handler.
 *-------------------------------------------------------------------------
 */

/*-------------------------------------------------------------------------
 * Constants (same values as the original pbm_config.h / pbm_internal.h)
 *-------------------------------------------------------------------------
 */

/* "Not requested" = infinite time to next access (original AccessTimeNotRequested) */
#define PBM_NOT_REQUESTED			PG_UINT64_MAX

/* EXP-16: minimum time between two counted visits of a block group */
#define PBM_GROUP_VISIT_GAP_NS		PBM_NS_PER_SEC

#define PBM_NS_PER_US				UINT64CONST(1000)
#define PBM_NS_PER_MS				(UINT64CONST(1000) * PBM_NS_PER_US)
#define PBM_NS_PER_SEC				(UINT64CONST(1000) * PBM_NS_PER_MS)

/* Number of exactly averaged inter-access times, then geometric average */

/* Minimum number of average accesses per block to track an index scan */
#define PBM_IDX_MIN_BLOCK_ACCESSES	1.0f

/* Minimum estimated rows for an index scan to leave markers on buffers */
#define PBM_TRAILING_IDX_MIN_ROWS	128

/* Number of index scan markers on one buffer */
#define PBM_IDX_NUM_MARKERS			2

/* Index correlation above which an index scan is treated as sequential */
#define PBM_IDX_CORRELATION_LIMIT	0.9

/* Minimum expected accesses (rows * loops) to register an index scan */
#define PBM_IDX_MIN_REGISTER_ACCESSES	100

/* Block groups per segment of the block group map */
#define PBM_LOG_BG_SEG_SIZE			8
#define PBM_BG_SEG_SIZE				(1 << PBM_LOG_BG_SEG_SIZE)

/* Elements of the pool of per-group scan list elements (original: 2^20) */
#define PBM_SCAN_LIST_ELEMS			(1 << 20)

/* Buffers of one block group (blocks per group) */
#define PBM_GROUP_NBLOCKS			(1 << PBM_BLOCK_GROUP_SHIFT)

#define PBM_BLOCK_GROUP(block)			((block) >> PBM_BLOCK_GROUP_SHIFT)
#define PBM_GROUP_TO_FIRST_BLOCK(group)	((group) << PBM_BLOCK_GROUP_SHIFT)
#define PBM_BG_SEGMENT(group)			((group) >> PBM_LOG_BG_SEG_SIZE)

/*-------------------------------------------------------------------------
 * Scans
 *-------------------------------------------------------------------------
 */

/*
 * Statistics of a sequential or bitmap scan, readable by every backend.  The
 * original stores a struct {blocks_scanned, est_speed} with a single
 * (atomic) assignment; here the two 32-bit values are packed in one 64-bit
 * atomic: blocks_scanned in the low half, the float bits of est_speed in the
 * high half.
 */
typedef struct PbmScanStats
{
	BlockNumber blocks_scanned;
	float		est_speed;		/* blocks per nanosecond */
} PbmScanStats;

/* Entry of the scan map (original ScanData) */
typedef struct PbmScan
{
	uint64		id;				/* 0 = free slot */
	RelFileLocator rlocator;
	ForkNumber	fork;
	BlockNumber start_block;	/* where the scan started */
	BlockNumber nblocks;		/* number of blocks (not groups) in the table */
	bool		is_parallel;	/* parallel sequential scan */

	pg_atomic_uint64 stats;		/* packed PbmScanStats */

	/* Only used by the leader of a parallel sequential scan */
	uint32		nworkers;
	pg_atomic_uint64 nalloced;
	uint32		chunk_size;

	int32		next_free;		/* free slot list (index in the scan array) */
} PbmScan;

/* Element of the list of scans interested in a block group */
typedef struct PbmScanListElem
{
	PbmScan    *scan;
	BlockNumber blocks_behind;
	slist_node	snode;
} PbmScanListElem;

/*-------------------------------------------------------------------------
 * Block groups
 *-------------------------------------------------------------------------
 */

/* Metadata of one block group (original BlockGroupData, DOUBLE_SPIN mode) */
typedef struct PbmBlockGroup
{
	slock_t		scan_lock;		/* protects scans_list */
	slock_t		buf_lock;		/* protects buffers_head and the buffer chain */
	slist_head	scans_list;		/* scans that care about this group */
	int32		buffers_head;	/* first buffer of the group, -1 = none */

	/* cached estimate of the next access time */
	pg_atomic_uint64 est_next_access;
	pg_atomic_uint64 est_invalid_at;

	/*
	 * EXP-16: access frequency of the group, aged with a half life.  It
	 * lives as long as the group segment (segments are never freed), so it
	 * survives the eviction of all the pages of the group.  visit_last_ns = 0
	 * means no visit yet; freq_bits is a float (pbm_float_to_u32).
	 */
	pg_atomic_uint64 visit_last_ns;
	pg_atomic_uint32 freq_bits;

	/* EXP-20: elements of scans_list, maintained only with pbm_janus_on() */
	pg_atomic_uint32 nscans;
} PbmBlockGroup;

/* Key of the block group map: one entry = one segment of 256 groups */
typedef struct PbmBgKey
{
	RelFileLocator rlocator;
	ForkNumber	fork;
	uint32		seg;
} PbmBgKey;

typedef struct PbmBgSegment
{
	PbmBgKey	key;
	struct PbmBgSegment *seg_next;
	struct PbmBgSegment *seg_prev;
	PbmBlockGroup groups[PBM_BG_SEG_SIZE];
} PbmBgSegment;

/*-------------------------------------------------------------------------
 * Index scans
 *-------------------------------------------------------------------------
 */

/* Statistics of one registered index scan (original IndexScanStatsEntry) */
typedef struct PbmIdxScan
{
	uint64		id;				/* 0 = free slot */

	/* planner statistics */
	double		plan_rows;
	double		plan_loops;
	BlockNumber nblocks;
	double		accesses_per_block;
	double		correlation;
	double		rel_tuples;
	double		rel_tuples_per_block;

	/* list in the per-relation entry; protected by that entry's lock */
	dlist_node	dlist;
	struct PbmIdxRel *rel_entry;

	/* runtime statistics */
	pg_atomic_uint64 total_count;	/* tuples since the scan started */
	pg_atomic_uint32 loop_count;	/* number of loops */
	pg_atomic_uint64 count_this_loop;
	pg_atomic_uint32 cur_blk;
	pg_atomic_uint32 max_blk_prev_key;
	pg_atomic_uint32 first_blk_cur_key;
	pg_atomic_uint64 count_this_key;
	pg_atomic_uint64 tuple_density; /* double bits */

	/* speed (tuples per ns), updated under stats_lock */
	slock_t		stats_lock;
	pg_atomic_uint64 est_speed;		/* double bits */
	uint64		last_stats_update_t;
	uint64		last_stats_update_count;

	/* delay of a scan trailing this one */
	pg_atomic_uint64 trailing_delay;

	/* if this scan trails another one */
	slock_t		leading_scan_lock;
	struct PbmIdxScan *leading_scan;
	uint64		leading_scan_id;
	uint64		leading_scan_delay;

	int32		next_free;			/* free slot list */

	/* per-block access counts (length pbm_idx_scan_num_counts) */
	pg_atomic_uint32 counts[FLEXIBLE_ARRAY_MEMBER];
} PbmIdxScan;

/* Entry of the index scan map: all registered index scans of one table */
typedef struct PbmIdxRel
{
	RelFileLocator key;
	LWLock		lock;
	dlist_head	dlist;
} PbmIdxRel;

/*-------------------------------------------------------------------------
 * Per-buffer metadata (side vector; BufferDesc is not changed)
 *-------------------------------------------------------------------------
 */

typedef struct PbmIdxMarker
{
	uint64		access_time;
	PbmIdxScan *entry;
	uint32		scan_id;		/* to detect that the entry was reused */
	uint32		scan_loop_num;	/* to detect rescans */
	Oid			idx_rel_id;
	OffsetNumber tuple;
} PbmIdxMarker;

typedef struct PbmBufferMeta
{
	/* protected by the buffer header lock; NULL iff the buffer has no valid page */
	PbmBlockGroup *bg;
	PbmIdxRel  *iscan;			/* index scans of the buffer's relation */

	/* chain of the buffers of one block group, protected by bg->buf_lock */
	int32		bg_next;		/* -2 = not in a group, -1 = end of chain */
	int32		bg_prev;

	/* true while the buffer has an entry in the victim stack; pbm->victim_lock */
	bool		on_stack;

	/* true while the buffer is in the stack of empty buffers; pbm->empty_lock */
	bool		in_empty_stack;

	/* EXP-20: passed over once by JANUS because it was dirty; slock */
	bool		janus_deferred;

	pg_atomic_uint64 trailing_idx_next_access;

	/* access frequency statistics, protected by slock */
	slock_t		slock;
	int32		nrecent_accesses;
	double		avg_recent_inter_access;
	uint64		last_access;

	/* index scan markers, protected by idx_slock */
	slock_t		idx_slock;
	PbmIdxMarker idx_markers[PBM_IDX_NUM_MARKERS];
} pg_attribute_aligned(64) PbmBufferMeta;

#define PBM_BG_NOT_IN_LIST		(-2)
#define PBM_BG_END_OF_LIST		(-1)

/*-------------------------------------------------------------------------
 * Victim stack (replaces the free list of the original; see 5.7 of the plan)
 *-------------------------------------------------------------------------
 */
#define PBM_VICTIMS_MAX			PBM_EVICT_MAX_SAMPLES

typedef struct PbmVictim
{
	int32		buf_id;
	BufferTag	tag;
	uint8		aut_cls;		/* EXP-15: class of the eviction (test only) */
	uint64		aut_pred;		/* EXP-15: predicted time to next access */
} PbmVictim;

/*-------------------------------------------------------------------------
 * EXP-15 autopsy (test version only, pbm_debug_autopsy): ghost memory of the
 * evicted pages and counters of what happens when they are read again.  Read
 * nothing a decision uses; nothing is allocated or executed with the GUC off.
 *-------------------------------------------------------------------------
 */
#define PBM_AUT_NR		0		/* not requested */
#define PBM_AUT_SEQ		1		/* requested; min time from a table/bitmap scan */
#define PBM_AUT_IDX		2		/* requested; min time from an index scan */
#define PBM_AUT_TRAIL	3		/* requested by the trailing marker */
#define PBM_AUT_RND		4		/* random choice, or not classified (group/stack) */
#define PBM_AUT_FREQ	5		/* requested; min time from access frequency */
#define PBM_AUT_NCLASS	6
#define PBM_AUT_GROUPREST	0x40	/* EXP-18: taken along with the group, not chosen */
#define PBM_AUT_CLSMASK		0x3f

#define PBM_AUT_GHOST_BITS		22
#define PBM_AUT_GHOST_N			(1U << PBM_AUT_GHOST_BITS)
#define PBM_AUT_NRELS			8

typedef struct PbmGhostEntry	/* 16 bytes */
{
	uint32		check;			/* BufTableHashCode of the tag */
	uint32		evict_ms;		/* time of the eviction (ms, wraps) */
	uint32		pred_ms;		/* predicted time to next access (ms, saturated) */
	uint32		cls;			/* PBM_AUT_*, plus 0x100 when valid */
} PbmGhostEntry;

typedef enum PbmAutCounter
{
	AUT_CALLS,					/* misses seen (calls from BufferAlloc) */
	AUT_MISS_FIRST,				/* no ghost entry: first read or lost entry */
	AUT_GHOST_OVERWRITTEN,
	AUT_EVICT,					/* + class: evictions recorded */
	AUT_REREAD = AUT_EVICT + PBM_AUT_NCLASS,	/* + class */
	AUT_EARLY = AUT_REREAD + PBM_AUT_NCLASS,	/* + class (not used for nr, rnd) */
	AUT_NR_LT1S = AUT_EARLY + PBM_AUT_NCLASS,
	AUT_NR_1TO10S,
	AUT_NR_10TO60S,
	AUT_NR_GE60S,
	AUT_NCOUNTERS
} PbmAutCounter;

typedef struct PbmAutopsy
{
	pg_atomic_uint64 c[AUT_NCOUNTERS];
	pg_atomic_uint32 rel_number[PBM_AUT_NRELS];	/* 0 = slot free */
	pg_atomic_uint64 rel_miss[PBM_AUT_NRELS];
	pg_atomic_uint64 rel_reread_nr[PBM_AUT_NRELS];
	PbmGhostEntry ghost[FLEXIBLE_ARRAY_MEMBER];
} PbmAutopsy;

extern PGDLLIMPORT PbmAutopsy *pbm_aut;
extern void pbm_autopsy_evict(const BufferTag *tag, uint8 cls, uint64 pred_ns);
struct ReturnSetInfo;
extern void pbm_autopsy_stats(struct ReturnSetInfo *rsinfo);

/*-------------------------------------------------------------------------
 * Main shared structure
 *-------------------------------------------------------------------------
 */
typedef struct PbmShared
{
	/* never change after initialization */
	int64		start_time_sec;	/* postmaster start, CLOCK_MONOTONIC seconds */
	int			tranche_idx_rel;	/* tranche of the PbmIdxRel locks */

	/* Named locks (tranches PbmScansLock, PbmBlocksLock, PbmIdxScansLock) */
	LWLock		scans_lock;		/* scan map */
	LWLock		blocks_lock;	/* block group map */
	LWLock		idxscans_lock;	/* index scan map */

	/* protected by scans_lock */
	pg_atomic_uint64 next_scan_id;
	int32		scan_free_head;	/* free slots of the scan array, -1 = none */
	int32		nscans_used;
	pg_atomic_uint32 initial_est_speed;		/* float bits, speed of new scans */
	pg_atomic_uint32 initial_est_idx_speed;	/* float bits, new index scans */

	/* pool of PbmScanListElem */
	slock_t		elem_lock;
	slist_head	elem_free;
	uint32		elem_next_unused;
	pg_atomic_uint32 elem_avail;	/* free + never used elements */

	/* pool of PbmIdxScan */
	slock_t		idxscan_pool_lock;
	int32		idxscan_free_head;
	int32		idxscan_next_unused;
	Size		idxscan_stride;		/* bytes between PbmIdxScan entries */

	/*
	 * Block group used by buffers whose real group could not be created
	 * because the block group map is full (counted in the statistics); it
	 * never has scans and its buffers are not chained.
	 */
	PbmBlockGroup overflow_group;
	pg_atomic_uint64 n_bg_overflow;
	pg_atomic_uint64 n_scan_overflow;	/* scans not registered: a pool or the block group map was full */
	pg_atomic_uint64 n_idxscan_overflow;	/* index scans not registered: the pool was full */
	pg_atomic_uint64 n_idxrel_overflow;	/* relations without index scan entry: the map was full */

	/* counters of pbm_stats() (only updated when pbm_enabled) */
	pg_atomic_uint64 n_samples;			/* buffers sampled (unpinned draws) */
	pg_atomic_uint64 n_ev_invalid;		/* victims without a valid page */
	pg_atomic_uint64 n_ev_not_requested;	/* first unrequested sample */
	pg_atomic_uint64 n_ev_best;			/* best sample */
	pg_atomic_uint64 n_ev_stack;		/* taken from the victim stack */
	pg_atomic_uint64 n_ev_random;		/* random buffer (no sample usable) */
	pg_atomic_uint64 n_stack_pushed;
	pg_atomic_uint64 n_stack_stale;		/* stacked buffers found pinned/reused */
	pg_atomic_uint64 n_abort_cleanups;	/* scans dropped by an aborted transaction */
	pg_atomic_uint64 n_group_visits;	/* EXP-16: group visits counted */
	pg_atomic_uint64 n_gf_decisions;	/* EXP-16: comparisons decided by the group frequency */
	pg_atomic_uint64 n_gf_ties;			/* EXP-16: equal frequencies, decided by LRU */
	pg_atomic_uint64 n_trace_seen;		/* eviction decisions seen by the thinning of pbm_debug_trace */
	int32		nidxscans_used;			/* idxscan_pool_lock */

	/* EXP-08-PBM-VALIDADE: observation counters (PbmValId, then the T3 histograms) */
	pg_atomic_uint64 val[PBMV_NCOUNTERS + PBMV_T3_TOTAL];
	/* EXP-08-PBM-VALIDADE T1: sequence number of the events written */
	pg_atomic_uint64 ev_seq;

	/*
	 * Stack of empty buffers (no page, no pin), replacing the free list of the
	 * original; only used with pbm_empty_stack.  empty_ids (a separate shared
	 * array of NBuffers entries) and the marks in PbmBufferMeta are protected
	 * by empty_lock; nempty can also be peeked without the lock.
	 */
	slock_t		empty_lock;
	pg_atomic_uint32 nempty;
	pg_atomic_uint64 n_empty_pushes;
	pg_atomic_uint64 n_empty_pops;
	pg_atomic_uint64 n_empty_discards;	/* popped but no longer empty or pinned */

	/* EXP-20 JANUS (only updated when pbm_janus_on()) */
	pg_atomic_uint32 janus_s_count;	/* bits set in janus_is_s */
	pg_atomic_uint64 janus_demotions;
	pg_atomic_uint64 janus_target_x16;	/* adapted target of S, 1/16 buffer */
	pg_atomic_uint64 janus_ghost_hits[2];	/* by region */
	pg_atomic_uint64 janus_evict_count[2];	/* by region: 0 = P, 1 = S */
	pg_atomic_uint64 janus_deferrals;
	pg_atomic_uint64 janus_aligned_cleans;	/* writes of the aligned bgwriter */
	pg_atomic_uint64 janus_fallbacks;	/* neither region had a victim */

	/* victim stack */
	slock_t		victim_lock;
	int32		nvictims;
	int32		victim_start;
	PbmVictim	victims[PBM_VICTIMS_MAX];
} PbmShared;

/* Shared areas (pointers set by the shmem machinery in every process) */
extern PGDLLIMPORT PbmShared *pbm;
extern PGDLLIMPORT PbmBufferMeta *pbm_meta;
extern PGDLLIMPORT int32 *pbm_empty_ids;
extern PGDLLIMPORT PbmScan *pbm_scans;
extern PGDLLIMPORT PbmScanListElem *pbm_elems;
extern PGDLLIMPORT char *pbm_idxscans;
extern PGDLLIMPORT HTAB *pbm_bg_map;
extern PGDLLIMPORT HTAB *pbm_idxrel_map;

#define PbmScansLock		(&pbm->scans_lock)
#define PbmBlocksLock		(&pbm->blocks_lock)
#define PbmIdxScansLock		(&pbm->idxscans_lock)

static inline PbmBufferMeta *
pbm_buffer_meta(const BufferDesc *buf)
{
	Assert(buf->buf_id >= 0 && buf->buf_id < NBuffers);
	return &pbm_meta[buf->buf_id];
}

/* float / double stored in 32 / 64-bit atomics */
static inline float
pbm_u32_to_float(uint32 v)
{
	float		f;

	memcpy(&f, &v, sizeof(f));
	return f;
}

static inline uint32
pbm_float_to_u32(float f)
{
	uint32		v;

	memcpy(&v, &f, sizeof(v));
	return v;
}

static inline double
pbm_u64_to_double(uint64 v)
{
	double		d;

	memcpy(&d, &v, sizeof(d));
	return d;
}

static inline uint64
pbm_double_to_u64(double d)
{
	uint64		v;

	memcpy(&v, &d, sizeof(v));
	return v;
}

static inline PbmScanStats
pbm_scan_stats_read(PbmScan *scan)
{
	uint64		v = pg_atomic_read_u64(&scan->stats);
	PbmScanStats s;

	s.blocks_scanned = (BlockNumber) (v & 0xFFFFFFFF);
	s.est_speed = pbm_u32_to_float((uint32) (v >> 32));
	return s;
}

static inline void
pbm_scan_stats_write(PbmScan *scan, PbmScanStats s)
{
	pg_atomic_write_u64(&scan->stats,
						((uint64) pbm_float_to_u32(s.est_speed) << 32) |
						(uint64) s.blocks_scanned);
}

/* pbm_janus.c (EXP-20) */
extern void pbm_janus_shmem_request(void);
extern void pbm_janus_shmem_init(void);
extern void pbm_janus_on_load(BufferDesc *buf, PbmBlockGroup *group, bool is_extend);
extern void pbm_janus_on_remove(BufferDesc *buf);
extern int64 pbm_janus_check_invariants(void);
extern void pbm_janus_on_victim(BufferDesc *buf, uint32 hashcode);
extern void pbm_janus_on_miss(const BufferTag *tag, uint32 hashcode);
extern BufferDesc *pbm_janus_get_point(uint64 *buf_state);
extern BufferDesc *pbm_janus_get_any(uint64 *buf_state);
extern void pbm_janus_bgw_reset(void);
extern void pbm_janus_bgw_trace(void);
extern int	pbm_janus_bgw_feed(int buf_id);
extern uint64 pbm_janus_target_x16(void);

/* pbm_evict.c */
extern bool pbm_try_pin(BufferDesc *buf, const BufferTag *tag, uint64 *new_state);

/* freelist.c */
extern uint32 StrategyClockTick(void);

/* pbm.c */
extern uint64 pbm_now_ns(void);
extern void pbm_init_block_group(PbmBlockGroup *bg);
extern void pbm_group_visit(PbmBlockGroup *bg, uint64 now);
extern float pbm_group_freq_aged(PbmBlockGroup *bg, uint64 now);
extern PbmBlockGroup *pbm_bg_get_or_create(const BufferTag *tag);

/* access frequency statistics of a buffer, as read by the estimate (trace) */
typedef struct PbmFreqSnap
{
	int			n;
	double		avg;
	uint64		last;
} PbmFreqSnap;

extern uint64 pbm_janus_predict(PbmBufferMeta *meta, uint64 now,
								uint64 *last_access);
extern uint64 pbm_buffer_est_inter_access(PbmBufferMeta *meta, uint64 now,
										  int *n_accesses, uint64 *last_access,
										  PbmFreqSnap *snap);

/*
 * Inputs and outputs of the estimators, recorded when pbm_debug_trace is on
 * (the replica test T7 of the plan feeds them to the original functions).
 * Fixed size: the estimators must not allocate memory while holding a lock.
 */
#define PBM_TRACE_MAX_SCANS		64
#define PBM_TRACE_MAX_IDXSCANS	16

typedef struct PbmTraceScan
{
	uint64		scan_id;
	uint32		blocks_behind;	/* as stored in the list element (in groups) */
	bool		is_parallel;
	uint32		nblocks;
	uint32		start_block;
	uint32		nworkers;
	uint32		chunk_size;
	uint64		nalloced;
	uint32		blocks_scanned;
	float		est_speed;
	uint64		t;				/* result of the element */
} PbmTraceScan;

typedef struct PbmTraceBg
{
	bool		cached;			/* the cached estimate was used */
	bool		empty;			/* no scans in the group */
	bool		trunc;			/* more scans than PBM_TRACE_MAX_SCANS */
	uint64		invalid_at_in;
	uint64		next_access_in;
	uint64		invalid_at_out;	/* what was cached (when not cached) */
	uint64		next_access_out;
	int			nscans;
	PbmTraceScan scans[PBM_TRACE_MAX_SCANS];
} PbmTraceBg;

/* Snapshot of the fields of an index scan entry that the estimators read */
typedef struct PbmIdxSnap
{
	uint64		scan_id;
	uint32		nblocks;
	double		correlation;
	double		plan_rows;
	double		plan_loops;
	double		accesses_per_block;
	double		rel_tuples_per_block;
	double		est_speed;
	uint32		cur_blk;
	uint32		max_blk_prev_key;
	uint32		first_blk_cur_key;
	uint64		count_this_loop;
	uint64		count_this_key;
	double		tuple_density;
	uint64		total_count;
	uint64		bucket_idx;		/* index of the bucket of the block */
	uint32		bucket_count;	/* counts[bucket_idx] (only with pbm_idx_scan_num_counts > 0) */
} PbmIdxSnap;

typedef struct PbmTraceIdx
{
	bool		trunc;
	int			nscans;
	PbmIdxSnap	scans[PBM_TRACE_MAX_IDXSCANS];
} PbmTraceIdx;

/* pbm_scan.c */
extern uint64 pbm_bg_time_to_next(PbmBlockGroup *bg, bool *requested, uint64 now,
								  PbmTraceBg *trace);

/* pbm_index.c */
extern PbmIdxRel *pbm_idxrel_get_or_create(const RelFileLocator *rlocator);
extern uint64 pbm_idx_time_to_next(PbmIdxRel *rel, BlockNumber blk, bool *requested,
								   PbmTraceIdx *trace);

/* pbm_events.c (T1) */
extern void pbm_ev_snapshot_if_pending(void);
extern void pbm_ev_snapshot_now(void);

/* pbm_scan.c, pbm_index.c: cleanup of an entry left over by an aborted transaction */
extern void pbm_scan_abort_cleanup(PbmScan *scan, uint64 id);
extern void pbm_idx_abort_cleanup(PbmIdxScan *stats, uint64 id);

/* pbm.c: registry of the scans this backend has registered */
#define PBM_REG_SCAN	0
#define PBM_REG_IDX		1
extern void pbm_registry_reserve(void);
extern void pbm_registry_add(int kind, void *ptr, uint64 id);
extern void pbm_registry_remove(void *ptr, uint64 id);

/* pbm_shmem.c */
extern PbmScanListElem *pbm_alloc_scan_elem(void);
extern void pbm_free_scan_elem(PbmScanListElem *elem);
extern bool pbm_reserve_scan_elems(uint32 n);
extern void pbm_unreserve_scan_elems(uint32 n);
extern PbmScan *pbm_alloc_scan(void);
extern void pbm_free_scan(PbmScan *scan);
extern PbmIdxScan *pbm_alloc_idxscan(void);
extern void pbm_free_idxscan(PbmIdxScan *stats);

#endif							/* PBM_INTERNAL_H */

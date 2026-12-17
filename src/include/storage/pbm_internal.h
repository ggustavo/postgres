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
 *	PbmBlockGroup.scan_lock (only arithmetic under it;
 *	the list element is freed after the lock is released),
 *	pbm->elem_lock, pbm->idxscan_pool_lock, pbm->empty_lock, pbm->victim_lock,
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

#define PBM_NS_PER_US				UINT64CONST(1000)
#define PBM_NS_PER_MS				(UINT64CONST(1000) * PBM_NS_PER_US)
#define PBM_NS_PER_SEC				(UINT64CONST(1000) * PBM_NS_PER_MS)

/*
 * Fixed configuration of the policy: number of buffers sampled per eviction,
 * and the age after which the cached next access estimate of a block group is
 * recomputed (the defaults of the original).  PBM-G differs from PBM in two
 * choices, fixed in the code: the access frequency of a buffer is not used by
 * the sampling, and when a victim is chosen the other unpinned buffers of its
 * 1 MiB block group are stacked as the next victims (the whole block group of
 * the original, evict_rest_of_block_group).  The rest is as in PBM: index
 * scans are used, not requested samples are ordered by last access (LRU),
 * empty buffers first.
 *
 * JANUS (pbm_janus.c) applies that rule to the scan region and has its own
 * fixed parameters: the reused pages compared by the point region, the initial
 * target of the scan region (percent of the buffers), the weight of a ghost
 * hit of the scan region against one of the point region, and how far a draw
 * of the scan rule walks from a random buffer to find a page of the region.
 */
#define PBM_EVICT_NUM_SAMPLES		10
#define PBM_BG_NAEST_MAX_AGE_NS		(10 * PBM_NS_PER_SEC)

#define PBM_JANUS_WINDOW			16
#define PBM_JANUS_TARGET_PCT		10
#define PBM_JANUS_SCAN_WEIGHT		0.25
#define PBM_JANUS_DRAW_WALK			256
/* admissions to P after a page within which an access is not a second visit */
#define PBM_JANUS_BURST				16
/*
 * Size K of the queue of first visits: pages that K moves at a return, and the
 * returns that count, as a part of the pool (NBuffers / this) in evictions of
 * the same kind
 */
#define PBM_JANUS_FIRST_STEP		4
#define PBM_JANUS_RETURN_DIV		32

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
	pg_atomic_uint64 id;		/* 0 = free slot; written under the pool's
								 * lock, read without it (identity checks) */
	RelFileLocator rlocator;
	ForkNumber	fork;
	BlockNumber start_block;	/* where the scan started */
	BlockNumber nblocks;		/* number of blocks (not groups) in the table */
	bool		is_parallel;	/* parallel sequential scan */
	bool		is_bitmap;		/* bitmap scan (reads without a ring) */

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

	/* JANUS: number of elements of scans_list (read without the lock) */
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
	struct PbmBgSegment *seg_next;	/* written under PbmBlocksLock (exclusive),
									 * read without it: pbm_bg_seg_next() */
	struct PbmBgSegment *seg_prev;
	PbmBlockGroup groups[PBM_BG_SEG_SIZE];
} PbmBgSegment;

/*
 * Next segment of the chain of a relation.  The link is followed without
 * PbmBlocksLock: the writer initializes the segment, issues a write barrier and
 * only then stores the link (pbm_init_bg_segments), and the reader issues a
 * read barrier between loading the link and using the segment.  Segments are
 * never removed from the map, so a segment that was reachable stays valid.
 */
static inline PbmBgSegment *
pbm_bg_seg_next(PbmBgSegment *seg)
{
	PbmBgSegment *next = *((PbmBgSegment *volatile *) &seg->seg_next);

	pg_read_barrier();
	return next;
}

/*-------------------------------------------------------------------------
 * Index scans
 *-------------------------------------------------------------------------
 */

/* Statistics of one registered index scan (original IndexScanStatsEntry) */
typedef struct PbmIdxScan
{
	pg_atomic_uint64 id;		/* 0 = free slot; written under the pool's
								 * lock, read without it (identity checks) */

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
	/*
	 * NULL iff the buffer has no valid page.  Set by pbm_on_new_buffer, last,
	 * while the loading backend holds a pin (not the buffer header lock), and
	 * cleared by pbm_on_evict under the buffer header lock with no pin.  It is
	 * read by a backend holding a pin, or under the buffer header lock with
	 * refcount 0: the pin and its release order the store before such reads.
	 */
	PbmBlockGroup *bg;
	PbmIdxRel  *iscan;			/* index scans of the buffer's relation */

	/* chain of the buffers of one block group, protected by bg->buf_lock */
	int32		bg_next;		/* -2 = not in a group, -1 = end of chain */
	int32		bg_prev;

	/* true while the buffer is in the stack of empty buffers; pbm->empty_lock */
	bool		in_empty_stack;

	pg_atomic_uint64 trailing_idx_next_access;

	/* true while the buffer has an entry in the victim stack; pbm->victim_lock */
	bool		on_stack;

	/* time of the last access of a page of S (LRU of the scan rule) */
	slock_t		slock;
	uint64		last_access;

	/* index scan markers, protected by idx_slock */
	slock_t		idx_slock;
	PbmIdxMarker idx_markers[PBM_IDX_NUM_MARKERS];
} pg_attribute_aligned(64) PbmBufferMeta;

#define PBM_BG_NOT_IN_LIST		(-2)
#define PBM_BG_END_OF_LIST		(-1)

/*-------------------------------------------------------------------------
 * Victim stack: the other buffers of the block group of each victim wait here
 * to be the next victims (the free list of the original, where
 * evict_rest_of_block_group puts them).  A group has PBM_GROUP_NBLOCKS
 * buffers, so the stack holds two groups; when full the oldest entry is
 * dropped.
 *-------------------------------------------------------------------------
 */
#define PBM_VICTIMS_MAX			(2 * PBM_GROUP_NBLOCKS)

typedef struct PbmVictim
{
	int32		buf_id;
	BufferTag	tag;
} PbmVictim;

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
	 * because the block group map is full; it never has scans and its buffers
	 * are not chained.
	 */
	PbmBlockGroup overflow_group;

	/*
	 * Stack of empty buffers (no page, no pin), replacing the free list of the
	 * original.  empty_ids (a separate shared
	 * array of NBuffers entries) and the marks in PbmBufferMeta are protected
	 * by empty_lock; nempty can also be peeked without the lock.
	 */
	slock_t		empty_lock;
	pg_atomic_uint32 nempty;

	/* victim stack, protected by victim_lock (nvictims can be peeked) */
	slock_t		victim_lock;
	int32		nvictims;
	int32		victim_start;
	PbmVictim	victims[PBM_VICTIMS_MAX];

	/* JANUS */
	pg_atomic_uint32 janus_s_count;	/* pages of the scan region */
	pg_atomic_uint64 janus_target_x16;	/* target of the scan region, 1/16 buffer */
	pg_atomic_uint64 janus_evict_count[2];	/* evictions by region: 0 = P, 1 = S */
	pg_atomic_uint32 janus_evict_own[2];	/* evictions from P: 0 = seen once, 1 =
											 * reused */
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

/* pbm.c */
extern uint64 pbm_now_ns(void);
extern void pbm_init_block_group(PbmBlockGroup *bg);
extern PbmBlockGroup *pbm_bg_get_or_create(const BufferTag *tag);

extern uint64 pbm_buffer_last_access(PbmBufferMeta *meta);

/* pbm_evict.c */
extern bool pbm_try_pin(BufferDesc *buf, const BufferTag *tag, uint64 *new_state);

/* pbm_janus.c */
extern void pbm_janus_shmem_request(void);
extern void pbm_janus_shmem_init(void);
extern void pbm_janus_on_load(BufferDesc *buf, const PbmLoad *load);
extern void pbm_janus_on_remove(BufferDesc *buf);
extern BufferDesc *pbm_janus_get_point(uint64 *buf_state);
extern BufferDesc *pbm_janus_get_any(uint64 *buf_state);

/* freelist.c */
extern uint32 StrategyClockTick(void);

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
} PbmIdxSnap;

/* pbm_scan.c */
extern uint64 pbm_bg_time_to_next(PbmBlockGroup *bg, bool *requested, uint64 now);
extern bool pbm_bg_shared_soon(PbmBlockGroup *bg);
extern bool pbm_bg_wanted_by_bitmap(PbmBlockGroup *bg);

/* pbm_index.c */
extern PbmIdxRel *pbm_idxrel_get_or_create(const RelFileLocator *rlocator);
extern uint64 pbm_idx_time_to_next(PbmIdxRel *rel, BlockNumber blk, bool *requested);

/* pbm_scan.c, pbm_index.c: cleanup of an entry its resource owner left over */
extern void pbm_scan_abort_cleanup(PbmScan *scan);
extern void pbm_idx_abort_cleanup(PbmIdxScan *stats);

/* pbm.c: registry of the scans this backend has registered */
#define PBM_REG_SCAN	0
#define PBM_REG_IDX		1
extern void pbm_registry_reserve(void);
extern void pbm_registry_add(int kind, void *ptr);
extern void pbm_registry_remove(int kind, void *ptr);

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

/*-------------------------------------------------------------------------
 *
 * bac.h
 *	  BAC (Boundary-Aligned Clock): an experimental replacement policy for
 *	  the shared buffer pool.
 *
 * BAC keeps the clock hand of the default policy, but the hand looks at an
 * estimate of when each page will be used again instead of usage_count.
 * Everything is disabled by default (bac_enabled = off), in which case the
 * server behaves exactly like the baseline and no extra memory is reserved.
 *
 * Time is virtual: it is the number of buffer allocations made by the clock
 * sweep (the same events that numBufferAllocs counts).  Buffer hits never
 * touch a shared counter.
 *
 * src/include/storage/bac.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef BAC_H
#define BAC_H

#include "access/parallel.h"
#include "nodes/tidbitmap.h"
#include "port/atomics.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/spin.h"

/* GUC variables */
extern PGDLLIMPORT bool bac_enabled;
extern PGDLLIMPORT double bac_alpha;
extern PGDLLIMPORT int bac_target_inspections;
extern PGDLLIMPORT int bac_max_inspections;
extern PGDLLIMPORT bool bac_adaptive_threshold;
extern PGDLLIMPORT bool bac_bgwriter_aligned;
extern PGDLLIMPORT double bac_bgwriter_margin;
extern PGDLLIMPORT int bac_dirty_max_defer;
extern PGDLLIMPORT bool bac_debug_trace;
extern PGDLLIMPORT bool bac_extent_stats;
extern PGDLLIMPORT bool bac_extent_evict;
extern PGDLLIMPORT bool bac_extent_rate;
extern PGDLLIMPORT bool bac_scan_predict;
extern PGDLLIMPORT bool bac_scan_notice;
extern PGDLLIMPORT bool bac_dead_queue;
extern PGDLLIMPORT bool bac_ring_admit;

/* BacMeta.flags */
#define BAC_SEQ			0x01	/* loaded by a read of several blocks */

/* An extent is 16 consecutive blocks of one fork (128 kB) */
#define BAC_EXTENT_PAGES	16

/*
 * bac_extent_stats and bac_extent_evict as they apply now.  While a parallel
 * worker restores the settings of its leader, RestoreGUCState() first resets
 * them to their defaults, and check hooks may read catalog pages meanwhile
 * (evicting buffers); the extent features stay off during that window, so
 * that a setting of off is honored by every process.
 */
static inline bool
BacExtentStatsOn(void)
{
	return bac_extent_stats && !InitializingParallelWorker;
}

static inline bool
BacExtentEvictOn(void)
{
	return bac_extent_evict && !InitializingParallelWorker;
}

static inline bool
BacExtentRateOn(void)
{
	return bac_extent_rate && !InitializingParallelWorker;
}

static inline bool
BacScanPredictOn(void)
{
	return bac_scan_predict && !InitializingParallelWorker;
}

/* The notices of bitmap heap scans only matter to the scan prediction (G) */
static inline bool
BacScanNoticeOn(void)
{
	return bac_scan_notice && BacScanPredictOn();
}

/* The queue is fed by the notices and its victims leave by extent */
static inline bool
BacDeadQueueOn(void)
{
	return bac_dead_queue && BacScanNoticeOn() && BacExtentStatsOn() &&
		BacExtentEvictOn();
}

/* Admission through a ring needs the reuse history and the predictions */
static inline bool
BacRingAdmitOn(void)
{
	return bac_ring_admit && BacScanPredictOn() && BacExtentStatsOn();
}

/*
 * Classes of a unit (an extent of a scan, or a page) under bac_extent_rate
 * (see BacUnitScore).
 */
typedef enum BacClass
{
	BAC_CLASS_NONE,				/* bac_extent_rate off: no class */
	BAC_CLASS_ONE,				/* one visit (or access) */
	BAC_CLASS_MULTI,			/* several visits: scored by its rate */
	BAC_CLASS_STOPPED,			/* several visits, then stopped coming back */
	BAC_CLASS_VISIT,			/* extent being visited: score 0 */
	BAC_CLASS_PRED,				/* a running scan will reach it (G) */
} BacClass;

#define BAC_NCLASSES		6

/* Score base of the units of one visit: above any mean interval m */
#define BAC_ONE_VISIT		((uint32) 1 << 30)

/*
 * Touches of an extent within this virtual time of the last one belong to
 * the same visit (a scan reads its pages one after another).
 */
static inline uint32
BacExtentVisitWindow(void)
{
	return (uint32) Max(64, NBuffers / 256);
}

/*
 * Per-buffer metadata, in a side array indexed by buf_id (not in BufferDesc).
 * Updated without locks: races only degrade the estimate.  All times are the
 * low 32 bits of the virtual clock; differences are taken modulo 2^32.
 */
typedef struct BacMeta
{
	uint32		last;			/* virtual time of the last access */
	uint32		gap;			/* smoothed interval between accesses */
	uint32		err;			/* last absolute error of the interval */
	uint16		nref;			/* accesses since the page was loaded */
	uint8		defer;			/* times eviction was put off while dirty */
	uint8		flags;			/* BAC_SEQ */
	uint32		ext_slot;		/* extent table slot of the page (BAC_SEQ) */
	uint32		ext_fp;			/* its fingerprint; 0 = no slot cached */
} BacMeta;

StaticAssertDecl(sizeof(BacMeta) == 24, "BacMeta must be 24 bytes");

/*
 * Entry of the shared extent table: the reuse history of one extent, kept
 * also after its pages leave the pool.  fingerprint 0 = empty slot.  Updated
 * without locks, like BacMeta.
 */
typedef struct BacExtent
{
	uint32		fingerprint;
	uint32		first;			/* virtual time of the first visit (aged) */
	uint32		last;			/* virtual time of the last touch */
	uint32		gap;			/* smoothed interval between visits */
	uint32		err;			/* last absolute error of the interval */
	uint32		visits;			/* visits (saturated) */
} BacExtent;

StaticAssertDecl(sizeof(BacExtent) == 24, "BacExtent must be 24 bytes");

/*
 * Slot of the shared table of running scans (G, bac_scan_predict): where a
 * read_stream of a relation's main fork is and how fast it moves.  Updated
 * without locks by the owning process only; ownership is "gen equals the
 * value I got when I claimed it".  Readers accept torn values.
 */
#define BAC_SCAN_SLOTS		128

typedef struct BacScan
{
	pg_atomic_uint32 gen;		/* bumped by every claim */
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	uint32		start;			/* first block read */
	uint32		cur;			/* last block read */
	uint32		anchor_blk;		/* block and time of the last speed sample */
	uint32		anchor_now;
	uint32		last_now;		/* virtual time of the last update */
	float		speed;			/* blocks per unit of virtual time (EWMA) */
	uint32		notice;			/* notice slot + 1 of this scan, 0 = none */
} BacScan;

/*
 * Notice of a bitmap heap scan (bac_scan_notice): the set of extents of the
 * main fork that it will read, built from its TIDBitmap before the first read,
 * and where it is.  The scan will read extent e if its bit is set and e is
 * past the front; the number of extents of the set before e (its rank) is
 * prefix[e / 64] plus the bits of the word below e, and ranks measure the
 * distance and the speed of the scan.  Slots are claimed and released under
 * notice_lock; the owner of a slot is identified by (slot, gen).  Everything
 * else is updated and read without locks.
 */
#define BAC_NOTICE_SLOTS	128
#define BAC_NOTICE_EXTENTS	131072	/* 16 GB of one relation */
#define BAC_NOTICE_WORDS	(BAC_NOTICE_EXTENTS / 64)

typedef struct BacNotice
{
	pg_atomic_uint32 gen;		/* bumped by every claim and release */
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	uint32		nextents;		/* extents of the relation */
	pg_atomic_uint32 front;		/* greatest extent requested + 1, 0 = none */
	pg_atomic_uint32 anchor_now;	/* time of the last speed sample */
	uint32		anchor_rank;	/* rank of the front then */
	uint32		anchored;		/* the two above are set */
	uint32		last_now;		/* virtual time of the last report */
	float		speed;			/* ranks per unit of virtual time (EWMA) */
	uint64		bits[BAC_NOTICE_WORDS];
	uint32		prefix[BAC_NOTICE_WORDS];
} BacNotice;

/* Typical scan length of a relation (G): EWMA over the scans that ended */
#define BAC_SCAN_LEN_SLOTS	1024

typedef struct BacScanLen
{
	uint32		fingerprint;	/* 0 = empty */
	RelFileNumber relNumber;	/* for tracing */
	float		len;			/* blocks */
} BacScanLen;

/*
 * bac_debug_trace: a sampled prediction (1 in 4096 predicted candidates), of a
 * scan of G or of a notice, matched against the next read of the block by a
 * scan.  state: 0 free, 1 being written, 2 ready, 3 being read.
 */
#define BAC_PRED_SAMPLES	1024
#define BAC_PRED_EVERY		4096

typedef struct BacPredSample
{
	pg_atomic_uint32 state;
	RelFileNumber relNumber;
	uint32		blk;
	uint32		at;				/* virtual time of the prediction */
	uint32		t;				/* predicted time until the read */
	uint32		source;			/* 0 = scan of G, 1 = notice */
} BacPredSample;

/*
 * Queue of dead extents (bac_dead_queue): a ring of NBuffers / 16 entries of
 * (hash of the relation << 32 | extent), 0 = empty.  When the front of a notice
 * passes extents that no scan will read and that are not of several visits,
 * they are pushed at the head, overwriting the oldest when the ring is full;
 * the sweep takes them from the tail before looking at its window.  The
 * relations are found by their hash in a small table filled by the notices.
 */
#define BAC_REL_SLOTS		1024
#define BAC_QUEUE_TRIES		4
#define BAC_DQ_AGAIN		(UINT64CONST(1) << 27)	/* second turn of an entry */
#define BAC_DQ_COUNT(field) \
	do { \
		if (unlikely(bac_debug_trace)) \
			pg_atomic_fetch_add_u64(&BacCtl->field, 1); \
	} while (0)

typedef struct BacRel
{
	uint32		fingerprint;	/* 0 = empty */
	RelFileLocator rlocator;
} BacRel;

/* Shared control state */
typedef struct BacControl
{
	pg_atomic_uint64 now;		/* virtual clock: allocations by the sweep */
	pg_atomic_uint32 threshold; /* H: moving average of evicted scores */

	/* Statistics, flushed by each backend in batches (only for tracing) */
	pg_atomic_uint64 inspections;
	pg_atomic_uint64 evictions;
	pg_atomic_uint64 fallbacks;	/* dirty pages evicted after max inspections */
	pg_atomic_uint64 deferrals;	/* dirty pages skipped */
	pg_atomic_uint64 pinned_victims;	/* must stay 0 */
	pg_atomic_uint64 empty_takes;	/* buffers taken with no page in them */

	pg_atomic_uint64 empty_insp;	/* inspections of the empty takes */

	/* Extents (iteration 2), only for tracing */
	pg_atomic_uint64 seq_loads;	/* pages loaded by multi-block reads */
	pg_atomic_uint64 ext_found;	/* visits of an extent with an entry */
	pg_atomic_uint64 ext_new;	/* entries taken from an empty slot */
	pg_atomic_uint64 ext_replaced;	/* entries that replaced another one */
	pg_atomic_uint64 ext_evictions;	/* SEQ victims with siblings looked up */
	pg_atomic_uint64 sib_evicted;
	pg_atomic_uint64 sib_absent;	/* block not in the pool */
	pg_atomic_uint64 sib_pinned;
	pg_atomic_uint64 sib_dirty;
	pg_atomic_uint64 sib_noseq;
	pg_atomic_uint64 sib_changed;	/* tag changed, not valid, or lost a race */
	pg_atomic_uint64 skipped;	/* same-extent buffers passed by the sweep */
	pg_atomic_uint64 in_visit;	/* candidates scored 0: extent in a visit */
	pg_atomic_uint64 ext_visits;	/* new visits (d >= V) of known extents */
	pg_atomic_uint64 slot_hits;	/* extent lookups served by BacMeta.ext_slot */
	pg_atomic_uint64 slot_misses;	/* ... that needed the hash */

	/* G0 (iteration 3): mean interval between visits of an extent */
	pg_atomic_uint32 g0;

	/* SEQ victims (bac_debug_trace): visits and m of their extent */
	pg_atomic_uint64 vic_seq;	/* SEQ victims with an extent entry */
	pg_atomic_uint64 vic_stopped;	/* scored by age (age > 4m) */
	pg_atomic_uint64 vic_visits[5];	/* visits 1, 2, 3-4, 5-8, 9+ */
	pg_atomic_uint64 vic_m[5];	/* m / NBuffers < 1/4, 1/2, 1, 2, more */

	/* all victims (bac_debug_trace) by class: [seq][BacClass] */
	pg_atomic_uint64 vic_class[2][BAC_NCLASSES];

	/* Scan table (G) */
	pg_atomic_uint64 scan_used[BAC_SCAN_SLOTS / 64];	/* slot bitmap */
	pg_atomic_uint64 scan_claims;	/* slots taken from the free ones */
	pg_atomic_uint64 scan_reused;	/* expired slots taken over */
	pg_atomic_uint64 scan_restarts;	/* a process started its scan anew */
	pg_atomic_uint64 scan_full;	/* no slot available */
	pg_atomic_uint64 scan_ended;	/* scans fed into the length table */

	/* G trace (bac_debug_trace) */
	pg_atomic_uint64 scan_obs;	/* observations of the scan table */
	pg_atomic_uint64 scan_active_sum;	/* running (not expired) scans */
	pg_atomic_uint64 scan_expired_sum;	/* expired slots still taken */
	pg_atomic_uint32 scan_active_max;
	pg_atomic_uint32 pred_next;	/* round robin over the samples */
	pg_atomic_uint64 pred_taken;	/* samples taken */
	pg_atomic_uint64 pred_lost;	/* samples overwritten before a read */
	pg_atomic_uint64 pred_seen;	/* predicted candidates */
	/* per source: [0] = G, [1] = notices */
	pg_atomic_uint64 pred_n[2];	/* samples matched by a read */
	pg_atomic_uint64 pred_sum_t[2];
	pg_atomic_uint64 pred_sum_real[2];
	pg_atomic_uint64 pred_sum_abserr[2];
	pg_atomic_uint64 pred_within[2];	/* |real - t| <= max(t / 2, 64) */
	BacPredSample pred[BAC_PRED_SAMPLES];

	/* Notices of bitmap heap scans */
	slock_t		notice_lock;
	pg_atomic_uint64 notice_used[BAC_NOTICE_SLOTS / 64];	/* slot bitmap */
	pg_atomic_uint64 notice_registered;
	pg_atomic_uint64 notice_released;
	pg_atomic_uint64 notice_expired;	/* expired slots taken over */
	pg_atomic_uint64 notice_full;	/* no slot available */
	pg_atomic_uint64 notice_too_big;	/* relation above the capacity */
	pg_atomic_uint64 notice_active_sum;	/* over scan_obs observations */
	pg_atomic_uint32 notice_active_max;
	pg_atomic_uint64 vic_pred_notice;	/* SEQ victims predicted by a notice */
	pg_atomic_uint64 vic_pred_g;	/* ... by a scan of G */

	/* Queue of dead extents */
	pg_atomic_uint64 dq_head;
	pg_atomic_uint64 dq_tail;
	pg_atomic_uint64 dq_pushed;
	pg_atomic_uint64 dq_overwritten;	/* lost: the ring was full */
	pg_atomic_uint64 dq_popped;
	pg_atomic_uint64 dq_victims;
	pg_atomic_uint64 dq_victims_multi;	/* ... of several visits by then */
	pg_atomic_uint64 dq_drop_absent;	/* no page of the extent resident */
	pg_atomic_uint64 dq_drop_busy;	/* pinned, dirty or gone */
	pg_atomic_uint64 dq_drop_visit; /* extent in a visit */
	pg_atomic_uint64 dq_drop_pred;	/* a scan will read it */
	pg_atomic_uint64 dq_requeued;	/* busy or in a visit: one more turn */
	pg_atomic_uint64 dq_drop_notready;	/* left: the oldest is too recent */

	/* Admission through a ring (bac_debug_trace only) */
	pg_atomic_uint64 ring_requests;	/* read requests that needed buffers */
	pg_atomic_uint64 ring_marked;	/* ... read through the ring */

	/* Reads started (bac_debug_trace only), see BacCountRead */
	pg_atomic_uint64 read_hist[BAC_EXTENT_PAGES];	/* by size - 1 */
	pg_atomic_uint64 read_misaligned;	/* first block not a multiple of 16 */
	pg_atomic_uint64 read_single_api;	/* StartReadBuffer (singular) */
	pg_atomic_uint64 cut_same;	/* < 16: resident block, same extent */
	pg_atomic_uint64 cut_next;	/* < 16: resident block, next extent */
	pg_atomic_uint64 cut_end;	/* < 16: end of the requested range */
	pg_atomic_uint64 cut_limit;	/* < 16: smgr limit (segment boundary) */
	pg_atomic_uint64 cut_io;	/* < 16: shortened when the I/O started */

	uint32		ext_mask;		/* extent table size - 1 */

	/* Window of H (see BacAfterEviction) */
	pg_atomic_uint64 win_insp;
	pg_atomic_uint64 win_score;
	pg_atomic_uint32 win_evict;
} BacControl;

extern PGDLLIMPORT BacMeta *BacMetaArray;
extern PGDLLIMPORT BacControl *BacCtl;
extern PGDLLIMPORT BacExtent *BacExtentArray;
extern PGDLLIMPORT BacScan *BacScanArray;
extern PGDLLIMPORT BacScanLen *BacScanLenArray;
extern PGDLLIMPORT BacNotice *BacNoticeArray;
extern PGDLLIMPORT BacRel *BacRelArray;
extern PGDLLIMPORT pg_atomic_uint64 *BacDeadQueue;
extern PGDLLIMPORT pg_atomic_uint32 *BacDeadQueueTime;

/* Ages and intervals are capped at 2^31 (half the 32-bit time range) */
#define BAC_MAX_AGE		((uint32) 0x80000000)

extern void BacTraceUnload(int buf_id);
extern void BacTraceInvariants(void);
extern void BacAfterEviction(int inspections, int skipped, int deferrals,
							 bool fallback,
							 bool pinned, bool empty, uint32 score);
extern void BacExtentVisit(int buf_id);
extern bool BacExtentScore(int buf_id, uint32 now, uint32 *score,
						   uint32 *age, BacClass *cls);
extern void BacCountInVisit(void);
extern void BacTraceVictim(int buf_id, uint32 now);
extern void BacScanAdvance(const RelFileLocator *rlocator, BlockNumber blk,
						   int nblocks);
extern uint32 BacScanAdjust(int buf_id, uint32 now, uint32 score,
							bool candidate, BacClass *cls);
extern void BacScanObserve(void);
extern void BacScanSnapshotTake(uint32 now);
extern void BacScanSnapshotDrop(void);
extern uint64 BacNoticeRegister(Relation rel, TIDBitmap *tbm, dsa_area *dsa,
								bool parallel);
extern void BacNoticeAttach(uint64 handle, const RelFileLocator *rlocator);
extern void BacNoticeDetachAll(void);
extern void BacNoticeEnd(uint64 handle, bool owner);
extern bool BacRingAdmit(const RelFileLocator *rlocator, BlockNumber blk);
extern BufferDesc *BacDeadQueueVictim(uint32 now, uint64 *buf_state,
									  int *tried, uint32 *score);

/* Why a read started with fewer than 16 blocks (BacCountRead) */
typedef enum BacReadCut
{
	BAC_CUT_NONE,				/* 16 blocks */
	BAC_CUT_SAME,
	BAC_CUT_NEXT,
	BAC_CUT_END,
	BAC_CUT_LIMIT,
	BAC_CUT_IO,
} BacReadCut;

extern void BacCountRead(BlockNumber first, int nblocks, bool single_api,
						 BacReadCut cut);
extern void BacOnSeqLoad(int buf_id);
extern void BacCountSiblings(int evicted, int absent, int pinned, int dirty,
							 int noseq, int changed);

/*
 * H: moving average of the scores of the evicted pages, used only by the
 * background writer (see BacBgwriterReusable).
 */
static inline uint32
BacThreshold(void)
{
	if (!bac_adaptive_threshold)
		return (uint32) NBuffers;
	return pg_atomic_read_u32(&BacCtl->threshold);
}

/* Current virtual time (low 32 bits) */
static inline uint32
BacNow(void)
{
	return (uint32) pg_atomic_read_u64(&BacCtl->now);
}

/* Time elapsed since 'then', modulo 2^32, capped at BAC_MAX_AGE */
static inline uint32
BacElapsed(uint32 now, uint32 then)
{
	uint32		d = now - then;

	return d > BAC_MAX_AGE ? BAC_MAX_AGE : d;
}

/*
 * A page already in the pool was pinned by the default strategy.  Called by
 * PinBuffer() after its CAS succeeded.  No lock: concurrent updates of the
 * same entry only make the estimate less precise.
 */
static inline void
BacOnAccess(int buf_id)
{
	BacMeta    *m = &BacMetaArray[buf_id];
	uint32		now = BacNow();
	uint32		d = BacElapsed(now, m->last);
	uint16		nref = m->nref;

	if (nref == 1)
	{
		/* first interval: take it as the estimate, with half of it as error */
		m->gap = d;
		m->err = d / 2;
	}
	else if (nref >= 2)
	{
		double		diff = (double) d - (double) m->gap;
		double		gap;

		m->err = (uint32) (diff < 0 ? -diff : diff);
		gap = (double) m->gap + bac_alpha * diff;
		m->gap = gap <= 0 ? 0 : (gap >= BAC_MAX_AGE ? BAC_MAX_AGE : (uint32) gap);
	}
	m->last = now;
	if (nref < PG_UINT16_MAX)
		m->nref = nref + 1;

	/* a page of a scan: its extent is visited too */
	if ((m->flags & BAC_SEQ) && BacExtentStatsOn())
		BacExtentVisit(buf_id);
}

/* A new page was loaded into the buffer (its new tag was just written) */
static inline void
BacOnLoad(int buf_id)
{
	BacMeta    *m = &BacMetaArray[buf_id];

	m->last = BacNow();
	m->gap = 0;
	m->err = 0;
	m->nref = 1;
	m->defer = 0;
	m->flags = 0;
	m->ext_fp = 0;
}

/* The buffer's page left the pool (its tag was cleared) */
static inline void
BacOnInvalidate(int buf_id)
{
	if (unlikely(bac_debug_trace))
		BacTraceUnload(buf_id);
	memset(&BacMetaArray[buf_id], 0, sizeof(BacMeta));
}

/*
 * Score of a page: how long until it is expected to be used again (in
 * virtual time); a higher score means the page comes back later.
 *
 * Pages with an interval estimate (nref >= 2), with expected = gap + err:
 * while age <= expected, score = expected - age (time left until the latest
 * expected return); once age > expected (the page is late, its pattern
 * broke), score = age.  Pages seen once: score = age.
 */
static inline uint32
BacScoreOf(uint32 last, uint32 gap, uint32 err, uint32 nref, uint32 now)
{
	uint32		age = BacElapsed(now, last);

	if (nref >= 2)
	{
		uint64		expected = (uint64) gap + err;

		if (expected > BAC_MAX_AGE)
			expected = BAC_MAX_AGE;
		if (age <= (uint32) expected)
			return (uint32) expected - age;
		return age;
	}
	return age;
}

static inline uint32
BacScore(const BacMeta *m, uint32 now)
{
	return BacScoreOf(m->last, m->gap, m->err, m->nref, now);
}

/*
 * Score of a page by its own history.  bac_extent_rate off: BacScore.
 * bac_extent_rate on (iteration 3b, two classes, as the "one visit" queue of
 * 2Q/S3-FIFO):
 *  - one access (nref < 2): BAC_ONE_VISIT + age, so that pages seen once
 *    leave first, the oldest first;
 *  - several accesses: m = gap, its mean interval, so that the pages with the
 *    longest interval leave first; once age > 4 m (it stopped coming back),
 *    BAC_ONE_VISIT + age, joining the queue of the pages seen once.
 */
static inline uint32
BacPageOwnScore(const BacMeta *m, uint32 now, BacClass *cls)
{
	uint32		age;
	uint32		gap;

	if (!BacExtentRateOn())
	{
		*cls = BAC_CLASS_NONE;
		return BacScore(m, now);
	}
	age = BacElapsed(now, m->last);
	if (m->nref < 2)
	{
		*cls = BAC_CLASS_ONE;
		return BAC_ONE_VISIT + age;
	}
	gap = Min(m->gap, BAC_ONE_VISIT - 1);
	if ((uint64) age > 4 * (uint64) gap)
	{
		*cls = BAC_CLASS_STOPPED;
		return BAC_ONE_VISIT + age;
	}
	*cls = BAC_CLASS_MULTI;
	return gap;
}

/*
 * Score of the unit of the page in a buffer, and its class: for a page of a
 * scan (BAC_SEQ), the score of its extent (BacExtentScore), so that the 16
 * pages of an extent have the same score; the score of the page itself when
 * the extent has no entry or bac_extent_stats is off.  For a candidate of the
 * clock sweep, a page of a scan whose extent is being visited (last touch
 * less than BacExtentVisitWindow() ago: a scan is inside it) has score 0, so
 * that the extent is not evicted under the scan.  With bac_scan_predict, a
 * page of a scan that a running scan will reach scores its predicted time
 * until then, and every other unit is raised above all predicted pages (see
 * BacScanAdjust).  The tag is read without a lock: a race only gives a wrong
 * score.
 */
static inline uint32
BacUnitScore(int buf_id, uint32 now, bool candidate, BacClass *cls)
{
	BacMeta    *m = &BacMetaArray[buf_id];
	bool		seq = (m->flags & BAC_SEQ) != 0;
	uint32		score;
	uint32		age;

	if (seq && BacExtentStatsOn() &&
		BacExtentScore(buf_id, now, &score, &age, cls))
	{
		if (candidate && age < BacExtentVisitWindow())
		{
			*cls = BAC_CLASS_VISIT;
			return 0;
		}
	}
	else
		score = BacPageOwnScore(m, now, cls);

	/*
	 * G: a page of a scan that a running scan will read scores the predicted
	 * time until then, below 16 * NBuffers; everything else (pages of scans
	 * that no scan will reach, and pages that are not of a scan) scores
	 * 16 * NBuffers + its score without G, so that among them the order
	 * without G holds.
	 */
	if (BacScanPredictOn())
	{
		if (seq)
			score = BacScanAdjust(buf_id, now, score, candidate, cls);
		else
			score = (uint32) Min((uint64) NBuffers * 16 + score,
								 (uint64) PG_UINT32_MAX);
	}
	return score;
}

static inline uint32
BacPageScore(int buf_id, uint32 now)
{
	BacClass	cls;

	return BacUnitScore(buf_id, now, false, &cls);
}

static inline uint32
BacCandidateScore(int buf_id, uint32 now)
{
	BacClass	cls;
	uint32		score = BacUnitScore(buf_id, now, true, &cls);

	if (cls == BAC_CLASS_VISIT)
		BacCountInVisit();
	return score;
}

/*
 * Background writer test (bac_bgwriter_aligned): a buffer is reusable when
 * it holds no page or its score is above bac_bgwriter_margin * H, i.e. the
 * pages that the sweep is about to evict.  The caller checks the refcount.
 */
static inline bool
BacBgwriterReusable(int buf_id, uint64 buf_state)
{
	if (!(buf_state & BM_TAG_VALID))
		return true;
	return BacPageScore(buf_id, BacNow()) >
		(uint32) (bac_bgwriter_margin * BacThreshold());
}

#endif							/* BAC_H */

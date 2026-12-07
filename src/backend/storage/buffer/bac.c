/*-------------------------------------------------------------------------
 *
 * bac.c
 *	  BAC (Boundary-Aligned Clock) replacement policy: shared state.
 *
 * See storage/bac.h.  The shared memory is only requested when bac_enabled
 * is on, so a server with BAC disabled has the same memory layout as the
 * baseline.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/bac.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "port/pg_bitutils.h"
#include "storage/bac.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"
#include "utils/rel.h"
#include "utils/timestamp.h"

/* GUC variables (see guc_parameters.dat) */
bool		bac_enabled = false;
double		bac_alpha = 0.5;
int			bac_target_inspections = 8;
int			bac_max_inspections = 64;
bool		bac_adaptive_threshold = true;
bool		bac_bgwriter_aligned = true;
double		bac_bgwriter_margin = 0.75;
int			bac_dirty_max_defer = 2;
bool		bac_debug_trace = false;
bool		bac_extent_stats = true;
bool		bac_extent_evict = true;
bool		bac_extent_rate = true;
bool		bac_scan_predict = true;
bool		bac_scan_notice = true;
bool		bac_dead_queue = false;
bool		bac_ring_admit = false;

/* Pointers to shared state (NULL when BAC is disabled) */
BacMeta    *BacMetaArray = NULL;
BacControl *BacCtl = NULL;
BacExtent  *BacExtentArray = NULL;
BacScan    *BacScanArray = NULL;
BacScanLen *BacScanLenArray = NULL;
BacNotice  *BacNoticeArray = NULL;
BacRel	   *BacRelArray = NULL;
pg_atomic_uint64 *BacDeadQueue = NULL;
pg_atomic_uint32 *BacDeadQueueTime = NULL;

static uint32 BacExtentTableSize(void);
static uint32 BacDeadQueueSize(void);
static void BacShmemRequest(void *arg);
static void BacShmemInit(void *arg);

const ShmemCallbacks BacShmemCallbacks = {
	.request_fn = BacShmemRequest,
	.init_fn = BacShmemInit,
};

static void
BacShmemRequest(void *arg)
{
	if (!bac_enabled)
		return;

	ShmemRequestStruct(.name = "BAC Control",
					   .size = sizeof(BacControl),
					   .ptr = (void **) &BacCtl
		);
	ShmemRequestStruct(.name = "BAC Buffer Metadata",
					   .size = mul_size(NBuffers, sizeof(BacMeta)),
					   .ptr = (void **) &BacMetaArray
		);
	ShmemRequestStruct(.name = "BAC Extent Table",
					   .size = mul_size(BacExtentTableSize(), sizeof(BacExtent)),
					   .ptr = (void **) &BacExtentArray
		);
	ShmemRequestStruct(.name = "BAC Scan Table",
					   .size = mul_size(BAC_SCAN_SLOTS, sizeof(BacScan)),
					   .ptr = (void **) &BacScanArray
		);
	ShmemRequestStruct(.name = "BAC Scan Lengths",
					   .size = mul_size(BAC_SCAN_LEN_SLOTS, sizeof(BacScanLen)),
					   .ptr = (void **) &BacScanLenArray
		);
	ShmemRequestStruct(.name = "BAC Scan Notices",
					   .size = mul_size(BAC_NOTICE_SLOTS, sizeof(BacNotice)),
					   .ptr = (void **) &BacNoticeArray
		);
	ShmemRequestStruct(.name = "BAC Relations",
					   .size = mul_size(BAC_REL_SLOTS, sizeof(BacRel)),
					   .ptr = (void **) &BacRelArray
		);
	ShmemRequestStruct(.name = "BAC Dead Queue",
					   .size = mul_size(BacDeadQueueSize(), sizeof(pg_atomic_uint64)),
					   .ptr = (void **) &BacDeadQueue
		);
	ShmemRequestStruct(.name = "BAC Dead Queue Times",
					   .size = mul_size(BacDeadQueueSize(), sizeof(pg_atomic_uint32)),
					   .ptr = (void **) &BacDeadQueueTime
		);
}

static uint32
BacDeadQueueSize(void)
{
	return Max((uint32) NBuffers / BAC_EXTENT_PAGES, 64);
}

/*
 * Entries of the extent table: NBuffers / 4 (4 times the extents that fit in
 * the pool), rounded up to a power of 2, at least 1024.
 */
static uint32
BacExtentTableSize(void)
{
	return pg_nextpower2_32(Max((uint32) NBuffers / 4, 1024));
}

static void
BacShmemInit(void *arg)
{
	if (!bac_enabled)
		return;

	memset(BacMetaArray, 0, mul_size(NBuffers, sizeof(BacMeta)));
	memset(BacExtentArray, 0, mul_size(BacExtentTableSize(), sizeof(BacExtent)));
	BacCtl->ext_mask = BacExtentTableSize() - 1;
	memset(BacScanArray, 0, mul_size(BAC_SCAN_SLOTS, sizeof(BacScan)));
	for (int i = 0; i < BAC_SCAN_SLOTS; i++)
		pg_atomic_init_u32(&BacScanArray[i].gen, 0);
	memset(BacScanLenArray, 0, mul_size(BAC_SCAN_LEN_SLOTS, sizeof(BacScanLen)));
	for (int i = 0; i < BAC_SCAN_SLOTS / 64; i++)
		pg_atomic_init_u64(&BacCtl->scan_used[i], 0);
	pg_atomic_init_u64(&BacCtl->scan_claims, 0);
	pg_atomic_init_u64(&BacCtl->scan_reused, 0);
	pg_atomic_init_u64(&BacCtl->scan_restarts, 0);
	pg_atomic_init_u64(&BacCtl->scan_full, 0);
	pg_atomic_init_u64(&BacCtl->scan_ended, 0);
	pg_atomic_init_u64(&BacCtl->scan_obs, 0);
	pg_atomic_init_u64(&BacCtl->scan_active_sum, 0);
	pg_atomic_init_u64(&BacCtl->scan_expired_sum, 0);
	pg_atomic_init_u32(&BacCtl->scan_active_max, 0);
	pg_atomic_init_u32(&BacCtl->pred_next, 0);
	pg_atomic_init_u64(&BacCtl->pred_taken, 0);
	pg_atomic_init_u64(&BacCtl->pred_lost, 0);
	pg_atomic_init_u64(&BacCtl->pred_seen, 0);
	for (int i = 0; i < 2; i++)
	{
		pg_atomic_init_u64(&BacCtl->pred_n[i], 0);
		pg_atomic_init_u64(&BacCtl->pred_sum_t[i], 0);
		pg_atomic_init_u64(&BacCtl->pred_sum_real[i], 0);
		pg_atomic_init_u64(&BacCtl->pred_sum_abserr[i], 0);
		pg_atomic_init_u64(&BacCtl->pred_within[i], 0);
	}
	for (int i = 0; i < BAC_PRED_SAMPLES; i++)
	{
		pg_atomic_init_u32(&BacCtl->pred[i].state, 0);
		BacCtl->pred[i].relNumber = InvalidRelFileNumber;
	}

	memset(BacNoticeArray, 0, mul_size(BAC_NOTICE_SLOTS, sizeof(BacNotice)));
	for (int i = 0; i < BAC_NOTICE_SLOTS; i++)
	{
		pg_atomic_init_u32(&BacNoticeArray[i].gen, 0);
		pg_atomic_init_u32(&BacNoticeArray[i].front, 0);
		pg_atomic_init_u32(&BacNoticeArray[i].anchor_now, 0);
	}
	SpinLockInit(&BacCtl->notice_lock);
	for (int i = 0; i < BAC_NOTICE_SLOTS / 64; i++)
		pg_atomic_init_u64(&BacCtl->notice_used[i], 0);
	pg_atomic_init_u64(&BacCtl->notice_registered, 0);
	pg_atomic_init_u64(&BacCtl->notice_released, 0);
	pg_atomic_init_u64(&BacCtl->notice_expired, 0);
	pg_atomic_init_u64(&BacCtl->notice_full, 0);
	pg_atomic_init_u64(&BacCtl->notice_too_big, 0);
	pg_atomic_init_u64(&BacCtl->notice_active_sum, 0);
	pg_atomic_init_u32(&BacCtl->notice_active_max, 0);
	pg_atomic_init_u64(&BacCtl->vic_pred_notice, 0);
	pg_atomic_init_u64(&BacCtl->vic_pred_g, 0);

	memset(BacRelArray, 0, mul_size(BAC_REL_SLOTS, sizeof(BacRel)));
	for (uint32 i = 0; i < BacDeadQueueSize(); i++)
	{
		pg_atomic_init_u64(&BacDeadQueue[i], 0);
		pg_atomic_init_u32(&BacDeadQueueTime[i], 0);
	}
	pg_atomic_init_u64(&BacCtl->dq_head, 0);
	pg_atomic_init_u64(&BacCtl->dq_tail, 0);
	pg_atomic_init_u64(&BacCtl->dq_pushed, 0);
	pg_atomic_init_u64(&BacCtl->dq_overwritten, 0);
	pg_atomic_init_u64(&BacCtl->dq_popped, 0);
	pg_atomic_init_u64(&BacCtl->dq_victims, 0);
	pg_atomic_init_u64(&BacCtl->dq_victims_multi, 0);
	pg_atomic_init_u64(&BacCtl->dq_drop_absent, 0);
	pg_atomic_init_u64(&BacCtl->dq_drop_busy, 0);
	pg_atomic_init_u64(&BacCtl->dq_drop_visit, 0);
	pg_atomic_init_u64(&BacCtl->dq_drop_pred, 0);
	pg_atomic_init_u64(&BacCtl->dq_requeued, 0);
	pg_atomic_init_u64(&BacCtl->dq_drop_notready, 0);

	pg_atomic_init_u64(&BacCtl->ring_requests, 0);
	pg_atomic_init_u64(&BacCtl->ring_marked, 0);

	pg_atomic_init_u64(&BacCtl->now, 0);
	pg_atomic_init_u32(&BacCtl->threshold, (uint32) NBuffers);
	pg_atomic_init_u64(&BacCtl->inspections, 0);
	pg_atomic_init_u64(&BacCtl->evictions, 0);
	pg_atomic_init_u64(&BacCtl->fallbacks, 0);
	pg_atomic_init_u64(&BacCtl->deferrals, 0);
	pg_atomic_init_u64(&BacCtl->pinned_victims, 0);
	pg_atomic_init_u64(&BacCtl->empty_takes, 0);
	pg_atomic_init_u64(&BacCtl->empty_insp, 0);
	pg_atomic_init_u64(&BacCtl->seq_loads, 0);
	pg_atomic_init_u64(&BacCtl->ext_found, 0);
	pg_atomic_init_u64(&BacCtl->ext_new, 0);
	pg_atomic_init_u64(&BacCtl->ext_replaced, 0);
	pg_atomic_init_u64(&BacCtl->ext_evictions, 0);
	pg_atomic_init_u64(&BacCtl->sib_evicted, 0);
	pg_atomic_init_u64(&BacCtl->sib_absent, 0);
	pg_atomic_init_u64(&BacCtl->sib_pinned, 0);
	pg_atomic_init_u64(&BacCtl->sib_dirty, 0);
	pg_atomic_init_u64(&BacCtl->sib_noseq, 0);
	pg_atomic_init_u64(&BacCtl->sib_changed, 0);
	pg_atomic_init_u64(&BacCtl->skipped, 0);
	pg_atomic_init_u64(&BacCtl->in_visit, 0);
	pg_atomic_init_u64(&BacCtl->ext_visits, 0);
	pg_atomic_init_u64(&BacCtl->slot_hits, 0);
	pg_atomic_init_u64(&BacCtl->slot_misses, 0);
	pg_atomic_init_u32(&BacCtl->g0, (uint32) NBuffers);
	pg_atomic_init_u64(&BacCtl->vic_seq, 0);
	pg_atomic_init_u64(&BacCtl->vic_stopped, 0);
	for (int i = 0; i < 5; i++)
	{
		pg_atomic_init_u64(&BacCtl->vic_visits[i], 0);
		pg_atomic_init_u64(&BacCtl->vic_m[i], 0);
	}
	for (int i = 0; i < 2; i++)
		for (int j = 0; j < BAC_NCLASSES; j++)
			pg_atomic_init_u64(&BacCtl->vic_class[i][j], 0);
	for (int i = 0; i < BAC_EXTENT_PAGES; i++)
		pg_atomic_init_u64(&BacCtl->read_hist[i], 0);
	pg_atomic_init_u64(&BacCtl->read_misaligned, 0);
	pg_atomic_init_u64(&BacCtl->read_single_api, 0);
	pg_atomic_init_u64(&BacCtl->cut_same, 0);
	pg_atomic_init_u64(&BacCtl->cut_next, 0);
	pg_atomic_init_u64(&BacCtl->cut_end, 0);
	pg_atomic_init_u64(&BacCtl->cut_limit, 0);
	pg_atomic_init_u64(&BacCtl->cut_io, 0);
	pg_atomic_init_u64(&BacCtl->win_insp, 0);
	pg_atomic_init_u64(&BacCtl->win_score, 0);
	pg_atomic_init_u32(&BacCtl->win_evict, 0);
}

/*
 * Batched bookkeeping after each eviction by the BAC sweep, and the single
 * update of H.
 *
 * H is observed, not controlled: it is a moving average of the scores of the
 * evicted pages, and only the background writer uses it.  Every backend adds
 * up its inspections, evictions and evicted scores locally and, every
 * BAC_FLUSH_EVERY evictions, adds them to shared counters (win_insp,
 * win_score, win_evict).  When win_evict reaches BAC_WINDOW_EVICTIONS, only
 * the backend that wins the CAS resetting win_evict closes the window: it sets
 * H <- 0.9 * H + 0.1 * (win_score / win_evict).  H stays in
 * [64, 16 * NBuffers].  The other backends never change H.  Values added
 * between that CAS and the reset of the other counters may count in either
 * window, which is harmless.
 *
 * A buffer taken because it holds no page (while the pool is still filling
 * up) is not a decision of the policy: neither it nor its inspections enter
 * the window, nor the inspection/eviction totals; it is counted apart.
 */
#define BAC_FLUSH_EVERY		16
#define BAC_WINDOW_EVICTIONS 512
#define BAC_MIN_THRESHOLD	64

static int	local_inspections = 0;
static int	local_evictions = 0;
static int	local_fallbacks = 0;
static int	local_pinned = 0;
static int	local_deferrals = 0;
static int	local_empty = 0;
static uint64 local_score = 0;
static uint64 local_empty_insp = 0;

/* extent counters of this backend, flushed with the others */
static struct
{
	uint64		seq_loads,
				ext_found,
				ext_new,
				ext_replaced,
				ext_evictions,
				sib_evicted,
				sib_absent,
				sib_pinned,
				sib_dirty,
				sib_noseq,
				sib_changed,
				skipped,
				in_visit,
				ext_visits,
				slot_hits,
				slot_misses,
				vic_seq,
				vic_stopped,
				read_misaligned,
				read_single_api,
				cut_same,
				cut_next,
				cut_end,
				cut_limit,
				cut_io,
				vic_pred_notice,
				vic_pred_g;
	uint64		read_hist[BAC_EXTENT_PAGES];
	uint64		vic_visits[5];
	uint64		vic_m[5];
	uint64		vic_class[2][BAC_NCLASSES];
} local_ext;

#define BAC_FLUSH_EXT(field) \
	do { \
		if (local_ext.field) \
			pg_atomic_fetch_add_u64(&BacCtl->field, local_ext.field); \
	} while (0)

void
BacAfterEviction(int inspections, int skipped, int deferrals, bool fallback,
				 bool pinned, bool empty, uint32 score)
{
	uint32		win_evict;

	local_deferrals += deferrals;
	local_ext.skipped += skipped;
	if (unlikely(pinned))
	{
		local_pinned++;
		elog(WARNING, "BAC: evicted a buffer that another backend had pinned");
	}
	if (empty)
	{
		/* not a decision of the policy: kept out of the window of H */
		local_empty++;
		local_empty_insp += inspections;
		return;
	}
	local_inspections += inspections;
	local_evictions++;
	local_score += score;
	if (fallback)
		local_fallbacks++;

	if (local_evictions < BAC_FLUSH_EVERY)
		return;

	/* statistics, for tracing */
	pg_atomic_fetch_add_u64(&BacCtl->inspections, local_inspections);
	pg_atomic_fetch_add_u64(&BacCtl->evictions, local_evictions);
	if (local_fallbacks)
		pg_atomic_fetch_add_u64(&BacCtl->fallbacks, local_fallbacks);
	if (local_pinned)
		pg_atomic_fetch_add_u64(&BacCtl->pinned_victims, local_pinned);
	if (local_deferrals)
		pg_atomic_fetch_add_u64(&BacCtl->deferrals, local_deferrals);
	if (local_empty)
		pg_atomic_fetch_add_u64(&BacCtl->empty_takes, local_empty);
	if (local_empty_insp)
		pg_atomic_fetch_add_u64(&BacCtl->empty_insp, local_empty_insp);
	BAC_FLUSH_EXT(seq_loads);
	BAC_FLUSH_EXT(ext_found);
	BAC_FLUSH_EXT(ext_new);
	BAC_FLUSH_EXT(ext_replaced);
	BAC_FLUSH_EXT(ext_evictions);
	BAC_FLUSH_EXT(sib_evicted);
	BAC_FLUSH_EXT(sib_absent);
	BAC_FLUSH_EXT(sib_pinned);
	BAC_FLUSH_EXT(sib_dirty);
	BAC_FLUSH_EXT(sib_noseq);
	BAC_FLUSH_EXT(sib_changed);
	BAC_FLUSH_EXT(skipped);
	BAC_FLUSH_EXT(in_visit);
	BAC_FLUSH_EXT(ext_visits);
	BAC_FLUSH_EXT(slot_hits);
	BAC_FLUSH_EXT(slot_misses);
	BAC_FLUSH_EXT(vic_seq);
	BAC_FLUSH_EXT(vic_stopped);
	for (int i = 0; i < 5; i++)
	{
		BAC_FLUSH_EXT(vic_visits[i]);
		BAC_FLUSH_EXT(vic_m[i]);
	}
	for (int i = 0; i < 2; i++)
		for (int j = 0; j < BAC_NCLASSES; j++)
			BAC_FLUSH_EXT(vic_class[i][j]);
	BAC_FLUSH_EXT(read_misaligned);
	BAC_FLUSH_EXT(read_single_api);
	BAC_FLUSH_EXT(cut_same);
	BAC_FLUSH_EXT(cut_next);
	BAC_FLUSH_EXT(cut_end);
	BAC_FLUSH_EXT(cut_limit);
	BAC_FLUSH_EXT(cut_io);
	BAC_FLUSH_EXT(vic_pred_notice);
	BAC_FLUSH_EXT(vic_pred_g);
	for (int i = 0; i < BAC_EXTENT_PAGES; i++)
		BAC_FLUSH_EXT(read_hist[i]);
	memset(&local_ext, 0, sizeof(local_ext));

	/* the window of H (inspections and scores first, then evictions) */
	pg_atomic_fetch_add_u64(&BacCtl->win_insp, local_inspections);
	pg_atomic_fetch_add_u64(&BacCtl->win_score, local_score);
	win_evict = pg_atomic_add_fetch_u32(&BacCtl->win_evict, local_evictions);

	local_inspections = local_evictions = local_fallbacks = local_pinned = 0;
	local_deferrals = local_empty = 0;
	local_score = 0;
	local_empty_insp = 0;

	if (win_evict >= BAC_WINDOW_EVICTIONS)
	{
		uint32		expected = win_evict;

		if (pg_atomic_compare_exchange_u32(&BacCtl->win_evict, &expected, 0))
		{
			uint64		win_insp = pg_atomic_exchange_u64(&BacCtl->win_insp, 0);
			uint64		win_score = pg_atomic_exchange_u64(&BacCtl->win_score, 0);
			double		avg = (double) win_insp / win_evict;
			double		avg_score = (double) win_score / win_evict;
			uint32		oldH = pg_atomic_read_u32(&BacCtl->threshold);
			uint32		newH = oldH;

			if (bac_adaptive_threshold)
			{
				double		h = 0.9 * oldH + 0.1 * avg_score;

				h = Max(h, BAC_MIN_THRESHOLD);
				h = Min(h, (double) NBuffers * 16);
				newH = (uint32) h;
				if (newH != oldH)
					pg_atomic_write_u32(&BacCtl->threshold, newH);
			}

			if (unlikely(bac_debug_trace))
				elog(LOG, "BAC adjust avg_insp=%.2f win_insp=" UINT64_FORMAT " win_evict=%u avg_score=%.0f H=%u->%u total_insp=" UINT64_FORMAT " total_evict=" UINT64_FORMAT " total_fallback=" UINT64_FORMAT " total_defer=" UINT64_FORMAT " pinned_victims=" UINT64_FORMAT " total_empty=" UINT64_FORMAT " now=%u",
					 avg, win_insp, win_evict, avg_score, oldH, newH,
					 pg_atomic_read_u64(&BacCtl->inspections),
					 pg_atomic_read_u64(&BacCtl->evictions),
					 pg_atomic_read_u64(&BacCtl->fallbacks),
					 pg_atomic_read_u64(&BacCtl->deferrals),
					 pg_atomic_read_u64(&BacCtl->pinned_victims),
					 pg_atomic_read_u64(&BacCtl->empty_takes),
					 BacNow());
			if (unlikely(bac_debug_trace))
				elog(LOG, "BAC extent seq_loads=" UINT64_FORMAT " ext_found=" UINT64_FORMAT " ext_new=" UINT64_FORMAT " ext_replaced=" UINT64_FORMAT " ext_evictions=" UINT64_FORMAT " sib_evicted=" UINT64_FORMAT " sib_absent=" UINT64_FORMAT " sib_pinned=" UINT64_FORMAT " sib_dirty=" UINT64_FORMAT " sib_noseq=" UINT64_FORMAT " sib_changed=" UINT64_FORMAT " empty_insp=" UINT64_FORMAT " skipped=" UINT64_FORMAT " in_visit=" UINT64_FORMAT,
					 pg_atomic_read_u64(&BacCtl->seq_loads),
					 pg_atomic_read_u64(&BacCtl->ext_found),
					 pg_atomic_read_u64(&BacCtl->ext_new),
					 pg_atomic_read_u64(&BacCtl->ext_replaced),
					 pg_atomic_read_u64(&BacCtl->ext_evictions),
					 pg_atomic_read_u64(&BacCtl->sib_evicted),
					 pg_atomic_read_u64(&BacCtl->sib_absent),
					 pg_atomic_read_u64(&BacCtl->sib_pinned),
					 pg_atomic_read_u64(&BacCtl->sib_dirty),
					 pg_atomic_read_u64(&BacCtl->sib_noseq),
					 pg_atomic_read_u64(&BacCtl->sib_changed),
					 pg_atomic_read_u64(&BacCtl->empty_insp),
					 pg_atomic_read_u64(&BacCtl->skipped),
					 pg_atomic_read_u64(&BacCtl->in_visit));
			if (unlikely(bac_debug_trace))
				elog(LOG, "BAC rate g0=%u ext_visits=" UINT64_FORMAT " slot_hits=" UINT64_FORMAT " slot_misses=" UINT64_FORMAT " vic_seq=" UINT64_FORMAT " vic_stopped=" UINT64_FORMAT " vic_visits=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT " vic_m=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT,
					 pg_atomic_read_u32(&BacCtl->g0),
					 pg_atomic_read_u64(&BacCtl->ext_visits),
					 pg_atomic_read_u64(&BacCtl->slot_hits),
					 pg_atomic_read_u64(&BacCtl->slot_misses),
					 pg_atomic_read_u64(&BacCtl->vic_seq),
					 pg_atomic_read_u64(&BacCtl->vic_stopped),
					 pg_atomic_read_u64(&BacCtl->vic_visits[0]),
					 pg_atomic_read_u64(&BacCtl->vic_visits[1]),
					 pg_atomic_read_u64(&BacCtl->vic_visits[2]),
					 pg_atomic_read_u64(&BacCtl->vic_visits[3]),
					 pg_atomic_read_u64(&BacCtl->vic_visits[4]),
					 pg_atomic_read_u64(&BacCtl->vic_m[0]),
					 pg_atomic_read_u64(&BacCtl->vic_m[1]),
					 pg_atomic_read_u64(&BacCtl->vic_m[2]),
					 pg_atomic_read_u64(&BacCtl->vic_m[3]),
					 pg_atomic_read_u64(&BacCtl->vic_m[4]));
			if (unlikely(bac_debug_trace))
			{
				uint64		c[2][BAC_NCLASSES];

				for (int i = 0; i < 2; i++)
					for (int j = 0; j < BAC_NCLASSES; j++)
						c[i][j] = pg_atomic_read_u64(&BacCtl->vic_class[i][j]);
				/* order of each list: none, one, multi, stopped, visit, pred */
				elog(LOG, "BAC classes vic_page=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT " vic_seq=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT,
					 c[0][0], c[0][1], c[0][2], c[0][3], c[0][4], c[0][5],
					 c[1][0], c[1][1], c[1][2], c[1][3], c[1][4], c[1][5]);
				BacScanObserve();
			}
			if (unlikely(bac_debug_trace))
			{
				char		hist[BAC_EXTENT_PAGES * 21];
				int			len = 0;

				for (int i = 0; i < BAC_EXTENT_PAGES; i++)
					len += snprintf(hist + len, sizeof(hist) - len, "%s" UINT64_FORMAT,
									i ? "," : "",
									pg_atomic_read_u64(&BacCtl->read_hist[i]));
				elog(LOG, "BAC reads hist=%s misaligned=" UINT64_FORMAT " single_api=" UINT64_FORMAT " cut_same=" UINT64_FORMAT " cut_next=" UINT64_FORMAT " cut_end=" UINT64_FORMAT " cut_limit=" UINT64_FORMAT " cut_io=" UINT64_FORMAT,
					 hist,
					 pg_atomic_read_u64(&BacCtl->read_misaligned),
					 pg_atomic_read_u64(&BacCtl->read_single_api),
					 pg_atomic_read_u64(&BacCtl->cut_same),
					 pg_atomic_read_u64(&BacCtl->cut_next),
					 pg_atomic_read_u64(&BacCtl->cut_end),
					 pg_atomic_read_u64(&BacCtl->cut_limit),
					 pg_atomic_read_u64(&BacCtl->cut_io));
			}
		}
	}
}

/*
 * Extent table (iterations 2 and 3).
 *
 * Key: (tablespace, database, relation, fork, block / 16), hashed to 64 bits;
 * the slot is hash & mask and the fingerprint the high 32 bits | 1.  A lookup
 * checks 4 consecutive slots.  A new extent takes an empty slot among them,
 * or the one with the oldest touch.  No locks: a race only loses or mixes a
 * history, and a fingerprint that does not match means "no history".
 *
 * The slot and fingerprint found for a page of a scan are cached in its
 * BacMeta (ext_slot, ext_fp), so that hits and scores do not hash the tag
 * again; the cache is trusted only while the slot still holds that
 * fingerprint.
 */
#define BAC_EXTENT_PROBES	4

/* G0: batch of visit intervals of this backend, see BacExtentTouch */
#define BAC_G0_BATCH		16

static uint64 local_g0_sum = 0;
static int	local_g0_n = 0;

static inline uint64
BacExtentHash(const BufferTag *tag)
{
	uint32		key[5];

	key[0] = tag->spcOid;
	key[1] = tag->dbOid;
	key[2] = tag->relNumber;
	key[3] = (uint32) tag->forkNum;
	key[4] = tag->blockNum / BAC_EXTENT_PAGES;
	return hash_bytes_extended((const unsigned char *) key, sizeof(key), 0);
}

/*
 * Entry of the extent of the page in buf_id, or NULL.  With 'create', a
 * missing entry is created (first = last = now, one visit) and *created is
 * set.  Callers with 'create' hold a pin on the buffer; the others read the
 * tag without a lock and accept a wrong answer, and do not fill the cache.
 */
static BacExtent *
BacExtentFind(int buf_id, uint32 now, bool create, bool *created)
{
	BacMeta    *m = &BacMetaArray[buf_id];
	uint32		mask = BacCtl->ext_mask;
	uint32		cached_fp = m->ext_fp;
	uint64		hash;
	uint32		fingerprint;
	BacExtent  *slot = NULL;
	uint32		slot_age = 0;
	uint32		idx = 0;

	if (cached_fp != 0)
	{
		BacExtent  *e = &BacExtentArray[m->ext_slot & mask];

		if (e->fingerprint == cached_fp)
		{
			local_ext.slot_hits++;
			return e;
		}
	}
	local_ext.slot_misses++;

	hash = BacExtentHash(&GetBufferDescriptor(buf_id)->tag);
	fingerprint = (uint32) (hash >> 32) | 1;
	for (int i = 0; i < BAC_EXTENT_PROBES; i++)
	{
		uint32		j = ((uint32) hash + i) & mask;
		BacExtent  *e = &BacExtentArray[j];

		if (e->fingerprint == fingerprint)
		{
			/* only pinned callers cache: their tag cannot change */
			if (create)
			{
				m->ext_slot = j;
				m->ext_fp = fingerprint;
			}
			return e;
		}
		if (!create)
			continue;
		if (e->fingerprint == 0)
		{
			if (slot == NULL || slot->fingerprint != 0)
			{
				slot = e;
				idx = j;
			}
		}
		else if (slot == NULL ||
				 (slot->fingerprint != 0 && BacElapsed(now, e->last) > slot_age))
		{
			slot = e;
			idx = j;
			slot_age = BacElapsed(now, e->last);
		}
	}
	if (!create)
		return NULL;

	if (slot->fingerprint == 0)
		local_ext.ext_new++;
	else
		local_ext.ext_replaced++;
	slot->fingerprint = fingerprint;
	slot->first = now;
	slot->last = now;
	slot->gap = 0;
	slot->err = 0;
	slot->visits = 1;
	m->ext_slot = idx;
	m->ext_fp = fingerprint;
	*created = true;
	return slot;
}

/* Fold this backend's batch of visit intervals into G0 */
static void
BacFlushG0(void)
{
	double		avg = (double) local_g0_sum / local_g0_n;
	uint32		old = pg_atomic_read_u32(&BacCtl->g0);

	for (;;)
	{
		double		g = 0.9 * old + 0.1 * avg;
		uint32		newg;

		g = Max(g, 1.0);
		g = Min(g, (double) BAC_MAX_AGE);
		newg = (uint32) g;
		if (newg == old ||
			pg_atomic_compare_exchange_u32(&BacCtl->g0, &old, newg))
			break;
	}
	local_g0_sum = 0;
	local_g0_n = 0;
}

/*
 * A touch of an extent at 'now'.  Touches within V = BacExtentVisitWindow()
 * of the last one belong to the same visit (a scan reads the 16 pages one
 * after another); during a visit, "last" is only rewritten once it is at
 * least V/4 old, which keeps the cache line of the entry mostly read-only.
 * A new visit (d >= V):
 *  - learns the interval d with the same rule as the per-page predictor (the
 *    score of iteration 2, used with bac_extent_rate off);
 *  - adds d to G0, the mean interval between visits of all extents: each
 *    backend sums BAC_G0_BATCH intervals and then sets
 *    G0 <- 0.9 * G0 + 0.1 * (mean of the batch);
 *  - counts one more visit and ages the entry: once now - first exceeds
 *    16 * NBuffers, first moves to now - (now - first) / 2 and visits is
 *    halved (rounded up), a slow forgetting for workloads that change.
 */
static void
BacExtentTouch(BacExtent *e, uint32 now)
{
	uint32		d = BacElapsed(now, e->last);
	uint32		V = BacExtentVisitWindow();
	uint32		visits;
	uint32		since_first;

	local_ext.ext_found++;
	if (d < V)
	{
		if (d >= V / 4)
			e->last = now;
		return;
	}

	local_ext.ext_visits++;
	visits = e->visits;
	if (visits <= 1)
	{
		e->gap = d;
		e->err = d / 2;
	}
	else
	{
		double		diff = (double) d - (double) e->gap;
		double		gap = (double) e->gap + bac_alpha * diff;

		e->err = (uint32) (diff < 0 ? -diff : diff);
		e->gap = gap <= 0 ? 0 : (gap >= BAC_MAX_AGE ? BAC_MAX_AGE : (uint32) gap);
	}

	local_g0_sum += d;
	if (++local_g0_n >= BAC_G0_BATCH)
		BacFlushG0();

	if (visits < PG_UINT32_MAX)
		visits++;
	since_first = BacElapsed(now, e->first);
	if ((uint64) since_first > (uint64) NBuffers * 16)
	{
		e->first = now - since_first / 2;
		visits = (visits + 1) / 2;
	}
	e->visits = visits;
	e->last = now;
}

/*
 * The last extent this process visited: its key, its slot and fingerprint,
 * and its "last" right after that visit.
 */
static struct
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	ForkNumber	forkNum;
	BlockNumber extent;			/* block / 16 */
	uint32		slot;
	uint32		fingerprint;
	uint32		last;
	bool		valid;
}			last_visit;

/*
 * A page of the extent was loaded or used by a scan.  The caller holds a pin
 * on the buffer.
 *
 * The 16 pages of an extent are visited one after another.  A visit of the
 * same extent as the previous one of this process, less than V/4 after the
 * "last" it left, is skipped when the entry is still in its slot: "last" only
 * grows, so BacExtentTouch would find d < V/4 and change nothing.  Only the
 * cache of the page (ext_slot, ext_fp) and the trace counters are updated,
 * as BacExtentFind and BacExtentTouch would.
 */
void
BacExtentVisit(int buf_id)
{
	uint32		now = BacNow();
	BufferDesc *buf = GetBufferDescriptor(buf_id);
	bool		created = false;
	BacExtent  *e;

	if (last_visit.valid &&
		BacElapsed(now, last_visit.last) < BacExtentVisitWindow() / 4 &&
		buf->tag.blockNum / BAC_EXTENT_PAGES == last_visit.extent &&
		buf->tag.relNumber == last_visit.relNumber &&
		buf->tag.forkNum == last_visit.forkNum &&
		buf->tag.dbOid == last_visit.dbOid &&
		buf->tag.spcOid == last_visit.spcOid &&
		BacExtentArray[last_visit.slot].fingerprint == last_visit.fingerprint)
	{
		BacMeta    *m = &BacMetaArray[buf_id];

		if (m->ext_fp == last_visit.fingerprint &&
			(m->ext_slot & BacCtl->ext_mask) == last_visit.slot)
			local_ext.slot_hits++;
		else
		{
			local_ext.slot_misses++;
			m->ext_slot = last_visit.slot;
			m->ext_fp = last_visit.fingerprint;
		}
		local_ext.ext_found++;
		return;
	}

	e = BacExtentFind(buf_id, now, true, &created);
	if (!created)
		BacExtentTouch(e, now);

	last_visit.spcOid = buf->tag.spcOid;
	last_visit.dbOid = buf->tag.dbOid;
	last_visit.relNumber = buf->tag.relNumber;
	last_visit.forkNum = buf->tag.forkNum;
	last_visit.extent = buf->tag.blockNum / BAC_EXTENT_PAGES;
	last_visit.slot = (uint32) (e - BacExtentArray);
	last_visit.fingerprint = e->fingerprint;
	last_visit.last = e->last;
	last_visit.valid = true;
}

/*
 * m of an extent: its estimated mean interval between visits,
 * (now - first + G0) / visits, i.e. pulled towards the mean of the
 * population (G0) while it has few visits.
 */
static inline uint64
BacExtentMean(const BacExtent *e, uint32 now, uint32 visits)
{
	return ((uint64) BacElapsed(now, e->first) +
			pg_atomic_read_u32(&BacCtl->g0)) / Max(visits, 1);
}

/*
 * Score of the extent of a page of a scan, its class, and the time since its
 * last touch; false if it has no entry.
 *
 * bac_extent_rate on (iteration 3b, two classes):
 *  - one visit: BAC_ONE_VISIT + age, so that extents read once leave first,
 *    in load order (which keeps runs of blocks together);
 *  - several visits: m (see BacExtentMean, at most BAC_ONE_VISIT - 1), so
 *    that popular extents (small m) stay; once age > 4 m (it stopped being
 *    visited), BAC_ONE_VISIT + age, joining the queue of one visit.
 * bac_extent_rate off: the score of iteration 2 (BacScoreOf over the interval
 * of the extent).
 */
bool
BacExtentScore(int buf_id, uint32 now, uint32 *score, uint32 *age,
			   BacClass *cls)
{
	BacExtent  *e = BacExtentFind(buf_id, now, false, NULL);
	uint32		last,
				visits;

	if (e == NULL)
		return false;
	last = e->last;
	visits = e->visits;
	*age = BacElapsed(now, last);
	if (BacExtentRateOn())
	{
		uint64		m;

		if (visits < 2)
		{
			*cls = BAC_CLASS_ONE;
			*score = BAC_ONE_VISIT + *age;
			return true;
		}
		m = Min(BacExtentMean(e, now, visits), (uint64) BAC_ONE_VISIT - 1);
		if ((uint64) *age > 4 * m)
		{
			*cls = BAC_CLASS_STOPPED;
			*score = BAC_ONE_VISIT + *age;
		}
		else
		{
			*cls = BAC_CLASS_MULTI;
			*score = (uint32) m;
		}
	}
	else
	{
		*cls = BAC_CLASS_NONE;
		*score = BacScoreOf(last, e->gap, e->err, visits, now);
	}
	return true;
}

/*
 * bac_debug_trace: the sequence of the pages this process evicted, as a hash
 * of their (relation, fork, block) in eviction order, with the number of
 * victims of each class; logged when the process exits.  Two runs
 * of the same single-process workload make the same decisions iff they log
 * the same lines.
 */
static uint64 vic_seq_hash = UINT64CONST(14695981039346656037);
static uint64 vic_seq_n = 0;
static uint64 vic_seq_class[2][BAC_NCLASSES];

/* the last prediction of BacScanAdjust came from a notice */
static bool pred_from_notice = false;

static void
BacTraceVictimsAtExit(int code, Datum arg)
{
	uint64	   *c = &vic_seq_class[0][0];

	/* classes as in "BAC classes": none, one, multi, stopped, visit, pred */
	elog(LOG, "BAC victims n=" UINT64_FORMAT " hash=%016" PRIx64 " page=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT " seq=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT,
		 vic_seq_n, vic_seq_hash, c[0], c[1], c[2], c[3], c[4], c[5],
		 c[6], c[7], c[8], c[9], c[10], c[11]);
}

static void
BacTraceVictimSequence(int buf_id, bool seq, BacClass cls)
{
	BufferDesc *buf = GetBufferDescriptor(buf_id);
	uint32		key[3];

	if (vic_seq_n == 0)
		on_shmem_exit(BacTraceVictimsAtExit, 0);
	key[0] = BufTagGetRelNumber(&buf->tag);
	key[1] = (uint32) BufTagGetForkNum(&buf->tag);
	key[2] = buf->tag.blockNum;
	for (int i = 0; i < 3; i++)
		vic_seq_hash = (vic_seq_hash ^ key[i]) * UINT64CONST(1099511628211);
	vic_seq_n++;
	vic_seq_class[seq ? 1 : 0][cls]++;
}

/*
 * bac_debug_trace: the sweep chose the page in buf_id (pinned by the caller).
 * Count the class of its unit, and for a page of a scan the visits and m of
 * its extent.
 */
void
BacTraceVictim(int buf_id, uint32 now)
{
	bool		seq = (BacMetaArray[buf_id].flags & BAC_SEQ) != 0;
	BacClass	cls;
	BacExtent  *e;
	uint32		visits;
	uint64		m;
	double		rel;
	int			b;

	(void) BacUnitScore(buf_id, now, true, &cls);
	local_ext.vic_class[seq ? 1 : 0][cls]++;
	if (seq && cls == BAC_CLASS_PRED)
	{
		if (pred_from_notice)
			local_ext.vic_pred_notice++;
		else
			local_ext.vic_pred_g++;
	}
	BacTraceVictimSequence(buf_id, seq, cls);

	if (!seq || !BacExtentStatsOn())
		return;
	e = BacExtentFind(buf_id, now, false, NULL);
	if (e == NULL)
		return;
	visits = e->visits;
	m = BacExtentMean(e, now, visits);
	local_ext.vic_seq++;
	if ((uint64) BacElapsed(now, e->last) > 4 * m)
		local_ext.vic_stopped++;
	b = visits <= 1 ? 0 : visits == 2 ? 1 : visits <= 4 ? 2 : visits <= 8 ? 3 : 4;
	local_ext.vic_visits[b]++;
	rel = (double) m / NBuffers;
	b = rel < 0.25 ? 0 : rel < 0.5 ? 1 : rel < 1 ? 2 : rel < 2 ? 3 : 4;
	local_ext.vic_m[b]++;
}

/*
 * A page was loaded by a read of several blocks with the default strategy:
 * mark it as a page of a scan and visit its extent.  The buffer is pinned by
 * the caller, so its tag is stable.
 */
void
BacOnSeqLoad(int buf_id)
{
	BacMetaArray[buf_id].flags |= BAC_SEQ;
	local_ext.seq_loads++;
	if (BacExtentStatsOn())
		BacExtentVisit(buf_id);
}

/* A candidate of the sweep had score 0: its extent is in a visit */
void
BacCountInVisit(void)
{
	local_ext.in_visit++;
}

/*
 * bac_debug_trace: a read of nblocks blocks starting at 'first' was started
 * (StartReadBuffer(s), shared buffers), and why it has fewer than 16 blocks.
 */
void
BacCountRead(BlockNumber first, int nblocks, bool single_api, BacReadCut cut)
{
	local_ext.read_hist[Min(Max(nblocks, 1), BAC_EXTENT_PAGES) - 1]++;
	if (first % BAC_EXTENT_PAGES != 0)
		local_ext.read_misaligned++;
	if (single_api)
		local_ext.read_single_api++;
	switch (cut)
	{
		case BAC_CUT_NONE:
			break;
		case BAC_CUT_SAME:
			local_ext.cut_same++;
			break;
		case BAC_CUT_NEXT:
			local_ext.cut_next++;
			break;
		case BAC_CUT_END:
			local_ext.cut_end++;
			break;
		case BAC_CUT_LIMIT:
			local_ext.cut_limit++;
			break;
		case BAC_CUT_IO:
			local_ext.cut_io++;
			break;
	}
}

/* Outcome of the eviction of the siblings of a SEQ victim (for tracing) */
void
BacCountSiblings(int evicted, int absent, int pinned, int dirty, int noseq,
				 int changed)
{
	local_ext.ext_evictions++;
	local_ext.sib_evicted += evicted;
	local_ext.sib_absent += absent;
	local_ext.sib_pinned += pinned;
	local_ext.sib_dirty += dirty;
	local_ext.sib_noseq += noseq;
	local_ext.sib_changed += changed;
}

/*
 * G: prediction of the running scans (bac_scan_predict).
 *
 * Every read of a read_stream (StartReadBuffers, plural) of a main fork with
 * the default strategy reports its first block (BacScanAdvance).  Each
 * process keeps a small local map relation -> slot of the shared scan table;
 * the first read of a relation takes a slot, the next ones move "cur" and
 * sample the speed in blocks per unit of virtual time (EWMA, one sample per
 * BAC_SCAN_SAMPLE of virtual time).  Parallel workers are processes of their
 * own, so they take their own slots.
 *
 * A scan ends without a hook: a slot not updated for NBuffers / 8 of virtual
 * time has expired, and the next process that needs a slot takes it over; a
 * process also releases its slots when it exits, and starts its scan anew
 * when it reads a block behind "cur".  The length of each scan that ends
 * (cur - start + 1) feeds Lr, the typical scan length of its relation (EWMA
 * in a small hash table); a scan is assumed to reach start + Lr (or the end
 * of the relation while Lr is unknown).
 *
 * Score of a page of a scan (BacScanAdjust): t = the least (block - cur) /
 * speed over the running scans of its relation with cur <= block <= reach:
 * the predicted time until a scan reads it (Belady over the predicted
 * future).  A page that no scan is predicted to reach scores
 * 16 * NBuffers + its score without G, like every page that is not of a scan
 * (see BacUnitScore), so it leaves before every predicted page, and among
 * those the order without G holds.
 */
#define BAC_SCAN_LOCAL		8
#define BAC_SCAN_SAMPLE		64
#define BAC_SCAN_PROBES		4

static struct
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	int			slot;
	uint32		gen;
}			local_scans[BAC_SCAN_LOCAL];
static int	n_local_scans = 0;
static int	next_local_scan = 0;	/* round-robin victim when full */
static bool scan_exit_registered = false;

static void BacNoticeCount(uint32 now, int *active, int *expired);
static void BacRelRemember(const RelFileLocator *rlocator);
static inline double BacNoticeTime(const BacNotice *n, uint32 e, uint32 front,
								   uint32 front_rank, float speed);

static inline uint32
BacScanExpiry(void)
{
	return (uint32) Max(BAC_SCAN_SAMPLE, NBuffers / 8);
}

static inline uint64
BacScanRelHash(Oid spcOid, Oid dbOid, RelFileNumber relNumber)
{
	uint32		key[3];

	key[0] = spcOid;
	key[1] = dbOid;
	key[2] = relNumber;
	return hash_bytes_extended((const unsigned char *) key, sizeof(key), 0);
}

/*
 * Notices of bitmap heap scans (bac_scan_notice, see BacNotice).
 *
 * The process that builds the bitmap registers it (BacNoticeRegister); every
 * participant of the scan then attaches it to its relation
 * (BacNoticeAttach), so that the reads it reports to G move the front of the
 * notice, and its slot of G is left to the notice.  The participants detach at
 * the end or restart of their scan, and the one that registered releases the
 * slot; a process also releases its notices when it exits.  After an error the
 * notice stays until it expires: like a slot of G, a notice not reported for
 * NBuffers / 8 of virtual time is ignored and can be taken over.
 */
#define BAC_NOTICE_LOCAL	16

static struct
{
	RelFileLocator rlocator;
	uint64		handle;
}			local_notices[BAC_NOTICE_LOCAL];	/* attached, newest last */
static int	n_local_notices = 0;

static uint64 owned_notices[BAC_NOTICE_LOCAL];	/* registered by us */
static int	n_owned_notices = 0;
static bool notice_exit_registered = false;

#define BAC_HANDLE(slot, gen)	(((uint64) ((slot) + 1) << 32) | (gen))
#define BAC_HANDLE_SLOT(h)		((int) ((h) >> 32) - 1)
#define BAC_HANDLE_GEN(h)		((uint32) (h))

/* Number of extents of the notice's set before extent e */
static inline uint32
BacNoticeRank(const BacNotice *n, uint32 e)
{
	return n->prefix[e / 64] +
		pg_popcount64(n->bits[e / 64] & ((UINT64CONST(1) << (e % 64)) - 1));
}

static void
BacNoticeRelease(uint64 handle)
{
	int			slot = BAC_HANDLE_SLOT(handle);
	BacNotice  *n = &BacNoticeArray[slot];

	SpinLockAcquire(&BacCtl->notice_lock);
	if (pg_atomic_read_u32(&n->gen) == BAC_HANDLE_GEN(handle))
	{
		pg_atomic_write_u32(&n->gen, BAC_HANDLE_GEN(handle) + 1);
		n->relNumber = InvalidRelFileNumber;
		pg_atomic_fetch_and_u64(&BacCtl->notice_used[slot / 64],
								~(UINT64CONST(1) << (slot % 64)));
		pg_atomic_fetch_add_u64(&BacCtl->notice_released, 1);
	}
	SpinLockRelease(&BacCtl->notice_lock);
}

static void
BacNoticeAtExit(int code, Datum arg)
{
	if (BacCtl == NULL)
		return;
	for (int i = 0; i < n_owned_notices; i++)
		BacNoticeRelease(owned_notices[i]);
	n_owned_notices = 0;
}

/* Take a free slot, or an expired one; -1 if none */
static int
BacNoticeClaim(uint32 now, uint32 *gen)
{
	int			slot = -1;
	bool		expired = false;

	SpinLockAcquire(&BacCtl->notice_lock);
	for (int w = 0; w < BAC_NOTICE_SLOTS / 64 && slot < 0; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->notice_used[w]);

		if (~used != 0)
			slot = w * 64 + pg_rightmost_one_pos64(~used);
	}
	for (int i = 0; i < BAC_NOTICE_SLOTS && slot < 0; i++)
	{
		if (BacElapsed(now, BacNoticeArray[i].last_now) > BacScanExpiry())
		{
			slot = i;
			expired = true;
		}
	}
	if (slot >= 0)
	{
		BacNotice  *n = &BacNoticeArray[slot];

		*gen = pg_atomic_read_u32(&n->gen) + 1;
		pg_atomic_write_u32(&n->gen, *gen);
		n->relNumber = InvalidRelFileNumber;	/* not readable yet */
		n->last_now = now;
		pg_atomic_fetch_or_u64(&BacCtl->notice_used[slot / 64],
							   UINT64CONST(1) << (slot % 64));
	}
	SpinLockRelease(&BacCtl->notice_lock);

	if (slot < 0)
		pg_atomic_fetch_add_u64(&BacCtl->notice_full, 1);
	else if (expired)
		pg_atomic_fetch_add_u64(&BacCtl->notice_expired, 1);
	return slot;
}

/*
 * Register the notice of a bitmap heap scan of 'rel': mark the extents of the
 * blocks of its bitmap, walked with an iterator of our own (for a parallel
 * scan a second shared iterator state, with its own position).  Returns a
 * handle, or 0 when no notice is registered.
 */
uint64
BacNoticeRegister(Relation rel, TIDBitmap *tbm, dsa_area *dsa, bool parallel)
{
	BlockNumber nblocks;
	uint32		nextents;
	uint32		nwords;
	uint64	   *bits;
	TBMIterator it;
	TBMIterateResult res;
	dsa_pointer dp = InvalidDsaPointer;
	bool		any = false;
	uint32		now;
	uint32		gen = 0;
	uint32		rank = 0;
	int			slot;
	BacNotice  *n;

	if (!BacScanNoticeOn() ||
		rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP)
		return 0;
	nblocks = RelationGetNumberOfBlocks(rel);
	if (nblocks == 0)
		return 0;
	if (nblocks > (BlockNumber) BAC_NOTICE_EXTENTS * BAC_EXTENT_PAGES)
	{
		pg_atomic_fetch_add_u64(&BacCtl->notice_too_big, 1);
		return 0;
	}
	nextents = (nblocks + BAC_EXTENT_PAGES - 1) / BAC_EXTENT_PAGES;
	nwords = (nextents + 63) / 64;
	bits = palloc0_array(uint64, nwords);

	if (parallel)
		dp = tbm_prepare_shared_iterate(tbm);
	it = tbm_begin_iterate(tbm, parallel ? dsa : NULL, dp);
	while (tbm_iterate(&it, &res))
	{
		uint32		e = res.blockno / BAC_EXTENT_PAGES;

		if (e < nextents)
		{
			bits[e / 64] |= UINT64CONST(1) << (e % 64);
			any = true;
		}
	}
	tbm_end_iterate(&it);
	if (parallel)
		tbm_free_shared_area(dsa, dp);

	if (!any)
	{
		pfree(bits);
		return 0;
	}

	if (!notice_exit_registered)
	{
		on_shmem_exit(BacNoticeAtExit, 0);
		notice_exit_registered = true;
	}
	if (n_owned_notices == BAC_NOTICE_LOCAL)
	{
		/* too many at once (left behind by errors): drop the oldest */
		BacNoticeRelease(owned_notices[0]);
		memmove(&owned_notices[0], &owned_notices[1],
				sizeof(uint64) * --n_owned_notices);
	}

	now = BacNow();
	slot = BacNoticeClaim(now, &gen);
	if (slot < 0)
	{
		pfree(bits);
		return 0;
	}
	n = &BacNoticeArray[slot];
	n->spcOid = rel->rd_locator.spcOid;
	n->dbOid = rel->rd_locator.dbOid;
	n->nextents = nextents;
	pg_atomic_write_u32(&n->front, 0);
	n->anchored = 0;
	n->speed = 0;
	for (uint32 w = 0; w < nwords; w++)
	{
		n->bits[w] = bits[w];
		n->prefix[w] = rank;
		rank += pg_popcount64(bits[w]);
	}
	pg_write_barrier();
	n->relNumber = rel->rd_locator.relNumber;
	pfree(bits);
	BacRelRemember(&rel->rd_locator);

	owned_notices[n_owned_notices++] = BAC_HANDLE(slot, gen);
	pg_atomic_fetch_add_u64(&BacCtl->notice_registered, 1);
	return BAC_HANDLE(slot, gen);
}

/* This process takes part in the scan of a notice */
void
BacNoticeAttach(uint64 handle, const RelFileLocator *rlocator)
{
	if (n_local_notices == BAC_NOTICE_LOCAL)
		memmove(&local_notices[0], &local_notices[1],
				sizeof(local_notices[0]) * --n_local_notices);
	local_notices[n_local_notices].rlocator = *rlocator;
	local_notices[n_local_notices].handle = handle;
	n_local_notices++;
}

/*
 * A transaction aborted: its scans never reach BacNoticeEnd().  Forget what
 * this process was attached to, so later reads of the same relation do not
 * keep the abandoned notice alive; it stays in use until it expires.
 */
void
BacNoticeDetachAll(void)
{
	n_local_notices = 0;
}

/* The notice that this process's reads of a relation belong to, or 0 */
static uint64
BacNoticeOfRelation(const RelFileLocator *rlocator)
{
	for (int i = n_local_notices - 1; i >= 0; i--)
	{
		uint64		handle = local_notices[i].handle;

		if (RelFileLocatorEquals(local_notices[i].rlocator, *rlocator) &&
			pg_atomic_read_u32(&BacNoticeArray[BAC_HANDLE_SLOT(handle)].gen) ==
			BAC_HANDLE_GEN(handle))
			return handle;
	}
	return 0;
}

/* Entry of the extent table for a tag, or NULL (no cache involved) */
static BacExtent *
BacExtentLookupTag(const BufferTag *tag)
{
	uint64		hash = BacExtentHash(tag);
	uint32		fingerprint = (uint32) (hash >> 32) | 1;

	for (int i = 0; i < BAC_EXTENT_PROBES; i++)
	{
		BacExtent  *e = &BacExtentArray[((uint32) hash + i) & BacCtl->ext_mask];

		if (e->fingerprint == fingerprint)
			return e;
	}
	return NULL;
}

static float BacScanLenOf(Oid spcOid, Oid dbOid, RelFileNumber relNumber);

/*
 * Will a running scan read extent z of the main fork of the relation?  Reads
 * the shared tables, without the scan of G in slot own_scan and the notice in
 * slot own_notice (-1 for none).
 */
static bool
BacExtentReached(const RelFileLocator *rlocator, uint32 z, uint32 now,
				 int own_scan, int own_notice)
{
	float		len = -1;

	for (int w = 0; w < BAC_SCAN_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->scan_used[w]);

		while (used != 0)
		{
			int			slot = w * 64 + pg_rightmost_one_pos64(used);
			BacScan    *s = &BacScanArray[slot];

			used &= used - 1;
			if (slot == own_scan || s->notice != 0 ||
				s->relNumber != rlocator->relNumber ||
				s->dbOid != rlocator->dbOid || s->spcOid != rlocator->spcOid ||
				BacElapsed(now, s->last_now) > BacScanExpiry() ||
				(uint64) z * BAC_EXTENT_PAGES + BAC_EXTENT_PAGES - 1 < s->cur)
				continue;
			if (len < 0)
				len = BacScanLenOf(rlocator->spcOid, rlocator->dbOid,
								   rlocator->relNumber);
			if (len > 0 &&
				(double) z * BAC_EXTENT_PAGES > (double) s->start + len)
				continue;
			return true;
		}
	}
	if (!BacScanNoticeOn())
		return false;
	for (int w = 0; w < BAC_NOTICE_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->notice_used[w]);

		while (used != 0)
		{
			int			slot = w * 64 + pg_rightmost_one_pos64(used);
			BacNotice  *n = &BacNoticeArray[slot];

			used &= used - 1;
			if (slot == own_notice ||
				n->relNumber != rlocator->relNumber ||
				n->dbOid != rlocator->dbOid || n->spcOid != rlocator->spcOid ||
				BacElapsed(now, n->last_now) > BacScanExpiry())
				continue;
			if (BacNoticeTime(n, z, pg_atomic_read_u32(&n->front), 0, 1) >= 0)
				return true;
		}
	}
	return false;
}

/* Remember the relation of a notice, for the queue of dead extents */
static void
BacRelRemember(const RelFileLocator *rlocator)
{
	uint64		hash = BacScanRelHash(rlocator->spcOid, rlocator->dbOid,
									  rlocator->relNumber);
	uint32		fingerprint = (uint32) (hash >> 32) | 1;
	BacRel	   *slot = NULL;

	for (int i = 0; i < BAC_SCAN_PROBES; i++)
	{
		BacRel	   *r = &BacRelArray[((uint32) hash + i) & (BAC_REL_SLOTS - 1)];

		if (r->fingerprint == fingerprint)
			return;
		if (slot == NULL && r->fingerprint == 0)
			slot = r;
	}
	if (slot == NULL)
		slot = &BacRelArray[(uint32) hash & (BAC_REL_SLOTS - 1)];
	slot->fingerprint = 0;
	pg_write_barrier();
	slot->rlocator = *rlocator;
	pg_write_barrier();
	slot->fingerprint = fingerprint;
}

static bool
BacRelFind(uint32 fingerprint, uint32 start, RelFileLocator *rlocator)
{
	for (int i = 0; i < BAC_SCAN_PROBES; i++)
	{
		BacRel	   *r = &BacRelArray[(start + i) & (BAC_REL_SLOTS - 1)];

		if (r->fingerprint == fingerprint)
		{
			*rlocator = r->rlocator;
			return true;
		}
	}
	return false;
}

/*
 * The front of notice n moved from extent x to extent y: push the extents of
 * the set in [x, y) that no scan will read and that are not of several visits.
 *
 * A queue entry holds the fingerprint of the relation (32 bits), the slot of
 * the relation table to look for it (10 bits) and the extent (17 bits).  Bit
 * BAC_DQ_AGAIN marks an entry that was given a second turn.
 */

/* Add an entry; its time is written before the entry that publishes it */
static void
BacDeadQueuePut(uint64 entry, uint32 now)
{
	uint32		slot = pg_atomic_fetch_add_u64(&BacCtl->dq_head, 1) %
		BacDeadQueueSize();

	pg_atomic_write_u32(&BacDeadQueueTime[slot], now);
	if (pg_atomic_exchange_u64(&BacDeadQueue[slot], entry) != 0)
		BAC_DQ_COUNT(dq_overwritten);
}

/* A popped entry found busy or in a visit: one more turn, only once */
static void
BacDeadQueueAgain(uint64 entry, uint32 now)
{
	if (entry & BAC_DQ_AGAIN)
		return;
	BacDeadQueuePut(entry | BAC_DQ_AGAIN, now);
	BAC_DQ_COUNT(dq_requeued);
}

static void
BacDeadQueuePush(const BacNotice *n, uint32 x, uint32 y, uint32 now)
{
	RelFileLocator rlocator;
	uint64		relhash;

	rlocator.spcOid = n->spcOid;
	rlocator.dbOid = n->dbOid;
	rlocator.relNumber = n->relNumber;
	relhash = BacScanRelHash(rlocator.spcOid, rlocator.dbOid, rlocator.relNumber);

	for (uint32 z = x; z < y; z++)
	{
		BufferTag	tag;
		BacExtent  *e;
		uint64		entry;

		if (!(n->bits[z / 64] & (UINT64CONST(1) << (z % 64))))
		{
			if (n->bits[z / 64] == 0)
				z |= 63;		/* nothing in this word */
			continue;
		}
		if (BacExtentReached(&rlocator, z, now, -1, -1))
			continue;
		InitBufferTag(&tag, &rlocator, MAIN_FORKNUM, z * BAC_EXTENT_PAGES);
		e = BacExtentLookupTag(&tag);
		if (e != NULL && e->visits >= 2 &&
			(uint64) BacElapsed(now, e->last) <= 4 * BacExtentMean(e, now, e->visits))
			continue;

		entry = (((relhash >> 32) | 1) << 32) |
			((uint64) (relhash & (BAC_REL_SLOTS - 1)) << 17) | z;
		BacDeadQueuePut(entry, now);
		BAC_DQ_COUNT(dq_pushed);
	}
}

/*
 * Take a victim from the queue of dead extents, trying up to BAC_QUEUE_TRIES
 * entries: the first resident page of a scan of the extent, if it is unpinned,
 * clean, not in a visit and still not predicted.  An entry is only taken
 * BacExtentVisitWindow() after it was added: the front of a scan is what it
 * asked for, so the extent just left is still in its visit.  The queue is in
 * order of arrival, so when the oldest is not ready none is.  A ready entry
 * found busy or in a visit gets one more turn; other failures drop it, and
 * its extent is left to the window of the sweep.  Returns the
 * buffer with one pin (not yet tracked) and its score, or NULL.
 */
BufferDesc *
BacDeadQueueVictim(uint32 now, uint64 *buf_state, int *tried, uint32 *score)
{
	uint32		size = BacDeadQueueSize();

	*tried = 0;
	while (*tried < BAC_QUEUE_TRIES)
	{
		uint64		tail = pg_atomic_read_u64(&BacCtl->dq_tail);
		uint64		head = pg_atomic_read_u64(&BacCtl->dq_head);
		uint64		entry;
		uint32		slot;
		RelFileLocator rlocator;
		uint32		z;
		BufferTag	tag;
		BufferDesc *buf = NULL;
		uint64		state;
		BacClass	cls;
		bool		ok;

		if (tail >= head)
			return NULL;
		if (head - tail > size)
		{
			/* the oldest entries were overwritten */
			pg_atomic_compare_exchange_u64(&BacCtl->dq_tail, &tail, head - size);
			continue;
		}
		slot = tail % size;
		entry = pg_atomic_read_u64(&BacDeadQueue[slot]);
		pg_read_barrier();
		/* (signed: a time newer than our 'now' is not ready either) */
		if (entry == 0 ||
			(int32) (now - pg_atomic_read_u32(&BacDeadQueueTime[slot])) <
			(int32) BacExtentVisitWindow())
		{
			/* another process may have just taken it: look again */
			if (pg_atomic_read_u64(&BacCtl->dq_tail) != tail)
				continue;
			BAC_DQ_COUNT(dq_drop_notready);
			return NULL;
		}
		if (!pg_atomic_compare_exchange_u64(&BacCtl->dq_tail, &tail, tail + 1))
			continue;
		/* if it was overwritten meanwhile, leave the newer entry there */
		if (!pg_atomic_compare_exchange_u64(&BacDeadQueue[slot], &entry, 0))
			continue;
		(*tried)++;
		BAC_DQ_COUNT(dq_popped);

		z = (uint32) entry & (BAC_NOTICE_EXTENTS - 1);
		if (!BacRelFind((uint32) (entry >> 32),
						(uint32) (entry >> 17) & (BAC_REL_SLOTS - 1),
						&rlocator))
		{
			BAC_DQ_COUNT(dq_drop_absent);
			continue;
		}

		for (int i = 0; i < BAC_EXTENT_PAGES && buf == NULL; i++)
		{
			uint32		hash;
			LWLock	   *partition_lock;
			int			buf_id;

			InitBufferTag(&tag, &rlocator, MAIN_FORKNUM,
						  z * BAC_EXTENT_PAGES + i);
			hash = BufTableHashCode(&tag);
			partition_lock = BufMappingPartitionLock(hash);
			LWLockAcquire(partition_lock, LW_SHARED);
			buf_id = BufTableLookup(&tag, hash);
			LWLockRelease(partition_lock);
			if (buf_id >= 0 && (BacMetaArray[buf_id].flags & BAC_SEQ))
				buf = GetBufferDescriptor(buf_id);
		}
		if (buf == NULL)
		{
			BAC_DQ_COUNT(dq_drop_absent);
			continue;
		}

		state = pg_atomic_read_u64(&buf->state);
		if (BUF_STATE_GET_REFCOUNT(state) != 0 || (state & BM_DIRTY))
		{
			BAC_DQ_COUNT(dq_drop_busy);
			BacDeadQueueAgain(entry, now);
			continue;
		}
		*score = BacUnitScore(buf->buf_id, now, true, &cls);
		if (cls == BAC_CLASS_VISIT)
		{
			BAC_DQ_COUNT(dq_drop_visit);
			BacDeadQueueAgain(entry, now);
			continue;
		}
		if (cls == BAC_CLASS_PRED)
		{
			BAC_DQ_COUNT(dq_drop_pred);
			continue;
		}

		/* pin it, if it still holds that page, unpinned and clean */
		state = LockBufHdr(buf);
		ok = (state & BM_VALID) && !(state & BM_DIRTY) &&
			BUF_STATE_GET_REFCOUNT(state) == 0 &&
			BufTagMatchesRelFileLocator(&buf->tag, &rlocator) &&
			BufTagGetForkNum(&buf->tag) == MAIN_FORKNUM &&
			buf->tag.blockNum / BAC_EXTENT_PAGES == z;
		if (!ok)
		{
			bool		busy;

			/* still that extent, but pinned or dirty now? */
			busy = (state & BM_VALID) &&
				((state & BM_DIRTY) || BUF_STATE_GET_REFCOUNT(state) != 0) &&
				BufTagMatchesRelFileLocator(&buf->tag, &rlocator) &&
				BufTagGetForkNum(&buf->tag) == MAIN_FORKNUM &&
				buf->tag.blockNum / BAC_EXTENT_PAGES == z;
			UnlockBufHdr(buf);
			BAC_DQ_COUNT(dq_drop_busy);
			if (busy)
				BacDeadQueueAgain(entry, now);
			continue;
		}
		*buf_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
		BAC_DQ_COUNT(dq_victims);
		if (cls == BAC_CLASS_MULTI)
			BAC_DQ_COUNT(dq_victims_multi);
		return buf;
	}
	return NULL;
}

/* A read of this process at blk, in the scan of notice 'handle' */
static void
BacNoticeAdvance(uint64 handle, BlockNumber blk, uint32 now)
{
	BacNotice  *n = &BacNoticeArray[BAC_HANDLE_SLOT(handle)];
	uint32		e = blk / BAC_EXTENT_PAGES;
	uint32		front;
	uint32		anchor_now;
	uint32		rank;

	if (e >= n->nextents || e >= BAC_NOTICE_EXTENTS)
		return;
	if (n->last_now != now)
		n->last_now = now;

	front = pg_atomic_read_u32(&n->front);
	while (e + 1 > front)
	{
		if (pg_atomic_compare_exchange_u32(&n->front, &front, e + 1))
		{
			/* we moved it: the extents behind may be dead now */
			if (BacDeadQueueOn())
				BacDeadQueuePush(n, front > 0 ? front - 1 : 0, e, now);
			front = e + 1;
			break;
		}
	}

	/* speed: ranks passed per unit of virtual time, one sample at a time */
	rank = BacNoticeRank(n, front - 1);
	anchor_now = pg_atomic_read_u32(&n->anchor_now);
	if (!n->anchored)
	{
		n->anchor_rank = rank;
		pg_atomic_write_u32(&n->anchor_now, now);
		n->anchored = 1;
	}
	else if (BacElapsed(now, anchor_now) >= BAC_SCAN_SAMPLE &&
			 pg_atomic_compare_exchange_u32(&n->anchor_now, &anchor_now, now))
	{
		float		inst = rank > n->anchor_rank ?
			(float) (rank - n->anchor_rank) / (float) BacElapsed(now, anchor_now) : 0;

		n->speed = n->speed > 0 ?
			n->speed + (float) bac_alpha * (inst - n->speed) : inst;
		n->anchor_rank = rank;
	}
}

/*
 * Time until the scan of notice n, with the front, rank of the front and speed
 * given, reads extent e; -1 if it will not.
 */
static inline double
BacNoticeTime(const BacNotice *n, uint32 e, uint32 front, uint32 front_rank,
			  float speed)
{
	uint32		rank;

	if (e < front || e >= n->nextents || e >= BAC_NOTICE_EXTENTS ||
		!(n->bits[e / 64] & (UINT64CONST(1) << (e % 64))))
		return -1;
	rank = BacNoticeRank(n, e);
	if (!(speed > 0))
		speed = 1;				/* unknown yet: a scan that misses */
	return rank > front_rank ? (double) (rank - front_rank) / speed : 0;
}

/*
 * bac_debug_trace: one observation of the scan table (at each window of H):
 * running and expired slots, and a log line with the G counters, the
 * prediction error and Lr of up to 8 relations.
 */
void
BacScanObserve(void)
{
	uint32		now = BacNow();
	int			active = 0,
				expired = 0;
	uint32		max;
	uint64		obs,
				n[2];
	char		lr[8 * 32];
	int			len = 0,
				shown = 0;

	for (int w = 0; w < BAC_SCAN_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->scan_used[w]);

		while (used != 0)
		{
			BacScan    *s = &BacScanArray[w * 64 + pg_rightmost_one_pos64(used)];

			used &= used - 1;
			if (BacElapsed(now, s->last_now) > BacScanExpiry())
				expired++;
			else
				active++;
		}
	}
	obs = pg_atomic_add_fetch_u64(&BacCtl->scan_obs, 1);
	pg_atomic_fetch_add_u64(&BacCtl->scan_active_sum, active);
	pg_atomic_fetch_add_u64(&BacCtl->scan_expired_sum, expired);
	max = pg_atomic_read_u32(&BacCtl->scan_active_max);
	while ((uint32) active > max &&
		   !pg_atomic_compare_exchange_u32(&BacCtl->scan_active_max, &max,
										   (uint32) active))
		;

	lr[0] = '\0';
	for (int i = 0; i < BAC_SCAN_LEN_SLOTS && shown < 8; i++)
	{
		BacScanLen *e = &BacScanLenArray[i];

		if (e->fingerprint == 0)
			continue;
		len += snprintf(lr + len, sizeof(lr) - len, "%s%u:%.0f",
						shown ? "," : "", e->relNumber, e->len);
		shown++;
	}

	elog(LOG, "BAC scan active=%d expired=%d active_avg=%.2f active_max=%u expired_avg=%.2f claims=" UINT64_FORMAT " reused=" UINT64_FORMAT " restarts=" UINT64_FORMAT " full=" UINT64_FORMAT " ended=" UINT64_FORMAT " Lr=%s",
		 active, expired,
		 (double) pg_atomic_read_u64(&BacCtl->scan_active_sum) / obs,
		 pg_atomic_read_u32(&BacCtl->scan_active_max),
		 (double) pg_atomic_read_u64(&BacCtl->scan_expired_sum) / obs,
		 pg_atomic_read_u64(&BacCtl->scan_claims),
		 pg_atomic_read_u64(&BacCtl->scan_reused),
		 pg_atomic_read_u64(&BacCtl->scan_restarts),
		 pg_atomic_read_u64(&BacCtl->scan_full),
		 pg_atomic_read_u64(&BacCtl->scan_ended),
		 lr);
	for (int i = 0; i < 2; i++)
		n[i] = pg_atomic_read_u64(&BacCtl->pred_n[i]);
	for (int i = 0; i < 2; i++)
		elog(LOG, "BAC pred source=%s seen=" UINT64_FORMAT " taken=" UINT64_FORMAT " lost=" UINT64_FORMAT " n=" UINT64_FORMAT " avg_t=%.0f avg_real=%.0f avg_abserr=%.0f within=" UINT64_FORMAT,
			 i ? "notice" : "g",
			 pg_atomic_read_u64(&BacCtl->pred_seen),
			 pg_atomic_read_u64(&BacCtl->pred_taken),
			 pg_atomic_read_u64(&BacCtl->pred_lost),
			 n[i],
			 n[i] ? (double) pg_atomic_read_u64(&BacCtl->pred_sum_t[i]) / n[i] : 0,
			 n[i] ? (double) pg_atomic_read_u64(&BacCtl->pred_sum_real[i]) / n[i] : 0,
			 n[i] ? (double) pg_atomic_read_u64(&BacCtl->pred_sum_abserr[i]) / n[i] : 0,
			 pg_atomic_read_u64(&BacCtl->pred_within[i]));

	BacNoticeCount(now, &active, &expired);
	pg_atomic_fetch_add_u64(&BacCtl->notice_active_sum, active);
	max = pg_atomic_read_u32(&BacCtl->notice_active_max);
	while ((uint32) active > max &&
		   !pg_atomic_compare_exchange_u32(&BacCtl->notice_active_max, &max,
										   (uint32) active))
		;
	elog(LOG, "BAC notice active=%d expired=%d active_avg=%.2f active_max=%u registered=" UINT64_FORMAT " released=" UINT64_FORMAT " taken_over=" UINT64_FORMAT " full=" UINT64_FORMAT " too_big=" UINT64_FORMAT " vic_pred_notice=" UINT64_FORMAT " vic_pred_g=" UINT64_FORMAT,
		 active, expired,
		 (double) pg_atomic_read_u64(&BacCtl->notice_active_sum) / obs,
		 pg_atomic_read_u32(&BacCtl->notice_active_max),
		 pg_atomic_read_u64(&BacCtl->notice_registered),
		 pg_atomic_read_u64(&BacCtl->notice_released),
		 pg_atomic_read_u64(&BacCtl->notice_expired),
		 pg_atomic_read_u64(&BacCtl->notice_full),
		 pg_atomic_read_u64(&BacCtl->notice_too_big),
		 pg_atomic_read_u64(&BacCtl->vic_pred_notice),
		 pg_atomic_read_u64(&BacCtl->vic_pred_g));
	elog(LOG, "BAC queue pushed=" UINT64_FORMAT " overwritten=" UINT64_FORMAT " popped=" UINT64_FORMAT " victims=" UINT64_FORMAT " victims_multi=" UINT64_FORMAT " drop_absent=" UINT64_FORMAT " drop_busy=" UINT64_FORMAT " drop_visit=" UINT64_FORMAT " drop_pred=" UINT64_FORMAT " requeued=" UINT64_FORMAT " drop_notready=" UINT64_FORMAT " pending=" UINT64_FORMAT " evictions=" UINT64_FORMAT,
		 pg_atomic_read_u64(&BacCtl->dq_pushed),
		 pg_atomic_read_u64(&BacCtl->dq_overwritten),
		 pg_atomic_read_u64(&BacCtl->dq_popped),
		 pg_atomic_read_u64(&BacCtl->dq_victims),
		 pg_atomic_read_u64(&BacCtl->dq_victims_multi),
		 pg_atomic_read_u64(&BacCtl->dq_drop_absent),
		 pg_atomic_read_u64(&BacCtl->dq_drop_busy),
		 pg_atomic_read_u64(&BacCtl->dq_drop_visit),
		 pg_atomic_read_u64(&BacCtl->dq_drop_pred),
		 pg_atomic_read_u64(&BacCtl->dq_requeued),
		 pg_atomic_read_u64(&BacCtl->dq_drop_notready),
		 pg_atomic_read_u64(&BacCtl->dq_head) -
		 Min(pg_atomic_read_u64(&BacCtl->dq_tail),
			 pg_atomic_read_u64(&BacCtl->dq_head)),
		 pg_atomic_read_u64(&BacCtl->evictions));
	elog(LOG, "BAC ring requests=" UINT64_FORMAT " marked=" UINT64_FORMAT,
		 pg_atomic_read_u64(&BacCtl->ring_requests),
		 pg_atomic_read_u64(&BacCtl->ring_marked));
}

/* bac_debug_trace: keep a sampled prediction (see BacPredSample) */
static void
BacPredSampleTake(RelFileNumber relNumber, BlockNumber blk, uint32 now,
				  uint32 t, bool from_notice)
{
	uint32		i = pg_atomic_fetch_add_u32(&BacCtl->pred_next, 1) % BAC_PRED_SAMPLES;
	BacPredSample *p = &BacCtl->pred[i];
	uint32		st = pg_atomic_read_u32(&p->state);

	if (st == 1 || st == 3)
		return;					/* busy */
	if (!pg_atomic_compare_exchange_u32(&p->state, &st, 1))
		return;
	if (st == 2)
		pg_atomic_fetch_add_u64(&BacCtl->pred_lost, 1);
	p->relNumber = relNumber;
	p->blk = blk;
	p->at = now;
	p->t = t;
	p->source = from_notice ? 1 : 0;
	pg_write_barrier();
	pg_atomic_write_u32(&p->state, 2);
	pg_atomic_fetch_add_u64(&BacCtl->pred_taken, 1);
}

/* bac_debug_trace: a scan reads [blk, blk + nblocks): match the samples */
static void
BacPredSampleMatch(RelFileNumber relNumber, BlockNumber blk, int nblocks,
				   uint32 now)
{
	for (int i = 0; i < BAC_PRED_SAMPLES; i++)
	{
		BacPredSample *p = &BacCtl->pred[i];
		uint32		st = 2;
		uint32		real,
					t,
					err;
		int			src;

		if (pg_atomic_read_u32(&p->state) != 2 || p->relNumber != relNumber ||
			p->blk < blk || p->blk >= blk + (uint32) nblocks)
			continue;
		if (!pg_atomic_compare_exchange_u32(&p->state, &st, 3))
			continue;
		pg_read_barrier();
		if (p->relNumber == relNumber && p->blk >= blk &&
			p->blk < blk + (uint32) nblocks)
		{
			real = BacElapsed(now, p->at);
			t = p->t;
			err = real > t ? real - t : t - real;
			src = p->source ? 1 : 0;
			pg_atomic_fetch_add_u64(&BacCtl->pred_n[src], 1);
			pg_atomic_fetch_add_u64(&BacCtl->pred_sum_t[src], t);
			pg_atomic_fetch_add_u64(&BacCtl->pred_sum_real[src], real);
			pg_atomic_fetch_add_u64(&BacCtl->pred_sum_abserr[src], err);
			if (err <= Max(t / 2, 64))
				pg_atomic_fetch_add_u64(&BacCtl->pred_within[src], 1);
			pg_atomic_write_u32(&p->state, 0);
		}
		else
			pg_atomic_write_u32(&p->state, 2);
	}
}

/* Lr of a relation, 0 if unknown */
static float
BacScanLenOf(Oid spcOid, Oid dbOid, RelFileNumber relNumber)
{
	uint64		hash = BacScanRelHash(spcOid, dbOid, relNumber);
	uint32		fingerprint = (uint32) (hash >> 32) | 1;

	for (int i = 0; i < BAC_SCAN_PROBES; i++)
	{
		BacScanLen *e = &BacScanLenArray[((uint32) hash + i) & (BAC_SCAN_LEN_SLOTS - 1)];

		if (e->fingerprint == fingerprint)
			return e->len;
	}
	return 0;
}

/* The scan in slot s ended: feed its length into Lr */
static void
BacScanEnded(BacScan *s)
{
	uint32		start = s->start;
	uint32		cur = s->cur;
	uint64		hash;
	uint32		fingerprint;
	float		len;
	BacScanLen *slot = NULL;

	if (s->relNumber == InvalidRelFileNumber || cur < start)
		return;
	hash = BacScanRelHash(s->spcOid, s->dbOid, s->relNumber);
	fingerprint = (uint32) (hash >> 32) | 1;
	len = (float) (cur - start) + 1;
	pg_atomic_fetch_add_u64(&BacCtl->scan_ended, 1);
	for (int i = 0; i < BAC_SCAN_PROBES; i++)
	{
		BacScanLen *e = &BacScanLenArray[((uint32) hash + i) & (BAC_SCAN_LEN_SLOTS - 1)];

		if (e->fingerprint == fingerprint)
		{
			e->len = e->len + (float) bac_alpha * (len - e->len);
			return;
		}
		if (slot == NULL && e->fingerprint == 0)
			slot = e;
	}
	if (slot == NULL)			/* all probes taken: replace the first one */
		slot = &BacScanLenArray[(uint32) hash & (BAC_SCAN_LEN_SLOTS - 1)];
	slot->len = len;
	slot->relNumber = s->relNumber;
	slot->fingerprint = fingerprint;
}

/* Start a scan at blk in slot s (owned by us) */
static void
BacScanStart(BacScan *s, const RelFileLocator *rlocator, BlockNumber blk,
			 uint32 now)
{
	s->spcOid = rlocator->spcOid;
	s->dbOid = rlocator->dbOid;
	s->relNumber = rlocator->relNumber;
	s->start = blk;
	s->cur = blk;
	s->anchor_blk = blk;
	s->anchor_now = now;
	s->speed = 0;
	s->last_now = now;
	s->notice = 0;
}

/* Count the notices in use: running ones and expired ones */
static void
BacNoticeCount(uint32 now, int *active, int *expired)
{
	*active = *expired = 0;
	for (int w = 0; w < BAC_NOTICE_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->notice_used[w]);

		while (used != 0)
		{
			BacNotice  *n = &BacNoticeArray[w * 64 + pg_rightmost_one_pos64(used)];

			used &= used - 1;
			if (BacElapsed(now, n->last_now) > BacScanExpiry())
				(*expired)++;
			else
				(*active)++;
		}
	}
}

/* Release a slot of ours, if it is still ours */
static void
BacScanRelease(int slot, uint32 gen)
{
	BacScan    *s = &BacScanArray[slot];

	if (pg_atomic_read_u32(&s->gen) != gen)
		return;
	BacScanEnded(s);
	s->relNumber = InvalidRelFileNumber;
	pg_atomic_fetch_and_u64(&BacCtl->scan_used[slot / 64],
							~(UINT64CONST(1) << (slot % 64)));
}

static void
BacScanAtExit(int code, Datum arg)
{
	if (BacCtl == NULL)
		return;
	for (int i = 0; i < n_local_scans; i++)
		BacScanRelease(local_scans[i].slot, local_scans[i].gen);
	n_local_scans = 0;
}

/* Take a free slot, or an expired one; -1 if none */
static int
BacScanClaim(uint32 now, uint32 *gen)
{
	for (int w = 0; w < BAC_SCAN_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->scan_used[w]);

		while (~used != 0)
		{
			int			bit = pg_rightmost_one_pos64(~used);
			uint64		mask = UINT64CONST(1) << bit;
			uint64		old = pg_atomic_fetch_or_u64(&BacCtl->scan_used[w], mask);

			if (!(old & mask))
			{
				int			slot = w * 64 + bit;

				*gen = pg_atomic_add_fetch_u32(&BacScanArray[slot].gen, 1);
				pg_atomic_fetch_add_u64(&BacCtl->scan_claims, 1);
				return slot;
			}
			used = old | mask;
		}
	}

	for (int i = 0; i < BAC_SCAN_SLOTS; i++)
	{
		BacScan    *s = &BacScanArray[i];
		uint32		g = pg_atomic_read_u32(&s->gen);

		if (BacElapsed(now, s->last_now) <= BacScanExpiry())
			continue;
		if (pg_atomic_compare_exchange_u32(&s->gen, &g, g + 1))
		{
			BacScanEnded(s);
			*gen = g + 1;
			pg_atomic_fetch_add_u64(&BacCtl->scan_reused, 1);
			return i;
		}
	}
	pg_atomic_fetch_add_u64(&BacCtl->scan_full, 1);
	return -1;
}

/*
 * A read_stream of a relation's main fork, with the default strategy, starts
 * a read at blk.
 */
static BacScan *
BacScanMove(const RelFileLocator *rlocator, BlockNumber blk, uint32 now)
{
	int			i;
	BacScan    *s;
	int			slot;
	uint32		gen;

	for (i = 0; i < n_local_scans; i++)
	{
		if (local_scans[i].relNumber == rlocator->relNumber &&
			local_scans[i].dbOid == rlocator->dbOid &&
			local_scans[i].spcOid == rlocator->spcOid)
			break;
	}

	if (i < n_local_scans &&
		pg_atomic_read_u32(&BacScanArray[local_scans[i].slot].gen) == local_scans[i].gen)
	{
		s = &BacScanArray[local_scans[i].slot];
		if (blk < s->cur || BacElapsed(now, s->last_now) > BacScanExpiry())
		{
			/* a new scan of the same relation by this process */
			BacScanEnded(s);
			BacScanStart(s, rlocator, blk, now);
			pg_atomic_fetch_add_u64(&BacCtl->scan_restarts, 1);
			return s;
		}
		if (blk != s->cur)
			s->cur = blk;
		if (BacElapsed(now, s->anchor_now) >= BAC_SCAN_SAMPLE)
		{
			float		inst = (float) (blk - s->anchor_blk) /
				(float) BacElapsed(now, s->anchor_now);

			s->speed = s->speed > 0 ?
				s->speed + (float) bac_alpha * (inst - s->speed) : inst;
			s->anchor_blk = blk;
			s->anchor_now = now;
		}
		if (s->last_now != now)
			s->last_now = now;
		return s;
	}

	/* no slot of ours for this relation: take one */
	slot = BacScanClaim(now, &gen);
	if (slot < 0)
		return NULL;
	BacScanStart(&BacScanArray[slot], rlocator, blk, now);

	if (!scan_exit_registered)
	{
		on_shmem_exit(BacScanAtExit, 0);
		scan_exit_registered = true;
	}
	if (i >= n_local_scans)
	{
		if (n_local_scans < BAC_SCAN_LOCAL)
			i = n_local_scans++;
		else
		{
			/* local map full: release its oldest entry */
			i = next_local_scan;
			next_local_scan = (next_local_scan + 1) % BAC_SCAN_LOCAL;
			BacScanRelease(local_scans[i].slot, local_scans[i].gen);
		}
	}
	local_scans[i].spcOid = rlocator->spcOid;
	local_scans[i].dbOid = rlocator->dbOid;
	local_scans[i].relNumber = rlocator->relNumber;
	local_scans[i].slot = slot;
	local_scans[i].gen = gen;
	return &BacScanArray[slot];
}

void
BacScanAdvance(const RelFileLocator *rlocator, BlockNumber blk, int nblocks)
{
	uint32		now = BacNow();
	uint64		handle = 0;
	BacScan    *s;

	if (unlikely(bac_debug_trace))
		BacPredSampleMatch(rlocator->relNumber, blk, nblocks, now);

	if (n_local_notices > 0 && BacScanNoticeOn())
		handle = BacNoticeOfRelation(rlocator);
	s = BacScanMove(rlocator, blk, now);
	if (s != NULL)
		s->notice = handle ? (uint32) BAC_HANDLE_SLOT(handle) + 1 : 0;
	if (handle)
		BacNoticeAdvance(handle, blk, now);
}

/*
 * The scan of notice 'handle' ended or restarts in this process: detach it,
 * release our slot of G that followed it, and the notice if we registered it.
 */
void
BacNoticeEnd(uint64 handle, bool owner)
{
	uint32		notice = (uint32) BAC_HANDLE_SLOT(handle) + 1;

	for (int i = n_local_notices - 1; i >= 0; i--)
	{
		if (local_notices[i].handle != handle)
			continue;
		memmove(&local_notices[i], &local_notices[i + 1],
				sizeof(local_notices[0]) * (--n_local_notices - i));
		break;
	}
	for (int i = n_local_scans - 1; i >= 0; i--)
	{
		if (BacScanArray[local_scans[i].slot].notice != notice ||
			pg_atomic_read_u32(&BacScanArray[local_scans[i].slot].gen) !=
			local_scans[i].gen)
			continue;
		BacScanRelease(local_scans[i].slot, local_scans[i].gen);
		local_scans[i] = local_scans[--n_local_scans];
		if (next_local_scan >= n_local_scans)
			next_local_scan = 0;
	}
	if (!owner)
		return;
	for (int i = 0; i < n_owned_notices; i++)
	{
		if (owned_notices[i] != handle)
			continue;
		memmove(&owned_notices[i], &owned_notices[i + 1],
				sizeof(uint64) * (--n_owned_notices - i));
		BacNoticeRelease(handle);
		break;
	}
}

/*
 * bac_ring_admit: should the pages of a read of the main fork starting at blk
 * go through the ring of this process instead of the whole pool?  Yes when no
 * other scan will read its extent (the scan of this process, in G or in its
 * notice, is left out) and the extent has no history of reuse: no entry, or at
 * most one visit counting the one that this read makes.  An extent read again
 * later is thus admitted to the pool, as in 2Q.
 */
bool
BacRingAdmit(const RelFileLocator *rlocator, BlockNumber blk)
{
	uint32		now = BacNow();
	uint32		z = blk / BAC_EXTENT_PAGES;
	uint64		handle = 0;
	int			own_scan = -1;
	BufferTag	tag;
	BacExtent  *e;
	bool		admit = false;

	if (n_local_notices > 0 && BacScanNoticeOn())
		handle = BacNoticeOfRelation(rlocator);
	for (int i = 0; i < n_local_scans; i++)
	{
		if (local_scans[i].relNumber == rlocator->relNumber &&
			local_scans[i].dbOid == rlocator->dbOid &&
			local_scans[i].spcOid == rlocator->spcOid)
		{
			own_scan = local_scans[i].slot;
			break;
		}
	}

	if (!BacExtentReached(rlocator, z, now, own_scan,
						  handle ? BAC_HANDLE_SLOT(handle) : -1))
	{
		InitBufferTag(&tag, rlocator, MAIN_FORKNUM, z * BAC_EXTENT_PAGES);
		e = BacExtentLookupTag(&tag);
		admit = e == NULL ||
			(uint64) e->visits +
			(BacElapsed(now, e->last) >= BacExtentVisitWindow() ? 1 : 0) <= 1;
	}

	if (unlikely(bac_debug_trace))
	{
		pg_atomic_fetch_add_u64(&BacCtl->ring_requests, 1);
		if (admit)
			pg_atomic_fetch_add_u64(&BacCtl->ring_marked, 1);
	}
	return admit;
}

/*
 * Snapshot of the running scans, taken once per call of the clock sweep
 * (BacScanSnapshotTake): the slots of the scan table that have not expired
 * at 'now', with the Lr of their relation looked up on first use.  While it
 * is valid for 'now', BacScanAdjust reads it instead of the shared table,
 * with the same arithmetic; it is at most one eviction old.
 */
static struct
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	uint32		cur;
	uint32		start;
	float		speed;
	float		len;			/* Lr, -1 until looked up */
}			scan_snap[BAC_SCAN_SLOTS];
static int	scan_snap_n = 0;

/* the running notices, in the same snapshot */
static struct
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	const BacNotice *n;
	uint32		front;
	uint32		front_rank;
	float		speed;
}			notice_snap[BAC_NOTICE_SLOTS];
static int	notice_snap_n = 0;
static uint32 scan_snap_now = 0;
static bool scan_snap_valid = false;

void
BacScanSnapshotTake(uint32 now)
{
	int			n = 0;

	for (int w = 0; w < BAC_SCAN_SLOTS / 64; w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->scan_used[w]);

		while (used != 0)
		{
			int			bit = pg_rightmost_one_pos64(used);
			BacScan    *s = &BacScanArray[w * 64 + bit];

			used &= used - 1;
			if (BacElapsed(now, s->last_now) > BacScanExpiry() ||
				s->notice != 0)
				continue;
			scan_snap[n].spcOid = s->spcOid;
			scan_snap[n].dbOid = s->dbOid;
			scan_snap[n].relNumber = s->relNumber;
			scan_snap[n].cur = s->cur;
			scan_snap[n].start = s->start;
			scan_snap[n].speed = s->speed;
			scan_snap[n].len = -1;
			n++;
		}
	}
	scan_snap_n = n;

	n = 0;
	for (int w = 0; w < BAC_NOTICE_SLOTS / 64 && BacScanNoticeOn(); w++)
	{
		uint64		used = pg_atomic_read_u64(&BacCtl->notice_used[w]);

		while (used != 0)
		{
			BacNotice  *x = &BacNoticeArray[w * 64 + pg_rightmost_one_pos64(used)];
			uint32		front;

			used &= used - 1;
			if (x->relNumber == InvalidRelFileNumber ||
				BacElapsed(now, x->last_now) > BacScanExpiry())
				continue;
			front = pg_atomic_read_u32(&x->front);
			notice_snap[n].spcOid = x->spcOid;
			notice_snap[n].dbOid = x->dbOid;
			notice_snap[n].relNumber = x->relNumber;
			notice_snap[n].n = x;
			notice_snap[n].front = front;
			notice_snap[n].front_rank = front > 0 && front <= BAC_NOTICE_EXTENTS ?
				BacNoticeRank(x, front - 1) : 0;
			notice_snap[n].speed = x->speed;
			n++;
		}
	}
	notice_snap_n = n;
	scan_snap_now = now;
	scan_snap_valid = true;
}

void
BacScanSnapshotDrop(void)
{
	scan_snap_valid = false;
}

/*
 * Score of a page of a scan with G (see above), given its score without G.
 * The tag is read without a lock: a race only gives a wrong score.
 */
uint32
BacScanAdjust(int buf_id, uint32 now, uint32 score, bool candidate,
			  BacClass *cls)
{
	BufferDesc *buf = GetBufferDescriptor(buf_id);
	RelFileNumber relNumber = BufTagGetRelNumber(&buf->tag);
	Oid			dbOid = buf->tag.dbOid;
	Oid			spcOid = buf->tag.spcOid;
	BlockNumber blk = buf->tag.blockNum;
	uint64		limit = (uint64) NBuffers * 16;
	double		best = -1;
	float		len = -1;
	bool		from_notice = false;

	if (BufTagGetForkNum(&buf->tag) == MAIN_FORKNUM &&
		scan_snap_valid && scan_snap_now == now)
	{
		for (int i = 0; i < scan_snap_n; i++)
		{
			float		speed;
			double		t;

			if (scan_snap[i].relNumber != relNumber ||
				scan_snap[i].dbOid != dbOid ||
				scan_snap[i].spcOid != spcOid ||
				blk < scan_snap[i].cur)
				continue;
			if (scan_snap[i].len < 0)
				scan_snap[i].len = BacScanLenOf(spcOid, dbOid, relNumber);
			if (scan_snap[i].len > 0 &&
				(double) blk > (double) scan_snap[i].start + scan_snap[i].len)
				continue;
			speed = scan_snap[i].speed;
			if (!(speed > 0))
				speed = 1;		/* unknown yet: a scan that misses */
			t = (double) (blk - scan_snap[i].cur) / speed;
			if (best < 0 || t < best)
				best = t;
		}
	}
	else if (BufTagGetForkNum(&buf->tag) == MAIN_FORKNUM)
	{
		for (int w = 0; w < BAC_SCAN_SLOTS / 64; w++)
		{
			uint64		used = pg_atomic_read_u64(&BacCtl->scan_used[w]);

			while (used != 0)
			{
				int			bit = pg_rightmost_one_pos64(used);
				BacScan    *s = &BacScanArray[w * 64 + bit];
				uint32		cur;
				uint32		start;
				float		speed;
				double		t;

				used &= used - 1;
				if (s->relNumber != relNumber || s->dbOid != dbOid ||
					s->spcOid != spcOid || s->notice != 0)
					continue;
				if (BacElapsed(now, s->last_now) > BacScanExpiry())
					continue;
				cur = s->cur;
				start = s->start;
				if (blk < cur)
					continue;
				if (len < 0)
					len = BacScanLenOf(spcOid, dbOid, relNumber);
				if (len > 0 && (double) blk > (double) start + len)
					continue;
				speed = s->speed;
				if (!(speed > 0))
					speed = 1;	/* unknown yet: a scan that misses */
				t = (double) (blk - cur) / speed;
				if (best < 0 || t < best)
					best = t;
			}
		}
	}

	/* the notices of the relation */
	if (BufTagGetForkNum(&buf->tag) == MAIN_FORKNUM && BacScanNoticeOn())
	{
		uint32		e = blk / BAC_EXTENT_PAGES;

		if (scan_snap_valid && scan_snap_now == now)
		{
			for (int i = 0; i < notice_snap_n; i++)
			{
				double		t;

				if (notice_snap[i].relNumber != relNumber ||
					notice_snap[i].dbOid != dbOid ||
					notice_snap[i].spcOid != spcOid)
					continue;
				t = BacNoticeTime(notice_snap[i].n, e, notice_snap[i].front,
								  notice_snap[i].front_rank,
								  notice_snap[i].speed);
				if (t >= 0 && (best < 0 || t < best))
				{
					best = t;
					from_notice = true;
				}
			}
		}
		else
		{
			for (int w = 0; w < BAC_NOTICE_SLOTS / 64; w++)
			{
				uint64		used = pg_atomic_read_u64(&BacCtl->notice_used[w]);

				while (used != 0)
				{
					BacNotice  *n = &BacNoticeArray[w * 64 + pg_rightmost_one_pos64(used)];
					uint32		front;
					double		t;

					used &= used - 1;
					if (n->relNumber != relNumber || n->dbOid != dbOid ||
						n->spcOid != spcOid ||
						BacElapsed(now, n->last_now) > BacScanExpiry())
						continue;
					front = pg_atomic_read_u32(&n->front);
					t = BacNoticeTime(n, e, front,
									  front > 0 && front <= BAC_NOTICE_EXTENTS ?
									  BacNoticeRank(n, front - 1) : 0,
									  n->speed);
					if (t >= 0 && (best < 0 || t < best))
					{
						best = t;
						from_notice = true;
					}
				}
			}
		}
	}

	if (best >= 0)
	{
		uint32		t = (uint32) Min(best, (double) (limit - 1));

		*cls = BAC_CLASS_PRED;
		pred_from_notice = from_notice;
		if (candidate && unlikely(bac_debug_trace) &&
			pg_atomic_fetch_add_u64(&BacCtl->pred_seen, 1) % BAC_PRED_EVERY == 0)
			BacPredSampleTake(relNumber, blk, now, t, from_notice);
		return t;
	}
	/* 64-bit sum, capped at the end */
	return (uint32) Min(limit + (uint64) score, (uint64) PG_UINT32_MAX);
}

/*
 * bac_debug_trace: log the predictor state of one page out of 256 that leave
 * the pool, so that nref/gap/err can be checked against the workload.
 */
void
BacTraceUnload(int buf_id)
{
	static uint32 unloads = 0;
	BacMeta    *m = &BacMetaArray[buf_id];
	uint32		now;

	if ((unloads++ & 255) != 0 || m->nref == 0)
		return;
	now = BacNow();
	elog(LOG, "BAC unload buf=%d nref=%u gap=%u err=%u age=%u score=%u H=%u now=%u",
		 buf_id, m->nref, m->gap, m->err, BacElapsed(now, m->last),
		 BacScore(m, now), pg_atomic_read_u32(&BacCtl->threshold), now);
}

/*
 * bac_debug_trace: invariants of the policy, checked by the background
 * writer at most every 10 seconds (a scan of all buffer headers, without
 * locks).  Logs the number of dirty, pinned and empty buffers and the
 * threshold, and warns if H is out of its bounds or if a pinned buffer was
 * ever evicted.  Exposed only through the log, so that no catalog change is
 * needed.
 */
void
BacTraceInvariants(void)
{
	static TimestampTz last = 0;
	TimestampTz now = GetCurrentTimestamp();
	int			dirty = 0,
				pinned = 0,
				empty = 0,
				deferred = 0;
	int			classes[BAC_NCLASSES] = {0};
	uint32		vnow = BacNow();
	uint32		H = pg_atomic_read_u32(&BacCtl->threshold);
	uint64		pinned_victims = pg_atomic_read_u64(&BacCtl->pinned_victims);

	if (!TimestampDifferenceExceeds(last, now, 10000))
		return;
	last = now;

	for (int i = 0; i < NBuffers; i++)
	{
		uint64		state = pg_atomic_read_u64(&GetBufferDescriptor(i)->state);

		if (!(state & BM_TAG_VALID))
			empty++;
		else
		{
			BacClass	cls;

			(void) BacUnitScore(i, vnow, false, &cls);
			classes[cls]++;
		}
		if (state & BM_DIRTY)
			dirty++;
		if (BUF_STATE_GET_REFCOUNT(state) != 0)
			pinned++;
		if (BacMetaArray[i].defer != 0)
			deferred++;
	}

	elog(LOG, "BAC invariants dirty=%d pinned=%d empty=%d deferred=%d H=%u bounds=[%u,%u] evictions=" UINT64_FORMAT " inspections=" UINT64_FORMAT " pinned_victims=" UINT64_FORMAT " now=%u",
		 dirty, pinned, empty, deferred, H, 64, (uint32) Min((uint64) NBuffers * 16, PG_UINT32_MAX),
		 pg_atomic_read_u64(&BacCtl->evictions),
		 pg_atomic_read_u64(&BacCtl->inspections),
		 pinned_victims, BacNow());
	{
		int			active,
					expired;

		BacNoticeCount(vnow, &active, &expired);
		elog(LOG, "BAC invariants notices active=%d expired=%d registered=" UINT64_FORMAT " released=" UINT64_FORMAT " taken_over=" UINT64_FORMAT,
			 active, expired,
			 pg_atomic_read_u64(&BacCtl->notice_registered),
			 pg_atomic_read_u64(&BacCtl->notice_released),
			 pg_atomic_read_u64(&BacCtl->notice_expired));
	}
	elog(LOG, "BAC invariants classes none=%d one=%d multi=%d stopped=%d visit=%d pred=%d",
		 classes[BAC_CLASS_NONE], classes[BAC_CLASS_ONE],
		 classes[BAC_CLASS_MULTI], classes[BAC_CLASS_STOPPED],
		 classes[BAC_CLASS_VISIT], classes[BAC_CLASS_PRED]);

	if (H < 64 || (uint64) H > (uint64) NBuffers * 16)
		elog(WARNING, "BAC invariant violated: threshold %u out of bounds", H);
	if (pinned_victims != 0)
		elog(WARNING, "BAC invariant violated: " UINT64_FORMAT " pinned buffers were evicted",
			 pinned_victims);
}

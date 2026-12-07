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

#include "storage/bac.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"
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

/* Pointers to shared state (NULL when BAC is disabled) */
BacMeta    *BacMetaArray = NULL;
BacControl *BacCtl = NULL;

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
}

static void
BacShmemInit(void *arg)
{
	if (!bac_enabled)
		return;

	memset(BacMetaArray, 0, mul_size(NBuffers, sizeof(BacMeta)));

	pg_atomic_init_u64(&BacCtl->now, 0);
	pg_atomic_init_u32(&BacCtl->threshold, (uint32) NBuffers);
	pg_atomic_init_u64(&BacCtl->inspections, 0);
	pg_atomic_init_u64(&BacCtl->evictions, 0);
	pg_atomic_init_u64(&BacCtl->fallbacks, 0);
	pg_atomic_init_u64(&BacCtl->deferrals, 0);
	pg_atomic_init_u64(&BacCtl->pinned_victims, 0);
	pg_atomic_init_u64(&BacCtl->empty_takes, 0);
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

void
BacAfterEviction(int inspections, int deferrals, bool fallback, bool pinned,
				 bool empty, uint32 score)
{
	uint32		win_evict;

	local_deferrals += deferrals;
	if (unlikely(pinned))
	{
		local_pinned++;
		elog(WARNING, "BAC: evicted a buffer that another backend had pinned");
	}
	if (empty)
	{
		/* not a decision of the policy: kept out of the window of H */
		local_empty++;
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

	/* the window of H (inspections and scores first, then evictions) */
	pg_atomic_fetch_add_u64(&BacCtl->win_insp, local_inspections);
	pg_atomic_fetch_add_u64(&BacCtl->win_score, local_score);
	win_evict = pg_atomic_add_fetch_u32(&BacCtl->win_evict, local_evictions);

	local_inspections = local_evictions = local_fallbacks = local_pinned = 0;
	local_deferrals = local_empty = 0;
	local_score = 0;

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
		}
	}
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

	if (H < 64 || (uint64) H > (uint64) NBuffers * 16)
		elog(WARNING, "BAC invariant violated: threshold %u out of bounds", H);
	if (pinned_victims != 0)
		elog(WARNING, "BAC invariant violated: " UINT64_FORMAT " pinned buffers were evicted",
			 pinned_victims);
}

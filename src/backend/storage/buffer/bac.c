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
bool		bac_extent_stats = true;
bool		bac_extent_evict = true;
bool		bac_extent_rate = true;

/* Pointers to shared state (NULL when BAC is disabled) */
BacMeta    *BacMetaArray = NULL;
BacControl *BacCtl = NULL;
BacExtent  *BacExtentArray = NULL;

static uint32 BacExtentTableSize(void);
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
				cut_io;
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
				/* order of each list: none, one, multi, stopped, visit */
				elog(LOG, "BAC classes vic_page=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT " vic_seq=" UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT "," UINT64_FORMAT,
					 c[0][0], c[0][1], c[0][2], c[0][3], c[0][4],
					 c[1][0], c[1][1], c[1][2], c[1][3], c[1][4]);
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

/* A page of the extent was loaded or used by a scan */
void
BacExtentVisit(int buf_id)
{
	uint32		now = BacNow();
	bool		created = false;
	BacExtent  *e = BacExtentFind(buf_id, now, true, &created);

	if (!created)
		BacExtentTouch(e, now);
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
	elog(LOG, "BAC invariants classes none=%d one=%d multi=%d stopped=%d visit=%d",
		 classes[BAC_CLASS_NONE], classes[BAC_CLASS_ONE],
		 classes[BAC_CLASS_MULTI], classes[BAC_CLASS_STOPPED],
		 classes[BAC_CLASS_VISIT]);

	if (H < 64 || (uint64) H > (uint64) NBuffers * 16)
		elog(WARNING, "BAC invariant violated: threshold %u out of bounds", H);
	if (pinned_victims != 0)
		elog(WARNING, "BAC invariant violated: " UINT64_FORMAT " pinned buffers were evicted",
			 pinned_victims);
}

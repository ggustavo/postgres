/*-------------------------------------------------------------------------
 *
 * pbm.c
 *	  Predictive Buffer Manager (PBM-sampling): GUC variables and the hooks
 *	  called from the buffer manager and from the table/index access methods.
 *
 * See storage/pbm.h.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>
#include <time.h>

#include <fcntl.h>
#include <unistd.h>

#include "access/xact.h"
#include "fmgr.h"
#include "funcapi.h"
#include "port/pg_bitutils.h"
#include "storage/ipc.h"
#include "storage/pbm_internal.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/tuplestore.h"

/* GUC variables (defaults equal to the original implementation) */
bool		pbm_enabled = false;
int			pbm_evict_num_samples = 10;
int			pbm_evict_num_victims = 1;
double		pbm_bg_naest_max_age_s = 10.0;
bool		pbm_evict_whole_group = false;
bool		pbm_evict_use_freq = true;
bool		pbm_evict_use_idx_scan = true;
int			pbm_idx_scan_num_counts = 0;
bool		pbm_lru_if_not_requested = true;
bool		pbm_fix_trailing_units = false;
bool		pbm_fix_scan_shift = false;	/* EXP-16 */
bool		pbm_group_freq = false;	/* EXP-16 */
int			pbm_group_freq_half_life_s = 60;	/* EXP-16 */
bool		pbm_empty_stack = true;
bool		pbm_janus = false;	/* EXP-20 */
bool		pbm_janus_demote = true;
int			pbm_janus_window = 16;
bool		pbm_janus_dirty_defer = true;
int			pbm_janus_target_pct = 10;
bool		pbm_janus_adapt = true;
bool		pbm_janus_bgw_align = true;
double		pbm_janus_scan_weight = 0.25;
int			pbm_max_scans = 1024;
int			pbm_max_bg_segments = 4096;
int			pbm_max_idx_rels = 1024;
int			pbm_max_concurrent_idx_scans = 1024;
bool		pbm_debug_trace = false;
bool		pbm_debug_events = false;
int			pbm_debug_events_every = 10000;
bool		pbm_debug_autopsy = false;	/* EXP-15 */
char	   *pbm_debug_trace_dir = NULL;	/* EXP-17 */
uint8		pbm_aut_last_miss = 0;		/* EXP-18 */

uint64		pbm_bg_naest_max_age_ns = 10 * UINT64CONST(1000000000);

/*
 * GUC assign hook: pbm_bg_naest_max_age is in seconds, the PBM clock in ns.
 */
void
assign_pbm_bg_naest_max_age(double newval, void *extra)
{
	pbm_bg_naest_max_age_ns = (uint64) (newval * 1000.0 * 1000.0 * 1000.0);
}

/*
 * Current time in nanoseconds since the postmaster started
 * (original get_time_ns(), CLOCK_MONOTONIC).
 */
uint64
pbm_now_ns(void)
{
	struct timespec now;

	uint64		t;

	clock_gettime(CLOCK_MONOTONIC, &now);
	t = PBM_NS_PER_SEC * (uint64) (now.tv_sec - pbm->start_time_sec) +
		(uint64) now.tv_nsec;
	if (unlikely(pbm_debug_events))
		pbm_ev_note_time(t);	/* EXP-08-PBM-VALIDADE T1: the replay feeds the same time to the original */
	return t;
}

/*-------------------------------------------------------------------------
 * Block group map
 *-------------------------------------------------------------------------
 */

/* Initialize the metadata of one block group (original InitBlockGroupData) */
void
pbm_init_block_group(PbmBlockGroup *bg)
{
	SpinLockInit(&bg->scan_lock);
	SpinLockInit(&bg->buf_lock);
	slist_init(&bg->scans_list);
	bg->buffers_head = PBM_BG_END_OF_LIST;
	/* the next access estimate starts invalid */
	pg_atomic_init_u64(&bg->est_invalid_at, 0);
	pg_atomic_init_u64(&bg->est_next_access, PBM_NOT_REQUESTED);
	pg_atomic_init_u64(&bg->visit_last_ns, 0);	/* EXP-16 */
	pg_atomic_init_u32(&bg->freq_bits, pbm_float_to_u32(0.0f));
	pg_atomic_init_u32(&bg->nscans, 0);	/* EXP-20 */
}

/*
 * EXP-16: count a visit of the block group at time 'now', if the last counted
 * visit is at least PBM_GROUP_VISIT_GAP_NS old: freq = freq * 2^(-dt/half life) + 1.
 * One query reading the whole group in a few milliseconds is one visit.  The
 * backend that wins the compare-and-swap on visit_last_ns updates the
 * frequency; a visit lost in a race is accepted.
 */
void
pbm_group_visit(PbmBlockGroup *bg, uint64 now)
{
	uint64		last = pg_atomic_read_u64(&bg->visit_last_ns);
	float		f;

	if (last != 0 && (now <= last || now - last < PBM_GROUP_VISIT_GAP_NS))
		return;
	if (!pg_atomic_compare_exchange_u64(&bg->visit_last_ns, &last, now))
		return;

	f = pbm_u32_to_float(pg_atomic_read_u32(&bg->freq_bits));
	if (last != 0)
		f *= exp2f(-(float) ((double) (now - last) / (double) PBM_NS_PER_SEC /
							 (double) pbm_group_freq_half_life_s));
	pg_atomic_write_u32(&bg->freq_bits, pbm_float_to_u32(f + 1.0f));
	pg_atomic_fetch_add_u64(&pbm->n_group_visits, 1);
}

/* EXP-16: frequency of the block group aged up to 'now' (0 if never visited) */
float
pbm_group_freq_aged(PbmBlockGroup *bg, uint64 now)
{
	uint64		last = pg_atomic_read_u64(&bg->visit_last_ns);
	float		f;

	if (last == 0)
		return 0.0f;
	f = pbm_u32_to_float(pg_atomic_read_u32(&bg->freq_bits));
	if (now > last)
		f *= exp2f(-(float) ((double) (now - last) / (double) PBM_NS_PER_SEC /
							 (double) pbm_group_freq_half_life_s));
	return f;
}

/*
 * Find the block group of the block of 'tag', creating its segment if needed
 * (original search_or_create_block_group).  Returns NULL if the map is full.
 * Takes PbmBlocksLock internally.
 */
PbmBlockGroup *
pbm_bg_get_or_create(const BufferTag *tag)
{
	const BlockNumber bgroup = PBM_BLOCK_GROUP(tag->blockNum);
	PbmBgKey	key;
	uint32		hash;
	PbmBgSegment *seg;
	bool		found;

	/* zero the whole key: it is hashed and compared as a blob */
	memset(&key, 0, sizeof(key));
	key.rlocator = BufTagGetRelFileLocator(tag);
	key.fork = BufTagGetForkNum(tag);
	key.seg = PBM_BG_SEGMENT(bgroup);

	/* pre-compute the hash since we may do two lookups */
	hash = get_hash_value(pbm_bg_map, &key);

	LWLockAcquire(PbmBlocksLock, LW_SHARED);
	seg = hash_search_with_hash_value(pbm_bg_map, &key, hash, HASH_FIND, &found);
	LWLockRelease(PbmBlocksLock);

	if (!found)
	{
		LWLockAcquire(PbmBlocksLock, LW_EXCLUSIVE);
		seg = hash_search_with_hash_value(pbm_bg_map, &key, hash, HASH_ENTER_NULL, &found);
		if (seg != NULL && !found)
		{
			/* the new segment is not reachable until we release the lock */
			for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
				pbm_init_block_group(&seg->groups[i]);

			/* not linked to the neighbours; sequential scans do that lazily */
			seg->seg_next = NULL;
			seg->seg_prev = NULL;
		}
		LWLockRelease(PbmBlocksLock);

		if (seg == NULL)
			return NULL;
	}

	return &seg->groups[bgroup % PBM_BG_SEG_SIZE];
}

/*-------------------------------------------------------------------------
 * Buffer hooks
 *-------------------------------------------------------------------------
 */

/* Reset the per-buffer statistics (original clear_buffer_stats) */
static void
pbm_clear_buffer_stats(PbmBufferMeta *meta)
{
	SpinLockAcquire(&meta->slock);
	meta->nrecent_accesses = 0;
	meta->avg_recent_inter_access = 0.0;
	meta->last_access = PBM_NOT_REQUESTED;
	meta->janus_deferred = false;
	SpinLockRelease(&meta->slock);

	SpinLockAcquire(&meta->idx_slock);
	for (int i = 0; i < PBM_IDX_NUM_MARKERS; i++)
	{
		meta->idx_markers[i].entry = NULL;
		meta->idx_markers[i].scan_id = 0;
	}
	SpinLockRelease(&meta->idx_slock);
	pg_atomic_write_u64(&meta->trailing_idx_next_access, PBM_NOT_REQUESTED);
}

/*
 * A shared buffer got a new tag: link it to its block group and the index scan
 * entry of its relation, and reset its statistics.  The buffer is pinned by
 * the caller, so no sampler can be looking at it.
 */
void
pbm_on_new_buffer(BufferDesc *buf, bool is_extend)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	PbmBlockGroup *group;
	RelFileLocator rlocator;

	Assert(pbm_enabled);
	Assert(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) >= 1);
	Assert(buf->tag.blockNum != InvalidBlockNumber);

	PBM_EV_BEGIN();	/* EXP-08-PBM-VALIDADE T1 */

	/* invariant: a buffer without a valid page has no block group */
	Assert(meta->bg == NULL);
	Assert(meta->bg_next == PBM_BG_NOT_IN_LIST && meta->bg_prev == PBM_BG_NOT_IN_LIST);

	group = pbm_bg_get_or_create(&buf->tag);
	if (group == NULL)
	{
		/* block group map full: use the group without scans, do not chain */
		pg_atomic_fetch_add_u64(&pbm->n_bg_overflow, 1);
		group = &pbm->overflow_group;
	}
	else
	{
		int32		head;

		SpinLockAcquire(&group->buf_lock);
		head = group->buffers_head;
		group->buffers_head = buf->buf_id;
		meta->bg_next = head;
		meta->bg_prev = PBM_BG_END_OF_LIST;
		if (head != PBM_BG_END_OF_LIST)
			pbm_meta[head].bg_prev = buf->buf_id;
		SpinLockRelease(&group->buf_lock);
	}

	pbm_clear_buffer_stats(meta);
	rlocator = BufTagGetRelFileLocator(&buf->tag);
	meta->iscan = pbm_evict_use_idx_scan ? pbm_idxrel_get_or_create(&rlocator) : NULL;

	/* published last: samplers read it under the buffer header lock */
	meta->bg = group;

	/* EXP-20: the region of the new page */
	if (pbm_janus_on())
		pbm_janus_on_load(buf, group, is_extend);

	/* EXP-16: a new page is an access to its group (the overflow group keeps no frequency) */
	if (pbm_group_freq && group != &pbm->overflow_group)
		pbm_group_visit(group, pbm_now_ns());

	/* EXP-08-PBM-VALIDADE T1 */
	PBM_EV("NB", "buf=%d tag=%u.%u.%u.%d.%u", buf->buf_id, rlocator.spcOid, rlocator.dbOid,
		   rlocator.relNumber, (int) BufTagGetForkNum(&buf->tag), buf->tag.blockNum);
}

/*
 * The tag of a shared buffer is about to be cleared (the buffer header lock is
 * held): unlink it from its block group and forget everything about it.
 */
void
pbm_on_evict(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	PbmBlockGroup *group = meta->bg;

	Assert(pbm_enabled);
	/* invariant: a buffer with a valid tag has a block group */
	Assert(group != NULL);

	PBM_EV_BEGIN();	/* EXP-08-PBM-VALIDADE T1 */

	if (pbm_janus_on())			/* EXP-20 */
		pbm_janus_on_remove(buf);

	if (group != NULL && group != &pbm->overflow_group)
	{
		int32		next,
					prev;

		SpinLockAcquire(&group->buf_lock);
		next = meta->bg_next;
		prev = meta->bg_prev;
		Assert(next != PBM_BG_NOT_IN_LIST && prev != PBM_BG_NOT_IN_LIST);
		meta->bg_next = PBM_BG_NOT_IN_LIST;
		meta->bg_prev = PBM_BG_NOT_IN_LIST;
		if (next != PBM_BG_END_OF_LIST)
			pbm_meta[next].bg_prev = prev;
		if (prev != PBM_BG_END_OF_LIST)
			pbm_meta[prev].bg_next = next;
		else
			group->buffers_head = next;
		SpinLockRelease(&group->buf_lock);
	}

	meta->bg = NULL;
	meta->iscan = NULL;
	pbm_clear_buffer_stats(meta);

	PBM_EV("EV", "buf=%d", buf->buf_id);	/* EXP-08-PBM-VALIDADE T1 */
}

/*
 * Estimated time between accesses of a buffer from its frequency statistics
 * (original est_inter_access_time, geometric mode).  Returns
 * PBM_NOT_REQUESTED when there are not enough accesses (or the statistic is
 * disabled).  *last_access is always set; if 'snap' is not NULL it gets the
 * statistics as they were read (for the trace).
 */
static inline uint64
pbm_est_inter_access_internal(PbmBufferMeta *meta, uint64 now, bool use_freq,
							  int *n_accesses, uint64 *last_access,
							  PbmFreqSnap *snap)
{
	uint64		est_inter_access,
				t_since_last;
	int			num_accesses;

	SpinLockAcquire(&meta->slock);
	num_accesses = meta->nrecent_accesses;
	*last_access = meta->last_access;
	est_inter_access = (uint64) meta->avg_recent_inter_access;
	if (snap != NULL)
	{
		snap->n = meta->nrecent_accesses;
		snap->avg = meta->avg_recent_inter_access;
		snap->last = meta->last_access;
	}
	SpinLockRelease(&meta->slock);

	/* ignore the statistics if they are disabled */
	if (!use_freq)
		num_accesses = 0;

	*n_accesses = num_accesses;

	/* not enough accesses for an average (and no division by zero) */
	if (num_accesses <= 1)
		return PBM_NOT_REQUESTED;

	t_since_last = (now - *last_access);

	/* not accessed for a while: our estimate may be out of date, penalize it */
	if (t_since_last > est_inter_access)
		return (est_inter_access + t_since_last) / 2;
	else
		return est_inter_access;
}

uint64
pbm_buffer_est_inter_access(PbmBufferMeta *meta, uint64 now, int *n_accesses,
							uint64 *last_access, PbmFreqSnap *snap)
{
	return pbm_est_inter_access_internal(meta, now, pbm_evict_use_freq,
										 n_accesses, last_access, snap);
}

/*
 * EXP-20: predicted time to the next access of a point page, for JANUS.  The
 * same estimate, but pbm_evict_use_freq does not gate it (that GUC belongs to
 * the sampling rule, used by the scan region).
 */
uint64
pbm_janus_predict(PbmBufferMeta *meta, uint64 now, uint64 *last_access)
{
	int			n_accesses;

	return pbm_est_inter_access_internal(meta, now, true, &n_accesses,
										 last_access, NULL);
}

/*
 * A backend pinned the buffer for a block (hit or miss): update its access
 * frequency statistics (original update_buffer_recent_access, geometric mode:
 * exact average of the first PBM_BUFFER_NUM_EXACT inter-access times, then an
 * exponentially weighted one).
 */
void
pbm_on_access(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	uint64		now;

	Assert(pbm_enabled);

	PBM_EV_BEGIN();
	now = pbm_now_ns();

	/* EXP-16: meta->bg is stable, the caller holds a pin */
	if (pbm_group_freq && meta->bg != NULL && meta->bg != &pbm->overflow_group)
		pbm_group_visit(meta->bg, now);

	SpinLockAcquire(&meta->slock);
	pbm_buffer_access_update(&meta->nrecent_accesses, &meta->avg_recent_inter_access,
							 &meta->last_access, now);
	SpinLockRelease(&meta->slock);

	PBM_EV("AC", "buf=%d", buf->buf_id);	/* EXP-08-PBM-VALIDADE T1 */
}

/*
 * SQL function pbm_check_invariants(): number of unpinned buffers that violate
 * "a buffer has a block group iff it has a valid tag".  Pinned buffers are
 * skipped: they may be between the tag change and the PBM hook.
 */
Datum
pbm_check_invariants(PG_FUNCTION_ARGS)
{
	int64		nbad = 0;

	if (!pbm_enabled)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pbm_enabled is off")));

	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *buf = GetBufferDescriptor(i);
		uint64		state;
		bool		tag_valid;
		bool		has_group;

		state = LockBufHdr(buf);
		if (BUF_STATE_GET_REFCOUNT(state) == 0)
		{
			tag_valid = (state & BM_TAG_VALID) != 0;
			has_group = (pbm_meta[i].bg != NULL);
			if (tag_valid != has_group)
				nbad++;
		}
		UnlockBufHdr(buf);
	}

	/*
	 * The stack of empty buffers: every buffer with the mark is in the vector
	 * exactly once and every entry of the vector has the mark.
	 */
	if (pbm_empty_stack)
	{
		int32		n;
		int64		nmarked = 0;

		SpinLockAcquire(&pbm->empty_lock);
		n = (int32) pg_atomic_read_u32(&pbm->nempty);
		if (n < 0 || n > NBuffers)
			nbad++;
		else
		{
			for (int32 i = 0; i < n; i++)
			{
				int32		id = pbm_empty_ids[i];

				if (id < 0 || id >= NBuffers || !pbm_meta[id].in_empty_stack)
					nbad++;
			}
			for (int i = 0; i < NBuffers; i++)
				if (pbm_meta[i].in_empty_stack)
					nmarked++;
			/* marked entries are distinct (the mark is set once): their number is n */
			if (nmarked != n)
				nbad++;
		}
		SpinLockRelease(&pbm->empty_lock);
	}

	if (pbm_janus_on())			/* EXP-20 */
		nbad += pbm_janus_check_invariants();

	PG_RETURN_INT64(nbad);
}

/*-------------------------------------------------------------------------
 * Registry of the scans registered by this backend (cleanup on abort)
 *
 * Scans are unregistered when the executor ends them.  A scan whose
 * transaction (or subtransaction) aborts is never ended, so its entries in
 * the shared maps would stay forever.  The backend therefore remembers each
 * registration (only the shared entry and its id: the local scan state may
 * already be gone) and drops what is left when the transaction aborts.
 *-------------------------------------------------------------------------
 */
typedef struct PbmRegEntry
{
	int			kind;
	void	   *ptr;
	uint64		id;
	SubTransactionId subid;
} PbmRegEntry;

static PbmRegEntry *pbm_reg = NULL;
static int	pbm_reg_len = 0;
static int	pbm_reg_cap = 0;
static bool pbm_reg_callbacks = false;

static void
pbm_reg_cleanup_entry(const PbmRegEntry *e)
{
	if (e->kind == PBM_REG_SCAN)
		pbm_scan_abort_cleanup((PbmScan *) e->ptr, e->id);
	else
		pbm_idx_abort_cleanup((PbmIdxScan *) e->ptr, e->id);
}

static void
pbm_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PREPARE:
			break;
		default:
			return;
	}

#ifdef USE_ASSERT_CHECKING
	if (event != XACT_EVENT_ABORT && event != XACT_EVENT_PARALLEL_ABORT && pbm_reg_len > 0)
		elog(WARNING, "PBM: %d scans still registered at the end of the transaction", pbm_reg_len);
#endif

	/* nothing outlives the transaction */
	for (int i = pbm_reg_len - 1; i >= 0; i--)
		pbm_reg_cleanup_entry(&pbm_reg[i]);
	pbm_reg_len = 0;
}

static void
pbm_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
					 SubTransactionId parentSubid, void *arg)
{
	if (event != SUBXACT_EVENT_ABORT_SUB)
		return;

	/* the aborted subtransaction and its children have ids >= mySubid */
	while (pbm_reg_len > 0 && pbm_reg[pbm_reg_len - 1].subid >= mySubid)
	{
		pbm_reg_cleanup_entry(&pbm_reg[pbm_reg_len - 1]);
		pbm_reg_len--;
	}
}

/* Make room for one more entry; may fail with out of memory, so call it first */
void
pbm_registry_reserve(void)
{
	if (!pbm_reg_callbacks)
	{
		RegisterXactCallback(pbm_xact_callback, NULL);
		RegisterSubXactCallback(pbm_subxact_callback, NULL);
		pbm_reg_callbacks = true;
	}

	if (pbm_reg_len < pbm_reg_cap)
		return;

	if (pbm_reg == NULL)
	{
		pbm_reg_cap = 16;
		pbm_reg = MemoryContextAlloc(TopMemoryContext, sizeof(PbmRegEntry) * pbm_reg_cap);
	}
	else
	{
		pbm_reg = repalloc(pbm_reg, sizeof(PbmRegEntry) * pbm_reg_cap * 2);
		pbm_reg_cap *= 2;
	}
}

/* Remember a registration; pbm_registry_reserve() was called before, so it cannot fail */
void
pbm_registry_add(int kind, void *ptr, uint64 id)
{
	PbmRegEntry *e;

	Assert(pbm_reg_len < pbm_reg_cap);
	e = &pbm_reg[pbm_reg_len++];
	e->kind = kind;
	e->ptr = ptr;
	e->id = id;
	e->subid = GetCurrentSubTransactionId();
}

void
pbm_registry_remove(void *ptr, uint64 id)
{
	for (int i = pbm_reg_len - 1; i >= 0; i--)
	{
		if (pbm_reg[i].ptr == ptr && pbm_reg[i].id == id)
		{
			memmove(&pbm_reg[i], &pbm_reg[i + 1],
					sizeof(PbmRegEntry) * (pbm_reg_len - i - 1));
			pbm_reg_len--;
			return;
		}
	}
}

/*-------------------------------------------------------------------------
 * SQL function pbm_stats(): counters of the eviction and of the maps
 *-------------------------------------------------------------------------
 */
static void
pbm_stats_row(ReturnSetInfo *rsinfo, const char *name, int64 value)
{
	Datum		values[2];
	bool		nulls[2] = {false, false};

	values[0] = CStringGetTextDatum(name);
	values[1] = Int64GetDatum(value);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

Datum
pbm_stats(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	int32		nidx;
	int32		nscans;

	if (!pbm_enabled)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pbm_enabled is off")));

	InitMaterializedSRF(fcinfo, 0);

	pbm_stats_row(rsinfo, "samples", pg_atomic_read_u64(&pbm->n_samples));
	pbm_stats_row(rsinfo, "evictions_invalid", pg_atomic_read_u64(&pbm->n_ev_invalid));
	pbm_stats_row(rsinfo, "evictions_not_requested", pg_atomic_read_u64(&pbm->n_ev_not_requested));
	pbm_stats_row(rsinfo, "evictions_best", pg_atomic_read_u64(&pbm->n_ev_best));
	pbm_stats_row(rsinfo, "evictions_stack", pg_atomic_read_u64(&pbm->n_ev_stack));
	pbm_stats_row(rsinfo, "evictions_random", pg_atomic_read_u64(&pbm->n_ev_random));
	pbm_stats_row(rsinfo, "stack_pushed", pg_atomic_read_u64(&pbm->n_stack_pushed));
	pbm_stats_row(rsinfo, "stack_stale", pg_atomic_read_u64(&pbm->n_stack_stale));

	pbm_stats_row(rsinfo, "empty_stack_pushes", pg_atomic_read_u64(&pbm->n_empty_pushes));
	pbm_stats_row(rsinfo, "empty_stack_pops", pg_atomic_read_u64(&pbm->n_empty_pops));
	pbm_stats_row(rsinfo, "empty_stack_discards", pg_atomic_read_u64(&pbm->n_empty_discards));
	pbm_stats_row(rsinfo, "empty_stack_size", pg_atomic_read_u32(&pbm->nempty));

	pbm_stats_row(rsinfo, "abort_cleanups", pg_atomic_read_u64(&pbm->n_abort_cleanups));
	pbm_stats_row(rsinfo, "group_visits", pg_atomic_read_u64(&pbm->n_group_visits));	/* EXP-16 */
	pbm_stats_row(rsinfo, "group_freq_decisions", pg_atomic_read_u64(&pbm->n_gf_decisions));
	pbm_stats_row(rsinfo, "group_freq_ties", pg_atomic_read_u64(&pbm->n_gf_ties));

	/* EXP-20 JANUS: all zero with pbm_janus off */
	pbm_stats_row(rsinfo, "janus_s_size", pg_atomic_read_u32(&pbm->janus_s_count));
	pbm_stats_row(rsinfo, "janus_target",
				  pbm_janus ? pbm_janus_target_x16() / 16 : 0);
	pbm_stats_row(rsinfo, "janus_ghost_hits_s", pg_atomic_read_u64(&pbm->janus_ghost_hits[1]));
	pbm_stats_row(rsinfo, "janus_ghost_hits_p", pg_atomic_read_u64(&pbm->janus_ghost_hits[0]));
	pbm_stats_row(rsinfo, "janus_demotions", pg_atomic_read_u64(&pbm->janus_demotions));
	pbm_stats_row(rsinfo, "janus_evictions_s", pg_atomic_read_u64(&pbm->janus_evict_count[1]));
	pbm_stats_row(rsinfo, "janus_evictions_p", pg_atomic_read_u64(&pbm->janus_evict_count[0]));
	pbm_stats_row(rsinfo, "janus_deferrals", pg_atomic_read_u64(&pbm->janus_deferrals));
	pbm_stats_row(rsinfo, "janus_aligned_cleans", pg_atomic_read_u64(&pbm->janus_aligned_cleans));
	pbm_stats_row(rsinfo, "janus_fallbacks", pg_atomic_read_u64(&pbm->janus_fallbacks));

	SpinLockAcquire(&pbm->victim_lock);
	nidx = pbm->nvictims;
	SpinLockRelease(&pbm->victim_lock);
	pbm_stats_row(rsinfo, "stack_size", nidx);

	LWLockAcquire(PbmScansLock, LW_SHARED);
	nscans = pbm->nscans_used;
	LWLockRelease(PbmScansLock);
	pbm_stats_row(rsinfo, "scans_used", nscans);
	pbm_stats_row(rsinfo, "scans_max", pbm_max_scans);

	SpinLockAcquire(&pbm->idxscan_pool_lock);
	nidx = pbm->nidxscans_used;
	SpinLockRelease(&pbm->idxscan_pool_lock);
	pbm_stats_row(rsinfo, "index_scans_used", nidx);
	pbm_stats_row(rsinfo, "index_scans_max", pbm_max_concurrent_idx_scans);

	pbm_stats_row(rsinfo, "scan_list_elems_free", pg_atomic_read_u32(&pbm->elem_avail));
	pbm_stats_row(rsinfo, "scan_list_elems_max", PBM_SCAN_LIST_ELEMS);
	pbm_stats_row(rsinfo, "block_group_segments_used", hash_get_num_entries(pbm_bg_map));
	pbm_stats_row(rsinfo, "block_group_segments_max", pbm_max_bg_segments);
	pbm_stats_row(rsinfo, "block_group_overflows", pg_atomic_read_u64(&pbm->n_bg_overflow));
	pbm_stats_row(rsinfo, "scan_overflows", pg_atomic_read_u64(&pbm->n_scan_overflow));
	pbm_stats_row(rsinfo, "index_scan_overflows", pg_atomic_read_u64(&pbm->n_idxscan_overflow));
	pbm_stats_row(rsinfo, "index_relation_overflows", pg_atomic_read_u64(&pbm->n_idxrel_overflow));
	pbm_stats_row(rsinfo, "index_relations_used",
				  pbm_idxrel_map ? hash_get_num_entries(pbm_idxrel_map) : 0);

	if (pbm_debug_autopsy)		/* EXP-15 */
		pbm_autopsy_stats(rsinfo);

	return (Datum) 0;
}

/*-------------------------------------------------------------------------
 * EXP-08-PBM-VALIDADE: observation counters (test version only).  They read
 * and write nothing that a decision uses.
 *-------------------------------------------------------------------------
 */

void
pbm_val_add(PbmValId id, uint64 n)
{
	if (!pbm_enabled || pbm == NULL)
		return;
	pg_atomic_fetch_add_u64(&pbm->val[id], n);
}

/* distance from 'ref' forward to 'head'; false if head is behind (no wrap) */
static inline bool
pbm_t3_dist(BlockNumber head, BlockNumber ref, BlockNumber nblocks, uint64 *d)
{
	if (head >= ref)
		*d = head - ref;
	else if (nblocks > 0 && ref < nblocks)
		*d = (uint64) head + nblocks - ref;	/* the scan wrapped around the table */
	else
		return false;
	return true;
}

static void
pbm_t3_add(int slot_base, uint64 d)
{
	int			bucket = (d == 0) ? 0 : Min(1 + pg_leftmost_one_pos64(d), PBMV_T3_NBUCKETS - 1);
	uint64		cur;

	pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + slot_base + bucket], 1);
	pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + slot_base + PBMV_T3_N], 1);
	pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + slot_base + PBMV_T3_SUM], d);

	cur = pg_atomic_read_u64(&pbm->val[PBMV_NCOUNTERS + slot_base + PBMV_T3_MAX]);
	while (d > cur &&
		   !pg_atomic_compare_exchange_u64(&pbm->val[PBMV_NCOUNTERS + slot_base + PBMV_T3_MAX],
										   &cur, d))
		;
}

/*
 * One sample: the scan consumed block 'consumed', its last reported position
 * is 'reported', and the farthest block pinned by its read stream is 'head'.
 * nblocks = 0: no wrap (bitmap scans, ascending).
 */
void
pbm_val_t3(int kind, BlockNumber head, BlockNumber consumed,
		   BlockNumber reported, BlockNumber nblocks, uint32 depth)
{
	uint64		d;
	int			base_cons = (kind * PBMV_T3_REFS) * PBMV_T3_STRIDE;
	int			base_rep = (kind * PBMV_T3_REFS + 1) * PBMV_T3_STRIDE;
	int			base_depth = (kind * PBMV_T3_REFS + 2) * PBMV_T3_STRIDE;

	if (!pbm_enabled || pbm == NULL)
		return;

	/* depth in blocks of the stream: always known */
	pbm_t3_add(base_depth, depth);

	if (head == InvalidBlockNumber)
	{
		pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + base_cons + PBMV_T3_INV], 1);
		pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + base_rep + PBMV_T3_INV], 1);
		return;
	}

	if (consumed != InvalidBlockNumber)
	{
		if (pbm_t3_dist(head, consumed, nblocks, &d))
			pbm_t3_add(base_cons, d);
		else
			pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + base_cons + PBMV_T3_NEG], 1);
	}
	if (reported != InvalidBlockNumber)
	{
		if (pbm_t3_dist(head, reported, nblocks, &d))
			pbm_t3_add(base_rep, d);
		else
			pg_atomic_fetch_add_u64(&pbm->val[PBMV_NCOUNTERS + base_rep + PBMV_T3_NEG], 1);
	}
}

static const char *const pbm_val_names[PBMV_NCOUNTERS] = {
	[PBMV_E1_SCAN_CLEANUPS] = "e1_scan_cleanups",
	[PBMV_E1_IDX_CLEANUPS] = "e1_idx_cleanups",
	[PBMV_C7_SEQ_UNREGS] = "c7_seq_unregs",
	[PBMV_C7_MIDTABLE_NOWRAP] = "c7_midtable_nowrap",
	[PBMV_C3_PAR_REGS] = "c3_par_regs",
	[PBMV_C3_PAR_STARTBLOCK_UNSET] = "c3_par_startblock_unset",
	[PBMV_C3_PAR_RESET_NONZERO] = "c3_par_reset_nonzero",
	[PBMV_N8_IDX_PAR_INIT] = "n8_idx_par_init",
	[PBMV_N8_IDX_PAR_LOOKUP_NULL] = "n8_idx_par_lookup_null",
	[PBMV_N8_IDX_PAR_LOOKUP_OK] = "n8_idx_par_lookup_ok",
	[PBMV_REG_SEQ] = "reg_seq",
	[PBMV_REG_PAR_SEQ] = "reg_par_seq",
	[PBMV_REG_BITMAP] = "reg_bitmap",
	[PBMV_REG_IDX] = "reg_idx",
	[PBMV_REG_IDX_PAR] = "reg_idx_par",
	[PBMV_TR_ROUNDS] = "trailing_rounds",
	[PBMV_TR_SAMPLES] = "trailing_samples_evaluated",
	[PBMV_TR_SAMPLES_TRAILING] = "trailing_samples_trailing",
	[PBMV_TR_SAMPLES_TRAILING_CHANGED] = "trailing_samples_changed",
	[PBMV_TR_ROUNDS_TRAILING] = "trailing_rounds_with_trailing",
	[PBMV_EMPTY_ALLOC_COLLISION] = "empty_origin_alloc_collision",
	[PBMV_EMPTY_EXTEND_COLLISION] = "empty_origin_extend_collision",
	[PBMV_EMPTY_INVALIDATE] = "empty_origin_invalidate",
	[PBMV_EMPTY_START] = "empty_origin_start",
};

/*
 * SQL function pbm_validade_stats(): the observation counters of
 * EXP-08-PBM-VALIDADE as (name, value) rows.  T3 rows are named
 * t3_<seq|par|bmp>_<cons|rep|depth>_<b00..b20|n|sum|max|neg|inv|p95_upper|ge128>;
 * p95_upper is the exclusive upper bound of the log2 bucket that holds the
 * 95th percentile (the p95 is below 128 blocks iff p95_upper <= 128), ge128 the
 * number of samples with distance >= 128.
 */
Datum
pbm_validade_stats(PG_FUNCTION_ARGS)
{
	static const char *const kinds[PBMV_T3_KINDS] = {"seq", "par", "bmp"};
	static const char *const refs[PBMV_T3_REFS] = {"cons", "rep", "depth"};
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	if (!pbm_enabled)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pbm_enabled is off")));

	InitMaterializedSRF(fcinfo, 0);

	for (int i = 0; i < PBMV_NCOUNTERS; i++)
		pbm_stats_row(rsinfo, pbm_val_names[i], pg_atomic_read_u64(&pbm->val[i]));

	for (int k = 0; k < PBMV_T3_KINDS; k++)
		for (int r = 0; r < PBMV_T3_REFS; r++)
		{
			const int	base = PBMV_NCOUNTERS + (k * PBMV_T3_REFS + r) * PBMV_T3_STRIDE;
			uint64		n = pg_atomic_read_u64(&pbm->val[base + PBMV_T3_N]);
			uint64		cum = 0;
			uint64		ge128 = 0;
			int			p95_bucket = -1;
			char		name[64];

			for (int b = 0; b < PBMV_T3_NBUCKETS; b++)
			{
				uint64		c = pg_atomic_read_u64(&pbm->val[base + b]);

				snprintf(name, sizeof(name), "t3_%s_%s_b%02d", kinds[k], refs[r], b);
				pbm_stats_row(rsinfo, name, c);
				cum += c;
				if (p95_bucket < 0 && n > 0 && cum * 100 >= n * 95)
					p95_bucket = b;
				if (b >= 8)
					ge128 += c;
			}
			snprintf(name, sizeof(name), "t3_%s_%s_n", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, n);
			snprintf(name, sizeof(name), "t3_%s_%s_sum", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, pg_atomic_read_u64(&pbm->val[base + PBMV_T3_SUM]));
			snprintf(name, sizeof(name), "t3_%s_%s_max", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, pg_atomic_read_u64(&pbm->val[base + PBMV_T3_MAX]));
			snprintf(name, sizeof(name), "t3_%s_%s_neg", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, pg_atomic_read_u64(&pbm->val[base + PBMV_T3_NEG]));
			snprintf(name, sizeof(name), "t3_%s_%s_inv", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, pg_atomic_read_u64(&pbm->val[base + PBMV_T3_INV]));
			snprintf(name, sizeof(name), "t3_%s_%s_p95_upper", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, p95_bucket < 0 ? 0 : (int64) 1 << p95_bucket);
			snprintf(name, sizeof(name), "t3_%s_%s_ge128", kinds[k], refs[r]);
			pbm_stats_row(rsinfo, name, ge128);
		}

	return (Datum) 0;
}


/*
 * EXP-17 (test only): per-process access trace for offline OPT.
 *
 * One 24-byte record per PinBufferForBlock call on a shared buffer, written
 * to <pbm_debug_trace_dir>/<pid>.trc through a 1 MiB private buffer.  The
 * buffer is flushed when full and at process exit; a crash may truncate the
 * file (the offline tool drops the incomplete record).  Never changes any
 * eviction decision.
 */
typedef struct PbmTraceRec
{
	uint64		ts_ns;			/* CLOCK_MONOTONIC */
	uint32		dbOid;
	uint32		relNumber;
	uint32		blockNum;
	uint8		forkNum;
	uint8		found;
	uint8		has_strategy;
	uint8		pad;
} PbmTraceRec;

StaticAssertDecl(sizeof(PbmTraceRec) == 24, "PbmTraceRec must be 24 bytes");

#define PBM_TRACE_BUF_BYTES (1024 * 1024)

static int	pbm_trace_fd = -1;
static int	pbm_trace_pid = 0;
static bool pbm_trace_failed = false;
static char *pbm_trace_buf = NULL;
static Size pbm_trace_len = 0;

static void
pbm_trace_flush(void)
{
	Size		off = 0;

	while (pbm_trace_fd >= 0 && off < pbm_trace_len)
	{
		ssize_t		n = write(pbm_trace_fd, pbm_trace_buf + off, pbm_trace_len - off);

		if (n < 0)
		{
			pbm_trace_failed = true;
			break;
		}
		off += n;
	}
	pbm_trace_len = 0;
}

static void
pbm_trace_at_exit(int code, Datum arg)
{
	if (pbm_trace_pid == MyProcPid)
	{
		pbm_trace_flush();
		if (pbm_trace_fd >= 0)
			close(pbm_trace_fd);
		pbm_trace_fd = -1;
	}
}

void
pbm_trace_access(const SMgrRelationData *smgr, int forkNum, uint32 blockNum,
				 bool found, bool has_strategy)
{
	PbmTraceRec rec;
	struct timespec ts;

	if (pbm_trace_failed && pbm_trace_pid == MyProcPid)
		return;

	if (pbm_trace_pid != MyProcPid)
	{
		char		path[MAXPGPATH];

		/* first access in this process (state may be inherited from fork) */
		pbm_trace_pid = MyProcPid;
		pbm_trace_fd = -1;
		pbm_trace_len = 0;
		pbm_trace_failed = false;
		if (pbm_trace_buf == NULL)
			pbm_trace_buf = malloc(PBM_TRACE_BUF_BYTES);
		snprintf(path, sizeof(path), "%s/%d.trc", pbm_debug_trace_dir, MyProcPid);
		if (pbm_trace_buf != NULL)
			pbm_trace_fd = open(path, O_WRONLY | O_CREAT | O_APPEND | PG_BINARY, 0600);
		if (pbm_trace_fd < 0)
		{
			pbm_trace_failed = true;
			return;
		}
		before_shmem_exit(pbm_trace_at_exit, 0);
	}

	clock_gettime(CLOCK_MONOTONIC, &ts);
	rec.ts_ns = (uint64) ts.tv_sec * PBM_NS_PER_SEC + ts.tv_nsec;
	rec.dbOid = smgr->smgr_rlocator.locator.dbOid;
	rec.relNumber = smgr->smgr_rlocator.locator.relNumber;
	rec.blockNum = blockNum;
	rec.forkNum = (uint8) forkNum;
	rec.found = found ? 1 : 0;
	rec.has_strategy = has_strategy ? 1 : 0;
	rec.pad = pbm_aut_last_miss;	/* EXP-18: autopsy miss code, 0 on a hit */
	pbm_aut_last_miss = 0;

	memcpy(pbm_trace_buf + pbm_trace_len, &rec, sizeof(rec));
	pbm_trace_len += sizeof(rec);
	if (pbm_trace_len + sizeof(rec) > PBM_TRACE_BUF_BYTES)
		pbm_trace_flush();
}

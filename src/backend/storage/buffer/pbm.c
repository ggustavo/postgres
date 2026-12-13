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

#include <time.h>

#include "access/xact.h"
#include "storage/pbm_internal.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"

/*
 * GUC variables: only the sizes of the shared structures are parameters; the
 * policy itself is fixed (see pbm_internal.h for its constants).
 */
int			pbm_max_scans = 1024;
int			pbm_max_bg_segments = 4096;
int			pbm_max_idx_rels = 1024;
int			pbm_max_concurrent_idx_scans = 1024;

/*
 * Current time in nanoseconds since the postmaster started
 * (original get_time_ns(), CLOCK_MONOTONIC).
 */
uint64
pbm_now_ns(void)
{
	struct timespec now;

	clock_gettime(CLOCK_MONOTONIC, &now);
	return PBM_NS_PER_SEC * (uint64) (now.tv_sec - pbm->start_time_sec) +
		(uint64) now.tv_nsec;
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
	pg_atomic_init_u32(&bg->nscans, 0);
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

	Assert(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&buf->state)) >= 1);
	Assert(buf->tag.blockNum != InvalidBlockNumber);

	/* invariant: a buffer without a valid page has no block group */
	Assert(meta->bg == NULL);
	Assert(meta->bg_next == PBM_BG_NOT_IN_LIST && meta->bg_prev == PBM_BG_NOT_IN_LIST);

	group = pbm_bg_get_or_create(&buf->tag);
	if (group == NULL)
	{
		/* block group map full: use the group without scans, do not chain */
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
	meta->iscan = pbm_idxrel_get_or_create(&rlocator);

	/* published last: samplers read it under the buffer header lock */
	meta->bg = group;

	/* JANUS: the region of the new page */
	pbm_janus_on_load(buf, group, is_extend);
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

	/* invariant: a buffer with a valid tag has a block group */
	Assert(group != NULL);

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
}

/* Time of the last access of a buffer (PBM_NOT_REQUESTED if none) */
uint64
pbm_buffer_last_access(PbmBufferMeta *meta)
{
	uint64		last_access;

	SpinLockAcquire(&meta->slock);
	last_access = meta->last_access;
	SpinLockRelease(&meta->slock);

	return last_access;
}

/*
 * Predicted time to the next access of a point page, for JANUS: the estimated
 * time between accesses from the frequency statistics of the original
 * (est_inter_access_time, geometric mode).  Returns PBM_NOT_REQUESTED when
 * there are not enough accesses.  *last_access is always set.
 */
uint64
pbm_janus_predict(PbmBufferMeta *meta, uint64 now, uint64 *last_access)
{
	uint64		est_inter_access,
				t_since_last;
	int			num_accesses;

	SpinLockAcquire(&meta->slock);
	num_accesses = meta->nrecent_accesses;
	*last_access = meta->last_access;
	est_inter_access = (uint64) meta->avg_recent_inter_access;
	SpinLockRelease(&meta->slock);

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

/*
 * A backend pinned the buffer for a block (hit or miss): update its access
 * frequency statistics (original update_buffer_recent_access, geometric mode:
 * exact average of the first PBM_BUFFER_NUM_EXACT inter-access times, then an
 * exponentially weighted one).  The scan region uses only the time of the
 * last access; the point region of JANUS uses the frequency.
 */
void
pbm_on_access(BufferDesc *buf)
{
	PbmBufferMeta *meta = pbm_buffer_meta(buf);
	uint64		now;

	now = pbm_now_ns();

	SpinLockAcquire(&meta->slock);
	pbm_buffer_access_update(&meta->nrecent_accesses, &meta->avg_recent_inter_access,
							 &meta->last_access, now);
	SpinLockRelease(&meta->slock);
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

/*-------------------------------------------------------------------------
 *
 * pbm_shmem.c
 *	  Predictive Buffer Manager (PBM-sampling): shared memory.
 *
 * Nothing is requested unless pbm_enabled is on.  The original implementation
 * allocated list elements and index scan entries lazily with ShmemAlloc();
 * here every pool is allocated up front with the shared memory callbacks and
 * handed out from free lists.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_shmem.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <time.h>

#include "storage/pbm_internal.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"

PbmShared  *pbm = NULL;
PbmBufferMeta *pbm_meta = NULL;
int32	   *pbm_empty_ids = NULL;
PbmScan    *pbm_scans = NULL;
PbmScanListElem *pbm_elems = NULL;
char	   *pbm_idxscans = NULL;
HTAB	   *pbm_bg_map = NULL;
HTAB	   *pbm_idxrel_map = NULL;
PbmAutopsy *pbm_aut = NULL;

static void PbmShmemRequest(void *arg);
static void PbmShmemInit(void *arg);

const ShmemCallbacks PbmShmemCallbacks = {
	.request_fn = PbmShmemRequest,
	.init_fn = PbmShmemInit,
};

/* Size of one PbmIdxScan entry, including the counts array */
static Size
pbm_idxscan_stride(void)
{
	return MAXALIGN(offsetof(PbmIdxScan, counts) +
					(Size) pbm_idx_scan_num_counts * sizeof(pg_atomic_uint32));
}

static void
PbmShmemRequest(void *arg)
{
	if (!pbm_enabled)
	{
		if (pbm_janus)			/* EXP-20 */
			ereport(WARNING,
					(errmsg("pbm_janus is ignored because pbm_enabled is off")));
		return;
	}

	if (pbm_janus)				/* EXP-20 */
		pbm_janus_shmem_request();

	ShmemRequestStruct(.name = "PBM Shared State",
					   .size = sizeof(PbmShared),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &pbm);

	/* Side vector with what the PBM needs per buffer */
	ShmemRequestStruct(.name = "PBM Buffer Metadata",
					   .size = NBuffers * sizeof(PbmBufferMeta),
					   .alignment = 64,
					   .ptr = (void **) &pbm_meta);

	if (pbm_empty_stack)
		ShmemRequestStruct(.name = "PBM Empty Buffer Stack",
						   .size = (Size) NBuffers * sizeof(int32),
						   .alignment = 64,
						   .ptr = (void **) &pbm_empty_ids);

	if (pbm_debug_autopsy)		/* EXP-15, test only */
		ShmemRequestStruct(.name = "PBM Autopsy",
						   .size = offsetof(PbmAutopsy, ghost) +
						   (Size) PBM_AUT_GHOST_N * sizeof(PbmGhostEntry),
						   .alignment = 64,
						   .ptr = (void **) &pbm_aut);

	ShmemRequestStruct(.name = "PBM Scans",
					   .size = (Size) pbm_max_scans * sizeof(PbmScan),
					   .ptr = (void **) &pbm_scans);

	ShmemRequestStruct(.name = "PBM Scan List Elements",
					   .size = (Size) PBM_SCAN_LIST_ELEMS * sizeof(PbmScanListElem),
					   .ptr = (void **) &pbm_elems);

	ShmemRequestHash(.name = "PBM Block Groups",
					 .nelems = pbm_max_bg_segments,
					 .ptr = &pbm_bg_map,
					 .hash_info.keysize = sizeof(PbmBgKey),
					 .hash_info.entrysize = sizeof(PbmBgSegment),
					 .hash_flags = HASH_ELEM | HASH_BLOBS | HASH_FIXED_SIZE);

	if (pbm_evict_use_idx_scan)
	{
		ShmemRequestStruct(.name = "PBM Index Scans",
						   .size = (Size) pbm_max_concurrent_idx_scans * pbm_idxscan_stride(),
						   .ptr = (void **) &pbm_idxscans);

		ShmemRequestHash(.name = "PBM Index Scan Relations",
						 .nelems = pbm_max_idx_rels,
						 .ptr = &pbm_idxrel_map,
						 .hash_info.keysize = sizeof(RelFileLocator),
						 .hash_info.entrysize = sizeof(PbmIdxRel),
						 .hash_flags = HASH_ELEM | HASH_BLOBS | HASH_FIXED_SIZE);
	}
}

static void
PbmShmemInit(void *arg)
{
	struct timespec ts;
	int			tranche;

	if (!pbm_enabled)
		return;

	memset(pbm, 0, sizeof(PbmShared));

	if (pbm_debug_autopsy)		/* EXP-15, test only */
		memset(pbm_aut, 0, offsetof(PbmAutopsy, ghost) +
			   (Size) PBM_AUT_GHOST_N * sizeof(PbmGhostEntry));

	/* Record the start time; the PBM clock counts from here */
	clock_gettime(CLOCK_MONOTONIC, &ts);
	pbm->start_time_sec = ts.tv_sec;

	/* Named locks */
	tranche = LWLockNewTrancheId("PbmScansLock");
	LWLockInitialize(&pbm->scans_lock, tranche);
	tranche = LWLockNewTrancheId("PbmBlocksLock");
	LWLockInitialize(&pbm->blocks_lock, tranche);
	tranche = LWLockNewTrancheId("PbmIdxScansLock");
	LWLockInitialize(&pbm->idxscans_lock, tranche);
	pbm->tranche_idx_rel = LWLockNewTrancheId("PbmIndexScanStats");

	/* Scan map: array of slots with a free list */
	pg_atomic_init_u64(&pbm->next_scan_id, 1);
	pbm->scan_free_head = 0;
	pbm->nscans_used = 0;
	pg_atomic_init_u32(&pbm->initial_est_speed, pbm_float_to_u32(0.0001f));
	pg_atomic_init_u32(&pbm->initial_est_idx_speed, pbm_float_to_u32(0.001f));
	for (int i = 0; i < pbm_max_scans; i++)
	{
		PbmScan    *s = &pbm_scans[i];

		memset(s, 0, sizeof(PbmScan));
		pg_atomic_init_u64(&s->stats, 0);
		pg_atomic_init_u64(&s->nalloced, 0);
		s->next_free = (i + 1 < pbm_max_scans) ? i + 1 : -1;
	}

	/* Pool of per-group scan list elements: elements are used lazily */
	SpinLockInit(&pbm->elem_lock);
	slist_init(&pbm->elem_free);
	pbm->elem_next_unused = 0;
	pg_atomic_init_u32(&pbm->elem_avail, PBM_SCAN_LIST_ELEMS);

	/* Pool of index scan entries */
	SpinLockInit(&pbm->idxscan_pool_lock);
	pbm->idxscan_free_head = -1;
	pbm->idxscan_next_unused = 0;
	pbm->idxscan_stride = pbm_idxscan_stride();

	/* Overflow block group */
	pbm_init_block_group(&pbm->overflow_group);
	pg_atomic_init_u64(&pbm->n_bg_overflow, 0);
	pg_atomic_init_u64(&pbm->n_scan_overflow, 0);
	pg_atomic_init_u64(&pbm->n_idxscan_overflow, 0);
	pg_atomic_init_u64(&pbm->n_idxrel_overflow, 0);
	pg_atomic_init_u64(&pbm->n_samples, 0);
	pg_atomic_init_u64(&pbm->n_ev_invalid, 0);
	pg_atomic_init_u64(&pbm->n_ev_not_requested, 0);
	pg_atomic_init_u64(&pbm->n_ev_best, 0);
	pg_atomic_init_u64(&pbm->n_ev_stack, 0);
	pg_atomic_init_u64(&pbm->n_ev_random, 0);
	pg_atomic_init_u64(&pbm->n_stack_pushed, 0);
	pg_atomic_init_u64(&pbm->n_stack_stale, 0);
	pg_atomic_init_u64(&pbm->n_abort_cleanups, 0);
	pg_atomic_init_u64(&pbm->ev_seq, 0);	/* EXP-08-PBM-VALIDADE T1 */
	pg_atomic_init_u64(&pbm->n_trace_seen, 0);
	pg_atomic_init_u64(&pbm->n_group_visits, 0);	/* EXP-16 */
	pg_atomic_init_u64(&pbm->n_gf_decisions, 0);
	pg_atomic_init_u64(&pbm->n_gf_ties, 0);
	for (int i = 0; i < PBMV_NCOUNTERS + PBMV_T3_TOTAL; i++)
		pg_atomic_init_u64(&pbm->val[i], 0);	/* EXP-08-PBM-VALIDADE */
	pbm->nidxscans_used = 0;

	/* EXP-20 JANUS */
	pg_atomic_init_u32(&pbm->janus_s_count, 0);
	pg_atomic_init_u64(&pbm->janus_demotions, 0);
	pg_atomic_init_u64(&pbm->janus_target_x16, 0);
	pg_atomic_init_u64(&pbm->janus_ghost_hits[0], 0);
	pg_atomic_init_u64(&pbm->janus_ghost_hits[1], 0);
	pg_atomic_init_u64(&pbm->janus_evict_count[0], 0);
	pg_atomic_init_u64(&pbm->janus_evict_count[1], 0);
	pg_atomic_init_u64(&pbm->janus_deferrals, 0);
	pg_atomic_init_u64(&pbm->janus_aligned_cleans, 0);
	pg_atomic_init_u64(&pbm->janus_fallbacks, 0);
	if (pbm_janus)
		pbm_janus_shmem_init();

	/* Stack of empty buffers */
	SpinLockInit(&pbm->empty_lock);
	pg_atomic_init_u32(&pbm->nempty, 0);
	pg_atomic_init_u64(&pbm->n_empty_pushes, 0);
	pg_atomic_init_u64(&pbm->n_empty_pops, 0);
	pg_atomic_init_u64(&pbm->n_empty_discards, 0);

	/* Victim stack */
	SpinLockInit(&pbm->victim_lock);
	pbm->nvictims = 0;
	pbm->victim_start = 0;

	/* Side vector of buffer metadata: all buffers start without a page */
	for (int i = 0; i < NBuffers; i++)
	{
		PbmBufferMeta *m = &pbm_meta[i];

		memset(m, 0, sizeof(PbmBufferMeta));
		m->bg = NULL;
		m->iscan = NULL;
		m->bg_next = PBM_BG_NOT_IN_LIST;
		m->bg_prev = PBM_BG_NOT_IN_LIST;
		pg_atomic_init_u64(&m->trailing_idx_next_access, PBM_NOT_REQUESTED);
		SpinLockInit(&m->slock);
		SpinLockInit(&m->idx_slock);
		m->nrecent_accesses = 0;
		m->avg_recent_inter_access = 0.0;
		m->last_access = PBM_NOT_REQUESTED;
	}

	/*
	 * Every buffer starts empty: stack them so that buffer 0 is popped first
	 * (the original started with all buffers on the free list).
	 */
	if (pbm_empty_stack)
	{
		for (int i = NBuffers - 1; i >= 0; i--)
			pbm_empty_push(GetBufferDescriptor(i));
		pg_atomic_write_u64(&pbm->val[PBMV_EMPTY_START], NBuffers);	/* EXP-08-PBM-VALIDADE */
	}

	/* The two hash tables start empty (ShmemRequestHash created them) */
}

/*-------------------------------------------------------------------------
 * Pool of per-group scan list elements
 *-------------------------------------------------------------------------
 */

/*
 * Reserve n elements; the following n calls to pbm_alloc_scan_elem() cannot
 * fail.  Returns false (reserving nothing) if the pool does not have n
 * elements left: the caller then does not register the scan.
 */
bool
pbm_reserve_scan_elems(uint32 n)
{
	uint32		avail = pg_atomic_read_u32(&pbm->elem_avail);

	for (;;)
	{
		if (avail < n)
			return false;
		if (pg_atomic_compare_exchange_u32(&pbm->elem_avail, &avail, avail - n))
			return true;
	}
}

void
pbm_unreserve_scan_elems(uint32 n)
{
	pg_atomic_fetch_add_u32(&pbm->elem_avail, n);
}

/* Take a reserved element */
PbmScanListElem *
pbm_alloc_scan_elem(void)
{
	PbmScanListElem *e = NULL;

	SpinLockAcquire(&pbm->elem_lock);
	if (!slist_is_empty(&pbm->elem_free))
	{
		slist_node *n = slist_pop_head_node(&pbm->elem_free);

		e = slist_container(PbmScanListElem, snode, n);
	}
	else if (pbm->elem_next_unused < PBM_SCAN_LIST_ELEMS)
		e = &pbm_elems[pbm->elem_next_unused++];
	SpinLockRelease(&pbm->elem_lock);

	Assert(e != NULL);
	return e;
}

/* Give an element back (shared memory cannot be freed; reuse it) */
void
pbm_free_scan_elem(PbmScanListElem *elem)
{
	SpinLockAcquire(&pbm->elem_lock);
	slist_push_head(&pbm->elem_free, &elem->snode);
	SpinLockRelease(&pbm->elem_lock);
	pg_atomic_fetch_add_u32(&pbm->elem_avail, 1);
}

/*-------------------------------------------------------------------------
 * Scan map slots
 *-------------------------------------------------------------------------
 */

/*
 * Take a scan slot and give it a new id.  Returns NULL if the map is full
 * (the caller does not register the scan).
 */
PbmScan *
pbm_alloc_scan(void)
{
	PbmScan    *s = NULL;

	LWLockAcquire(PbmScansLock, LW_EXCLUSIVE);
	if (pbm->scan_free_head >= 0)
	{
		s = &pbm_scans[pbm->scan_free_head];
		pbm->scan_free_head = s->next_free;
		s->next_free = -1;
		s->id = pg_atomic_fetch_add_u64(&pbm->next_scan_id, 1);
		pbm->nscans_used++;
	}
	LWLockRelease(PbmScansLock);

	return s;
}

void
pbm_free_scan(PbmScan *scan)
{
	LWLockAcquire(PbmScansLock, LW_EXCLUSIVE);
	Assert(scan->id != 0);
	scan->id = 0;
	scan->next_free = pbm->scan_free_head;
	pbm->scan_free_head = (int32) (scan - pbm_scans);
	pbm->nscans_used--;
	LWLockRelease(PbmScansLock);
}

/*-------------------------------------------------------------------------
 * Index scan entries
 *-------------------------------------------------------------------------
 */

/* Take an index scan entry (not initialized); NULL if the pool is empty */
PbmIdxScan *
pbm_alloc_idxscan(void)
{
	PbmIdxScan *s = NULL;

	if (pbm_idxscans == NULL)
		return NULL;

	SpinLockAcquire(&pbm->idxscan_pool_lock);
	if (pbm->idxscan_free_head >= 0)
	{
		s = (PbmIdxScan *) (pbm_idxscans + (Size) pbm->idxscan_free_head * pbm->idxscan_stride);
		pbm->idxscan_free_head = s->next_free;
	}
	else if (pbm->idxscan_next_unused < pbm_max_concurrent_idx_scans)
		s = (PbmIdxScan *) (pbm_idxscans + (Size) pbm->idxscan_next_unused++ * pbm->idxscan_stride);
	if (s != NULL)
		pbm->nidxscans_used++;
	SpinLockRelease(&pbm->idxscan_pool_lock);

	return s;
}

void
pbm_free_idxscan(PbmIdxScan *stats)
{
	int32		idx = (int32) (((char *) stats - pbm_idxscans) / pbm->idxscan_stride);

	stats->id = 0;
	SpinLockAcquire(&pbm->idxscan_pool_lock);
	stats->next_free = pbm->idxscan_free_head;
	pbm->idxscan_free_head = idx;
	pbm->nidxscans_used--;
	SpinLockRelease(&pbm->idxscan_pool_lock);
}

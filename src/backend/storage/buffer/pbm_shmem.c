/*-------------------------------------------------------------------------
 *
 * pbm_shmem.c
 *	  Predictive Buffer Manager (PBM-sampling): shared memory.
 *
 * The original implementation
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

static void PbmShmemRequest(void *arg);
static void PbmShmemInit(void *arg);

const ShmemCallbacks PbmShmemCallbacks = {
	.request_fn = PbmShmemRequest,
	.init_fn = PbmShmemInit,
};

/* Size of one PbmIdxScan entry */
static Size
pbm_idxscan_stride(void)
{
	return MAXALIGN(sizeof(PbmIdxScan));
}

static void
PbmShmemRequest(void *arg)
{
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

	ShmemRequestStruct(.name = "PBM Empty Buffer Stack",
					   .size = (Size) NBuffers * sizeof(int32),
					   .alignment = 64,
					   .ptr = (void **) &pbm_empty_ids);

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

static void
PbmShmemInit(void *arg)
{
	struct timespec ts;
	int			tranche;

	memset(pbm, 0, sizeof(PbmShared));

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
	tranche = LWLockNewTrancheId("PbmJanusCalendarLock");
	LWLockInitialize(&pbm->calendar_lock, tranche);
	tranche = LWLockNewTrancheId("PbmJanusLearnLock");
	LWLockInitialize(&pbm->learn_lock, tranche);

	/* Scan map: array of slots with a free list */
	pg_atomic_init_u64(&pbm->next_scan_id, 1);
	pbm->scan_free_head = 0;
	pg_atomic_init_u32(&pbm->initial_est_speed, pbm_float_to_u32(0.0001f));
	pg_atomic_init_u32(&pbm->initial_est_idx_speed, pbm_float_to_u32(0.001f));
	for (int i = 0; i < pbm_max_scans; i++)
	{
		PbmScan    *s = &pbm_scans[i];

		memset(s, 0, sizeof(PbmScan));
		pg_atomic_init_u64(&s->id, 0);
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
	if (pbm_idxscans != NULL)
	{
		/* the entries are filled lazily, but their id is read by others */
		for (int i = 0; i < pbm_max_concurrent_idx_scans; i++)
		{
			PbmIdxScan *s = (PbmIdxScan *) (pbm_idxscans +
											(Size) i * pbm->idxscan_stride);

			pg_atomic_init_u64(&s->id, 0);
		}
	}

	/* Overflow block group */
	pbm_init_block_group(&pbm->overflow_group);

	/* Stack of empty buffers */
	SpinLockInit(&pbm->empty_lock);
	pg_atomic_init_u32(&pbm->nempty, 0);

	/* Victim stack */
	SpinLockInit(&pbm->victim_lock);
	pbm->nvictims = 0;
	pbm->victim_start = 0;

	/* JANUS: every page starts in no region, the target of S at its default */
	pg_atomic_init_u32(&pbm->janus_s_count, 0);
	pg_atomic_init_u64(&pbm->janus_target_x16, 0);
	pg_atomic_init_u64(&pbm->janus_evict_count[0], 0);
	pg_atomic_init_u64(&pbm->janus_evict_count[1], 0);
	pbm_janus_shmem_init();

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
		m->on_stack = false;
		m->last_access = PBM_NOT_REQUESTED;
	}

	/*
	 * Every buffer starts empty: stack them so that buffer 0 is popped first
	 * (the original started with all buffers on the free list).
	 */
	for (int i = NBuffers - 1; i >= 0; i--)
		pbm_empty_push(GetBufferDescriptor(i));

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
		pg_atomic_write_u64(&s->id, pg_atomic_fetch_add_u64(&pbm->next_scan_id, 1));
	}
	LWLockRelease(PbmScansLock);

	return s;
}

void
pbm_free_scan(PbmScan *scan)
{
	LWLockAcquire(PbmScansLock, LW_EXCLUSIVE);
	Assert(pg_atomic_read_u64(&scan->id) != 0);
	pg_atomic_write_u64(&scan->id, 0);
	scan->next_free = pbm->scan_free_head;
	pbm->scan_free_head = (int32) (scan - pbm_scans);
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
	SpinLockRelease(&pbm->idxscan_pool_lock);

	return s;
}

void
pbm_free_idxscan(PbmIdxScan *stats)
{
	int32		idx = (int32) (((char *) stats - pbm_idxscans) / pbm->idxscan_stride);

	pg_atomic_write_u64(&stats->id, 0);
	SpinLockAcquire(&pbm->idxscan_pool_lock);
	stats->next_free = pbm->idxscan_free_head;
	pbm->idxscan_free_head = idx;
	SpinLockRelease(&pbm->idxscan_pool_lock);
}

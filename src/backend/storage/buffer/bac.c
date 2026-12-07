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
#include "storage/bufmgr.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"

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

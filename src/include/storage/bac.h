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

#include "port/atomics.h"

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
	uint8		flags;			/* reserved */
} BacMeta;

StaticAssertDecl(sizeof(BacMeta) == 16, "BacMeta must be 16 bytes");

/* Shared control state */
typedef struct BacControl
{
	pg_atomic_uint64 now;		/* virtual clock: allocations by the sweep */
	pg_atomic_uint32 threshold; /* H: evict the first page with score > H */

	/* Statistics, flushed by each backend in batches (only for tracing) */
	pg_atomic_uint64 inspections;
	pg_atomic_uint64 evictions;
	pg_atomic_uint64 fallbacks;	/* evictions of the best page seen */
	pg_atomic_uint64 deferrals;	/* dirty pages skipped */
	pg_atomic_uint64 pinned_victims;	/* must stay 0 */
} BacControl;

extern PGDLLIMPORT BacMeta *BacMetaArray;
extern PGDLLIMPORT BacControl *BacCtl;

#endif							/* BAC_H */

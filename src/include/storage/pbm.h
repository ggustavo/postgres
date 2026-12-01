/*-------------------------------------------------------------------------
 *
 * pbm.h
 *	  Predictive Buffer Manager (PBM-sampling), public interface.
 *
 * This is a port of the PBM-sampling buffer replacement policy of Vanderkooy
 * (2023) / Khalaji et al. (PVLDB 18(13), 2025), original code at
 * github.com/TheoVanderkooy/postgres-pbm (branch pbm_part4, PostgreSQL 14.3).
 * It is a baseline for research, controlled by the pbm_* GUCs.  With
 * pbm_enabled = off nothing here changes the behavior of the CLOCK policy.
 *
 * src/include/storage/pbm.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PBM_H
#define PBM_H

#include "c.h"

/* Maximum number of samples (and of victims) of one eviction round */
#define PBM_EVICT_MAX_SAMPLES 256

/* Block groups: 2^PBM_BLOCK_GROUP_SHIFT blocks (128 blocks = 1 MiB) */
#define PBM_BLOCK_GROUP_SHIFT 7

/* GUC variables */
extern PGDLLIMPORT bool pbm_enabled;
extern PGDLLIMPORT int pbm_evict_num_samples;
extern PGDLLIMPORT int pbm_evict_num_victims;
extern PGDLLIMPORT double pbm_bg_naest_max_age_s;
extern PGDLLIMPORT bool pbm_evict_whole_group;
extern PGDLLIMPORT bool pbm_evict_use_freq;
extern PGDLLIMPORT bool pbm_evict_use_idx_scan;
extern PGDLLIMPORT int pbm_idx_scan_num_counts;
extern PGDLLIMPORT bool pbm_lru_if_not_requested;
extern PGDLLIMPORT bool pbm_use_access_strategies;
extern PGDLLIMPORT bool pbm_fix_trailing_units;
extern PGDLLIMPORT int pbm_max_scans;
extern PGDLLIMPORT int pbm_max_bg_segments;
extern PGDLLIMPORT int pbm_max_idx_rels;
extern PGDLLIMPORT int pbm_max_concurrent_idx_scans;
extern PGDLLIMPORT bool pbm_debug_trace;

/* Derived from pbm_bg_naest_max_age_s by the GUC assign hook */
extern PGDLLIMPORT uint64 pbm_bg_naest_max_age_ns;

extern void assign_pbm_bg_naest_max_age(double newval, void *extra);

#endif							/* PBM_H */

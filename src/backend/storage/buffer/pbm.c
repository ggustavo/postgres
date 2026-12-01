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

#include "storage/pbm.h"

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
bool		pbm_use_access_strategies = true;
bool		pbm_fix_trailing_units = false;
int			pbm_max_scans = 1024;
int			pbm_max_bg_segments = 4096;
int			pbm_max_idx_rels = 1024;
int			pbm_max_concurrent_idx_scans = 1024;
bool		pbm_debug_trace = false;

uint64		pbm_bg_naest_max_age_ns = 10 * UINT64CONST(1000000000);

/*
 * GUC assign hook: pbm_bg_naest_max_age is in seconds, the PBM clock in ns.
 */
void
assign_pbm_bg_naest_max_age(double newval, void *extra)
{
	pbm_bg_naest_max_age_ns = (uint64) (newval * 1000.0 * 1000.0 * 1000.0);
}

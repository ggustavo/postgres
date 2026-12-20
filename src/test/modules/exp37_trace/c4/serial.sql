\set ON_ERROR_STOP on
SET synchronize_seqscans = on;
SET max_parallel_workers_per_gather = 0;
-- Run in an enrolled client after the separate, unenrolled coordinator has
-- called exp37_trace_sync_seed('public.exp37_heap', 1024) and observed 1024.
EXPLAIN (FORMAT JSON, COSTS OFF) SELECT id FROM public.exp37_heap;
SELECT id FROM public.exp37_heap;

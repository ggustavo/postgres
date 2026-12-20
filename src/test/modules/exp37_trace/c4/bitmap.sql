\set ON_ERROR_STOP on
-- Set workers to 0 for the serial runs and 1 for the parallel runs.
-- Set key to 1 (1024 exact pages) or 2 (empty after index cleanup).
SET max_parallel_workers_per_gather = :workers;
SET min_parallel_table_scan_size = 0;
SET min_parallel_index_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET parallel_leader_participation = on;
SET enable_seqscan = off;
SET enable_indexscan = off;
SET enable_indexonlyscan = off;
SET work_mem = '64MB';
SET jit = off;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, VERBOSE, FORMAT JSON)
SELECT sum(id) FROM public.exp37_bitmap WHERE k = :key;

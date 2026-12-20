\set ON_ERROR_STOP on
SET max_parallel_workers_per_gather = 1;
SET min_parallel_table_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET parallel_leader_participation = on;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, VERBOSE, FORMAT JSON)
SELECT sum(id) FROM public.exp37_heap;

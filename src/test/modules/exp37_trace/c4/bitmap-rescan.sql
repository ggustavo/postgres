\set ON_ERROR_STOP on
SET max_parallel_workers_per_gather = 0;
SET enable_seqscan = off;
SET enable_indexscan = off;
SET enable_indexonlyscan = off;
SET enable_memoize = off;
SET work_mem = '64MB';
SET jit = off;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, FORMAT JSON)
SELECT v.key, t.total
FROM (VALUES (1), (2), (1)) AS v(key)
CROSS JOIN LATERAL (
  SELECT sum(id) AS total FROM public.exp37_bitmap WHERE k = v.key
) AS t;

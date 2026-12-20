\set ON_ERROR_STOP on
SET max_parallel_workers_per_gather = 0;
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SET enable_memoize = off;
SET jit = off;
-- Parameterized LIMIT prevents flattening. Demand a single Index Only Scan
-- on exp37_heap_pkey with three actual loops in the exact captured execution.
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, FORMAT JSON)
SELECT v.lo, t.id
FROM (VALUES (1025), (4097), (1025)) AS v(lo)
CROSS JOIN LATERAL (
  SELECT id FROM public.exp37_heap WHERE id >= v.lo ORDER BY id LIMIT 3
) AS t;

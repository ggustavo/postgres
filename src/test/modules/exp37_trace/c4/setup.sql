\set ON_ERROR_STOP on
CREATE EXTENSION exp37_trace;
CREATE EXTENSION injection_points;

CREATE TABLE public.exp37_heap (id integer PRIMARY KEY, pad text)
  WITH (autovacuum_enabled = false);
ALTER TABLE public.exp37_heap ALTER COLUMN pad SET STORAGE PLAIN;
INSERT INTO public.exp37_heap
SELECT i, repeat('x', 7000) FROM generate_series(1, 8192) AS g(i);
VACUUM (ANALYZE) public.exp37_heap;

DO $$
BEGIN
  IF pg_relation_size('public.exp37_heap') <> 8192::bigint * 8192
     OR EXISTS (SELECT FROM public.exp37_heap
                WHERE ctid <> format('(%s,1)', id - 1)::tid)
     OR (SELECT count(*) FROM public.exp37_heap) <> 8192 THEN
    RAISE EXCEPTION 'invalid independent heap layout';
  END IF;
END $$;

CREATE TABLE public.exp37_bitmap (id integer, k integer, pad text)
  WITH (autovacuum_enabled = false);
ALTER TABLE public.exp37_bitmap ALTER COLUMN pad SET STORAGE PLAIN;
INSERT INTO public.exp37_bitmap
SELECT i, CASE WHEN i <= 1024 THEN 1 WHEN i <= 2048 THEN 2 ELSE 0 END,
       repeat('x', 7000)
FROM generate_series(1, 8192) AS g(i);
CREATE INDEX exp37_bitmap_k ON public.exp37_bitmap (k);
ANALYZE public.exp37_bitmap;
DELETE FROM public.exp37_bitmap WHERE k = 2;
VACUUM (INDEX_CLEANUP ON) public.exp37_bitmap;
DO $$
BEGIN
  IF pg_relation_size('public.exp37_bitmap') <> 8192::bigint * 8192
     OR EXISTS (SELECT FROM public.exp37_bitmap
                WHERE ctid <> format('(%s,1)', id - 1)::tid)
     OR (SELECT array_agg(id ORDER BY id) FROM public.exp37_bitmap WHERE k = 1)
        IS DISTINCT FROM ARRAY(SELECT generate_series(1, 1024))
     OR EXISTS (SELECT FROM public.exp37_bitmap WHERE k = 2) THEN
    RAISE EXCEPTION 'invalid independent bitmap layout';
  END IF;
END $$;

CREATE FUNCTION exp37_trace_prepare(capture_id uuid, expected integer, bytes_per_producer integer, planned_workers integer DEFAULT 0) RETURNS void
AS 'MODULE_PATHNAME', 'exp37_trace_prepare' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_join() RETURNS integer
AS 'MODULE_PATHNAME', 'exp37_trace_join' LANGUAGE C;
CREATE FUNCTION exp37_trace_open() RETURNS void
AS 'MODULE_PATHNAME', 'exp37_trace_open' LANGUAGE C;
CREATE FUNCTION exp37_trace_stop() RETURNS void
AS 'MODULE_PATHNAME', 'exp37_trace_stop' LANGUAGE C;
CREATE FUNCTION exp37_trace_seal() RETURNS void
AS 'MODULE_PATHNAME', 'exp37_trace_seal' LANGUAGE C;
CREATE FUNCTION exp37_trace_segment(producer integer, byte_offset integer DEFAULT 0, byte_limit integer DEFAULT 65536) RETURNS bytea
AS 'MODULE_PATHNAME', 'exp37_trace_segment' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_status() RETURNS jsonb
AS 'MODULE_PATHNAME', 'exp37_trace_status' LANGUAGE C;
CREATE FUNCTION exp37_trace_direct(target regclass, pattern text, client integer DEFAULT 0) RETURNS jsonb
AS 'MODULE_PATHNAME', 'exp37_trace_direct' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_stream(target regclass, pattern text) RETURNS jsonb
AS 'MODULE_PATHNAME', 'exp37_trace_stream' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_mark(phase integer, prior_producer integer DEFAULT 0, prior_sequence bigint DEFAULT 0) RETURNS bigint
AS 'MODULE_PATHNAME', 'exp37_trace_mark' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_paths(target regclass, temporary_target regclass) RETURNS jsonb
AS 'MODULE_PATHNAME', 'exp37_trace_paths' LANGUAGE C STRICT;
CREATE FUNCTION exp37_trace_sync_seed(target regclass, start_block integer) RETURNS integer
AS 'MODULE_PATHNAME', 'exp37_trace_sync_seed' LANGUAGE C STRICT;
CREATE FUNCTION exp39_trace_hold(target regclass, block integer, milliseconds integer) RETURNS void
AS 'MODULE_PATHNAME', 'exp39_trace_hold' LANGUAGE C STRICT;

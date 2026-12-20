/* Bounded, single-window capture. Each enrolled backend owns one segment. */
#include "postgres.h"

#include "fmgr.h"
#include "access/table.h"
#include "access/syncscan.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/exp37_trace.h"
#include "storage/ipc.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "port/atomics.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/uuid.h"
#include "utils/rel.h"
#include "varatt.h"

PG_MODULE_MAGIC;

#define TRACE_SLOTS 16
#define TRACE_SLOT_BYTES (8 * 1024 * 1024)
#define TRACE_HEADER_BYTES 44
#define TRACE_RECORD_BYTES 28

typedef enum TracePhase
{
	TRACE_EMPTY,
	TRACE_PREPARED,
	TRACE_OPEN,
	TRACE_DRAINING
} TracePhase;

typedef struct TraceSlot
{
	pg_atomic_uint32 sealed;
	uint32 used;
	uint64 sequence;
	bool overflow;
	int pid;
} TraceSlot;

typedef struct TraceShared
{
	slock_t enroll_lock;
	pg_atomic_uint32 phase;
	uint32 expected;
	uint32 expected_clients;
	uint32 enrolled;
	uint32 refused_workers;
	uint32 byte_limit;
	uint64 origin;
	pg_uuid_t capture_id;
	TraceSlot slots[TRACE_SLOTS];
	char bytes[TRACE_SLOTS][TRACE_SLOT_BYTES];
} TraceShared;

static TraceShared *trace;
static TraceSlot *producer;
static int producer_index = -1;
static void trace_join_parallel(int leader_pid, int worker_number);

StaticAssertDecl(sizeof(TraceShared) < 129 * 1024 * 1024,
				 "capture storage must fit its fixed memory budget");

static void
trace_request_shmem(void *arg)
{
	ShmemRequestStruct(.name = "EXP-37 trace",
					   .size = sizeof(TraceShared),
					   .ptr = (void **) &trace);
}

static void
trace_init_shmem(void *arg)
{
	SpinLockInit(&trace->enroll_lock);
	pg_atomic_init_u32(&trace->phase, TRACE_EMPTY);
	for (int i = 0; i < TRACE_SLOTS; ++i)
		pg_atomic_init_u32(&trace->slots[i].sealed, 0);
}

static const ShmemCallbacks trace_callbacks = {
	.request_fn = trace_request_shmem,
	.init_fn = trace_init_shmem
};

void
_PG_init(void)
{
	if (process_shared_preload_libraries_in_progress)
	{
		RegisterShmemCallbacks(&trace_callbacks);
		exp37_parallel_join_hook = trace_join_parallel;
	}
}

static void
trace_admin(void)
{
	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						errmsg("EXP-37 trace requires superuser")));
	if (!trace)
		elog(ERROR, "exp37_trace must be in shared_preload_libraries");
	if (clock_trace_dir && clock_trace_dir[0])
		elog(ERROR, "the EXP-25 collector must be disabled for an EXP-37 capture");
}

static uint64
trace_now(void)
{
	instr_time now;

	INSTR_TIME_SET_CURRENT(now);
	return INSTR_TIME_GET_NANOSEC(now);
}

static void
write_word(char **dst, uint64 value, int width)
{
	for (int i = 0; i < width; ++i)
	{
		*(*dst)++ = (unsigned char) value;
		value >>= 8;
	}
}

/* Widths exclude the common header. Keep in sync with trace_tool.py. */
static const char *const trace_widths[] = {
	[EXP37_WINDOW] = "44",
	[EXP37_CONTEXT] = "444",
	[EXP37_RELATION] = "14441444",
	[EXP37_STRATEGY] = "814",
	[EXP37_FLOW] = "88444418888",
	[EXP37_REQUEST] = "44414124148188844",
	[EXP37_CONSUME] = "81",
	[EXP37_DISCARD] = "81",
	[EXP37_ERROR] = "81",
	[EXP37_PIN] = "81",
	[EXP37_UNPIN] = "88",
	[EXP37_DIRTY] = "44414",
	[EXP37_HINT] = "44414",
	[EXP37_FLUSH] = "44414",
	[EXP37_SCAN_BEGIN] = "88444444411",
	[EXP37_PROGRESS] = "881414",
	[EXP37_RESCAN] = "88",
	[EXP37_END] = "88",
	[EXP37_FORWARD] = "88884484",
	[EXP37_PREFETCH] = "44414",
	[EXP37_EDGE] = "48",
	[EXP37_QUERY] = "4441",
	[EXP37_BITMAP] = "44144",
	[EXP37_RANGE] = "888444",
	[EXP37_STREAM_ABORT] = "881444"
};

static uint64
trace_record(Exp37Kind kind, uint32 context, const uint64 *fields, uint8 count)
{
	uint32 length = TRACE_RECORD_BYTES;
	const char *widths;
	uint32 phase = pg_atomic_read_membarrier_u32(&trace->phase);
	uint64 sequence;
	char *dst;

	if (producer->overflow || phase < TRACE_OPEN ||
		(phase == TRACE_DRAINING && kind == EXP37_REQUEST))
		return 0;

	if (kind <= 0 || kind >= lengthof(trace_widths) ||
		(widths = trace_widths[kind]) == NULL || strlen(widths) != count)
	{
		producer->overflow = true;
		return 0;
	}
	for (int i = 0; i < count; ++i)
		length += widths[i] - '0';

	if (length > trace->byte_limit - producer->used)
	{
		producer->overflow = true;
		return 0;
	}

	dst = trace->bytes[producer_index] + producer->used;
	sequence = ++producer->sequence;
	write_word(&dst, kind, 2);
	write_word(&dst, 0, 2);
	write_word(&dst, length, 4);
	write_word(&dst, sequence, 8);
	write_word(&dst, trace_now() - trace->origin, 8);
	write_word(&dst, context, 4);
	for (int i = 0; i < count; ++i)
		write_word(&dst, fields[i], widths[i] - '0');
	producer->used += length;
	return sequence;
}

static void
trace_seal(int code, Datum arg)
{
	if (producer == NULL)
		return;

	exp37_record_hook = NULL;
	pg_write_barrier();
	pg_atomic_write_u32(&producer->sealed, 1);
	producer = NULL;
}

PG_FUNCTION_INFO_V1(exp37_trace_prepare);
Datum
exp37_trace_prepare(PG_FUNCTION_ARGS)
{
	int expected = PG_GETARG_INT32(1);
	int bytes = PG_GETARG_INT32(2);
	int workers = PG_GETARG_INT32(3);

	trace_admin();
	if (expected < 1 || expected > TRACE_SLOTS || workers < 0 || workers >= expected ||
		bytes < TRACE_HEADER_BYTES || bytes > TRACE_SLOT_BYTES)
		elog(ERROR, "invalid EXP-37 producer or byte limit");

	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_EMPTY)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 allows one capture per server startup");
	}
	trace->expected = expected;
	trace->expected_clients = expected - workers;
	trace->byte_limit = bytes;
	trace->capture_id = *PG_GETARG_UUID_P(0);
	pg_write_barrier();
	pg_atomic_write_u32(&trace->phase, TRACE_PREPARED);
	SpinLockRelease(&trace->enroll_lock);
	PG_RETURN_VOID();
}

/* With enrollment locked, construct and publish one process-owned segment. */
static void
trace_allocate_slot(void)
{
	char *dst;

	producer_index = trace->enrolled;
	producer = &trace->slots[producer_index];
	producer->pid = MyProcPid;
	producer->used = TRACE_HEADER_BYTES;
	dst = trace->bytes[producer_index];
	memcpy(dst, "PGTRC002", 8);
	dst += 8;
	write_word(&dst, 2, 2);
	write_word(&dst, 2, 2);
	write_word(&dst, 0x01020304, 4);
	write_word(&dst, TRACE_HEADER_BYTES, 4);
	memcpy(dst, trace->capture_id.data, UUID_LEN);
	dst += UUID_LEN;
	write_word(&dst, producer_index + 1, 4);
	write_word(&dst, 0, 4);
	trace->enrolled++;
}

static void
trace_activate_slot(void)
{
	on_shmem_exit(trace_seal, 0);
	exp37_producer = producer_index + 1;
	exp37_record_hook = trace_record;
}

PG_FUNCTION_INFO_V1(exp37_trace_join);
Datum
exp37_trace_join(PG_FUNCTION_ARGS)
{
	trace_admin();
	if (producer_index >= 0)
		elog(ERROR, "backend already enrolled in the EXP-37 capture");

	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_PREPARED ||
		trace->enrolled == trace->expected_clients)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 client enrollment is closed or full");
	}
	trace_allocate_slot();
	SpinLockRelease(&trace->enroll_lock);

	trace_activate_slot();
	PG_RETURN_INT32(producer_index + 1);
}

static void
trace_join_parallel(int leader_pid, int worker_number)
{
	uint64 leader = 0;

	if (!trace || producer_index >= 0)
		return;
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) >= TRACE_OPEN)
	{
		for (uint32 i = 0; i < trace->enrolled; ++i)
			if (trace->slots[i].pid == leader_pid &&
				!pg_atomic_read_u32(&trace->slots[i].sealed))
				leader = i + 1;
		if (leader)
		{
			if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN &&
				trace->enrolled < trace->expected)
				trace_allocate_slot();
			else if (trace->refused_workers < PG_UINT32_MAX)
				trace->refused_workers++;
		}
	}
	SpinLockRelease(&trace->enroll_lock);
	if (producer)
	{
		uint64 fields[] = {leader, worker_number, MyDatabaseId};

		trace_activate_slot();
		Exp37Record(EXP37_CONTEXT, 0, fields, lengthof(fields));
	}
}

PG_FUNCTION_INFO_V1(exp37_trace_open);
Datum
exp37_trace_open(PG_FUNCTION_ARGS)
{
	uint64 now = trace_now();

	trace_admin();
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_PREPARED ||
		trace->enrolled != trace->expected_clients)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 requires all expected clients before opening");
	}
	trace->origin = now;
	pg_write_barrier();
	pg_atomic_write_u32(&trace->phase, TRACE_OPEN);
	SpinLockRelease(&trace->enroll_lock);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(exp37_trace_stop);
Datum
exp37_trace_stop(PG_FUNCTION_ARGS)
{
	trace_admin();
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_OPEN)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 capture is not open");
	}
	pg_atomic_write_u32(&trace->phase, TRACE_DRAINING);
	SpinLockRelease(&trace->enroll_lock);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(exp37_trace_seal);
Datum
exp37_trace_seal(PG_FUNCTION_ARGS)
{
	trace_admin();
	if (pg_atomic_read_u32(&trace->phase) != TRACE_DRAINING || producer == NULL)
		elog(ERROR, "EXP-37 requires a draining window and an enrolled backend");
	trace_seal(0, 0);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(exp37_trace_segment);
Datum
exp37_trace_segment(PG_FUNCTION_ARGS)
{
	int id = PG_GETARG_INT32(0);
	int offset = PG_GETARG_INT32(1);
	int limit = PG_GETARG_INT32(2);
	int index;
	int length;
	TraceSlot *slot;
	bytea *result;

	trace_admin();
	if (pg_atomic_read_u32(&trace->phase) != TRACE_DRAINING ||
		id < 1 || (uint32) id > trace->expected)
		elog(ERROR, "EXP-37 segment is outside the closed capture");
	index = id - 1;
	slot = &trace->slots[index];
	if (!pg_atomic_read_u32(&slot->sealed))
		elog(ERROR, "EXP-37 producer has not sealed its segment");
	pg_read_barrier();
	if (offset < 0 || (uint32) offset > slot->used || limit < 1 || limit > 65536)
		elog(ERROR, "EXP-37 segment chunk is outside its byte range");
	length = Min(limit, slot->used - (uint32) offset);
	result = palloc(VARHDRSZ + length);
	SET_VARSIZE(result, VARHDRSZ + length);
	memcpy(VARDATA(result), trace->bytes[index] + offset, length);
	PG_RETURN_BYTEA_P(result);
}

PG_FUNCTION_INFO_V1(exp37_trace_status);
Datum
exp37_trace_status(PG_FUNCTION_ARGS)
{
	StringInfoData buf;
	uint32 refused_workers;

	trace_admin();
	if (pg_atomic_read_u32(&trace->phase) != TRACE_DRAINING)
		elog(ERROR, "EXP-37 capture has not stopped");
	SpinLockAcquire(&trace->enroll_lock);
	refused_workers = trace->refused_workers;
	SpinLockRelease(&trace->enroll_lock);
	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"capture_id\":\"%s\",\"reserved_bytes\":%zu,\"expected\":%u,"
					 "\"refused_workers\":%u,\"producers\":[",
					 DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&trace->capture_id))),
					 sizeof(TraceShared), trace->expected, refused_workers);
	for (uint32 i = 0; i < trace->expected; ++i)
	{
		TraceSlot *slot = &trace->slots[i];
		bool sealed = pg_atomic_read_u32(&slot->sealed) != 0;

		if (i > 0)
			appendStringInfoChar(&buf, ',');
		appendStringInfo(&buf, "{\"id\":%u,\"sealed\":%s", i + 1,
						 sealed ? "true" : "false");
		if (sealed)
		{
			pg_read_barrier();
			appendStringInfo(&buf, ",\"pid\":%d,\"bytes\":%u,\"events\":" UINT64_FORMAT
							 ",\"overflow\":%s", slot->pid, slot->used, slot->sequence,
							 slot->overflow ? "true" : "false");
		}
		appendStringInfoChar(&buf, '}');
	}
	appendStringInfoString(&buf, "]}");
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(buf.data)));
}

PG_FUNCTION_INFO_V1(exp37_trace_direct);
Datum
exp37_trace_direct(PG_FUNCTION_ARGS)
{
	Oid oid = PG_GETARG_OID(0);
	char *pattern = text_to_cstring(PG_GETARG_TEXT_PP(1));
	int client = PG_GETARG_INT32(2);
	int iterations;
	bool dirty;
	Relation rel;
	int acquired = 0;
	int released = 0;
	int dirty_calls = 0;
	uint64 start_ns = 0;
	uint64 last_release_ns = 0;
	BlockNumber observed[1000];

	trace_admin();
	dirty = strcmp(pattern, "C1b") == 0;
	if (dirty || strcmp(pattern, "C1a") == 0)
		iterations = 3;
	else if (strcmp(pattern, "C5-read") == 0 || strcmp(pattern, "C5-write") == 0)
		iterations = 1;
	else if (strcmp(pattern, "C8-phase") == 0 && client >= 0 && client < 20)
		iterations = 1000;
	else
		elog(ERROR, "invalid EXP-37 direct pattern or phase");

	rel = table_open(oid, AccessShareLock);
	if (RelationGetNumberOfBlocks(rel) < (iterations <= 3 ? 9 : 1024))
		elog(ERROR, "EXP-37 fixture has too few blocks");

	for (int i = 0; i < iterations; ++i)
	{
		BlockNumber block = iterations <= 3 ? (dirty && i == 1 ? 8 : 7) :
			(i + 1000 * (client % 10) + 128 * (client / 10)) % 1024;
		Buffer buffer;

		if (iterations == 1000 && i == 0)
			start_ns = trace_now();
		buffer = ReadBuffer(rel, block);
		if (iterations == 1000)
			observed[i] = BufferGetBlockNumber(buffer);

		acquired++;
		if (dirty && i == 2)
		{
			IncrBufferRefCount(buffer);
			acquired++;
			LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
			MarkBufferDirty(buffer);
			MarkBufferDirty(buffer);
			dirty_calls += 2;
			LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
			ReleaseBuffer(buffer);
			released++;
		}
		if (strcmp(pattern, "C5-write") == 0)
		{
			LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
			MarkBufferDirty(buffer);
			dirty_calls++;
			LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
		}
		ReleaseBuffer(buffer);
		if (iterations == 1000 && i == iterations - 1)
			last_release_ns = trace_now();
		released++;
	}
	table_close(rel, AccessShareLock);
	{
		StringInfoData result;

		initStringInfo(&result);
		appendStringInfo(&result, "{\"calls\":%d,\"pins\":%d,\"unpins\":%d,\"dirty\":%d,"
						 "\"start_ns\":" UINT64_FORMAT ",\"last_release_ns\":" UINT64_FORMAT
						 ",\"blocks\":[",
						 iterations, acquired, released, dirty_calls, start_ns, last_release_ns);
		if (iterations == 1000)
			for (int i = 0; i < iterations; i++)
				appendStringInfo(&result, "%s%u", i ? "," : "", observed[i]);
		appendStringInfoString(&result, "]}");
		PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
	}
}

PG_FUNCTION_INFO_V1(exp37_trace_stream);
Datum
exp37_trace_stream(PG_FUNCTION_ARGS)
{
	Oid oid = PG_GETARG_OID(0);
	char *pattern = text_to_cstring(PG_GETARG_TEXT_PP(1));
	BlockRangeReadStreamPrivate input = {0};
	StringInfoData output;
	Relation rel;
	ReadStream *stream;
	bool probe = strcmp(pattern, "forwarded") == 0;
	bool drain = strcmp(pattern, "drain") == 0;
	Exp37StreamEvidence evidence = {0};
	Buffer buffer;
	Buffer probe_buffer = InvalidBuffer;
	int count = 0;
	int queued;
	int forwarded;
	int slots_before = Exp37StreamSlotsUsed();
	BlockNumber queue[3];

	trace_admin();
	if (strcmp(pattern, "balance") == 0)
		PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,
										 CStringGetDatum(psprintf("{\"slots\":%d}", slots_before))));
	if (!probe && !drain && strcmp(pattern, "full") != 0)
		elog(ERROR, "invalid EXP-37 stream pattern");

	rel = table_open(oid, AccessShareLock);
	if (RelationGetNumberOfBlocks(rel) < 4)
		elog(ERROR, "EXP-37 stream fixture has too few blocks");
	input.last_exclusive = probe ? 0 : 4;
	stream = read_stream_begin_relation(READ_STREAM_FULL, NULL, rel,
										MAIN_FORKNUM, block_range_read_stream_cb,
										&input, 0);
	Exp37StreamMeasure(stream, &evidence);
	initStringInfo(&output);
	appendStringInfoString(&output, "{\"blocks\":[");
	if (probe)
	{
		ReadBuffersOperation operation = {
			.rel = rel,
			.smgr = RelationGetSmgr(rel),
			.persistence = rel->rd_rel->relpersistence,
			.forknum = MAIN_FORKNUM
		};
		Buffer buffers[2] = {InvalidBuffer, InvalidBuffer};
		uint64 ids[2] = {0, 0};
		Exp37Batch batch = {
			.ids = ids,
			.ordinal = Exp37NewOrdinal(),
			.length = 2
		};
		int length = 2;
		bool wait = StartReadBuffersTraced(&operation, buffers, 1, &length,
										  READ_BUFFERS_SYNCHRONOUSLY, true, &batch);

		if (length != 1 || !BufferIsValid(buffers[1]) ||
			BufferGetBlockNumber(buffers[0]) != 1 ||
			BufferGetBlockNumber(buffers[1]) != 2 ||
			Exp37ProbeBufferPins(buffers[1]) != 1)
			elog(ERROR, "EXP-37 forwarded probe did not obtain the expected split");
		if (wait)
			WaitReadBuffers(&operation);
		Exp37Finish(EXP37_CONSUME, ids[0], 0);
		ReleaseBuffer(buffers[0]);
		probe_buffer = buffers[1];
		Exp37StreamSetForwarded(stream, probe_buffer, ids[1]);
	}
	else
	{
		while ((buffer = read_stream_next_buffer(stream, NULL)) != InvalidBuffer)
		{
			if (BufferGetBlockNumber(buffer) != count)
				elog(ERROR, "EXP-37 C2 delivered a block out of order");
			if (count > 0)
				appendStringInfoChar(&output, ',');
			appendStringInfo(&output, "%u", BufferGetBlockNumber(buffer));
			ReleaseBuffer(buffer);
			count++;
			if (drain)
				break;
		}
	}
	Exp37StreamDepth(stream, &queued, &forwarded);
	if (!probe && (evidence.presented != 4 || count != (drain ? 1 : 4) ||
				   evidence.prefix != 2 || evidence.first != 0 ||
				   evidence.forwarded_block != 2 ||
				   (drain && (queued != 3 || forwarded != 0)) ||
				   (exp37_record_hook && (!evidence.first_forwarded_id ||
					evidence.first_forwarded_id != evidence.first_repassed_id))))
		elog(ERROR, "EXP-37 C2 did not exercise the required visits, cut, or drain before reset");
	appendStringInfoString(&output, "],\"queue_before\":[");
	if (drain)
	{
		Exp37StreamQueue(stream, queue, lengthof(queue));
		if (queue[0] != 1 || queue[1] != 2 || queue[2] != 3)
			elog(ERROR, "EXP-37 C2 drain queue differs from the native sequence");
		appendStringInfo(&output, "%u,%u,%u", queue[0], queue[1], queue[2]);
	}
	appendStringInfo(&output,
					 "],\"prefix\":%d,\"first\":%u,\"forwarded_block\":%u,"
					 "\"queued_before\":%d,\"forwarded_before\":%d,"
					 "\"presented\":%d,\"forwarded\":%d,"
					 "\"first_forwarded_id\":" UINT64_FORMAT
					 ",\"first_repassed_id\":" UINT64_FORMAT,
					 evidence.prefix, evidence.first, evidence.forwarded_block,
					 queued, forwarded, evidence.presented, evidence.forwarded,
					 evidence.first_forwarded_id, evidence.first_repassed_id);
	read_stream_reset(stream);
	Exp37StreamDepth(stream, &queued, &forwarded);
	if (queued || forwarded || evidence.reset_forwarded != (probe ? 1 : 0) ||
		evidence.reset_queued != (drain ? 3 : 0) ||
		(probe && Exp37ProbeBufferPins(probe_buffer) != 0))
		elog(ERROR, "EXP-37 C2 reset left a pin or queue entry");
	read_stream_end(stream);
	if (Exp37StreamSlotsUsed() != slots_before)
		elog(ERROR, "EXP-37 C2 left a stream observation slot");
	appendStringInfo(&output, ",\"queued_after\":%d,\"forwarded_after\":%d,"
					 "\"reset_queued\":%d,\"reset_forwarded\":%d,\"slots_after\":%d}",
					 queued, forwarded, evidence.reset_queued, evidence.reset_forwarded,
					 Exp37StreamSlotsUsed());
	table_close(rel, AccessShareLock);
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(output.data)));
}

PG_FUNCTION_INFO_V1(exp37_trace_mark);
Datum
exp37_trace_mark(PG_FUNCTION_ARGS)
{
	int phase = PG_GETARG_INT32(0);
	int prior_producer = PG_GETARG_INT32(1);
	int64 prior_sequence = PG_GETARG_INT64(2);
	uint64 fields[] = {phase, MyDatabaseId};
	uint64 sequence;

	trace_admin();
	if (!producer || phase < 0 || prior_producer < 0 || prior_sequence < 0 ||
		((prior_producer == 0) != (prior_sequence == 0)))
		elog(ERROR, "invalid or unenrolled EXP-37 window marker");
	if (prior_producer)
	{
		uint64 edge[] = {prior_producer, prior_sequence};

		Exp37Record(EXP37_EDGE, 0, edge, lengthof(edge));
	}
	sequence = Exp37Record(EXP37_WINDOW, 0, fields, lengthof(fields));
	PG_RETURN_INT64(sequence);
}

PG_FUNCTION_INFO_V1(exp37_trace_paths);
Datum
exp37_trace_paths(PG_FUNCTION_ARGS)
{
	Relation rel;
	Relation local;
	Buffer buffer;
	Buffer recent;
	BlockNumber extended;

	trace_admin();
	rel = table_open(PG_GETARG_OID(0), AccessExclusiveLock);
	local = table_open(PG_GETARG_OID(1), AccessShareLock);
	if (RelationGetNumberOfBlocks(rel) < 2 || RelationGetNumberOfBlocks(local) < 1 ||
		rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP ||
		local->rd_rel->relpersistence != RELPERSISTENCE_TEMP)
		elog(ERROR, "EXP-37 path fixture needs shared and temporary relations");

	PrefetchBuffer(rel, MAIN_FORKNUM, 0);
	recent = ReadBuffer(rel, 0);
	buffer = ReleaseAndReadBuffer(recent, rel, 0);
	if (buffer != recent)
		elog(ERROR, "EXP-37 did not reuse the existing buffer reference");
	ReleaseBuffer(buffer);

	if (!ReadRecentBuffer(rel->rd_locator, MAIN_FORKNUM, 0, recent))
		elog(ERROR, "EXP-37 fast lookup did not match the fixture");
	ReleaseBuffer(recent);
	if (ReadRecentBuffer(rel->rd_locator, MAIN_FORKNUM, 1, recent))
		elog(ERROR, "EXP-37 wrong-tag probe unexpectedly succeeded");
	buffer = ReadBuffer(rel, 1);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	MarkBufferDirtyHint(buffer, true);
	MarkBufferDirtyHint(buffer, true);
	FlushOneBuffer(buffer);
	UnlockReleaseBuffer(buffer);

	buffer = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL, EB_LOCK_FIRST);
	extended = BufferGetBlockNumber(buffer);
	PageInit(BufferGetPage(buffer), BLCKSZ, 0);
	MarkBufferDirty(buffer);
	UnlockReleaseBuffer(buffer);
	buffer = ReadBufferExtended(rel, MAIN_FORKNUM, extended, RBM_ZERO_AND_LOCK, NULL);
	UnlockReleaseBuffer(buffer);

	buffer = ReadBuffer(local, 0);
	ReleaseBuffer(buffer);
	table_close(local, AccessShareLock);
	table_close(rel, AccessExclusiveLock);
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,
									  CStringGetDatum(psprintf(
										  "{\"fast_hit\":1,\"fallback\":1,\"extended_block\":%u,"
										  "\"local_reads\":1,\"hint_calls\":2,\"flush_calls\":1}",
										  extended))));
}


/* Seed the native synchronized scan hint outside the capture window. */
PG_FUNCTION_INFO_V1(exp37_trace_sync_seed);
Datum
exp37_trace_sync_seed(PG_FUNCTION_ARGS)
{
	Relation rel;
	int32 block = PG_GETARG_INT32(1);
	BlockNumber size;

	trace_admin();
	if (exp37_record_hook)
		elog(ERROR, "EXP-37 sync seed requires a backend outside the capture");
	rel = table_open(PG_GETARG_OID(0), AccessShareLock);
	size = RelationGetNumberOfBlocks(rel);
	if (block <= 0 || block >= size)
		elog(ERROR, "EXP-37 sync seed must be an interior block");
	ss_report_location(rel, block);
	block = ss_get_location(rel, size);
	table_close(rel, AccessShareLock);
	PG_RETURN_INT32(block);
}

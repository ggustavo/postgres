/* Bounded, single-window capture. Each enrolled backend owns one segment. */
#include "postgres.h"

#include "fmgr.h"
#include "access/table.h"
#include "access/xact.h"
#include "access/syncscan.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/exp37_trace.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "port/atomics.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/uuid.h"
#include "utils/rel.h"
#include "varatt.h"

PG_MODULE_MAGIC;

#define TRACE_SLOTS 16
#define TRACE_SLOT_BYTES (8 * 1024 * 1024)
#define TRACE_LAUNCHES 32
#define TRACE_GENERATIONS 1024
#define TRACE_HEADER_BYTES 44
#define TRACE_RECORD_BYTES 40

typedef enum TracePhase
{
	TRACE_EMPTY,
	TRACE_PREPARED,
	TRACE_OPEN,
	TRACE_DRAINING,
	TRACE_FINALIZED
} TracePhase;

typedef struct TraceSlot
{
	pg_atomic_uint32 sealed;
	uint32 used;
	uint64 sequence;
	bool overflow;
	int pid;
	int proc_number;
	int temp_backend;
	Oid db;
	BackendType backend_type;
	TimestampTz session_start;
	char settings[8][64];
	bool settings_stable;
	bool settings_complete;
	uint32 launch;
	int seal_code;
	uint64 joined_ns;
	uint64 sealed_ns;
	uint64 start_pins;
	uint64 end_pins;
	int start_streams;
	int end_streams;
} TraceSlot;

typedef struct TraceLaunch
{
	uint32 leader;
	int worker_number;
	int node;
	uint32 cycle;
	uint32 context;
	uint32 producer;
	bool registered;
	bool exited;
} TraceLaunch;

typedef struct TraceGeneration
{
	RelFileLocatorBackend locator;
	ForkNumber fork;
	BlockNumber first;
	Exp37PhysicalAction action;
	uint32 producer;
	uint64 transaction;
	uint32 subtransaction;
} TraceGeneration;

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
	uint64 stopped_ns;
	uint32 launch_count;
	TraceLaunch launches[TRACE_LAUNCHES];
	pg_atomic_uint32 generation_count;
	uint32 generation_losses;
	TraceGeneration generations[TRACE_GENERATIONS];
	pg_uuid_t capture_id;
	TraceSlot slots[TRACE_SLOTS];
	char bytes[TRACE_SLOTS][TRACE_SLOT_BYTES];
} TraceShared;

static const char *const trace_settings[] = {
	"server_version", "io_method", "io_combine_limit", "effective_io_concurrency",
	"synchronize_seqscans", "timing_clock_source", "max_parallel_workers",
	"max_parallel_workers_per_gather"
};

static TraceShared *trace;
static TraceSlot *producer;
static int producer_index = -1;
static uint32 trace_reserve_parallel(int worker_number, int node, uint32 cycle);
static void trace_join_parallel(uint32 launch, int leader_pid, int worker_number);
static void trace_parallel_result(uint32 launch, bool registered, bool exited);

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
	pg_atomic_init_u32(&trace->generation_count, 0);
	for (int i = 0; i < TRACE_SLOTS; ++i)
		pg_atomic_init_u32(&trace->slots[i].sealed, 0);
}

static const ShmemCallbacks trace_callbacks = {
	.request_fn = trace_request_shmem,
	.init_fn = trace_init_shmem
};

static uint64
trace_generation(RelFileLocatorBackend locator, ForkNumber fork, BlockNumber block)
{
	uint32 count = pg_atomic_read_membarrier_u32(&trace->generation_count);

	/* Entries are immutable once published. Initial pages share epoch 1. */
	for (uint32 i = count; i > 0; --i)
	{
		const TraceGeneration *entry = &trace->generations[i - 1];

		if (entry->action != EXP37_PHYSICAL_DROP_FINAL &&
			entry->fork == fork && block >= entry->first &&
			RelFileLocatorBackendEquals(entry->locator, locator))
		{
			if (entry->action == EXP37_PHYSICAL_CREATE ||
				entry->action == EXP37_PHYSICAL_TRUNCATE)
				return (uint64) i + 1;
			return 0;
		}
	}
	return 1;
}

static void
trace_physical_change(Exp37PhysicalAction action, RelFileLocatorBackend locator,
					  ForkNumber fork, BlockNumber first)
{
	uint32 phase;
	uint32 count;

	if (!trace)
		return;
	phase = pg_atomic_read_u32(&trace->phase);

	if (phase != TRACE_OPEN && phase != TRACE_DRAINING)
		return;
	SpinLockAcquire(&trace->enroll_lock);
	phase = pg_atomic_read_u32(&trace->phase);
	if (phase == TRACE_OPEN || phase == TRACE_DRAINING)
	{
		count = pg_atomic_read_u32(&trace->generation_count);
		if (count < lengthof(trace->generations))
		{
			trace->generations[count] = (TraceGeneration) {locator, fork, first, action,
				producer ? exp37_producer : 0, producer ? exp37_transaction : 0,
				GetCurrentSubTransactionId()};
			pg_write_barrier();
			pg_atomic_write_u32(&trace->generation_count, count + 1);
		}
		if ((count >= lengthof(trace->generations) ||
			 action == EXP37_PHYSICAL_DROP_WARNING ||
			 action == EXP37_PHYSICAL_UNOBSERVED_DDL ||
			 (!producer && action != EXP37_PHYSICAL_DROP_FINAL)) &&
			trace->generation_losses < PG_UINT32_MAX)
			trace->generation_losses++;
	}
	SpinLockRelease(&trace->enroll_lock);
}

void
_PG_init(void)
{
	if (process_shared_preload_libraries_in_progress)
	{
		RegisterShmemCallbacks(&trace_callbacks);
		exp37_parallel_reserve_hook = trace_reserve_parallel;
		exp37_parallel_join_hook = trace_join_parallel;
		exp37_parallel_result_hook = trace_parallel_result;
		exp37_generation_hook = trace_generation;
		exp37_physical_hook = trace_physical_change;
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
	#ifndef WIN32
	return pg_get_ticks_system().ticks;
#else
	instr_time now;

	INSTR_TIME_SET_CURRENT(now);
	return INSTR_TIME_GET_NANOSEC(now);
#endif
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
	[EXP37_REQUEST] = "4441412414818884484",
	[EXP37_CONSUME] = "81",
	[EXP37_DISCARD] = "81",
	[EXP37_ERROR] = "81",
	[EXP37_PIN] = "818",
	[EXP37_UNPIN] = "888",
	[EXP37_DIRTY] = "4441484",
	[EXP37_HINT] = "4441484",
	[EXP37_FLUSH] = "4441484",
	[EXP37_SCAN_BEGIN] = "88444444411",
	[EXP37_PROGRESS] = "881414",
	[EXP37_RESCAN] = "88",
	[EXP37_END] = "88",
	[EXP37_FORWARD] = "88884484",
	[EXP37_PREFETCH] = "4441484",
	[EXP37_EDGE] = "48",
	[EXP37_QUERY] = "4441",
	[EXP37_BITMAP] = "44144",
	[EXP37_RANGE] = "888444",
	[EXP37_STREAM_ABORT] = "881444",
	[EXP37_AIO_PAGE] = "8884441",
	[EXP37_AIO_SUBMIT] = "8884444",
	[EXP37_AIO_WAIT] = "8844",
	[EXP37_TRANSACTION] = "811444",
	[EXP37_LOCATOR_SWAP] = "444444444",
	[EXP37_STORAGE_DELETE] = "44444411",
	[EXP37_PIN_DELIVER] = "888"
};

static bool
trace_allowed_while_draining(Exp37Kind kind, const uint64 *fields, uint8 count)
{
	switch (kind)
	{
		case EXP37_CONSUME:
		case EXP37_DISCARD:
		case EXP37_ERROR:
		case EXP37_UNPIN:
		case EXP37_PIN_DELIVER:
		case EXP37_AIO_PAGE:
		case EXP37_STREAM_ABORT:
		case EXP37_END:
			return true;
		case EXP37_BITMAP:
			/* Closing phases only: 5=EOF, 6=rescan, 7=cancel, 8=end, 9=error. */
			return count >= 3 && fields[2] >= 5 && fields[2] <= 9;
		case EXP37_TRANSACTION:
			/* Closing actions only for a transaction already started before stop. */
			return exp37_transaction_recorded && count >= 2 &&
				fields[1] != 1 && fields[1] != 5;
		default:
			return false;
	}
}

static uint64
trace_record(Exp37Kind kind, uint32 context, const uint64 *fields, uint8 count)
{
	uint32 length = TRACE_RECORD_BYTES;
	const char *widths;
	uint32 phase = pg_atomic_read_membarrier_u32(&trace->phase);
	uint64 sequence;
	char *dst;

	if (producer->overflow || phase < TRACE_OPEN || phase == TRACE_FINALIZED ||
		(phase == TRACE_DRAINING && !trace_allowed_while_draining(kind, fields, count)))
		return 0;

	if (phase == TRACE_OPEN && kind != EXP37_CONTEXT && !exp37_transaction_recorded &&
		exp37_transaction && GetCurrentTransactionNestLevel() > 0)
	{
		uint64 transaction[] = {exp37_transaction, 1, 1, TopSubTransactionId,
			InvalidSubTransactionId, GetTopTransactionIdIfAny()};

		exp37_transaction_recorded = true;
		trace_record(EXP37_TRANSACTION, 0, transaction, lengthof(transaction));
		if (producer->overflow)
			return 0;
	}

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
	write_word(&dst, exp37_transaction, 8);
	write_word(&dst, GetCurrentSubTransactionId(), 4);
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
	producer->settings_stable = true;
	for (int i = 0; i < lengthof(trace_settings); ++i)
		if (strcmp(producer->settings[i], GetConfigOption(trace_settings[i], false, false)) != 0)
			producer->settings_stable = false;
	producer->seal_code = code;
	producer->sealed_ns = trace_now();
	producer->end_pins = Exp37NativePinBalance();
	producer->end_streams = Exp37StreamSlotsUsed();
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
	producer->proc_number = MyProcNumber;
	producer->temp_backend = ProcNumberForTempRelations();
	producer->db = MyDatabaseId;
	producer->backend_type = MyBackendType;
	producer->session_start = MyStartTimestamp;
	producer->joined_ns = trace_now();
	producer->used = TRACE_HEADER_BYTES;
	dst = trace->bytes[producer_index];
	memcpy(dst, "PGTRC002", 8);
	dst += 8;
	write_word(&dst, 2, 2);
	write_word(&dst, 4, 2);
	write_word(&dst, 0x01020304, 4);
	write_word(&dst, TRACE_HEADER_BYTES, 4);
	memcpy(dst, trace->capture_id.data, UUID_LEN);
	dst += UUID_LEN;
	write_word(&dst, producer_index + 1, 4);
	write_word(&dst, 0, 4);
	trace->enrolled++;
}

static void
trace_xact(XactEvent event, void *arg)
{
	unsigned action;
	uint64 fields[6];

	if (!exp37_record_hook || !exp37_transaction_recorded)
		return;
	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
			action = 2;
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
			action = 3;
			break;
		case XACT_EVENT_PREPARE:
			action = 4;
			break;
		default:
			return;
	}

	fields[0] = exp37_transaction;
	fields[1] = action;
	fields[2] = 1;
	fields[3] = TopSubTransactionId;
	fields[4] = InvalidSubTransactionId;
	fields[5] = GetTopTransactionIdIfAny();

	Exp37Record(EXP37_TRANSACTION, 0, fields, lengthof(fields));
}

static void
trace_subxact(SubXactEvent event, SubTransactionId sub, SubTransactionId parent, void *arg)
{
	unsigned action;
	uint64 fields[6];

	if (!exp37_record_hook)
		return;
	switch (event)
	{
		case SUBXACT_EVENT_START_SUB:
			action = 5;
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			action = 6;
			break;
		case SUBXACT_EVENT_ABORT_SUB:
			action = 7;
			break;
		default:
			return;
	}

	fields[0] = exp37_transaction;
	fields[1] = action;
	fields[2] = GetCurrentTransactionNestLevel();
	fields[3] = sub;
	fields[4] = parent;
	fields[5] = GetCurrentTransactionIdIfAny();

	Exp37Record(EXP37_TRANSACTION, 0, fields, lengthof(fields));
}

static void
trace_activate_slot(void)
{
	StaticAssertStmt(lengthof(trace_settings) == lengthof(producer->settings),
					 "settings storage differs from the provenance fields");
	producer->settings_complete = true;
	for (int i = 0; i < lengthof(trace_settings); ++i)
	{
		const char *value = GetConfigOption(trace_settings[i], false, false);

		if (strlcpy(producer->settings[i], value, sizeof(producer->settings[i])) >=
			sizeof(producer->settings[i]))
			producer->settings_complete = false;
	}
	producer->start_pins = Exp37NativePinBalance();
	producer->start_streams = Exp37StreamSlotsUsed();
	on_shmem_exit(trace_seal, 0);
	exp37_producer = producer_index + 1;
	exp37_transaction = GetCurrentTransactionNestLevel() > 0 ? 1 : 0;
	RegisterXactCallback(trace_xact, NULL);
	RegisterSubXactCallback(trace_subxact, NULL);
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
trace_refuse_worker(void)
{
	if (trace->refused_workers < PG_UINT32_MAX)
		trace->refused_workers++;
}

static uint32
trace_reserve_parallel(int worker_number, int node, uint32 cycle)
{
	uint32 launch = 0;

	if (!producer)
		return 0;
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN &&
		trace->launch_count < lengthof(trace->launches))
	{
		TraceLaunch *entry = &trace->launches[trace->launch_count++];

		entry->leader = producer_index + 1;
		entry->worker_number = worker_number;
		entry->node = node;
		entry->cycle = cycle;
		entry->context = exp37_context;
		launch = trace->launch_count;
	}
	else if (pg_atomic_read_u32(&trace->phase) >= TRACE_OPEN)
		trace_refuse_worker();
	SpinLockRelease(&trace->enroll_lock);
	return launch;
}

static void
trace_parallel_result(uint32 launch, bool registered, bool exited)
{
	TraceLaunch *entry = &trace->launches[launch - 1];

	SpinLockAcquire(&trace->enroll_lock);
	entry->registered = registered;
	entry->exited = exited;
	SpinLockRelease(&trace->enroll_lock);
}

static void
trace_join_parallel(uint32 launch, int leader_pid, int worker_number)
{
	uint32 leader = 0;

	if (!trace || producer_index >= 0)
		return;

	SpinLockAcquire(&trace->enroll_lock);
	if (launch >= 1 && launch <= trace->launch_count)
	{
		TraceLaunch *entry = &trace->launches[launch - 1];

		leader = entry->leader;
		if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN &&
			trace->enrolled < trace->expected && !entry->exited && !entry->producer &&
			entry->worker_number == worker_number && trace->slots[leader - 1].pid == leader_pid)
		{
			trace_allocate_slot();
			producer->launch = launch;
			entry->producer = producer_index + 1;
		}
		else
			trace_refuse_worker();
	}
	else
		trace_refuse_worker();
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
	uint64 now;

	trace_admin();
	now = trace_now();
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_OPEN)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 capture is not open");
	}
	trace->stopped_ns = now;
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
	if (pg_atomic_read_u32(&trace->phase) != TRACE_FINALIZED ||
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

static void
trace_status_settings(StringInfo result)
{
	static const char *const settings[] = {
		"server_version", "io_method", "io_combine_limit", "effective_io_concurrency",
		"synchronize_seqscans", "timing_clock_source", "max_parallel_workers",
		"max_parallel_workers_per_gather"
	};

	appendStringInfoString(result, "],\"coordinator_settings\":{");
	for (int i = 0; i < lengthof(settings); ++i)
	{
		appendStringInfo(result, "%s\"%s\":", i ? "," : "", settings[i]);
		escape_json(result, GetConfigOption(settings[i], false, false));
	}
	appendStringInfoString(result, "},\"producers\":[");
}

PG_FUNCTION_INFO_V1(exp37_trace_status);
Datum
exp37_trace_status(PG_FUNCTION_ARGS)
{
	StringInfoData buf;
	TraceLaunch launches[TRACE_LAUNCHES];
	uint32 launch_count;
	uint32 refused_workers;
	uint32 enrolled;
	uint32 generations;
	uint32 generation_losses;
	bool sealed[TRACE_SLOTS] = {false};
	bool final;
	uint32 phase;

	trace_admin();
	SpinLockAcquire(&trace->enroll_lock);
	phase = pg_atomic_read_u32(&trace->phase);
	if (phase < TRACE_DRAINING)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 capture has not stopped");
	}
	enrolled = trace->enrolled;
	generations = pg_atomic_read_u32(&trace->generation_count);
	generation_losses = trace->generation_losses;
	launch_count = trace->launch_count;
	refused_workers = trace->refused_workers;
	memcpy(launches, trace->launches, sizeof(launches));
	final = true;
	for (uint32 i = 0; i < trace->expected; ++i)
	{
		sealed[i] = pg_atomic_read_u32(&trace->slots[i].sealed) != 0;
		if (i < enrolled)
			final = final && sealed[i];
	}
	for (uint32 i = 0; i < launch_count; ++i)
		final = final && launches[i].exited;
	if (final && phase != TRACE_FINALIZED)
		pg_atomic_write_u32(&trace->phase, TRACE_FINALIZED);
	SpinLockRelease(&trace->enroll_lock);

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"capture_id\":\"%s\",\"reserved_bytes\":%zu,\"expected\":%u,"
					 "\"expected_clients\":%u,\"enrolled\":%u,\"final\":%s,"
					 "\"opened_ns\":" UINT64_FORMAT ",\"stopped_ns\":" UINT64_FORMAT
					 ",\"block_size\":%d,\"shared_buffers\":%d,"
					 "\"refused_workers\":%u,\"launches\":[",
					 DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&trace->capture_id))),
					 sizeof(TraceShared), trace->expected, trace->expected_clients,
					 enrolled, final ? "true" : "false", trace->origin, trace->stopped_ns,
					 BLCKSZ, NBuffers, refused_workers);
	for (uint32 i = 0; i < launch_count; i++)
	{
		TraceLaunch *entry = &launches[i];

		appendStringInfo(&buf, "%s{\"id\":%u,\"leader\":%u,\"number\":%d,"
						 "\"registered\":%s,\"exited\":%s,\"producer\":%u,"
						 "\"node\":%d,\"cycle\":%u,\"context\":%u}",
						 i ? "," : "", i + 1, entry->leader, entry->worker_number,
						 entry->registered ? "true" : "false",
						 entry->exited ? "true" : "false", entry->producer,
						 entry->node, entry->cycle, entry->context);
	}
	appendStringInfo(&buf, "],\"generation_losses\":%u,\"generations\":[", generation_losses);
	for (uint32 i = 0; i < generations; ++i)
	{
		const TraceGeneration *entry = &trace->generations[i];
		RelFileLocator rel = entry->locator.locator;

		appendStringInfo(&buf, "%s{\"id\":%u,\"action\":%d,\"spc\":%u,\"db\":%u,"
						 "\"rel\":%u,\"fork\":%d,\"first\":%u,\"temporary\":%s,"
						 "\"proc_number\":%d,\"producer\":%u,\"transaction\":" UINT64_FORMAT
						 ",\"subtransaction\":%u}",
						 i ? "," : "", i + 2, entry->action, rel.spcOid, rel.dbOid,
						 rel.relNumber, entry->fork, entry->first,
						 RelFileLocatorBackendIsTemp(entry->locator) ? "true" : "false",
						 entry->locator.backend, entry->producer, entry->transaction,
						 entry->subtransaction);
	}
	trace_status_settings(&buf);
	for (uint32 i = 0; i < trace->expected; ++i)
	{
		TraceSlot *slot = &trace->slots[i];
		bool is_sealed = sealed[i];

		if (i > 0)
			appendStringInfoChar(&buf, ',');
		appendStringInfo(&buf, "{\"id\":%u,\"sealed\":%s", i + 1,
						 is_sealed ? "true" : "false");
		if (i < enrolled)
			appendStringInfo(&buf, ",\"pid\":%d,\"launch\":%u,\"joined_ns\":" UINT64_FORMAT,
							 slot->pid, slot->launch, slot->joined_ns);
		if (is_sealed)
		{
			pg_read_barrier();
			appendStringInfo(&buf, ",\"proc_number\":%d,\"temp_backend\":%d,\"db\":%u,"
							 "\"backend_type\":%d,\"session_start\":" INT64_FORMAT ",\"settings\":{",
							 slot->proc_number, slot->temp_backend, slot->db,
							 slot->backend_type, slot->session_start);
			for (int setting = 0; setting < lengthof(trace_settings); ++setting)
			{
				appendStringInfo(&buf, "%s\"%s\":", setting ? "," : "", trace_settings[setting]);
				escape_json(&buf, slot->settings[setting]);
			}
			appendStringInfo(&buf, "},\"settings_complete\":%s,\"settings_stable\":%s",
							 slot->settings_complete ? "true" : "false",
							 slot->settings_stable ? "true" : "false");
			appendStringInfo(&buf, ",\"bytes\":%u,\"events\":" UINT64_FORMAT
							 ",\"overflow\":%s,\"seal_code\":%d,\"sealed_ns\":" UINT64_FORMAT
							 ",\"start_pins\":" UINT64_FORMAT ",\"end_pins\":" UINT64_FORMAT
							 ",\"start_streams\":%d,\"end_streams\":%d",
							 slot->used, slot->sequence, slot->overflow ? "true" : "false",
							 slot->seal_code, slot->sealed_ns, slot->start_pins, slot->end_pins,
							 slot->start_streams, slot->end_streams);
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
	if (!probe && (evidence.presented != (drain ? 3 : 4) || count != (drain ? 1 : 4) ||
				   evidence.prefix != 2 || evidence.first != 0 ||
				   evidence.forwarded_block != 2 ||
				   (drain && (queued != 2 || forwarded != 0)) ||
				   (exp37_record_hook && (!evidence.first_forwarded_id ||
					evidence.first_forwarded_id != evidence.first_repassed_id))))
		elog(ERROR,
			 "EXP-37 C2 did not exercise the required visits, cut, or drain before reset "
			 "(presented=%d count=%d prefix=%d first=%u forwarded_block=%u "
			 "queued=%d forwarded=%d first_forwarded_id=" UINT64_FORMAT
			 " first_repassed_id=" UINT64_FORMAT ")",
			 evidence.presented, count, evidence.prefix, evidence.first,
			 evidence.forwarded_block, queued, forwarded,
			 evidence.first_forwarded_id, evidence.first_repassed_id);
	appendStringInfoString(&output, "],\"queue_before\":[");
	if (drain)
	{
		Exp37StreamQueue(stream, queue, 2);
		if (queue[0] != 1 || queue[1] != 2)
			elog(ERROR,
				 "EXP-37 C2 drain queue differs from the native sequence "
				 "(queue=[%u,%u] presented=%d count=%d prefix=%d first=%u "
				 "forwarded_block=%u queued=%d forwarded=%d "
				 "first_forwarded_id=" UINT64_FORMAT " first_repassed_id=" UINT64_FORMAT ")",
				 queue[0], queue[1], evidence.presented, count, evidence.prefix,
				 evidence.first, evidence.forwarded_block, queued, forwarded,
				 evidence.first_forwarded_id, evidence.first_repassed_id);
		appendStringInfo(&output, "%u,%u", queue[0], queue[1]);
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
		(!probe && evidence.presented != 4) ||
		(probe && Exp37ProbeBufferPins(probe_buffer) != 0))
		elog(ERROR,
			 "EXP-37 C2 reset left a pin or queue entry "
			 "(presented=%d count=%d prefix=%d first=%u forwarded_block=%u "
			 "queued=%d forwarded=%d first_forwarded_id=" UINT64_FORMAT
			 " first_repassed_id=" UINT64_FORMAT
			 " reset_queued=%d reset_forwarded=%d)",
			 evidence.presented, count, evidence.prefix, evidence.first,
			 evidence.forwarded_block, queued, forwarded,
			 evidence.first_forwarded_id, evidence.first_repassed_id,
			 evidence.reset_queued, evidence.reset_forwarded);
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
	BlockNumber extended_multi_last;
	const uint32 extended_multi_blocks = 40;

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

	/* Exceed RESOWNER_ARRAY_SIZE (32) to exercise hash bind and DISCARD/4. */
	extended_multi_last = extended + extended_multi_blocks;
	buffer = ExtendBufferedRelTo(BMR_REL(rel), MAIN_FORKNUM, NULL, 0,
								 extended_multi_last + 1, RBM_ZERO_AND_LOCK);
	UnlockReleaseBuffer(buffer);

	buffer = ReadBuffer(local, 0);
	ReleaseBuffer(buffer);
	table_close(local, AccessShareLock);
	table_close(rel, AccessExclusiveLock);
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,
									  CStringGetDatum(psprintf(
										  "{\"fast_hit\":1,\"fallback\":1,\"extended_block\":%u,"
										  "\"extended_multi_blocks\":%u,\"extended_multi_last\":%u,"
										  "\"local_reads\":1,\"hint_calls\":2,\"flush_calls\":1}",
										  extended, extended_multi_blocks, extended_multi_last))));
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

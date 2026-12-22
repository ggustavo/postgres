/* Bounded, single-window capture. Each enrolled backend owns one segment. */
#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include "fmgr.h"
#include "utils/lsyscache.h"
#include "executor/executor.h"
#include "parser/analyze.h"
#include "tcop/utility.h"
#include "access/table.h"
#include "access/xact.h"
#include "access/syncscan.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/exp37_trace.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "port/atomics.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/injection_point.h"
#include "utils/uuid.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "varatt.h"

PG_MODULE_MAGIC;

#define TRACE_SLOTS 16
#define TRACE_SLOT_BYTES (8 * 1024 * 1024)
#define TRACE_LAUNCHES 32
#define TRACE_GENERATIONS 1024
#define TRACE_HEADER_BYTES 44
#define TRACE_RECORD_BYTES 40
#define TRACE_ACTIVE_SCANS 4096

typedef struct TraceActiveScan
{
	ResourceOwner owner;
	uint64 scan;
	uint64 cycle;
	bool is_index;
} TraceActiveScan;

static TraceActiveScan active_scans[TRACE_ACTIVE_SCANS];
static uint64 trace_record(Exp37Kind kind, uint32 context, const uint64 *fields, uint8 count);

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
	bool in_use;
	uint32 producer_id;
	uint32 used;
	uint64 flushed_bytes;
	uint32 flushes;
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
	char application_name[NAMEDATALEN];
} TraceSlot;

typedef struct TraceLaunch
{
	uint32 launch_id;
	bool in_use;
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
	bool streaming;
	bool auto_mode;
	bool compact;
	bool predictive;
	uint32 next_producer_id;
	uint32 next_launch_id;
	uint32 total_sealed;
	uint32 total_overflows;
	uint64 total_events;
	uint64 total_bytes;
	char output_dir[MAXPGPATH];
	char auto_join_database[NAMEDATALEN];
	uint64 origin;
	pg_atomic_uint64 last_event_ns;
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
/* The release callback runs once per owner, including subtransaction owners. */
static void
trace_release_scans(ResourceReleasePhase phase, bool isCommit, bool isTopLevel, void *arg)
{
	(void) isTopLevel;
	(void) arg;
	if (phase != RESOURCE_RELEASE_BEFORE_LOCKS || producer == NULL)
		return;
	for (int i = 0; i < TRACE_ACTIVE_SCANS; ++i)
	{
		if (active_scans[i].owner != CurrentResourceOwner || !active_scans[i].owner)
			continue;
		if (!isCommit)
		{
			uint64 fields[] = {active_scans[i].scan, active_scans[i].cycle};

			if (!trace_record(EXP37_END, 0, fields, lengthof(fields)))
				producer->overflow = true;
		}
		else
			producer->overflow = true;
		active_scans[i].owner = NULL;
	}
}


static int producer_index = -1;
static int producer_fd = -1;
static bool producer_streaming = false;
static bool producer_compact = false;
static bool producer_predictive = false;
static bool auto_join_attempted = false;
static char producer_output_dir[MAXPGPATH];
static char *guc_output_dir = NULL;
static char *guc_auto_join_database = NULL;
static bool guc_compact = false;
static bool guc_predictive = false;
static post_parse_analyze_hook_type prev_post_parse_analyze_hook = NULL;
static ExecutorStart_hook_type prev_executor_start_hook = NULL;
static ProcessUtility_hook_type prev_process_utility_hook = NULL;
static uint32 trace_reserve_parallel(int worker_number, int node, uint32 cycle);
static void trace_join_parallel(uint32 launch, int leader_pid, int worker_number);
static void trace_parallel_result(uint32 launch, bool registered, bool exited);
static void trace_maybe_auto_join(void);
static void trace_post_parse_analyze(ParseState *pstate, Query *query, const JumbleState *jstate);
static void trace_executor_start(QueryDesc *queryDesc, int eflags);
static void trace_process_utility(PlannedStmt *pstmt, const char *queryString,
								  bool readOnlyTree, ProcessUtilityContext context,
								  ParamListInfo params, QueryEnvironment *queryEnv,
								  DestReceiver *dest, QueryCompletion *qc);
static bool trace_write_all(int fd, const char *buf, size_t len);
static bool trace_flush_buffer(void);
static void trace_open_stream_file(void);
static TraceLaunch *trace_find_launch(uint32 launch_id);
static bool trace_write_capture_meta(const char *dir);
static bool trace_write_producer_meta(const TraceSlot *snap, const char *dir,
									  const pg_uuid_t *cap_id, uint64 opened_ns);
static uint64 trace_now(void);
static void trace_postmaster_shutdown(int code, Datum arg);

StaticAssertDecl(sizeof(TraceShared) < 129 * 1024 * 1024,
				 "capture storage must fit its fixed memory budget");

static LWLockPadded *trace_pin_order;

static void
trace_request_shmem(void *arg)
{
	ShmemRequestStruct(.name = "EXP-39 pin order",
					   .size = sizeof(LWLockPadded),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &trace_pin_order);
	ShmemRequestStruct(.name = "EXP-37 trace",
					   .size = sizeof(TraceShared),
					   .ptr = (void **) &trace);
}

static void
trace_init_shmem(void *arg)
{
	int tranche = LWLockNewTrancheId("Exp39PinOrder");

	LWLockInitialize(&trace_pin_order->lock, tranche);
	SpinLockInit(&trace->enroll_lock);
	pg_atomic_init_u32(&trace->phase, TRACE_EMPTY);
	pg_atomic_init_u64(&trace->last_event_ns, 0);
	pg_atomic_init_u32(&trace->generation_count, 0);
	for (int i = 0; i < TRACE_SLOTS; ++i)
		pg_atomic_init_u32(&trace->slots[i].sealed, 0);
	if (!IsUnderPostmaster)
		on_shmem_exit(trace_postmaster_shutdown, 0);
}

static LWLock *
trace_pin_order_lock(Buffer buffer)
{
	Assert(buffer > 0);
	return &trace_pin_order->lock;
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

static void
trace_post_parse_analyze(ParseState *pstate, Query *query, const JumbleState *jstate)
{
	trace_maybe_auto_join();
	if (prev_post_parse_analyze_hook)
		prev_post_parse_analyze_hook(pstate, query, jstate);
}

static void
trace_executor_start(QueryDesc *queryDesc, int eflags)
{
	trace_maybe_auto_join();
	if (prev_executor_start_hook)
		prev_executor_start_hook(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

static void
trace_process_utility(PlannedStmt *pstmt, const char *queryString,
					  bool readOnlyTree, ProcessUtilityContext context,
					  ParamListInfo params, QueryEnvironment *queryEnv,
					  DestReceiver *dest, QueryCompletion *qc)
{
	trace_maybe_auto_join();
	if (prev_process_utility_hook)
		prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
								  params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);
}

void
_PG_init(void)
{
	if (process_shared_preload_libraries_in_progress)
	{
		DefineCustomStringVariable("exp37_trace.output_dir",
								   "Directory for continuous streaming trace files.",
								   "When non-empty, each producer flushes full buffers to disk instead of overflowing.",
								   &guc_output_dir,
								   "",
								   PGC_SIGHUP,
								   0,
								   NULL, NULL, NULL);
		DefineCustomStringVariable("exp37_trace.auto_join_database",
								   "Database name whose client sessions auto-enroll in streaming capture.",
								   "Requires exp37_trace.output_dir to be set.",
								   &guc_auto_join_database,
								   "",
								   PGC_SIGHUP,
								   0,
								   NULL, NULL, NULL);
		DefineCustomBoolVariable("exp37_trace.compact",
								 "Emit compact v2.5 simulation events only.",
								 "Retains requests, pin lifetimes, forwarding, page changes, and scan context; skips detailed AIO events.",
								 &guc_compact,
								 false,
								 PGC_SIGHUP,
								 0,
								 NULL, NULL, NULL);
		DefineCustomBoolVariable("exp37_trace.predictive",
								 "Preserve predictive scan events in compact captures.",
								 "Retains progress, ranges, bitmap, edges, and stream aborts.",
								 &guc_predictive, false, PGC_SIGHUP, 0,
								 NULL, NULL, NULL);
		MarkGUCPrefixReserved("exp37_trace");
		RegisterShmemCallbacks(&trace_callbacks);
		exp37_pin_order_hook = trace_pin_order_lock;
		exp37_parallel_reserve_hook = trace_reserve_parallel;
		exp37_parallel_join_hook = trace_join_parallel;
		exp37_parallel_result_hook = trace_parallel_result;
		exp37_generation_hook = trace_generation;
		exp37_physical_hook = trace_physical_change;
		prev_post_parse_analyze_hook = post_parse_analyze_hook;
		post_parse_analyze_hook = trace_post_parse_analyze;
		prev_executor_start_hook = ExecutorStart_hook;
		ExecutorStart_hook = trace_executor_start;
		prev_process_utility_hook = ProcessUtility_hook;
		ProcessUtility_hook = trace_process_utility;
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
	[EXP37_PIN] = "8184441484",
	[EXP37_UNPIN] = "8881",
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
		case EXP37_ERROR:
			/* A new unobserved request is outside the closed window. */
			return count == 2 && (fields[0] != 0 || fields[1] != 6);
		case EXP37_CONSUME:
		case EXP37_DISCARD:
		case EXP37_PIN:
		case EXP37_UNPIN:
		case EXP37_PIN_DELIVER:
		case EXP37_AIO_PAGE:
		case EXP37_FORWARD:
		case EXP37_STREAM_ABORT:
		case EXP37_END:
			return true;
		case EXP37_PROGRESS:
			return producer_predictive && count == 6 &&
				fields[2] == 2;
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

static bool
trace_compact_allows(Exp37Kind kind)
{
	switch (kind)
	{
		case EXP37_WINDOW:
		case EXP37_CONTEXT:
		case EXP37_RELATION:
		case EXP37_STRATEGY:
		case EXP37_FLOW:
		case EXP37_REQUEST:
		case EXP37_CONSUME:
		case EXP37_DISCARD:
		case EXP37_ERROR:
		case EXP37_PIN:
		case EXP37_PIN_DELIVER:
		case EXP37_UNPIN:
		case EXP37_FORWARD:
		case EXP37_DIRTY:
		case EXP37_HINT:
		case EXP37_FLUSH:
		case EXP37_SCAN_BEGIN:
		case EXP37_RESCAN:
		case EXP37_END:
		case EXP37_PREFETCH:
		case EXP37_QUERY:
		case EXP37_TRANSACTION:
		case EXP37_LOCATOR_SWAP:
		case EXP37_STORAGE_DELETE:
			return true;
		case EXP37_PROGRESS:
		case EXP37_RANGE:
		case EXP37_BITMAP:
		case EXP37_EDGE:
		case EXP37_STREAM_ABORT:
			return producer_predictive;
		default:
			return false;
	}
}

static bool
trace_write_all(int fd, const char *buf, size_t len)
{
	size_t		off = 0;

	while (off < len)
	{
		ssize_t	n = write(fd, buf + off, len - off);

		if (n < 0)
		{
			if (errno == EINTR)
				continue;
			return false;
		}
		if (n == 0)
			return false;
		off += (size_t) n;
	}
	return true;
}

static bool
trace_flush_buffer(void)
{
	if (producer_fd < 0)
		return false;
	if (producer->used == 0)
		return true;
	if (!trace_write_all(producer_fd, trace->bytes[producer_index], producer->used))
	{
		producer->overflow = true;
		return false;
	}
	producer->flushed_bytes += producer->used;
	producer->flushes++;
	producer->used = 0;
	return true;
}

static bool
trace_buf_append(char *buf, size_t cap, size_t *pos, bool *truncated, const char *fmt, ...)
	pg_attribute_printf(5, 6);

static bool
trace_buf_append(char *buf, size_t cap, size_t *pos, bool *truncated, const char *fmt, ...)
{
	va_list		ap;
	int			n;

	if (*truncated || *pos >= cap)
	{
		*truncated = true;
		return false;
	}
	va_start(ap, fmt);
	n = vsnprintf(buf + *pos, cap - *pos, fmt, ap);
	va_end(ap);
	if (n < 0 || (size_t) n >= cap - *pos)
	{
		*truncated = true;
		*pos = cap;
		return false;
	}
	*pos += (size_t) n;
	return true;
}

static bool
trace_write_atomic_file(const char *tmp, const char *final, const char *buf, size_t len)
{
	int			fd;
	bool		ok;

	fd = open(tmp, O_CREAT | O_TRUNC | O_WRONLY, 0600);
	if (fd < 0)
		return false;
	ok = trace_write_all(fd, buf, len) && (fsync(fd) == 0);
	if (close(fd) != 0)
		ok = false;
	if (ok && rename(tmp, final) != 0)
		ok = false;
	if (!ok)
		unlink(tmp);
	return ok;
}

static void
trace_open_stream_file(void)
{
	char		dir_copy[MAXPGPATH];
	char		path[MAXPGPATH + 64];
	int			n;

	producer_fd = -1;
	strlcpy(dir_copy, producer_output_dir, sizeof(dir_copy));
	if (pg_mkdir_p(dir_copy, 0700) != 0 && errno != EEXIST)
	{
		producer->overflow = true;
		return;
	}
	n = snprintf(path, sizeof(path), "%s/producer-%u.trace",
				 producer_output_dir, producer->producer_id);
	if (n < 0 || (size_t) n >= sizeof(path))
	{
		producer->overflow = true;
		return;
	}
	producer_fd = open(path, O_CREAT | O_EXCL | O_WRONLY, 0600);
	if (producer_fd < 0)
	{
		producer->overflow = true;
		return;
	}
}

static void
trace_format_uuid(const pg_uuid_t *u, char out[37])
{
	const unsigned char *d = (const unsigned char *) u->data;

	snprintf(out, 37,
			 "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
			 d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7],
			 d[8], d[9], d[10], d[11], d[12], d[13], d[14], d[15]);
}

static void
trace_json_escape_buf(char *dst, size_t dstlen, const char *src)
{
	size_t		o = 0;

	if (dstlen < 3)
	{
		if (dstlen > 0)
			dst[0] = '\0';
		return;
	}
	dst[o++] = '"';
	for (; *src && o + 2 < dstlen; ++src)
	{
		unsigned char c = (unsigned char) *src;

		if (c == '"' || c == '\\')
		{
			if (o + 3 >= dstlen)
				break;
			dst[o++] = '\\';
			dst[o++] = (char) c;
		}
		else if (c < 0x20)
			dst[o++] = ' ';
		else
			dst[o++] = (char) c;
	}
	dst[o++] = '"';
	dst[o] = '\0';
}

static bool
trace_compute_final_locked(uint32 phase)
{
	bool		final = false;

	if (trace->auto_mode)
	{
		if (phase == TRACE_DRAINING || phase == TRACE_FINALIZED)
		{
			final = true;
			for (int i = 0; i < TRACE_SLOTS; ++i)
				if (trace->slots[i].in_use)
					final = false;
			for (int i = 0; i < TRACE_LAUNCHES; ++i)
				if (trace->launches[i].in_use && !trace->launches[i].exited)
					final = false;
		}
	}
	else if (phase >= TRACE_DRAINING)
	{
		final = true;
		for (uint32 i = 0; i < trace->expected; ++i)
			if (i < trace->enrolled && pg_atomic_read_u32(&trace->slots[i].sealed) == 0)
				final = false;
		for (uint32 i = 0; i < trace->launch_count; ++i)
			if (!trace->launches[i].exited)
				final = false;
	}
	return final;
}

static void
trace_record_meta_overflow(void)
{
	SpinLockAcquire(&trace->enroll_lock);
	if (trace->total_overflows < PG_UINT32_MAX)
		trace->total_overflows++;
	SpinLockRelease(&trace->enroll_lock);
}

static bool
trace_write_capture_meta(const char *dir)
{
	char		dir_copy[MAXPGPATH];
	char		tmp[MAXPGPATH + 64];
	char		final_path[MAXPGPATH + 64];
	char		buf[4096];
	char		uuid_str[37];
	char		db_raw[NAMEDATALEN];
	char		db_esc[NAMEDATALEN * 2 + 4];
	char		val_esc[140];
	pg_uuid_t	cap_id;
	bool		auto_mode;
	bool		compact;
	bool		predictive;
	bool		is_final;
	bool		truncated = false;
	uint32		phase;
	uint32		refused_workers;
	uint32		total_overflows;
	uint32		total_sealed;
	uint32		generation_losses;
	uint32		producers_enrolled;
	uint64		total_events;
	uint64		total_bytes;
	uint64		opened_ns;
	uint64		stopped_ns;
	size_t		pos = 0;
	int			dir_fd;
	int			n1;
	int			n2;
	bool		ok;

	if (!dir || !dir[0])
		return false;
	strlcpy(dir_copy, dir, sizeof(dir_copy));
	if (pg_mkdir_p(dir_copy, 0700) != 0 && errno != EEXIST)
	{
		trace_record_meta_overflow();
		return false;
	}
	dir_fd = open(dir, O_RDONLY | O_DIRECTORY);
	if (dir_fd < 0)
	{
		trace_record_meta_overflow();
		return false;
	}
	while (flock(dir_fd, LOCK_EX) != 0)
	{
		if (errno != EINTR)
		{
			close(dir_fd);
			trace_record_meta_overflow();
			return false;
		}
	}

	SpinLockAcquire(&trace->enroll_lock);
	cap_id = trace->capture_id;
	auto_mode = trace->auto_mode;
	compact = trace->compact;
	predictive = trace->predictive;
	strlcpy(db_raw, trace->auto_join_database, sizeof(db_raw));
	opened_ns = trace->origin;
	stopped_ns = trace->stopped_ns;
	phase = pg_atomic_read_u32(&trace->phase);
	is_final = trace_compute_final_locked(phase);
	refused_workers = trace->refused_workers;
	total_overflows = trace->total_overflows;
	total_sealed = trace->total_sealed;
	total_events = trace->total_events;
	total_bytes = trace->total_bytes;
	generation_losses = trace->generation_losses;
	producers_enrolled = auto_mode ? (trace->next_producer_id > 0 ? trace->next_producer_id - 1 : 0) : trace->enrolled;
	SpinLockRelease(&trace->enroll_lock);

	trace_format_uuid(&cap_id, uuid_str);
	trace_json_escape_buf(db_esc, sizeof(db_esc), db_raw);
	trace_buf_append(buf, sizeof(buf), &pos, &truncated,
					 "{\n"
					 "  \"format\": \"PGTRC002\",\n"
					 "  \"wire_version\": \"2.5\",\n"
					 "  \"capture_id\": \"%s\",\n"
					 "  \"streaming\": true,\n"
					 "  \"auto_mode\": %s,\n"
					 "  \"compact\": %s,\n"
					 "  \"predictive\": %s,\n"
					 "  \"final\": %s,\n"
					 "  \"phase\": %u,\n"
					 "  \"auto_join_database\": %s,\n"
					 "  \"opened_ns\": " UINT64_FORMAT ",\n"
					 "  \"stopped_ns\": " UINT64_FORMAT ",\n"
					 "  \"block_size\": %d,\n"
					 "  \"shared_buffers\": %d,\n"
					 "  \"producers_enrolled\": %u,\n"
					 "  \"total_sealed\": %u,\n"
					 "  \"total_events\": " UINT64_FORMAT ",\n"
					 "  \"total_bytes\": " UINT64_FORMAT ",\n"
					 "  \"refused_workers\": %u,\n"
					 "  \"total_overflows\": %u,\n"
					 "  \"generation_losses\": %u,\n"
					 "  \"settings\": {",
					 uuid_str,
					 auto_mode ? "true" : "false",
					 compact ? "true" : "false",
					 predictive ? "true" : "false",
					 is_final ? "true" : "false",
					 phase,
					 db_esc,
					 opened_ns,
					 stopped_ns,
					 BLCKSZ,
					 NBuffers,
					 producers_enrolled,
					 total_sealed,
					 total_events,
					 total_bytes,
					 refused_workers,
					 total_overflows,
					 generation_losses);
	for (int i = 0; i < lengthof(trace_settings); ++i)
	{
		const char *val = GetConfigOption(trace_settings[i], false, false);

		trace_json_escape_buf(val_esc, sizeof(val_esc), val ? val : "");
		trace_buf_append(buf, sizeof(buf), &pos, &truncated, "%s\"%s\": %s",
						 i ? ", " : "", trace_settings[i], val_esc);
	}
	trace_buf_append(buf, sizeof(buf), &pos, &truncated, "}\n}\n");
	n1 = snprintf(tmp, sizeof(tmp), "%s/capture.json.tmp.%d", dir, MyProcPid);
	n2 = snprintf(final_path, sizeof(final_path), "%s/capture.json", dir);
	if (truncated || n1 < 0 || (size_t) n1 >= sizeof(tmp) ||
		n2 < 0 || (size_t) n2 >= sizeof(final_path))
		ok = false;
	else
		ok = trace_write_atomic_file(tmp, final_path, buf, pos);
	if (!ok)
		trace_record_meta_overflow();
	flock(dir_fd, LOCK_UN);
	close(dir_fd);
	return ok;
}

static void
trace_postmaster_shutdown(int code, Datum arg)
{
	uint32		phase;
	char		dir_copy[MAXPGPATH];
	bool		should_write = false;

	if (code != 0 || IsUnderPostmaster || !trace)
		return;
	dir_copy[0] = '\0';
	SpinLockAcquire(&trace->enroll_lock);
	phase = pg_atomic_read_u32(&trace->phase);
	if (trace->streaming && trace->auto_mode &&
		(phase == TRACE_OPEN || phase == TRACE_DRAINING))
	{
		if (phase == TRACE_OPEN)
		{
			trace->stopped_ns = trace_now();
			pg_atomic_write_u32(&trace->phase, TRACE_DRAINING);
			phase = TRACE_DRAINING;
		}
		if (trace_compute_final_locked(phase))
			pg_atomic_write_u32(&trace->phase, TRACE_FINALIZED);
		strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
		should_write = dir_copy[0] != '\0';
	}
	SpinLockRelease(&trace->enroll_lock);
	if (should_write)
		trace_write_capture_meta(dir_copy);
}

static bool
trace_write_producer_meta(const TraceSlot *snap, const char *dir,
						  const pg_uuid_t *cap_id, uint64 opened_ns)
{
	char		tmp[MAXPGPATH + 64];
	char		final_path[MAXPGPATH + 64];
	char		buf[4096];
	char		uuid_str[37];
	char		app_esc[NAMEDATALEN * 2 + 4];
	char		val_esc[140];
	size_t		pos = 0;
	bool		truncated = false;
	int			n1;
	int			n2;
	uint64		total_bytes = snap->flushed_bytes + snap->used;

	trace_format_uuid(cap_id, uuid_str);
	trace_json_escape_buf(app_esc, sizeof(app_esc), snap->application_name);
	trace_buf_append(buf, sizeof(buf), &pos, &truncated,
					 "{\"capture_id\":\"%s\",\"id\":%u,\"file\":\"producer-%u.trace\","
					 "\"pid\":%d,\"proc_number\":%d,\"temp_backend\":%d,\"db\":%u,"
					 "\"backend_type\":%d,\"session_start\":" INT64_FORMAT ","
					 "\"application_name\":%s,"
					 "\"launch\":%u,\"opened_ns\":" UINT64_FORMAT ","
					 "\"joined_ns\":" UINT64_FORMAT ",\"sealed_ns\":" UINT64_FORMAT ","
					 "\"seal_code\":%d,\"bytes\":" UINT64_FORMAT ",\"flushes\":%u,"
					 "\"events\":" UINT64_FORMAT ",\"overflow\":%s,"
					 "\"settings_complete\":%s,\"settings_stable\":%s,"
					 "\"start_pins\":" UINT64_FORMAT ",\"end_pins\":" UINT64_FORMAT ","
					 "\"start_streams\":%d,\"end_streams\":%d,\"settings\":{",
					 uuid_str, snap->producer_id, snap->producer_id,
					 snap->pid, snap->proc_number, snap->temp_backend, snap->db,
					 snap->backend_type, snap->session_start,
					 app_esc,
					 snap->launch, opened_ns,
					 snap->joined_ns, snap->sealed_ns,
					 snap->seal_code, total_bytes, snap->flushes,
					 snap->sequence, snap->overflow ? "true" : "false",
					 snap->settings_complete ? "true" : "false",
					 snap->settings_stable ? "true" : "false",
					 snap->start_pins, snap->end_pins,
					 snap->start_streams, snap->end_streams);
	for (int i = 0; i < lengthof(trace_settings); ++i)
	{
		trace_json_escape_buf(val_esc, sizeof(val_esc), snap->settings[i]);
		trace_buf_append(buf, sizeof(buf), &pos, &truncated, "%s\"%s\":%s",
						 i ? "," : "", trace_settings[i], val_esc);
	}
	trace_buf_append(buf, sizeof(buf), &pos, &truncated, "}}\n");
	n1 = snprintf(tmp, sizeof(tmp), "%s/producer-%u.meta.json.tmp.%d",
				  dir, snap->producer_id, MyProcPid);
	n2 = snprintf(final_path, sizeof(final_path), "%s/producer-%u.meta.json",
				  dir, snap->producer_id);
	if (truncated || n1 < 0 || (size_t) n1 >= sizeof(tmp) ||
		n2 < 0 || (size_t) n2 >= sizeof(final_path))
		return false;
	return trace_write_atomic_file(tmp, final_path, buf, pos);
}

/*
 * A shared mapping lock can cover PIN serialization, never a streaming
 * write. Reserve space before acquiring that lock for PIN and diagnostics.
 */
static void
trace_reserve_pin_space(void)
{
	if (producer_streaming && !producer->overflow &&
		trace->byte_limit - producer->used < 256)
		(void) trace_flush_buffer();
}

/*
 * Reserve an observation time across producers. A preempted writer must
 * not publish an earlier time than a producer that already recorded.
 */
static uint64
trace_event_time(void)
{
	uint64 observed = trace_now() - trace->origin;
	uint64 previous = pg_atomic_read_u64(&trace->last_event_ns);
	uint64 next;

	do
	{
		next = Max(observed, previous + 1);
	} while (!pg_atomic_compare_exchange_u64(&trace->last_event_ns, &previous, next));

	return next;
}

static uint64
trace_record(Exp37Kind kind, uint32 context, const uint64 *fields, uint8 count)
{
	uint32 length = TRACE_RECORD_BYTES;
	const char *widths;
	uint32 phase = pg_atomic_read_membarrier_u32(&trace->phase);
	uint64 sequence;
	char *dst;
	int scan_slot = -1;
	int found = -1;

	if (producer_predictive && count >= 2 &&
		(kind == EXP37_END || kind == EXP37_PROGRESS || kind == EXP37_RESCAN))
	{
		for (int i = 0; i < TRACE_ACTIVE_SCANS; ++i)
			if (active_scans[i].owner && active_scans[i].scan == fields[0] &&
				(active_scans[i].cycle == fields[1] ||
				 (kind == EXP37_RESCAN && active_scans[i].is_index &&
				  fields[1] > 0 && active_scans[i].cycle == fields[1] - 1)))
			{ found = i; break; }
	}

	if (producer->overflow || phase < TRACE_OPEN || phase == TRACE_FINALIZED ||
		(phase == TRACE_DRAINING && !trace_allowed_while_draining(kind, fields, count) &&
		 !(producer_predictive && kind == EXP37_RESCAN && found >= 0 &&
		   active_scans[found].is_index)))
		return 0;

	if (producer_compact && !trace_compact_allows(kind))
		return 0;

	if (producer_predictive && ((kind == EXP37_END && found < 0) ||
		(kind == EXP37_PROGRESS && count == 6 &&
		 (fields[2] == 2 || fields[2] == 4) && found < 0)))
		return 0;

	if (producer_predictive && (kind == EXP37_SCAN_BEGIN || kind == EXP37_FLOW))
	{
		for (int i = 0; i < TRACE_ACTIVE_SCANS; ++i)
			if (!active_scans[i].owner) { scan_slot = i; break; }
		if (scan_slot < 0 || CurrentResourceOwner == NULL)
		{
			producer->overflow = true;
			return 0;
		}
	}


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
		if (producer_streaming)
		{
			if (!trace_flush_buffer() || length > trace->byte_limit - producer->used)
				return 0;
		}
		else
		{
			producer->overflow = true;
			return 0;
		}
	}

	dst = trace->bytes[producer_index] + producer->used;
	sequence = ++producer->sequence;
	write_word(&dst, kind, 2);
	write_word(&dst, 0, 2);
	write_word(&dst, length, 4);
	write_word(&dst, sequence, 8);
	write_word(&dst, trace_event_time(), 8);
	write_word(&dst, context, 4);
	write_word(&dst, exp37_transaction, 8);
	write_word(&dst, GetCurrentSubTransactionId(), 4);
	for (int i = 0; i < count; ++i)
		write_word(&dst, fields[i], widths[i] - '0');
	producer->used += length;
	if (scan_slot >= 0)
	{
		active_scans[scan_slot].owner = CurrentResourceOwner;
		active_scans[scan_slot].scan = fields[0];
		active_scans[scan_slot].cycle = fields[1];
		active_scans[scan_slot].is_index = kind == EXP37_FLOW;
	}
	else if (producer_predictive && kind == EXP37_END && found >= 0)
		active_scans[found].owner = NULL;
	else if (producer_predictive && kind == EXP37_RESCAN && found >= 0 &&
			 active_scans[found].is_index)
		active_scans[found].cycle = fields[1];
	return sequence;
}

static void
trace_seal(int code, Datum arg)
{
	if (producer == NULL)
		return;

	for (int i = 0; i < TRACE_ACTIVE_SCANS; ++i)
	{
		if (active_scans[i].owner)
			producer->overflow = true;
		active_scans[i].owner = NULL;
	}
	UnregisterResourceReleaseCallback(trace_release_scans, NULL);

	exp37_record_hook = NULL;
	exp37_pin_space_hook = NULL;
	if (application_name && application_name[0])
		strlcpy(producer->application_name, application_name,
				sizeof(producer->application_name));
	producer->settings_stable = true;
	for (int i = 0; i < lengthof(trace_settings); ++i)
		if (strcmp(producer->settings[i], GetConfigOption(trace_settings[i], false, false)) != 0)
			producer->settings_stable = false;
	producer->seal_code = code;
	producer->sealed_ns = trace_now();
	producer->end_pins = Exp37NativePinBalance();
	producer->end_streams = Exp37StreamSlotsUsed();
	if (producer_streaming)
	{
		TraceSlot	snap;
		pg_uuid_t	cap_id;
		uint64		opened_ns;
		char		dir_copy[MAXPGPATH];

		strlcpy(dir_copy, producer_output_dir, sizeof(dir_copy));
		if (producer_fd >= 0)
		{
			if (!producer->overflow && producer->used > 0)
				trace_flush_buffer();
			if (fsync(producer_fd) != 0)
				producer->overflow = true;
			if (close(producer_fd) != 0)
				producer->overflow = true;
			producer_fd = -1;
		}
		else
		{
			producer->overflow = true;
		}
		snap = *producer;
		cap_id = trace->capture_id;
		opened_ns = trace->origin;
		if (!trace_write_producer_meta(&snap, dir_copy, &cap_id, opened_ns))
			producer->overflow = true;
		SpinLockAcquire(&trace->enroll_lock);
		trace->total_sealed++;
		trace->total_events += producer->sequence;
		trace->total_bytes += producer->flushed_bytes + producer->used;
		if (producer->overflow && trace->total_overflows < PG_UINT32_MAX)
			trace->total_overflows++;
		if (trace->auto_mode)
			producer->in_use = false;
		pg_write_barrier();
		pg_atomic_write_u32(&producer->sealed, 1);
		SpinLockRelease(&trace->enroll_lock);
		trace_write_capture_meta(dir_copy);
	}
	else
	{
		pg_write_barrier();
		pg_atomic_write_u32(&producer->sealed, 1);
	}
	producer = NULL;
	producer_index = -1;
	producer_streaming = false;
	producer_compact = false;
	producer_predictive = false;
	producer_output_dir[0] = '\0';
	exp37_producer = 0;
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
	trace->auto_mode = false;
	trace->compact = guc_compact;
	trace->predictive = guc_predictive;
	trace->next_producer_id = 1;
	trace->next_launch_id = 1;
	trace->auto_join_database[0] = '\0';
	if (guc_output_dir && guc_output_dir[0])
	{
		trace->streaming = true;
		strlcpy(trace->output_dir, guc_output_dir, sizeof(trace->output_dir));
	}
	else
	{
		trace->streaming = false;
		trace->output_dir[0] = '\0';
	}
	pg_write_barrier();
	pg_atomic_write_u32(&trace->phase, TRACE_PREPARED);
	SpinLockRelease(&trace->enroll_lock);
	PG_RETURN_VOID();
}

/* With enrollment locked, construct and publish one process-owned segment. */
static bool
trace_allocate_slot(void)
{
	char *dst;
	uint32 pid_id;

	if (trace->auto_mode)
	{
		int found = -1;

		for (int i = 0; i < TRACE_SLOTS; ++i)
		{
			if (!trace->slots[i].in_use)
			{
				found = i;
				break;
			}
		}
		if (found < 0)
			return false;
		producer_index = found;
		producer = &trace->slots[producer_index];
		memset(producer, 0, sizeof(*producer));
		pg_atomic_init_u32(&producer->sealed, 0);
		pid_id = trace->next_producer_id++;
	}
	else
	{
		producer_index = trace->enrolled;
		producer = &trace->slots[producer_index];
		pid_id = producer_index + 1;
		trace->enrolled++;
	}
	producer->in_use = true;
	producer->producer_id = pid_id;
	producer->pid = MyProcPid;
	producer->proc_number = MyProcNumber;
	producer->temp_backend = ProcNumberForTempRelations();
	producer->db = MyDatabaseId;
	producer->backend_type = MyBackendType;
	producer->session_start = MyStartTimestamp;
	producer->joined_ns = trace_now();
	producer->used = TRACE_HEADER_BYTES;
	producer->flushed_bytes = 0;
	producer->flushes = 0;
	producer->sequence = 0;
	producer->overflow = false;
	dst = trace->bytes[producer_index];
	memcpy(dst, "PGTRC002", 8);
	dst += 8;
	write_word(&dst, 2, 2);
	write_word(&dst, 5, 2);
	write_word(&dst, 0x01020304, 4);
	write_word(&dst, TRACE_HEADER_BYTES, 4);
	memcpy(dst, trace->capture_id.data, UUID_LEN);
	dst += UUID_LEN;
	write_word(&dst, pid_id, 4);
	write_word(&dst, 0, 4);
	return true;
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
	strlcpy(producer->application_name, application_name ? application_name : "",
			sizeof(producer->application_name));
	producer->start_pins = Exp37NativePinBalance();
	producer->start_streams = Exp37StreamSlotsUsed();
	producer_compact = trace->compact;
	producer_predictive = trace->predictive;
	if (producer_output_dir[0])
	{
		producer_streaming = true;
		trace_open_stream_file();
	}
	on_shmem_exit(trace_seal, 0);
	exp37_producer = producer->producer_id;
	exp37_transaction = GetCurrentTransactionNestLevel() > 0 ? 1 : 0;
	RegisterResourceReleaseCallback(trace_release_scans, NULL);
	RegisterXactCallback(trace_xact, NULL);
	RegisterSubXactCallback(trace_subxact, NULL);
	exp37_record_hook = trace_record;
	exp37_pin_space_hook = trace_reserve_pin_space;
}

static void
trace_maybe_auto_join(void)
{
	char	   *dbname;
	char		local_dir[MAXPGPATH];
	char		local_db[NAMEDATALEN];
	pg_uuid_t	local_uuid;
	bool		have_uuid = false;
	bool		wrote_capture = false;
	bool		slot_overflow = false;
	bool		enrolled = false;

	if (producer != NULL || producer_index >= 0 || auto_join_attempted)
		return;
	if (!trace || !guc_output_dir || !guc_output_dir[0] ||
		!guc_auto_join_database || !guc_auto_join_database[0])
		return;
	if (MyBackendType != B_BACKEND || MyDatabaseId == InvalidOid || !IsTransactionState())
		return;
	strlcpy(local_dir, guc_output_dir, sizeof(local_dir));
	strlcpy(local_db, guc_auto_join_database, sizeof(local_db));
	dbname = get_database_name(MyDatabaseId);
	if (!dbname || strcmp(dbname, local_db) != 0)
	{
		if (dbname)
			pfree(dbname);
		auto_join_attempted = true;
		return;
	}
	pfree(dbname);
	auto_join_attempted = true;

	if (pg_atomic_read_u32(&trace->phase) == TRACE_EMPTY &&
		pg_strong_random(local_uuid.data, UUID_LEN))
	{
		unsigned char *d = (unsigned char *) local_uuid.data;

		d[6] = (d[6] & 0x0f) | 0x40;
		d[8] = (d[8] & 0x3f) | 0x80;
		have_uuid = true;
	}

	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) == TRACE_EMPTY && have_uuid)
	{
		trace->capture_id = local_uuid;
		trace->expected = TRACE_SLOTS;
		trace->expected_clients = TRACE_SLOTS;
		trace->byte_limit = TRACE_SLOT_BYTES;
		trace->streaming = true;
		trace->auto_mode = true;
		trace->compact = guc_compact;
		trace->predictive = guc_predictive;
		trace->next_producer_id = 1;
		trace->next_launch_id = 1;
		strlcpy(trace->output_dir, local_dir, sizeof(trace->output_dir));
		strlcpy(trace->auto_join_database, local_db, sizeof(trace->auto_join_database));
		trace->origin = trace_now();
		pg_atomic_write_u64(&trace->last_event_ns, 0);
		pg_write_barrier();
		pg_atomic_write_u32(&trace->phase, TRACE_OPEN);
		wrote_capture = true;
	}
	if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN &&
		trace->streaming && trace->auto_mode)
	{
		strlcpy(local_dir, trace->output_dir, sizeof(local_dir));
		if (trace_allocate_slot())
		{
			strlcpy(producer_output_dir, trace->output_dir, sizeof(producer_output_dir));
			enrolled = true;
		}
		else
		{
			if (trace->total_overflows < PG_UINT32_MAX)
				trace->total_overflows++;
			slot_overflow = true;
		}
	}
	SpinLockRelease(&trace->enroll_lock);

	if (wrote_capture || slot_overflow)
		trace_write_capture_meta(local_dir);
	if (enrolled)
		trace_activate_slot();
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
	if (trace->streaming)
		strlcpy(producer_output_dir, trace->output_dir, sizeof(producer_output_dir));
	else
		producer_output_dir[0] = '\0';
	SpinLockRelease(&trace->enroll_lock);

	trace_activate_slot();
	PG_RETURN_INT32(producer->producer_id);
}

static void
trace_refuse_worker(void)
{
	if (trace->refused_workers < PG_UINT32_MAX)
		trace->refused_workers++;
}

static TraceLaunch *
trace_find_launch(uint32 launch_id)
{
	if (launch_id == 0)
		return NULL;
	if (trace->auto_mode)
	{
		for (int i = 0; i < TRACE_LAUNCHES; ++i)
		{
			if (trace->launches[i].in_use && trace->launches[i].launch_id == launch_id)
				return &trace->launches[i];
		}
		return NULL;
	}
	if (launch_id <= trace->launch_count)
		return &trace->launches[launch_id - 1];
	return NULL;
}

static uint32
trace_reserve_parallel(int worker_number, int node, uint32 cycle)
{
	uint32		launch = 0;
	bool		refused = false;
	bool		streaming = false;
	char		dir_copy[MAXPGPATH];

	if (!producer)
		return 0;
	dir_copy[0] = '\0';
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN)
	{
		TraceLaunch *entry = NULL;

		if (trace->auto_mode)
		{
			int found = -1;

			for (int i = 0; i < TRACE_LAUNCHES; ++i)
			{
				if (!trace->launches[i].in_use || trace->launches[i].exited)
				{
					found = i;
					break;
				}
			}
			if (found >= 0)
			{
				uint32 id = trace->next_launch_id++;

				if (id == 0)
					id = trace->next_launch_id++;
				entry = &trace->launches[found];
				memset(entry, 0, sizeof(*entry));
				entry->in_use = true;
				entry->launch_id = id;
				if ((uint32) (found + 1) > trace->launch_count)
					trace->launch_count = (uint32) (found + 1);
				launch = id;
			}
		}
		else if (trace->launch_count < lengthof(trace->launches))
		{
			entry = &trace->launches[trace->launch_count++];
			memset(entry, 0, sizeof(*entry));
			entry->in_use = true;
			entry->launch_id = trace->launch_count;
			launch = entry->launch_id;
		}
		if (entry)
		{
			entry->leader = producer->producer_id;
			entry->worker_number = worker_number;
			entry->node = node;
			entry->cycle = cycle;
			entry->context = exp37_context;
		}
		else
		{
			trace_refuse_worker();
			refused = true;
			streaming = trace->streaming;
			if (streaming)
				strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
		}
	}
	else if (pg_atomic_read_u32(&trace->phase) >= TRACE_OPEN)
	{
		trace_refuse_worker();
		refused = true;
		streaming = trace->streaming;
		if (streaming)
			strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
	}
	SpinLockRelease(&trace->enroll_lock);
	if (refused && streaming && dir_copy[0])
		trace_write_capture_meta(dir_copy);
	return launch;
}

static void
trace_parallel_result(uint32 launch, bool registered, bool exited)
{
	TraceLaunch *entry;

	if (!trace || launch == 0)
		return;
	SpinLockAcquire(&trace->enroll_lock);
	entry = trace_find_launch(launch);
	if (entry)
	{
		entry->registered = registered;
		entry->exited = exited;
	}
	SpinLockRelease(&trace->enroll_lock);
}

static void
trace_join_parallel(uint32 launch, int leader_pid, int worker_number)
{
	uint32		leader = 0;
	bool		refused = false;
	bool		streaming = false;
	char		dir_copy[MAXPGPATH];
	TraceLaunch *entry;

	if (!trace || producer_index >= 0)
		return;
	dir_copy[0] = '\0';

	SpinLockAcquire(&trace->enroll_lock);
	entry = trace_find_launch(launch);
	if (entry)
	{
		bool leader_ok = false;

		leader = entry->leader;
		if (trace->auto_mode)
		{
			for (int i = 0; i < TRACE_SLOTS; ++i)
				if (trace->slots[i].in_use &&
					trace->slots[i].producer_id == leader &&
					trace->slots[i].pid == leader_pid)
					leader_ok = true;
		}
		else if (leader >= 1 && leader <= TRACE_SLOTS)
			leader_ok = (trace->slots[leader - 1].pid == leader_pid);

		if (pg_atomic_read_u32(&trace->phase) == TRACE_OPEN &&
			(trace->auto_mode || trace->enrolled < trace->expected) &&
			entry->in_use && !entry->exited && !entry->producer &&
			entry->worker_number == worker_number && leader_ok &&
			trace_allocate_slot())
		{
			producer->launch = launch;
			entry->producer = producer->producer_id;
			if (trace->streaming)
				strlcpy(producer_output_dir, trace->output_dir, sizeof(producer_output_dir));
			else
				producer_output_dir[0] = '\0';
		}
		else
		{
			trace_refuse_worker();
			refused = true;
			streaming = trace->streaming;
			if (streaming)
				strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
		}
	}
	else
	{
		trace_refuse_worker();
		refused = true;
		streaming = trace->streaming;
		if (streaming)
			strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
	}
	SpinLockRelease(&trace->enroll_lock);
	if (refused && streaming && dir_copy[0])
		trace_write_capture_meta(dir_copy);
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
	pg_atomic_write_u64(&trace->last_event_ns, 0);
	pg_write_barrier();
	pg_atomic_write_u32(&trace->phase, TRACE_OPEN);
	SpinLockRelease(&trace->enroll_lock);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(exp37_trace_stop);
Datum
exp37_trace_stop(PG_FUNCTION_ARGS)
{
	uint64		now;
	bool		streaming = false;
	char		dir_copy[MAXPGPATH];

	trace_admin();
	now = trace_now();
	dir_copy[0] = '\0';
	SpinLockAcquire(&trace->enroll_lock);
	if (pg_atomic_read_u32(&trace->phase) != TRACE_OPEN)
	{
		SpinLockRelease(&trace->enroll_lock);
		elog(ERROR, "EXP-37 capture is not open");
	}
	trace->stopped_ns = now;
	pg_atomic_write_u32(&trace->phase, TRACE_DRAINING);
	streaming = trace->streaming;
	if (streaming)
		strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
	SpinLockRelease(&trace->enroll_lock);
	if (streaming && dir_copy[0])
		trace_write_capture_meta(dir_copy);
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
	TraceSlot  *slots;
	pg_uuid_t	cap_id;
	char		dir_copy[MAXPGPATH];
	uint32		expected;
	uint32		expected_clients;
	uint32		launch_count;
	uint32		refused_workers;
	uint32		enrolled;
	uint32		generations;
	uint32		generation_losses;
	uint32		total_sealed;
	uint32		total_overflows;
	uint64		total_events;
	uint64		total_bytes;
	uint64		opened_ns;
	uint64		stopped_ns;
	bool		streaming;
	bool		auto_mode;
	bool		compact;
	bool		predictive;
	bool		sealed[TRACE_SLOTS] = {false};
	bool		final;
	bool		emitted_launch = false;
	bool		emitted_slot = false;
	uint32		phase;

	trace_admin();
	slots = palloc0(sizeof(TraceSlot) * TRACE_SLOTS);
	dir_copy[0] = '\0';
	SpinLockAcquire(&trace->enroll_lock);
	phase = pg_atomic_read_u32(&trace->phase);
	if (phase < TRACE_DRAINING && !(trace->streaming && trace->auto_mode && phase == TRACE_OPEN))
	{
		SpinLockRelease(&trace->enroll_lock);
		pfree(slots);
		elog(ERROR, "EXP-37 capture has not stopped");
	}
	cap_id = trace->capture_id;
	expected = trace->expected;
	expected_clients = trace->expected_clients;
	enrolled = trace->enrolled;
	streaming = trace->streaming;
	auto_mode = trace->auto_mode;
	compact = trace->compact;
	predictive = trace->predictive;
	total_sealed = trace->total_sealed;
	total_overflows = trace->total_overflows;
	total_events = trace->total_events;
	total_bytes = trace->total_bytes;
	opened_ns = trace->origin;
	stopped_ns = trace->stopped_ns;
	generations = pg_atomic_read_u32(&trace->generation_count);
	generation_losses = trace->generation_losses;
	launch_count = trace->launch_count;
	refused_workers = trace->refused_workers;
	if (streaming)
		strlcpy(dir_copy, trace->output_dir, sizeof(dir_copy));
	memcpy(launches, trace->launches, sizeof(launches));
	for (int i = 0; i < TRACE_SLOTS; ++i)
	{
		sealed[i] = pg_atomic_read_u32(&trace->slots[i].sealed) != 0;
		slots[i] = trace->slots[i];
	}
	final = trace_compute_final_locked(phase);
	if (final && phase == TRACE_DRAINING)
	{
		pg_atomic_write_u32(&trace->phase, TRACE_FINALIZED);
		phase = TRACE_FINALIZED;
	}
	SpinLockRelease(&trace->enroll_lock);

	if (streaming && dir_copy[0])
		trace_write_capture_meta(dir_copy);

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"capture_id\":\"%s\",\"reserved_bytes\":%zu,\"expected\":%u,"
					 "\"expected_clients\":%u,\"enrolled\":%u,\"final\":%s,\"phase\":%u,"
					 "\"streaming\":%s,\"auto_mode\":%s,\"compact\":%s,\"predictive\":%s,"
					 "\"total_sealed\":%u,\"total_overflows\":%u,"
					 "\"total_events\":" UINT64_FORMAT ",\"total_bytes\":" UINT64_FORMAT ","
					 "\"opened_ns\":" UINT64_FORMAT ",\"stopped_ns\":" UINT64_FORMAT
					 ",\"block_size\":%d,\"shared_buffers\":%d,"
					 "\"refused_workers\":%u,\"launches\":[",
					 DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&cap_id))),
					 sizeof(TraceShared), expected, expected_clients,
					 enrolled, final ? "true" : "false", phase,
					 streaming ? "true" : "false",
					 auto_mode ? "true" : "false",
					 compact ? "true" : "false",
					 predictive ? "true" : "false",
					 total_sealed, total_overflows,
					 total_events, total_bytes,
					 opened_ns, stopped_ns,
					 BLCKSZ, NBuffers, refused_workers);
	for (uint32 i = 0; i < (auto_mode ? TRACE_LAUNCHES : launch_count); i++)
	{
		TraceLaunch *entry = &launches[i];

		if (auto_mode && !entry->in_use)
			continue;
		appendStringInfo(&buf, "%s{\"id\":%u,\"leader\":%u,\"number\":%d,"
						 "\"registered\":%s,\"exited\":%s,\"producer\":%u,"
						 "\"node\":%d,\"cycle\":%u,\"context\":%u}",
						 emitted_launch ? "," : "",
						 entry->launch_id ? entry->launch_id : (i + 1),
						 entry->leader, entry->worker_number,
						 entry->registered ? "true" : "false",
						 entry->exited ? "true" : "false", entry->producer,
						 entry->node, entry->cycle, entry->context);
		emitted_launch = true;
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
	for (uint32 i = 0; i < (auto_mode ? TRACE_SLOTS : expected); ++i)
	{
		TraceSlot *slot = &slots[i];
		bool is_sealed = sealed[i];
		uint32 slot_id;

		if (auto_mode && slot->producer_id == 0)
			continue;
		slot_id = slot->producer_id ? slot->producer_id : (i + 1);
		if (emitted_slot)
			appendStringInfoChar(&buf, ',');
		appendStringInfo(&buf, "{\"id\":%u,\"sealed\":%s", slot_id,
						 is_sealed ? "true" : "false");
		if (auto_mode)
			appendStringInfo(&buf, ",\"in_use\":%s", slot->in_use ? "true" : "false");
		if (auto_mode || i < enrolled)
			appendStringInfo(&buf, ",\"pid\":%d,\"launch\":%u,\"joined_ns\":" UINT64_FORMAT,
							 slot->pid, slot->launch, slot->joined_ns);
		if (is_sealed)
		{
			appendStringInfo(&buf, ",\"proc_number\":%d,\"temp_backend\":%d,\"db\":%u,"
							 "\"backend_type\":%d,\"session_start\":" INT64_FORMAT
							 ",\"application_name\":",
							 slot->proc_number, slot->temp_backend, slot->db,
							 slot->backend_type, slot->session_start);
			escape_json(&buf, slot->application_name);
			appendStringInfoString(&buf, ",\"settings\":{");
			for (int setting = 0; setting < lengthof(trace_settings); ++setting)
			{
				appendStringInfo(&buf, "%s\"%s\":", setting ? "," : "", trace_settings[setting]);
				escape_json(&buf, slot->settings[setting]);
			}
			appendStringInfo(&buf, "},\"settings_complete\":%s,\"settings_stable\":%s",
							 slot->settings_complete ? "true" : "false",
							 slot->settings_stable ? "true" : "false");
			appendStringInfo(&buf, ",\"bytes\":" UINT64_FORMAT ",\"flushes\":%u,\"events\":" UINT64_FORMAT
							 ",\"overflow\":%s,\"seal_code\":%d,\"sealed_ns\":" UINT64_FORMAT
							 ",\"start_pins\":" UINT64_FORMAT ",\"end_pins\":" UINT64_FORMAT
							 ",\"start_streams\":%d,\"end_streams\":%d",
							 slot->flushed_bytes + slot->used, slot->flushes, slot->sequence,
							 slot->overflow ? "true" : "false",
							 slot->seal_code, slot->sealed_ns, slot->start_pins, slot->end_pins,
							 slot->start_streams, slot->end_streams);
		}
		appendStringInfoChar(&buf, '}');
		emitted_slot = true;
	}
	appendStringInfoString(&buf, "]}");
	pfree(slots);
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

/* A controlled live pin for concurrent and cancellation regression tests. */
PG_FUNCTION_INFO_V1(exp39_trace_hold);
Datum
exp39_trace_hold(PG_FUNCTION_ARGS)
{
	Oid oid = PG_GETARG_OID(0);
	int32 block = PG_GETARG_INT32(1);
	int32 milliseconds = PG_GETARG_INT32(2);
	Relation rel;
	Buffer buffer;

	trace_admin();
	if (block < 0 || milliseconds < 0 || milliseconds > 30000)
		elog(ERROR, "invalid EXP-39 pin probe arguments");
	rel = table_open(oid, AccessShareLock);
	if ((BlockNumber) block >= RelationGetNumberOfBlocks(rel))
		elog(ERROR, "EXP-39 pin probe block is outside relation");
	buffer = ReadBuffer(rel, block);
	DirectFunctionCall1(pg_sleep, Float8GetDatum(milliseconds / 1000.0));
	ReleaseBuffer(buffer);
	table_close(rel, AccessShareLock);
	PG_RETURN_VOID();
}

/* A one-slot native bulk-read ring for the release-order isolation test. */
PG_FUNCTION_INFO_V1(exp39_trace_ring_probe);
Datum
exp39_trace_ring_probe(PG_FUNCTION_ARGS)
{
	Oid oid = PG_GETARG_OID(0);
	int mode = PG_GETARG_INT32(1);
	Relation rel;
	BufferAccessStrategy strategy;
	Buffer first;
	Buffer second = InvalidBuffer;

	trace_admin();
	rel = table_open(oid, AccessShareLock);
	strategy = GetAccessStrategyWithSize(BAS_BULKREAD, BLCKSZ / 1024);
	first = ReadBufferExtended(rel, MAIN_FORKNUM, 7, RBM_NORMAL, strategy);
	if (mode)
		INJECTION_POINT("exp39-holder-pinned", NULL);
	if (mode == 3)
		elog(ERROR, "EXP-39 ring probe forces resource owner cleanup");
	if (mode == 2)
	{
		LockBuffer(first, BUFFER_LOCK_SHARE);
		UnlockReleaseBuffer(first);
	}
	else
		ReleaseBuffer(first);
	if (!mode)
	{
		INJECTION_POINT("exp39-ring-primed", NULL);
		second = ReadBufferExtended(rel, MAIN_FORKNUM, 8, RBM_NORMAL, strategy);
		ReleaseBuffer(second);
	}
	FreeAccessStrategy(strategy);
	table_close(rel, AccessShareLock);
	PG_RETURN_TEXT_P(cstring_to_text(psprintf("%d,%d", first, second)));
}

/*
 * Reproduce coexistence of a still-pending ReadStream pin and a normal pin
 * on the same Buffer and ResourceOwner, releasing the normal pin before
 * Exp37DeliverPin() runs on the pending ReadStream request.
 */
PG_FUNCTION_INFO_V1(exp39_trace_stream_overlap);
Datum
exp39_trace_stream_overlap(PG_FUNCTION_ARGS)
{
	Oid oid = PG_GETARG_OID(0);
	bool use_hash = PG_GETARG_BOOL(1);
	Relation rel;
	ResourceOwner old_owner = CurrentResourceOwner;
	ResourceOwner probe_owner;
	Buffer pending_buf = InvalidBuffer;
	Buffer normal_buf = InvalidBuffer;
	Buffer dummies[32];
	int ndummies = 0;
	uint64 pending_id = 0;

	trace_admin();
	rel = table_open(oid, AccessShareLock);
	if (RelationGetNumberOfBlocks(rel) < 42)
		elog(ERROR, "EXP-39 stream overlap fixture has too few blocks");
	probe_owner = ResourceOwnerCreate(old_owner, "exp39_stream_overlap");
	PG_TRY();
	{
		ReadBuffersOperation operation = {
			.rel = rel,
			.smgr = RelationGetSmgr(rel),
			.persistence = rel->rd_rel->relpersistence,
			.forknum = MAIN_FORKNUM
		};
		Exp37Batch batch = {
			.ids = &pending_id,
			.ordinal = Exp37NewOrdinal(),
			.length = 1
		};
		int length = 1;
		bool wait;

		CurrentResourceOwner = probe_owner;
		if (!use_hash)
			dummies[ndummies++] = ReadBuffer(rel, 1);
		wait = StartReadBuffersTraced(&operation, &pending_buf, 7, &length,
									  READ_BUFFERS_SYNCHRONOUSLY, true, &batch);
		if (wait)
			WaitReadBuffers(&operation);
		if (!use_hash)
			dummies[ndummies++] = ReadBuffer(rel, 2);
		normal_buf = ReadBuffer(rel, 7);
		if (normal_buf != pending_buf)
			elog(ERROR, "EXP-39 stream overlap pins targeted different buffers");
		if (use_hash)
		{
			/* Exceed RESOWNER_ARRAY_SIZE (32) so both entries move to hash. */
			for (int i = 0; i < 32; ++i)
				dummies[ndummies++] = ReadBuffer(rel, 10 + i);
		}
		else
		{
			/*
			 * Releasing arr[0] swaps normal_buf from arr[3] into arr[0],
			 * placing pending_buf (arr[1]) ahead of normal_buf in the
			 * reverse scan performed by ResourceOwnerForget().
			 */
			ReleaseBuffer(dummies[0]);
			dummies[0] = InvalidBuffer;
		}

		ReleaseBuffer(normal_buf);
		normal_buf = InvalidBuffer;

		Exp37DeliverPin(pending_buf, pending_id);
		Exp37Finish(EXP37_CONSUME, pending_id, 0);

		ReleaseBuffer(pending_buf);
		pending_buf = InvalidBuffer;
		for (int i = 0; i < ndummies; ++i)
		{
			if (BufferIsValid(dummies[i]))
				ReleaseBuffer(dummies[i]);
		}
	}
	PG_FINALLY();
	{
		CurrentResourceOwner = old_owner;
		ResourceOwnerRelease(probe_owner, RESOURCE_RELEASE_BEFORE_LOCKS, false, true);
		ResourceOwnerRelease(probe_owner, RESOURCE_RELEASE_LOCKS, false, true);
		ResourceOwnerRelease(probe_owner, RESOURCE_RELEASE_AFTER_LOCKS, false, true);
		ResourceOwnerDelete(probe_owner);
	}
	PG_END_TRY();
	table_close(rel, AccessShareLock);
	PG_RETURN_INT64((int64) pending_id);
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
		Exp37DeliverPin(buffers[0], ids[0]);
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

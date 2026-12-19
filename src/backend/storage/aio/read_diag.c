/* Process-local read grouping counters and the final EXP-32 snapshot. */
#include "postgres.h"

#include "access/parallel.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/procsignal.h"
#include "storage/read_diag.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"

typedef enum ReadDiagRole
{
	READ_DIAG_CLIENT,
	READ_DIAG_PARALLEL,
	READ_DIAG_IO_WORKER,
	READ_DIAG_MAINTENANCE,
	READ_DIAG_OTHER,
	READ_DIAG_ROLE_COUNT
} ReadDiagRole;

/* mdreadv() bypasses the buffer manager's pg_stat_io context. */
#define READ_DIAG_CONTEXTS (IOCONTEXT_NUM_TYPES + 1)

typedef struct ReadDiagBucket
{
	uint64		operations;
	uint64		bytes;
} ReadDiagBucket;

typedef struct ReadDiagCounters
{
	uint64		events[READ_DIAG_EVENT_COUNT];
	uint64		sizes[READ_DIAG_SIZE_COUNT][READ_DIAG_BINS + 1];
	ReadDiagBucket submitted[IOOBJECT_NUM_TYPES][READ_DIAG_CONTEXTS][2]
		[READ_DIAG_ATTEMPT_COUNT][READ_DIAG_LIMIT_COUNT][READ_DIAG_BINS];
} ReadDiagCounters;

typedef struct ReadDiagShared
{
	LWLock		lock;
	pg_attribute_aligned(PG_CACHE_LINE_SIZE) pg_atomic_uint32 finalizing;
	ReadDiagCounters totals[READ_DIAG_ROLE_COUNT];
} ReadDiagShared;

static ReadDiagShared *shared;
static ReadDiagCounters local;
static bool registered;
static bool finished;

static void
read_diag_request(void *arg)
{
	ShmemRequestStruct(.name = "Read grouping diagnostics",
					   .size = sizeof(ReadDiagShared),
					   .ptr = (void **) &shared);
}

static void
read_diag_init(void *arg)
{
	LWLockInitialize(&shared->lock, LWTRANCHE_READ_DIAG);
	pg_atomic_init_u32(&shared->finalizing, 0);
}

const ShmemCallbacks ReadDiagShmemCallbacks = {
	.request_fn = read_diag_request,
	.init_fn = read_diag_init,
};

static ReadDiagRole
read_diag_role(void)
{
	if (IsParallelWorker())
		return READ_DIAG_PARALLEL;
	if (AmRegularBackendProcess())
		return READ_DIAG_CLIENT;
	if (AmIoWorkerProcess())
		return READ_DIAG_IO_WORKER;
	if (AmAutoVacuumWorkerProcess() || AmAutoVacuumLauncherProcess() ||
		AmBackgroundWriterProcess() || AmCheckpointerProcess())
		return READ_DIAG_MAINTENANCE;
	return READ_DIAG_OTHER;
}

bool
ReadDiagFinishProcess(void)
{
	ReadDiagCounters *total;

	if (!registered || finished)
		return true;

	total = &shared->totals[read_diag_role()];
	LWLockAcquire(&shared->lock, LW_EXCLUSIVE);
	for (int event = 0; event < READ_DIAG_EVENT_COUNT; event++)
		total->events[event] += local.events[event];
	for (int type = 0; type < READ_DIAG_SIZE_COUNT; type++)
		for (int pages = 0; pages <= READ_DIAG_BINS; pages++)
			total->sizes[type][pages] += local.sizes[type][pages];
	for (int object = 0; object < IOOBJECT_NUM_TYPES; object++)
		for (int context = 0; context < READ_DIAG_CONTEXTS; context++)
			for (int path = 0; path < 2; path++)
				for (int attempt = 0; attempt < READ_DIAG_ATTEMPT_COUNT; attempt++)
					for (int limit = 0; limit < READ_DIAG_LIMIT_COUNT; limit++)
						for (int bin = 0; bin < READ_DIAG_BINS; bin++)
						{
							ReadDiagBucket *source =
								&local.submitted[object][context][path][attempt][limit][bin];
							ReadDiagBucket *target =
								&total->submitted[object][context][path][attempt][limit][bin];

							target->operations += source->operations;
							target->bytes += source->bytes;
						}
	finished = true;
	LWLockRelease(&shared->lock);
	return true;
}

static void
read_diag_exit(int code, Datum arg)
{
	ReadDiagFinishProcess();
}

static bool
read_diag_active(void)
{
	if (shared == NULL || !IsUnderPostmaster || finished ||
		pg_atomic_read_u32(&shared->finalizing))
		return false;
	if (!registered)
	{
		on_shmem_exit(read_diag_exit, (Datum) 0);
		registered = true;
	}
	return true;
}

void
ReadDiagCount(ReadDiagEvent event, uint64 count)
{
	if (read_diag_active())
		local.events[event] += count;
}

void
ReadDiagSize(ReadDiagSizeType type, int pages)
{
	Assert(pages >= 0);
	if (read_diag_active())
		local.sizes[type][Min(pages, READ_DIAG_BINS)]++;
}

void
ReadDiagSubmit(ReadDiagRequest request, bool synchronous, Size bytes)
{
	int			pages = (bytes + BLCKSZ - 1) / BLCKSZ;
	int			bin = Min(pages, READ_DIAG_BINS) - 1;
	ReadDiagBucket *bucket;

	Assert(bytes > 0);
	if (!read_diag_active())
		return;

	if (bytes == READ_DIAG_GROUP_SIZE * BLCKSZ)
		request.limit = READ_DIAG_COMPLETE;

	bucket = &local.submitted[request.object][request.context][synchronous]
		[request.attempt][request.limit][bin];
	bucket->operations++;
	bucket->bytes += bytes;
}

/*
 * Used only by controlled scans. No other backend's reads or activity
 * outside the scan can enter the difference between two probes.
 */
void
ReadDiagLocalProbe(ReadDiagProbe *probe)
{
	memset(probe, 0, sizeof(*probe));
	memcpy(probe->events, local.events, sizeof(probe->events));
	memcpy(probe->targets, local.sizes[READ_DIAG_TARGET_SIZE],
		   sizeof(probe->targets));

	for (int path = 0; path < 2; path++)
		for (int attempt = 0; attempt < READ_DIAG_ATTEMPT_COUNT; attempt++)
			for (int limit = 0; limit < READ_DIAG_LIMIT_COUNT; limit++)
				for (int bin = 0; bin < READ_DIAG_BINS; bin++)
				{
					uint64	operations =
						local.submitted[IOOBJECT_RELATION][IOCONTEXT_NORMAL]
						[path][attempt][limit][bin].operations;

					probe->operations[bin] += operations;
					probe->limits[limit] += operations;
				}
}

/*
 * Call after the workload has stopped. The barrier asks surviving processes
 * to contribute their counters once, with the same path as normal exit.
 * After a process contributes it stops counting. Use a fresh postmaster for
 * each diagnostic run and collect only one final snapshot.
 */
void
ReadDiagSnapshot(StringInfo out)
{
	static const char *const roles[] = {
		"client", "parallel", "io_worker", "maintenance", "other"
	};
	static const char *const attempts[] = {"first", "forwarded", "retry"};
	static const char *const limits[] = {
		"indeterminate", "complete", "hit", "concurrent",
		"adaptive", "gap", "end", "resource"
	};
	static const char *const events[] = {
		"target_pages", "target_increase", "target_decrease", "stream_pages",
		"stream_request", "stream_gap", "stream_end", "stream_resource",
		"buffer_request", "buffer_pages", "buffer_submit", "buffer_submit_pages",
		"intermediate_hit", "segment_cut", "concurrent_done", "concurrent_busy",
		"memory_only", "short_read"
	};
	static const char *const sizes[] = {
		"target_size", "stream_size", "requested_size", "started_size"
	};
	ReadDiagCounters *snapshot;

	StaticAssertDecl(lengthof(roles) == READ_DIAG_ROLE_COUNT, "role names");
	StaticAssertDecl(lengthof(attempts) == READ_DIAG_ATTEMPT_COUNT, "attempt names");
	StaticAssertDecl(lengthof(limits) == READ_DIAG_LIMIT_COUNT, "limit names");
	StaticAssertDecl(lengthof(events) == READ_DIAG_EVENT_COUNT, "event names");

	StaticAssertDecl(lengthof(sizes) == READ_DIAG_SIZE_COUNT, "size names");

	if (shared == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("read diagnostics shared memory is not initialized")));

	pg_atomic_write_u32(&shared->finalizing, 1);
	ReadDiagFinishProcess();
	WaitForProcSignalBarrier(EmitProcSignalBarrier(PROCSIGNAL_BARRIER_READ_DIAG));
	snapshot = palloc(sizeof(shared->totals));
	LWLockAcquire(&shared->lock, LW_SHARED);
	memcpy(snapshot, shared->totals, sizeof(shared->totals));
	LWLockRelease(&shared->lock);

	appendStringInfoString(out,
						   "role,object,context,path,attempt,limit,pages,metric,count,bytes\n");
	for (int role = 0; role < READ_DIAG_ROLE_COUNT; role++)
	{
		ReadDiagCounters *stats = &snapshot[role];

		for (int event = 0; event < READ_DIAG_EVENT_COUNT; event++)
			appendStringInfo(out, "%s,,,,,,,%s," UINT64_FORMAT ",\n",
							 roles[role], events[event], stats->events[event]);

		for (int type = 0; type < READ_DIAG_SIZE_COUNT; type++)
			for (int pages = 0; pages <= READ_DIAG_BINS; pages++)
				if (stats->sizes[type][pages] != 0)
					appendStringInfo(out, "%s,,,,,,%d,%s," UINT64_FORMAT ",\n",
									 roles[role], pages, sizes[type],
									 stats->sizes[type][pages]);

		for (int object = 0; object < IOOBJECT_NUM_TYPES; object++)
			for (int context = 0; context < READ_DIAG_CONTEXTS; context++)
				for (int path = 0; path < 2; path++)
					for (int attempt = 0; attempt < READ_DIAG_ATTEMPT_COUNT; attempt++)
						for (int limit = 0; limit < READ_DIAG_LIMIT_COUNT; limit++)
							for (int bin = 0; bin < READ_DIAG_BINS; bin++)
							{
								ReadDiagBucket *bucket =
									&stats->submitted[object][context][path][attempt][limit][bin];

								if (bucket->operations == 0)
									continue;

								appendStringInfo(out,
												 "%s,%s,%s,%s,%s,%s,%d,submission,"
												 UINT64_FORMAT "," UINT64_FORMAT "\n",
												 roles[role], pgstat_get_io_object_name(object),
												 context == IOCONTEXT_NUM_TYPES ? "direct" :
												 pgstat_get_io_context_name(context),
												 path ? "sync" : "async", attempts[attempt],
												 limits[limit], bin + 1,
												 bucket->operations, bucket->bytes);
							}
	}
	pfree(snapshot);
}

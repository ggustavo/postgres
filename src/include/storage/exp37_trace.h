/* EXP-37 observation interface for the isolated CLOCK derivative. */
#ifndef EXP37_TRACE_H
#define EXP37_TRACE_H

#include "storage/block.h"
#include "storage/buf.h"
#include "storage/procnumber.h"
#include "storage/relfilelocator.h"

typedef enum Exp37Kind
{
	EXP37_WINDOW = 1,
	EXP37_CONTEXT,
	EXP37_RELATION,
	EXP37_STRATEGY,
	EXP37_FLOW,
	EXP37_REQUEST,
	EXP37_CONSUME,
	EXP37_DISCARD,
	EXP37_ERROR,
	EXP37_PIN,
	EXP37_UNPIN,
	EXP37_DIRTY,
	EXP37_HINT,
	EXP37_FLUSH,
	EXP37_SCAN_BEGIN,
	EXP37_PROGRESS,
	EXP37_RESCAN,
	EXP37_END,
	EXP37_FORWARD,
	EXP37_PREFETCH,
	EXP37_EDGE,
	EXP37_QUERY,
	EXP37_BITMAP,
	EXP37_RANGE,
	EXP37_STREAM_ABORT,
	EXP37_AIO_PAGE,
	EXP37_AIO_SUBMIT,
	EXP37_AIO_WAIT,
	EXP37_TRANSACTION,
	EXP37_LOCATOR_SWAP,
	EXP37_STORAGE_DELETE,
	EXP37_PIN_DELIVER
} Exp37Kind;

/* The hook serializes integer words explicitly as little-endian u64. */
typedef uint64 (*Exp37RecordHook) (Exp37Kind kind, uint32 context,
								  const uint64 *fields, uint8 count);
extern PGDLLIMPORT Exp37RecordHook exp37_record_hook;
typedef void (*Exp37PinSpaceHook) (void);
extern PGDLLIMPORT Exp37PinSpaceHook exp37_pin_space_hook;
struct LWLock;
extern PGDLLIMPORT struct LWLock *(*exp37_pin_order_hook) (Buffer buffer);
extern struct LWLock *Exp37BeginUnpin(Buffer buffer);
extern void Exp37EndUnpin(struct LWLock *lock);
extern PGDLLIMPORT uint32 exp37_context;
extern PGDLLIMPORT uint32 exp37_producer;
extern PGDLLIMPORT uint32 exp37_parent_context;
extern PGDLLIMPORT uint64 exp37_transaction;
extern PGDLLIMPORT bool exp37_transaction_recorded;

/* A logical request that keeps an existing native reference. */
#define EXP37_RBM_RETAINED 258

/* Optional provenance passed by ReadStream for one physical admission. */
typedef struct Exp37Origin
{
	uint64		ordinal;
	uint32		length;
	uint32		position;
} Exp37Origin;

typedef struct Exp37Batch
{
	uint64	   *ids;
	const Exp37Origin *origins;
	uint64		stream;
	uint64		cycle;
	uint64		ordinal;
	uint32		length;
	uint32		offset;
	uint64		active_request;
	bool		direct;
} Exp37Batch;

extern uint64 Exp37BeginRequest(RelFileLocatorBackend physical, ForkNumber fork,
							   BlockNumber block, char persistence, unsigned mode, unsigned read_flags,
							   int strategy, int ring_capacity, uint64 ring_id,
							   const Exp37Batch *batch, unsigned position);
extern void Exp37Pin(Buffer buffer, uint64 request, bool internal);
struct ResourceOwnerData;
extern void Exp37ReleasePin(unsigned slot, Buffer buffer,
							struct ResourceOwnerData *owner, bool cleanup);
extern bool Exp37PinIsPending(unsigned slot, Buffer buffer,
							  struct ResourceOwnerData *owner);
extern void Exp37DeliverPin(Buffer buffer, uint64 request);
extern int Exp37ProbeBufferPins(Buffer buffer);
extern uint64 Exp37NativePinBalance(void);
extern void Exp37Finish(Exp37Kind kind, uint64 request, unsigned reason);
extern uint64 Exp37NewOrdinal(void);
struct BufferAccessStrategyData;
extern uint64 Exp37RingId(struct BufferAccessStrategyData *strategy);

static inline uint64
Exp37Record(Exp37Kind kind, uint32 context, const uint64 *fields, uint8 count)
{
	if (exp37_record_hook)
		return exp37_record_hook(kind, context ? context : exp37_context, fields, count);
	return 0;
}

/* Physical lifecycle is visible even when its backend has no event segment. */
typedef enum Exp37PhysicalAction
{
	EXP37_PHYSICAL_CREATE = 1,
	EXP37_PHYSICAL_TRUNCATE,
	EXP37_PHYSICAL_DROP,
	EXP37_PHYSICAL_DROP_DEFERRED,
	EXP37_PHYSICAL_DROP_WARNING,
	EXP37_PHYSICAL_DROP_FINAL,
	EXP37_PHYSICAL_UNOBSERVED_DDL
} Exp37PhysicalAction;

typedef uint64 (*Exp37GenerationHook) (RelFileLocatorBackend locator,
									  ForkNumber fork, BlockNumber block);
typedef void (*Exp37PhysicalHook) (Exp37PhysicalAction action,
								  RelFileLocatorBackend locator,
								  ForkNumber fork, BlockNumber from);
extern PGDLLIMPORT Exp37GenerationHook exp37_generation_hook;
extern PGDLLIMPORT Exp37PhysicalHook exp37_physical_hook;

static inline void
Exp37PhysicalChange(Exp37PhysicalAction action, RelFileLocatorBackend locator,
					ForkNumber fork, BlockNumber from)
{
	if (exp37_physical_hook)
		exp37_physical_hook(action, locator, fork, from);
}

static inline void
Exp37ScopedPageEvent(Exp37Kind kind, RelFileLocatorBackend locator, ForkNumber fork,
					 BlockNumber block)
{
	if (exp37_record_hook)
	{
		RelFileLocator rel = locator.locator;
		uint64 generation = exp37_generation_hook ?
			exp37_generation_hook(locator, fork, block) : 0;
		uint64 fields[] = {rel.spcOid, rel.dbOid, rel.relNumber, fork, block, generation,
			(uint32) locator.backend};

		Exp37Record(kind, 0, fields, lengthof(fields));
	}
}

static inline void
Exp37PageEvent(Exp37Kind kind, RelFileLocator rel, ForkNumber fork, BlockNumber block)
{
	RelFileLocatorBackend locator = {.locator = rel, .backend = INVALID_PROC_NUMBER};

	Exp37ScopedPageEvent(kind, locator, fork, block);
}

static inline void
Exp37RelationEvent(unsigned action, RelFileLocator locator, unsigned fork,
				   uint32 prior, uint32 current, uint32 extra)
{
	if (exp37_record_hook)
	{
		uint64 fields[] = {action, locator.spcOid, locator.dbOid, locator.relNumber,
			fork, prior, current, extra};

		Exp37Record(EXP37_RELATION, 0, fields, lengthof(fields));
	}
}

static inline void
Exp37LocatorSwap(Oid oid, RelFileLocatorBackend old, RelFileLocatorBackend new)
{
	/* Publish unobserved changes even when the DDL backend did not join. */
	if (!exp37_record_hook)
		Exp37PhysicalChange(EXP37_PHYSICAL_UNOBSERVED_DDL, old, MAIN_FORKNUM, 0);
	else
	{
		uint64 fields[] = {oid, old.locator.spcOid, old.locator.dbOid,
			old.locator.relNumber, (uint32) old.backend, new.locator.spcOid,
			new.locator.dbOid, new.locator.relNumber, (uint32) new.backend};

		Exp37Record(EXP37_LOCATOR_SWAP, 0, fields, lengthof(fields));
	}
}

/* Examination helpers for the directed module, isolated from production trees. */
struct ReadStream;
struct IndexScanDescData;
struct Plan;
extern void Exp37IndexPlan(struct IndexScanDescData *scan, const struct Plan *plan);
extern void Exp37StreamBind(struct ReadStream *stream, uint64 scan, uint64 cycle);
extern PGDLLIMPORT uint64 exp37_current_scan;
extern PGDLLIMPORT uint64 exp37_current_cycle;
typedef uint32 (*Exp37ParallelReserveHook) (int worker_number, int node, uint32 cycle);
typedef void (*Exp37ParallelJoinHook) (uint32 launch, int leader_pid, int worker_number);
typedef void (*Exp37ParallelResultHook) (uint32 launch, bool registered, bool exited);
extern PGDLLIMPORT Exp37ParallelReserveHook exp37_parallel_reserve_hook;
extern PGDLLIMPORT Exp37ParallelJoinHook exp37_parallel_join_hook;
extern PGDLLIMPORT Exp37ParallelResultHook exp37_parallel_result_hook;
typedef struct Exp37StreamEvidence
{
	int			presented;
	int			forwarded;
	int			prefix;
	BlockNumber first;
	BlockNumber forwarded_block;
	int			reset_queued;
	int			reset_forwarded;
	uint64		first_forwarded_id;
	uint64		first_repassed_id;
} Exp37StreamEvidence;
extern void Exp37StreamMeasure(struct ReadStream *stream, Exp37StreamEvidence *evidence);
extern int Exp37StreamSlotsUsed(void);
extern void Exp37StreamQueue(struct ReadStream *stream, BlockNumber *blocks, int capacity);
extern void Exp37StreamDepth(struct ReadStream *stream, int *queued, int *forwarded);
extern void Exp37StreamSetForwarded(struct ReadStream *stream, Buffer buffer, uint64 id);

#endif

/* Read grouping diagnostics for the EXP-32 debug builds. */
#ifndef READ_DIAG_H
#define READ_DIAG_H

#include "lib/stringinfo.h"
#include "pgstat.h"

#define READ_DIAG_GROUP_SIZE 16
/* Last bin holds submissions larger than 16 pages. */
#define READ_DIAG_BINS (READ_DIAG_GROUP_SIZE + 1)

/* Temporary StartReadBuffer(s) flags; stripped at entry to bufmgr.c. */
#define READ_DIAG_LIMIT_SHIFT 8
#define READ_DIAG_LIMIT_MASK (7 << READ_DIAG_LIMIT_SHIFT)
#define READ_DIAG_FORWARDED_FLAG (1 << 11)

typedef enum ReadDiagLimit
{
	READ_DIAG_UNKNOWN,
	READ_DIAG_COMPLETE,
	READ_DIAG_HIT,
	READ_DIAG_CONCURRENT,
	READ_DIAG_ADAPTIVE,
	READ_DIAG_GAP,
	READ_DIAG_END,
	READ_DIAG_RESOURCE,
	READ_DIAG_LIMIT_COUNT
} ReadDiagLimit;

typedef enum ReadDiagAttempt
{
	READ_DIAG_FIRST,
	READ_DIAG_FORWARDED,
	READ_DIAG_RETRY,
	READ_DIAG_ATTEMPT_COUNT
} ReadDiagAttempt;

typedef enum ReadDiagEvent
{
	READ_DIAG_TARGET,
	READ_DIAG_TARGET_UP,
	READ_DIAG_TARGET_DOWN,
	READ_DIAG_STREAM_PAGES,
	READ_DIAG_STREAM_REQUEST,
	READ_DIAG_STREAM_GAP,
	READ_DIAG_STREAM_END,
	READ_DIAG_STREAM_RESOURCE,
	READ_DIAG_BUFFER_REQUEST,
	READ_DIAG_BUFFER_PAGES,
	READ_DIAG_BUFFER_SUBMIT,
	READ_DIAG_BUFFER_SUBMIT_PAGES,
	READ_DIAG_INTERMEDIATE_HIT,
	READ_DIAG_SEGMENT_CUT,
	READ_DIAG_CONCURRENT_DONE,
	READ_DIAG_CONCURRENT_BUSY,
	READ_DIAG_MEMORY_ONLY,
	READ_DIAG_SHORT_READ,
	READ_DIAG_EVENT_COUNT
} ReadDiagEvent;

typedef enum ReadDiagSizeType
{
	READ_DIAG_TARGET_SIZE,
	READ_DIAG_STREAM_SIZE,
	READ_DIAG_REQUESTED_SIZE,
	READ_DIAG_STARTED_SIZE,
	READ_DIAG_SIZE_COUNT
} ReadDiagSizeType;

typedef struct ReadDiagRequest
{
	ReadDiagLimit limit;
	ReadDiagAttempt attempt;
	IOObject	object;
	IOContext	context;
} ReadDiagRequest;

typedef struct ReadDiagProbe
{
	uint64		operations[READ_DIAG_BINS];
	uint64		limits[READ_DIAG_LIMIT_COUNT];
	uint64		events[READ_DIAG_EVENT_COUNT];
	uint64		targets[READ_DIAG_BINS + 1];
} ReadDiagProbe;

extern PGDLLEXPORT void ReadDiagLocalProbe(ReadDiagProbe *probe);
extern void ReadDiagCount(ReadDiagEvent event, uint64 count);
extern void ReadDiagSize(ReadDiagSizeType type, int pages);
extern void ReadDiagSubmit(ReadDiagRequest request, bool synchronous, Size bytes);
extern bool ReadDiagFinishProcess(void);
extern PGDLLEXPORT void ReadDiagSnapshot(StringInfo out);

#endif

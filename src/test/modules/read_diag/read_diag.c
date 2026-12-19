/* SQL entry points for the EXP-32 controlled scans and final snapshot. */
#include "postgres.h"

#include "access/relation.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/read_diag.h"
#include "storage/read_stream.h"
#include "utils/builtins.h"
#include "utils/rel.h"

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(read_diag_snapshot);
PG_FUNCTION_INFO_V1(read_diag_scan);
PG_FUNCTION_INFO_V1(read_diag_exec_sql);

Datum
read_diag_snapshot(PG_FUNCTION_ARGS)
{
	StringInfoData out;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("read grouping diagnostics require superuser")));

	initStringInfo(&out);
	ReadDiagSnapshot(&out);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

static void
append_probe_delta(StringInfo out, const uint64 *before, const uint64 *after,
				   int count)
{
	appendStringInfoChar(out, '[');
	for (int i = 0; i < count; i++)
	{
		if (i > 0)
			appendStringInfoChar(out, ',');
		appendStringInfo(out, UINT64_FORMAT, after[i] - before[i]);
	}
	appendStringInfoChar(out, ']');
}

Datum
read_diag_scan(PG_FUNCTION_ARGS)
{
	Oid			reloid = PG_GETARG_OID(0);
	int32		first = PG_GETARG_INT32(1);
	int32		count = PG_GETARG_INT32(2);
	BlockRangeReadStreamPrivate range;
	Relation	relation;
	ReadStream *stream;
	BlockNumber expected;
	Buffer		buffer;
	int64		sum = 0;
	ReadDiagProbe before;
	ReadDiagProbe after;
	StringInfoData result;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("read grouping diagnostics require superuser")));

	if (first < 0 || count < 1)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid block range")));

	relation = relation_open(reloid, AccessShareLock);
	if (RelationUsesLocalBuffers(relation))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("controlled read requires a shared-buffer relation")));

	if ((uint64) first + count > RelationGetNumberOfBlocks(relation))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("block range exceeds relation size")));

	range.current_blocknum = first;
	range.last_exclusive = first + (BlockNumber) count;
	ReadDiagLocalProbe(&before);
	stream = read_stream_begin_relation(READ_STREAM_FULL | READ_STREAM_SEQUENTIAL,
										NULL, relation, MAIN_FORKNUM,
										block_range_read_stream_cb, &range, 0);
	expected = first;
	while (BufferIsValid(buffer = read_stream_next_buffer(stream, NULL)))
	{
		BlockNumber block = BufferGetBlockNumber(buffer);

		if (block != expected)
			elog(ERROR, "read grouping scan returned block %u, expected %u",
				 block, expected);
		expected++;
		sum += block;
		ReleaseBuffer(buffer);
	}
	read_stream_end(stream);
	if (expected != range.last_exclusive)
		elog(ERROR, "read grouping scan stopped at block %u, expected %u",
			 expected, range.last_exclusive);
	ReadDiagLocalProbe(&after);
	relation_close(relation, AccessShareLock);

	initStringInfo(&result);
	appendStringInfo(&result, "{\"block_sum\":" INT64_FORMAT
					 ",\"concurrent_done\":" UINT64_FORMAT
					 ",\"concurrent_busy\":" UINT64_FORMAT
					 ",\"target_decrease\":" UINT64_FORMAT
					 ",\"target_increase\":" UINT64_FORMAT ",\"operations\":",
					 sum,
					 after.events[READ_DIAG_CONCURRENT_DONE] -
					 before.events[READ_DIAG_CONCURRENT_DONE],
					 after.events[READ_DIAG_CONCURRENT_BUSY] -
					 before.events[READ_DIAG_CONCURRENT_BUSY],
					 after.events[READ_DIAG_TARGET_DOWN] -
					 before.events[READ_DIAG_TARGET_DOWN],
					 after.events[READ_DIAG_TARGET_UP] -
					 before.events[READ_DIAG_TARGET_UP]);
	append_probe_delta(&result, before.operations, after.operations,
					   lengthof(after.operations));
	appendStringInfoString(&result, ",\"limits\":");
	append_probe_delta(&result, before.limits, after.limits, lengthof(after.limits));
	appendStringInfoString(&result, ",\"targets\":");
	append_probe_delta(&result, before.targets, after.targets,
					   lengthof(after.targets));
	appendStringInfoChar(&result, '}');

	PG_RETURN_TEXT_P(cstring_to_text_with_len(result.data, result.len));
}

Datum
read_diag_exec_sql(PG_FUNCTION_ARGS)
{
	char	   *query = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReadDiagProbe before;
	ReadDiagProbe after;
	StringInfoData result;
	int			ret;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("read grouping diagnostics require superuser")));

	ReadDiagLocalProbe(&before);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	ret = SPI_execute(query, true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed with code %d", ret);
	SPI_finish();
	ReadDiagLocalProbe(&after);

	initStringInfo(&result);
	appendStringInfo(&result, "{\"concurrent_done\":" UINT64_FORMAT
					 ",\"concurrent_busy\":" UINT64_FORMAT
					 ",\"target_decrease\":" UINT64_FORMAT
					 ",\"target_increase\":" UINT64_FORMAT ",\"operations\":",
					 after.events[READ_DIAG_CONCURRENT_DONE] -
					 before.events[READ_DIAG_CONCURRENT_DONE],
					 after.events[READ_DIAG_CONCURRENT_BUSY] -
					 before.events[READ_DIAG_CONCURRENT_BUSY],
					 after.events[READ_DIAG_TARGET_DOWN] -
					 before.events[READ_DIAG_TARGET_DOWN],
					 after.events[READ_DIAG_TARGET_UP] -
					 before.events[READ_DIAG_TARGET_UP]);
	append_probe_delta(&result, before.operations, after.operations,
					   lengthof(after.operations));
	appendStringInfoString(&result, ",\"limits\":");
	append_probe_delta(&result, before.limits, after.limits, lengthof(after.limits));
	appendStringInfoString(&result, ",\"targets\":");
	append_probe_delta(&result, before.targets, after.targets,
					   lengthof(after.targets));
	appendStringInfoChar(&result, '}');

	PG_RETURN_TEXT_P(cstring_to_text_with_len(result.data, result.len));
}

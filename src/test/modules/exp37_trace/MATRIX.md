# EXP-37 revision 2 directed matrix preparation

Execute only after the independent C review and authorization for the
validation phase. These commands are preparation. No recorded output here
is an observation. Use a disposable 128 MiB/8192-byte/16384-buffer cluster
on the project's port, sequentially under its lock, after checking the
port is free. Keep the official baselines, versions and data untouched.

## Fixtures and controls

Use one scratch table per purpose. A starting encoding for one row per
8 KiB heap page is an integer key plus a 7000-byte plain-storage text
column. Insert in order without another writer. Before freezing the
fixture, verify exact heap size and one row per expected block using CTID
in the *independent SQL control*. Do not copy CTIDs or data to the trace.
If the packaging does not provide precisely the required block counts,
reject the fixture before opening a capture.

```sql
CREATE EXTENSION exp37_trace;
CREATE TABLE trace_heap (id integer PRIMARY KEY, pad text);
ALTER TABLE trace_heap ALTER COLUMN pad SET STORAGE PLAIN;
INSERT INTO trace_heap
SELECT g, repeat('x', 7000) FROM generate_series(1, 8192) AS g;
ANALYZE trace_heap;
SELECT pg_relation_size('trace_heap'), current_setting('block_size'),
       current_setting('shared_buffers'), current_setting('synchronize_seqscans');
```

Restore the same snapshot, restart cold and use the scenario's explicit
warming only. Record the target relation's physical locator after
restoring. Use separate warmup and measurement phases. Buffer membership
for C2 needs positive evidence from pg_buffercache or the existing
project test aids, before arming the window. The sequence of 0–3 native
slots is the controlling evidence, not the number of AIO calls. These
examples call the operator helpers from the enrolled connection.

| Case | Candidate invocation and external witness | Expected |
|---|---|---|
| C1a | Warm page 7 before opening; call `SELECT exp37_trace_direct('trace_heap', 'C1a')`. | 7/7/7, three independent origins, three deliveries and three pin pairs. |
| C1b | Restore and call `SELECT exp37_trace_direct('trace_heap', 'C1b')`. | 7/8/7, three deliveries, four pin pairs, two dirty marks and reuse distance 1. |
| C2 full | Set read-ahead capacity >=4 and only 2 resident. `SELECT exp37_trace_stream('trace_heap', 'full')`. | Accepted prefix 0/1, at least one forward, 2 retains the same ID when repassed, 3 genuinely visited. Four deliveries. |
| C2 drain | Restore and call `SELECT exp37_trace_stream('trace_heap', 'drain')`. | Independent native visit total 4 and queue depth 3 before reset. Only 0 returned and 1/2/3 discarded, with zero balance after reset. |
| C2 forwarded-only | In separate preparation with 1 cold and 2 resident call `SELECT exp37_trace_stream('trace_heap', 'forwarded')`. Exclude this capture from both main totals. | The real initial operation accepts 1 and forwards 2. The probe completes 1, transfers 2 to a new empty stream, then runs the original reset. Queue depth remains zero; forwarded depth falls from 1 to 0 and the pin is released once. |
| C3 | Scratch shared heap and a session-owned temporary heap, e.g. `CREATE TEMP TABLE trace_temp AS SELECT 1 AS v`. Call `exp37_trace_paths('trace_heap', 'trace_temp')`. In separate scoped phases perform controlled truncate/repopulation, file rewrite, invalidation and drop; compare physical locator and sizes at barriers. | Reuse fast/fallback, extension, zero mode, maintenance and local/indication classes kept separate; no extra shared demand for prefetch. Check the documented generation/DDL and hint coverage gaps. |
| C4 | Capture a verified synchronized serial scan with nonzero syncscan location and 8192 pages; an index plan with rescan of the same node; and separate parallel bitmap scans over matching/nonmatching predicates. Require the independent executor plan and actual worker/loop evidence per query. Use a separate cancellation of a blocked read with an external barrier and check connection usability plus resource balance. | Startup/direction/wrap and actual AM positions; index estimates transported per selected node; bitmap phases 1/2/3/4 if actual wait, with publication predecessor before worker iteration. A worker planned but absent is inconclusive. See unresolved cycle, generation and abort coverage. |
| C5 | Enroll two clients, mark causal edge from first client to second, call `C5-read` and `C5-write` respectively. Run sentinel before/after the window; end the first connection before coordinator close and keep the second connected through seal. | 7/7 on same page, one dirty mark, both segments, sentinels absent from the scoped trace. |
| C6 | Limit one producer to 1048576 bytes and use the directed loops until overflow. Independently check server response and inspect the saved prefix. `python3 matrix_tools.py mutations C1A_MANIFEST NEW_DIRECTORY` creates four diagnostic variants. For the drain error build, change the group of observations emitted during `trace_stream_finish` so reset reports consumption, and build in an independently disposable tree. Revert it before the review candidate. | Refusal for truncation, missing segment, changed byte and logical duplicate with updated metadata. C2 must catch the planted drain change. |
| C7 | `python3 matrix_tools.py legacy-fixtures EMPTY_NEW_DIRECTORY`, import with `trace_tool.py legacy`. Compare the two stdout CSVs and demand refusal of the partial sample. | Found changes no normalized row, partial sample rejected. |
| C8 | Two clients call `exp37_trace_direct('trace_heap', 'C8-phase', 10*client + phase)` for phases 0..9 under shared external barriers; each call performs 1000 operations. Run A/B using identical fixture, counters and build with only capture activation different. Order AB, BA, AB. Deliver timings and drain separately. | Per client exact `(i+128*client)%1024`, total 20000 requests in each B and no barrier inversion. Run `matrix_tools.py cost PAIRED_TIMINGS_JSON` with keys `order,off_ns,on_ns,window_valid` per pair. |

A future automated wrapper must reject missing native evidence and keep
the stage order. Compare requests/outcomes with independent operation
counts. A successful SQL result or `EXPLAIN` alone does not establish
trace integrity. The mandatory C1/C2 cases come before the rest. For C4,
pin the actual fixture plans before running; the preparation above is
not a frozen SQL plan or a guarantee that the needed worker paths will
be chosen.

## Review revision controls

- Collect and join all intended parallel operations before reading final status.
  Reject a missing slot, an unsealed segment or any refused worker. Include
  both a worker over capacity with a registered leader and a worker arriving
  during drain in the enrollment control. Use a separate disposable capture
  for each refusal, since the counter invalidates the whole capture.
- C2 oracle records use `case: C2-full` or `case: C2-drain`, alongside the
  producer, scope filter, native block list and counts. Require the module's
  native prefix length 2 from block 0, forwarded block 2, IDs before and
  after repass equal, and native queue [1,2,3] in the drain case. In a
  separate copy of the trace switch the outcomes of 0 and 1 without
  changing counts, regenerate physical metadata, and demand semantic refusal.
  The forwarded-only probe reports native resets of zero queued and one
  forwarded reference. Check the original forwarded pin drops from 1 to 0.
- After forced cancellation in its own disposable capture, on the same
  surviving session ask `exp37_trace_stream('trace_heap', 'balance')`.
  Compare the slot count with the pre-query baseline and repeat to exercise
  slot reuse. Closing a session alone does not prove cleanup on abort.
- C1b and C5 oracle records declare `case`, the WINDOW `phase`, the producer
  and a `dirty_page` with `spc,db,rel,fork,block`. The requested read scope
  and the dirty page filter are independent. C5 records use `C5-read` and
  `C5-write` for the two producers.
- Keep every native `start_ns` and `last_release_ns` from C8, in both A
  and B. Record the coordinator's common release of the start barrier on
  the same monotonic clock. Compare client starts with this release and
  with each previous completion, then compute latest final release minus
  common barrier release. Report drain separately. The native timestamps
  alone only bound the work inside each phase.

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
| C2 drain | Restore and call `SELECT exp37_trace_stream('trace_heap', 'drain')`. | Before reset: `presented=3`, `queued=2` (`[1,2]`), `forwarded=0` (block 3 stays pending because PG19's second `StartReadBuffersImpl([2..3])` returns `*nblocks=1` on already-pinned block 2). After reset: `presented=4`, `reset_queued=3` (`[1,2,3]`), `reset_forwarded=0`; only 0 returned and 1/2/3 discarded, with zero balance after reset. |
| C2 forwarded-only | In separate preparation with 1 cold and 2 resident call `SELECT exp37_trace_stream('trace_heap', 'forwarded')`. Exclude this capture from both main totals. | The real initial operation accepts 1 and forwards 2. The probe completes 1, transfers 2 to a new empty stream, then runs the original reset. Queue depth remains zero; forwarded depth falls from 1 to 0 and the pin is released once. |
| C2 wrap/fast_path | With `io_combine_limit >= 2` and `effective_io_concurrency >= 2`, warm a prefix larger than `queue_size`, keep one cold block after entering `fast_path`, and warm a tail larger than `queue_size` before a sequential scan. | Circular wrap, overflow copy clearing on `fast_path` entry (`trace_ids[queue_size + oldest_buffer_index] = 0`), exit on cold block and second wrap complete with unique origins, exact outcomes and zero stale IDs or pin balance delta. |
| C3 | Scratch shared heap and a session-owned temporary heap, e.g. `CREATE TEMP TABLE trace_temp AS SELECT 1 AS v`. Call `exp37_trace_paths('trace_heap', 'trace_temp')` (now also calling multi-block `ExtendBufferedRelTo` for 40 blocks, overflowing `RESOWNER_ARRAY_SIZE` 32 into hash with 39 `DISCARD/4` intermediates and 1 `CONSUME/0` target). In separate scoped phases perform controlled truncate/repopulation, file rewrite, invalidation and drop; compare physical locator and sizes at barriers. | Reuse fast/fallback, single and multi-block extension (including `DISCARD/4` and hash pin bind), zero mode, maintenance and local/indication classes kept separate; temp extension reports `IOCONTEXT_NORMAL/0/0`; no extra shared demand for prefetch. Check the documented generation/DDL and hint coverage gaps. |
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

## C4 executable preparation

Use `c4/setup.sql` once before taking the disposable snapshot. Keep
`c4/expected.json` alongside the independent SQL outputs. Ranges in
that file are inclusive. Evaluate every actual plan, obtain native
participants from the backend and worker PIDs, and map plan-node IDs
and locators to the scoped events. Retain the analyzed JSON plan from
the same execution for cases using EXPLAIN ANALYZE. Restore the
fixture between cases. Planning and capture control SQL must use
separate phases or sessions and must be excluded from the comparison.

- **Serial wrap.** Seed block 1024 from an unenrolled session and check
  the returned location. Check that the simple SELECT ran as a Seq Scan
  and compare the unmodified output order with `expected.json`. The
  independently checked CTID mapping in setup relates the IDs to blocks.
  Compare SCAN_BEGIN, each offer and delivery, the 8191 → 0 boundary,
  and END. A seed alone does not prove the scan used that start.
- **Parallel ranges.** Use `parallel-seq.sql`. Require a parallel-aware
  scan, a launched worker, and trace evidence of both participants.
  RANGE is the actual valid prefix of each reservation of offsets, even
  if a scan aborts before offering every reserved block. Compare the
  union to offsets 0–8191 and check offsets do not overlap. Expand each
  reservation with the physical modulo mapping and compare the block
  offers and actual deliveries separately per participant. The result
  for a separate SQL sum control is 33558528.
- **Index rescan.** Use `index.sql` and require an Index Only Scan with
  three loops on one node/instance, with the three TID sequences listed.
  Compare index pages, visibility-map fork requests, and heap fetches
  independently. A held visibility-map pin can cover several tuples
  without a new buffer request. Check estimate presence and provenance
  for each cycle. Run the bare query outside the capture for result
  rows or compare with the independent key list in the file.
- **Bitmap serial.** Run `bitmap-rescan.sql`, demanding one Bitmap Heap
  Scan instance over three outer values 1/2/1. Phases 1, 3 and 4 mark
  entry, ready bitmap and iterator attachment. Phase 5 closes a cycle
  after exhaustion. Phase 6 closes it at rescan if still open and phase
  8 at ordinary shutdown if still open. A new cycle must begin on the
  same node with a greater cycle number. A bounded executor node can
  close without exhausting the iterator.
- **Bitmap parallel.** Run `bitmap.sql` with workers=1 for keys 1 and 2
  separately. Require a parallel-aware Bitmap Heap Scan with one worker
  launched. In the diagnostic build attach `wait` to
  `exp37-bitmap-before-publication` before issuing the query. From the
  observer, require the publisher at the injection wait and the other
  participant in the native ParallelBitmapScan wait for that query.
  Release the publisher with `injection_points_wakeup`, then detach.
  Compare phase 3 to the follower's EDGE and phase 4, and phase 5 and
  iterator exhaustion for both participants. Empty means no claimed
  valid page, even if entry and exhaustion are recorded. If the actual
  plan is serial or either participant never enters, retain the plan
  and mark the case inconclusive. Check the sum and row count in a
  separate SQL control outside the capture.
- **Cancel pending read.** Start with a cold heap and worker I/O. In a
  disposable injection build, use the existing
  `aio-worker-after-reopen` wait point. Verify it paused the worker for
  this query and the reader has entered the native AIO wait; send
  `pg_cancel_backend` to this PID and release/detach the injection.
  Do not assume cancellation occurred on pending I/O from elapsed
  time. Require SQLSTATE 57014, STREAM_ABORT reason 1 with outstanding
  I/O, and check that the same connection is usable and returns to its
  original observation-slot balance. Reconcile REQUEST/terminal and
  PIN/UNPIN per origin. If the wait, pending state or reference
  association cannot be proved, record the gap. Bitmap phase 7 is
  cancellation, phase 9 another failure; neither implies successful
  executor shutdown. Do not use phase 2 alone as proof of blocking.

## C8 runner

`c8_run.py` uses psycopg 3 and Linux `CLOCK_MONOTONIC` on the database
host. The disposable server uses the same build, preloaded module,
configuration and restored fixture in all six periods. Set
`autovacuum=off` for these isolated periods. Supply a reset executable
that replaces **only** the designated disposable cluster with the same
stopped snapshot and starts it cold. The runner checks the local Unix
socket and port, configuration, locator and changed postmaster start.
Ensure the reset executable's cluster identity and snapshot are
verified in the operator runbook. It runs under the caller's already
held project lock and must not acquire it a second time.

```bash
python3 c8_run.py NEW_OUTPUT_DIR --reset /absolute/path/to/reset-disposable-cluster \
    --conninfo 'host=/absolute/path/to/socket port=5432 dbname=postgres'
python3 matrix_tools.py cost NEW_OUTPUT_DIR/paired.json
```

Run this only after the independent C review and authorization to
execute the matrix. The runner releases ten shared client barriers per
period only after both clients complete the previous 1000 operations.
It checks both native page lists against the separate expected sequence,
counts native acquisitions/releases, validates each B trace by producer,
and refuses overflow, missing evidence or clock/barrier inversion.
Each `native.json` stores client start/release timestamps, all barrier
times, duration and drain time, independent of segment export time.
`paired.json` is produced only after all six periods complete and
validate. Phase dispatch and result collection remain in the measured
window in both A and B, as does the per-operation native evidence.

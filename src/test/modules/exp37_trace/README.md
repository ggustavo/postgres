# EXP-37 experimental capture

This extension belongs to the isolated CLOCK derivative of EXP-25.
Use a disposable build and cluster. Do not load the EXP-25 collector
at the same time. This branch is for review and functional work.

## Capture lifecycle

1. Set `shared_preload_libraries=exp37_trace` at startup and leave
   `clock_trace_dir` empty. In a setup connection, install the extension
   and prepare the data outside the capture. The entry points require
   superuser. Use a fresh server for each capture.
2. An unregistered coordinator calls `exp37_trace_prepare(uuid, producers,
   bytes_per_producer, planned_workers)`. Participants call
   `exp37_trace_join()` before the coordinator opens the window.
   Reserve separate slots for workers. An enrolled leader's actual workers
   join on entering the parallel executor. Reserve for all worker launches
   expected within the window (including relaunched workers).
3. Call `exp37_trace_open()`. Use the out-of-band test barriers and optional
   `exp37_trace_mark(phase, prior_producer, prior_sequence)` to record known
   cross-process edges. A SQL statement that returns a marker may itself
   have additional accesses. Keep the fixture page and phase scope explicit.
4. Stop new work at an external barrier, permit cleanup and call
   `exp37_trace_stop()`. Each connected participant calls
   `exp37_trace_seal()`. On clean exit, the module seals the producer's
   segment before it can be exported. It never reuses a slot in the window.
5. Read status with `exp37_trace_status()`. For each producer, fetch binary
   chunks of up to 65536 bytes using `exp37_trace_segment(producer, offset)`.
   Request offsets 0, 65536, 131072 and so on up to the byte count announced
   in status. Write each as `producer-ID.trace` outside Git. Retain rejected
   captures for diagnosis. Use an independent descriptor containing the
   capture ID, builds, fixture, server configuration, seed, phases, clock,
   initial cache state, and coverage. Write the client and worker plan
   before opening the capture. Each `clients` row carries `id` (enrollment
   order), `role`, `pid`, `db` (OID) and `settings` queried on that
   connection. Each `worker_plan` row carries `leader` (producer ID),
   `query` (one-based QUERY ordinal on that leader), `node` (Gather or
   Gather Merge plan node ID), `cycle` (zero-based DSM generation),
   `number` (native worker ordinal) and expected `settings`. Use an empty
   worker plan for serial captures. Both use the keys in `SETTINGS`.
   The reader checks these expectations before promotion and on reread.
6. Run `python3 trace_tool.py assemble descriptor.json status.json manifest.json`
   with the capture files next to the manifest. The command checks the
   sealed inventory, bytes, checksums, recorded counts and semantics before
   it publishes the manifest. `validate --oracle ORACLE MANIFEST` additionally
   compares the directed block order and independent per-type totals.
   `export MANIFEST DIRECTORY` produces the request and outcome views plus
   JSON lines. Use `--reverse-ties` for the alternate deterministic merge.

The candidate currently accepts only `"coverage": "development"`; the
tool does not certify a v2 trace for policy comparison. The layout table
lives in `trace_tool.py` and in the C serializer. Frames are little-endian.
The 44-byte header identifies the capture, producer and segment ordinal.
Version 2.4 frames use a 40-byte envelope, including local transaction and
subtransaction IDs, plus the per-type widths in both tables.
An unobserved field is never reconstructed from future database activity.
Relation generation in export is a conservative offline interpretation of
observed lifecycle events and their causal order. An empty generation means
unknown. No export can prove completeness of lifecycle hooks across all
unobserved backends.

## Memory accounting

The module requests one shared structure capped at 129 MiB, including
16 shared slots of 8 MiB each, administrative state, header and loss flag.
The configured event byte limit is charged within each slot. Each producer
can touch eight 4096-position trace queues, with 8 bytes per request ID and
16 bytes per position origin (768 KiB of private arrays), and up to 1024
private reference entries. The 16-producer budget is below 143 MiB plus
bounded serial export scratch. These reservations do not reduce NBuffers.
The header and loss status remain available when a slot runs out. Export
uses a separate coordinator and one chunk at a time. A new build or trace
shape must restate these limits. A capture rejects missing producers and
explicit observation failures.

## Before runtime review

The recorder registers real page admissions and emits forwards separately
from outcomes. The fixture `exp37_trace_stream` can inspect native queue
depth and real pin forwarding, and builds a separate forwarded-only state
for the second reset loop. `exp37_trace_direct` supplies directed C1, C5
and C8 operations. `exp37_trace_paths` is a narrowly scoped C3 fixture for
a scratch shared heap and an owned temporary heap.

The following need targeted review or another implementation pass before
certification: ResourceOwner identity under mixed internal/user nested pins
or ownership transfer, exact outcome attribution on multi-page I/O errors,
authoritative lifecycle generation across processes, all transacted DDL
routes, serial bitmap cycle identity, treatment of VACUUM issued by a regular
client, and the cost/coverage of hooks under concurrency. The development
manifest deliberately survives as a distinct mode from any future certified
manifest. It is never an input claiming policy equivalence.

The review revision writes wire version 2.1. Earlier 2.0 development
segments need their original reader. REQUEST carries RBM mode separately
from batch read flags; persistence 0 is unknown (shared recent hit).
FORWARD records the originating stream, cycle, ordinal, length, position
and ring observed upon re-entry. Segment status includes the capture UUID
and a count of refused parallel enrollments outside the segments.
Read final status after all expected workers have finished and producers
are sealed. Status obtained while launches can still arrive is provisional.

The descriptive `requests.csv` retains scope and causal generation
inference; `generation-diagnostics.csv` flags unordered lifecycle events
separately. `shared-demand.csv` omits local and classified auxiliary reads
and contains no future outcomes or inferred generation. All three remain
development output pending the complete attribution and certification
checks. In particular, client-driven maintenance may still have shared
demand scope until its call sites are identified.

Wire revision 2.2 adds RANGE and STREAM_ABORT. A RANGE contains logical
offset, first physical block and valid allocation length along with the
relation size for modulo expansion. The abort record reports the last
available native queue/forward/I/O counts at unwinding; native cleanup
must still be verified independently. Bitmap terminal phases distinguish
exhaustion, rescan, cancellation and ordinary end, as described in MATRIX.md.

Wire revision 2.3 records native page generations and detailed exceptional
readv positions. The frozen status is required to export segments. It
contains native capture boundaries, admitted producers, parallel launch
results and native pin and stream-slot counts at admission and seal. A
worker process that never reaches admission remains a launch entry
without a segment and invalidates the capture. The format remains a
development format pending review and matrix validation.

The physical generation registry is append-only during a capture.
New files affect a whole fork. Truncation marks only blocks at and beyond
the new size. A confirmed deferred drop tombstones the fork before its
eventual unlink. A warning or out-of-scope mutation makes the capture
incomplete. A temporary page is in the associated session namespace.
The native position result of a read attempt distinguishes short-read
retry, zero, ignored checksum, fatal I/O and fatal verification; the
request remains unchanged across retries.

ResourceOwner tokens are stored in the upper word of native buffer
entries. The canonical buffer Datum is used for hashing, lookup, debug
printing and native release. Hash migration and compaction retain the
tag. Ordinary forget and owner cleanup emit the observed token selected
by the native owner. Cases with ambiguous reference provenance fail
closed. Directed evidence still has to show repass, ownership at
handoff, and cancellation using actual execution.

Native participant provenance includes the process number, temporary file
owner, database, backend type, session start and settings checked at
admission and seal. A setting changed and restored between those boundaries
is outside that check. Transaction records carry native outcomes and
parentage. A locator swap requires both sides of the storage decision and
physical evidence, and unknown relcache substitutions invalidate capture.

A foreign AIO edge exists only for the same native wait-reference handle
and generation, buffer position and page generation observed by the
submitter. The waiter has its own request. Zeroing, failure and retry remain
properties of the submitted positions. Intermediate buffers in
`ExtendBufferedRelTo` are discarded (mode 257, reason 4) and excluded from
shared demand. An observed ReadStream delivery carries the native pin
identifier and ResourceOwner ordinal without acquiring a second pin.

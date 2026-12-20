#!/usr/bin/env python3
"""Run the six authorized C8 periods against one disposable local cluster."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import fcntl
import json
from pathlib import Path
import subprocess
import sys
from threading import Barrier
import time
import uuid

import psycopg

from trace_tool import SETTINGS, assemble, order_events, read_capture, require, validate

ORDERS = ("AB", "BA", "AB")
PARTICIPANTS = 2
PHASES = 10
PER_PHASE = 1000
PORT = 5432
SLOT_BYTES = 8 * 1024 * 1024


def monotonic_ns():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def query(conn, sql, params=()):
    return conn.execute(sql, params).fetchone()[0]


def connect(stack, conninfo, timeout):
    conn = stack.enter_context(psycopg.connect(conninfo, autocommit=True, connect_timeout=timeout))
    require(query(conn, "SELECT inet_server_addr() IS NULL AND "
                  "current_setting('port')::integer = %s", (PORT,)),
            "C8 requires a local Unix socket on the project port")
    conn.execute("SET timing_clock_source = 'system'")
    query(conn, "SELECT set_config('statement_timeout', %s, false)", (str(timeout * 1000),))
    return conn


def configuration(conn, target):
    config, start, locator, pages = conn.execute("""
        SELECT ARRAY[current_setting('server_version'), current_setting('block_size'),
                     current_setting('shared_buffers'), current_setting('synchronize_seqscans'),
                     current_setting('io_method'), current_setting('timing_clock_source'),
                     current_setting('shared_preload_libraries'), current_setting('data_directory'),
                     current_setting('autovacuum'), current_setting('io_combine_limit')],
               pg_postmaster_start_time(),
               ARRAY[CASE WHEN c.reltablespace = 0 THEN d.dattablespace ELSE c.reltablespace END,
                     d.oid, pg_relation_filenode(c.oid)],
               pg_relation_size(c.oid) / current_setting('block_size')::integer
        FROM pg_class c CROSS JOIN pg_database d
        WHERE c.oid = %s::regclass AND d.datname = current_database()
          AND c.relpersistence = 'p' AND c.relkind = 'r'
        """, (target,)).fetchone()
    require(config[1:4] == ["8192", "128MB", "on"] and config[5] == "system" and
            config[8] == "off" and pages >= 1024, "C8 cluster configuration differs")
    return config, start, locator


def run_clients(clients, target, timeout):
    starts = []
    barrier = Barrier(PARTICIPANTS, action=lambda: starts.append(monotonic_ns()), timeout=timeout)

    def client_run(client, conn):
        samples = []
        try:
            for phase in range(PHASES):
                barrier.wait()
                sample = query(conn, "SELECT exp37_trace_direct(%s::regclass, 'C8-phase', %s)",
                               (target, PHASES * client + phase))
                samples.append(sample)
            return samples
        except BaseException:
            barrier.abort()
            raise

    with ThreadPoolExecutor(max_workers=PARTICIPANTS) as executor:
        futures = [executor.submit(client_run, i, conn) for i, conn in enumerate(clients)]
        samples = [future.result() for future in futures]

    final_release = check_samples(starts, samples)
    return starts, samples, final_release


def expected_blocks(client, phase):
    return [(phase * PER_PHASE + i + 128 * client) % 1024 for i in range(PER_PHASE)]


def check_samples(starts, samples):
    require(len(starts) == PHASES and len(samples) == PARTICIPANTS, "missing C8 barrier or client")
    previous = 0
    for phase, barrier_time in enumerate(starts):
        require(barrier_time > previous, "phase barrier preceded a prior last release")
        releases = []
        for client, phases in enumerate(samples):
            require(len(phases) == PHASES, "missing C8 client phase")
            sample = phases[phase]
            require(sample["blocks"] == expected_blocks(client, phase), "native block list differs")
            require([sample[key] for key in ("calls", "pins", "unpins", "dirty")] ==
                    [PER_PHASE, PER_PHASE, PER_PHASE, 0], "native counters differ")
            require(barrier_time <= sample["start_ns"] < sample["last_release_ns"],
                    "C8 clock or barrier inversion")
            releases.append(sample["last_release_ns"])
        previous = max(releases)
    require(previous <= monotonic_ns(), "native releases are beyond the coordinator clock")
    return previous


def dump_capture(conn, output, locator, samples, inventory):
    status = query(conn, "SELECT exp37_trace_status()")
    status_path = output / "status.json"
    status_path.write_text(json.dumps(status, indent=2))
    require(status["refused_workers"] == 0 and status["expected"] == PARTICIPANTS,
            "C8 producer inventory differs")
    for slot in status["producers"]:
        require(slot["sealed"] and not slot["overflow"], "C8 producer is incomplete")
        producer = slot["id"]
        require(slot["pid"] == inventory[producer]["pid"], "C8 server backend differs from enrollment")
        with (output / f"producer-{producer}.trace").open("xb") as file:
            for offset in range(0, slot["bytes"], 65536):
                chunk = query(conn, "SELECT exp37_trace_segment(%s, %s, 65536)", (producer, offset))
                require(len(chunk) == min(65536, slot["bytes"] - offset), "short segment chunk")
                file.write(chunk)
    descriptor = output / "descriptor.json"
    manifest = output / "manifest.json"
    assemble(descriptor, status_path, manifest)
    _, producers = read_capture(manifest)
    scp, db, rel = locator
    scope = dict(spc=scp, db=db, rel=rel, fork=0, scope=1)
    oracle = [{"producer": index + 1, "filter": scope,
               "blocks": [block for phase in phases for block in phase["blocks"]],
               "counts": dict(REQUEST=PHASES * PER_PHASE, CONSUME=PHASES * PER_PHASE,
                              PIN=PHASES * PER_PHASE, UNPIN=PHASES * PER_PHASE,
                              DISCARD=0, ERROR=0)}
              for index, phases in enumerate(samples)]
    validate(list(order_events(producers)), oracle)


def period(args, output, mode, baseline, prior_starts):
    output.mkdir()
    # The caller's reset executable must restore the same stopped cluster
    # snapshot and start it cold. It receives no capture mode argument.
    subprocess.run([str(args.reset)], check=True, timeout=args.timeout)
    with ExitStack() as stack:
        control = connect(stack, args.conninfo, args.timeout)
        config, started, locator = configuration(control, args.target)
        require(started not in prior_starts, "fixture restart was not observed")
        prior_starts.add(started)
        require(baseline is None or baseline == (config, locator),
                "configuration or locator changed across C8 periods")
        clients = [connect(stack, args.conninfo, args.timeout) for _ in range(PARTICIPANTS)]
        capture = uuid.uuid4()
        inventory = {}
        if mode == "B":
            query(control, "SELECT exp37_trace_prepare(%s, %s, %s, 0)",
                  (capture, PARTICIPANTS, SLOT_BYTES))
            for index, conn in enumerate(clients, 1):
                producer = query(conn, "SELECT exp37_trace_join()")
                require(producer == index, "unexpected producer ID")
                pid, db = conn.execute("SELECT pg_backend_pid(), oid FROM pg_database "
                                       "WHERE datname = current_database()").fetchone()
                settings = {name: query(conn, "SELECT setting FROM pg_settings WHERE name = %s", (name,))
                            for name in SETTINGS}
                inventory[producer] = {"id": producer, "role": f"client-{index}", "pid": pid,
                                       "db": db, "settings": settings}
            (output / "descriptor.json").write_text(json.dumps({
                "capture_id": str(capture), "case": "C8", "target": args.target,
                "coverage": "development", "clients": list(inventory.values()),
                "worker_plan": [],
            }, indent=2))
            query(control, "SELECT exp37_trace_open()")
        starts, samples, last_release = run_clients(clients, args.target, args.timeout)
        drain_start = monotonic_ns()
        if mode == "B":
            query(control, "SELECT exp37_trace_stop()")
            for conn in clients:
                query(conn, "SELECT exp37_trace_seal()")
        duration = last_release - starts[0]
        drain = monotonic_ns() - drain_start if mode == "B" else 0
        (output / "native.json").write_text(json.dumps({
            "mode": mode, "configuration": config, "postmaster_start": started.isoformat(),
            "locator": locator, "barriers_ns": starts, "clients": samples,
            "duration_ns": duration, "drain_ns": drain,
            "finish_to_drain_start_ns": drain_start - last_release,
        }, indent=2))
        if mode == "B":
            dump_capture(control, output, locator, samples, inventory)
    return duration, (config, locator)


def run(args):
    args.output.mkdir()
    baseline = None
    prior_starts = set()
    pairs = []
    for index, order in enumerate(ORDERS, 1):
        sample = {"order": order, "window_valid": True}
        for mode in order:
            duration, baseline = period(args, args.output / f"{index}-{mode}", mode,
                                        baseline, prior_starts)
            sample["on_ns" if mode == "B" else "off_ns"] = duration
        pairs.append(sample)
    (args.output / "paired.json").write_text(json.dumps(pairs, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reset", type=Path, required=True)
    parser.add_argument("--conninfo", default="")
    parser.add_argument("--target", default="public.exp37_heap")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    require(sys.platform.startswith("linux"), "C8 requires the local Linux system clock")
    require(args.timeout > 0, "positive timeout required")
    args.reset = args.reset.resolve(strict=True)
    with open("/tmp/pg_benchbase_openbot.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)


if __name__ == "__main__":
    main()

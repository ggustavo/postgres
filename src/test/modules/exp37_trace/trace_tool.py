#!/usr/bin/env python3
"""EXP-37 binary reader, semantic validator, exporter, and EXP-25 import."""

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
import hashlib
import heapq
import itertools
import tempfile
import json
import math
import os
from pathlib import Path
import struct
import sys
import uuid

HEADER = struct.Struct("<8sHHII16sII")
FRAME = struct.Struct("<HHIQQIQI")
ENDIAN = 0x01020304
LEGACY_FIELDS = "QIIIBBBB"
LAYOUTS = {
    1: ("WINDOW", "44", "phase db"),
    2: ("CONTEXT", "444", "leader worker db"),
    3: ("RELATION", "14441444", "action spc db rel fork prior current extra"),
    4: ("STRATEGY", "814", "ring_id strategy capacity"),
    5: ("FLOW", "88444418888", "stream cycle node spc db rel present rows loops correlation tuples"),
    6: ("REQUEST", "4441412414818884484",
        "spc db rel fork block persistence mode read_flags strategy ring ring_id scope "
        "stream cycle ordinal length position generation temp_backend"),
    7: ("CONSUME", "81", "request reason"),
    8: ("DISCARD", "81", "request reason"),
    9: ("ERROR", "81", "request reason"),
    10: ("PIN", "818", "request stream_owned owner"),
    11: ("UNPIN", "888", "pin request owner"),
    12: ("DIRTY", "4441484", "spc db rel fork block generation temp_backend"),
    13: ("HINT", "4441484", "spc db rel fork block generation temp_backend"),
    14: ("FLUSH", "4441484", "spc db rel fork block generation temp_backend"),
    15: ("SCAN_BEGIN", "88444444411", "stream cycle node spc db rel scan_flags start size direction parallel"),
    16: ("PROGRESS", "881414", "stream cycle stage block direction detail"),
    17: ("RESCAN", "88", "stream cycle"),
    18: ("END", "88", "stream cycle"),
    19: ("FORWARD", "88884484", "request stream cycle ordinal length position ring_id block"),
    20: ("PREFETCH", "4441484", "spc db rel fork block generation temp_backend"),
    21: ("EDGE", "48", "from_producer from_sequence"),
    22: ("QUERY", "4441", "db transaction parent_context backend_type"),
    23: ("BITMAP", "44144", "node cycle phase exact_pages lossy_chunks"),
    24: ("RANGE", "888444", "stream cycle offset first length relation_blocks"),
    25: ("STREAM_ABORT", "881444", "stream cycle reason queued forwarded ios"),
    26: ("AIO_PAGE", "8884441", "request attempt handle_generation io_owner handle position status"),
    27: ("AIO_SUBMIT", "8884444", "request attempt handle_generation io_owner handle position buffer"),
    28: ("AIO_WAIT", "8844", "request handle_generation handle buffer"),
    29: ("TRANSACTION", "811444", "transaction action depth subtransaction parent xid"),
    30: ("LOCATOR_SWAP", "444444444", "oid old_spc old_db old_rel old_backend "
                                      "new_spc new_db new_rel new_backend"),
    31: ("STORAGE_DELETE", "44444411", "spc db rel temp_backend nesting scheduled_depth "
                                        "at_commit selected"),
    32: ("PIN_DELIVER", "888", "pin request owner"),
}
WIDTH_FORMAT = {"1": "B", "2": "H", "4": "I", "8": "Q"}

SETTINGS = ("server_version", "io_method", "io_combine_limit", "effective_io_concurrency",
            "synchronize_seqscans", "timing_clock_source", "max_parallel_workers",
            "max_parallel_workers_per_gather")
TERMINAL = {"CONSUME", "DISCARD", "ERROR"}
PAGE_FIELDS = ("spc", "db", "rel", "fork", "block")


class InvalidTrace(ValueError):
    """The trace provides insufficient or contradictory evidence."""


@dataclass
class Event:
    producer: int
    sequence: int
    time_ns: int
    kind: str
    context: int
    fields: dict
    transaction: int = 0
    subtransaction: int = 0

    @property
    def key(self):
        return self.producer, self.sequence


def require(condition, reason):
    if not condition:
        raise InvalidTrace(reason)


def segment(path, capture, producer, ordinal):
    with path.open("rb") as source:
        raw = source.read(HEADER.size)
        require(len(raw) == HEADER.size, f"{path.name}: truncated header")
        magic, major, minor, marker, size, uid, proc, number = HEADER.unpack(raw)
        require((magic, major, marker, size) ==
                (b"PGTRC002", 2, ENDIAN, HEADER.size) and minor in (4, 5),
                f"{path.name}: unsupported segment header")
        require((uid, proc, number) == (capture.bytes, producer, ordinal),
                f"{path.name}: unexpected capture, producer, or ordinal")
        while raw := source.read(FRAME.size):
            require(len(raw) == FRAME.size, f"{path.name}: truncated frame")
            kind, flags, length, sequence, ns, context, transaction, subtransaction = FRAME.unpack(raw)
            require(kind in LAYOUTS and flags == 0, f"unsupported event {kind}/{flags}")
            name, widths, keys = LAYOUTS[kind]
            if name == "PIN" and minor == 5:
                widths += "4441484"
                keys += " spc db rel fork block generation temp_backend"
            if name == "UNPIN" and minor == 5:
                widths += "1"
                keys += " cleanup"
            keys = keys.split()
            layout = struct.Struct("<" + "".join(WIDTH_FORMAT[width] for width in widths))
            field_bytes = layout.size
            require(length == FRAME.size + field_bytes, f"{name}: invalid frame size")
            payload = source.read(field_bytes)
            require(len(payload) == field_bytes, f"{name}: truncated payload")
            fields = dict(zip(keys, layout.unpack(payload), strict=True))
            if name == "FLOW":
                for bit, field in enumerate(("rows", "loops", "correlation", "tuples")):
                    fields[field] = (struct.unpack("<d", struct.pack("<Q", fields[field]))[0]
                                     if fields["present"] & (1 << bit) else None)
                require(all(value is None or math.isfinite(value) for value in
                            (fields[field] for field in ("rows", "loops", "correlation", "tuples"))),
                        "nonfinite index estimate")
            yield Event(producer, sequence, ns, name, context, fields, transaction, subtransaction)


def valid_settings(settings):
    return set(settings) == set(SETTINGS) and all(isinstance(value, str) and value
                                                   for value in settings.values())


def slot_backend(status, producer):
    return status["producers"][producer - 1]["temp_backend"]


def verify_expected_inventory(manifest, status, sources):
    # The descriptor is written by the driver using control queries and the
    # directed plan, independently of the exporter and native launch ledger.
    clients = manifest["clients"]
    launches = manifest["worker_plan"]
    slots = status["producers"]
    count = status["expected_clients"]
    require([item["id"] for item in clients] == list(range(1, count + 1)),
            "missing or repeated predeclared client identity")
    require(len({item["role"] for item in clients}) == count and all(
        isinstance(item["role"], str) and item["role"] for item in clients),
        "client roles are missing or repeated")
    for expected, observed in zip(clients, slots[:count], strict=True):
        require(all(expected[key] == observed[key] for key in ("pid", "settings", "db")),
                f"client {observed['id']} differs from its predeclared connection")
    keys = ("leader", "query", "node", "cycle", "number")
    planned = {tuple(item[key] for key in keys): item["settings"] for item in launches}
    require(len(planned) == len(launches) and all(valid_settings(v) for v in planned.values()),
            "worker launch identities or settings are missing or repeated")
    queries = {producer: {event.context: ordinal for ordinal, event in enumerate(
        (event for event in events if event.kind == "QUERY"), 1)}
        for producer, events in sources.items()}
    actual = []
    for launch in status["launches"]:
        query = queries[launch["leader"]].get(launch["context"])
        require(launch["node"] >= 0 and launch["cycle"] >= 1 and query is not None,
                f"launch {launch['id']} lacks native query/node provenance")
        match = dict(launch, query=query)
        identity = tuple(match[key] for key in keys)
        actual.append(identity)
        require(planned.get(identity) == slots[launch["producer"] - 1]["settings"],
                f"launch {launch['id']} differs from the declared worker configuration")
        require(slots[launch["leader"] - 1]["db"] == slots[launch["producer"] - 1]["db"],
                f"launch {launch['id']} entered the wrong database")
    require(Counter(planned.keys()) == Counter(actual),
            "parallel launches differ from predeclared node/cycle/worker identities")


def verify_inventory(status, capture):
    require(uuid.UUID(status["capture_id"]) == capture, "status belongs to another capture")
    require(status["final"] is True and status["refused_workers"] == 0,
            "unfinalized inventory or worker admission loss")
    require(status["generation_losses"] == 0, "physical generation incomplete")
    generations = status["generations"]
    require(len(generations) <= 1024 and
            [row["id"] for row in generations] == list(range(2, len(generations) + 2)),
            "invalid native physical epoch registry")
    count, clients = status["expected"], status["expected_clients"]
    require(1 <= clients <= count <= 16 and status["enrolled"] == count,
            "invalid declared or enrolled producer count")
    require(0 < status["opened_ns"] <= status["stopped_ns"], "invalid capture boundaries")
    require(status["block_size"] > 0 and status["shared_buffers"] > 0 and
            0 < status["reserved_bytes"] <= 256 * 1024 * 1024, "invalid native configuration")
    require(valid_settings(status["coordinator_settings"]),
            "incomplete native coordinator settings")
    slots = status["producers"]
    require([slot["id"] for slot in slots] == list(range(1, count + 1)),
            "producer inventory differs from declared slots")
    for slot in slots:
        require(slot["sealed"] is True and slot["overflow"] is False and slot["seal_code"] == 0,
                f"producer {slot['id']} did not seal cleanly")
        require(slot["start_pins"] == slot["end_pins"] == 0 and
                slot["start_streams"] == slot["end_streams"] == 0,
                f"producer {slot['id']} has nonzero independent resource balances")
        require(0 < slot["joined_ns"] <= slot["sealed_ns"] and slot["pid"] > 0,
                f"producer {slot['id']} has invalid boundaries or PID")
    for slot in slots:
        require(slot["proc_number"] >= 0 and slot["temp_backend"] >= 0 and
                slot["db"] > 0 and slot["backend_type"] > 0 and slot["session_start"] > 0 and
                slot["settings_complete"] is True and slot["settings_stable"] is True and
                valid_settings(slot["settings"]),
                f"producer {slot['id']} lacks native provenance")
    require(len({(slot["pid"], slot["session_start"]) for slot in slots}) == count,
            "session identities are not unique")
    launches = status["launches"]
    require(len(launches) == count - clients, "worker count differs from planned inventory")
    require([item["id"] for item in launches] == list(range(1, len(launches) + 1)),
            "invalid launch identity")
    require({item["producer"] for item in launches} == set(range(clients + 1, count + 1)),
            "parallel launches and producer slots are not bijective")
    require(all(slot["launch"] == 0 and slot["joined_ns"] <= status["opened_ns"]
                for slot in slots[:clients]), "invalid client admission")
    for item in launches:
        slot = slots[item["producer"] - 1]
        require(item["registered"] is True and item["exited"] is True and
                1 <= item["leader"] < item["producer"] and item["number"] >= 0 and
                slot["launch"] == item["id"] and slot["joined_ns"] >= status["opened_ns"],
                f"launch {item['id']} did not enter and exit with its declared producer")
    return slots


def capture_dictionary(sources):
    return {
        "transactions": [{"producer": event.producer, "sequence": event.sequence, **event.fields}
                         for events in sources.values() for event in events
                         if event.kind == "TRANSACTION"],
        "queries": [{"producer": event.producer, "context": event.context, **event.fields}
                    for events in sources.values() for event in events if event.kind == "QUERY"],
        "locators": sorted({tuple(event.fields[key] for key in ("spc", "db", "rel", "temp_backend"))
                            for events in sources.values() for event in events
                            if event.kind == "REQUEST"}),
    }


def read_capture(manifest_path):
    manifest = json.loads(manifest_path.read_text())
    require(manifest["format"] == "PGTRC002", "unsupported manifest format")
    require(type(manifest.get("refused_workers")) is int and manifest["refused_workers"] == 0,
            "worker admission loss or missing worker inventory")
    capture = uuid.UUID(manifest["capture_id"])
    status = manifest["native_status"]
    slots = verify_inventory(status, capture)
    expected = manifest["expected_producers"]
    require(expected == [slot["id"] for slot in slots], "invalid producer inventory")
    entries = manifest["segments"]
    require(len(entries) == len(slots) and {item["producer"] for item in entries} == set(expected),
            "segment or producer missing or repeated")
    require(len({item["file"] for item in entries}) == len(entries), "duplicate segment file")
    require(len({(item["producer"], item["ordinal"]) for item in entries}) == len(entries),
            "duplicate segment ordinal")
    by_producer = defaultdict(list)
    for item in sorted(entries, key=lambda item: (item["producer"], item["ordinal"])):
        producer = item["producer"]
        require(item["sealed"] and not item["overflow"], f"producer {producer} incomplete")
        slot = slots[producer - 1]
        require(item["bytes"] == slot["bytes"] and item["events"] == slot["events"] and
                item["ordinal"] == 0,
                f"producer {producer}: segment differs from frozen native status")
        name = item["file"]
        require(Path(name).name == name, "invalid segment filename")
        path = manifest_path.parent / name
        with path.open("rb") as source:
            require(hashlib.file_digest(source, "sha256").hexdigest() == item["sha256"],
                    f"{name}: checksum differs")
        require(path.stat().st_size == item["bytes"], f"{name}: byte count differs")
        events = list(segment(path, capture, producer, item["ordinal"]))
        require(len(events) == item["events"], f"{name}: record count differs")
        require(dict(Counter(event.kind for event in events)) == item["counts"],
                f"{name}: per-type counts differ")
        require(all(event.time_ns <= slot["sealed_ns"] - status["opened_ns"] for event in events),
                f"producer {producer}: event occurred after sealing")
        if slot["launch"]:
            launch = status["launches"][slot["launch"] - 1]
            # Entry may be followed by an empty workload; the admission
            # event itself is still required to bind the native slot.
            require(events and events[0].kind == "CONTEXT" and
                    events[0].fields["leader"] == launch["leader"] and
                    events[0].fields["worker"] == launch["number"],
                    f"producer {producer}: missing or inconsistent worker admission event")
        by_producer[producer].extend(events)
    for producer, events in by_producer.items():
        for event in events:
            if event.kind not in ("REQUEST", "DIRTY", "HINT", "FLUSH", "PREFETCH"):
                continue
            fields = event.fields
            generation = fields["generation"]
            require(1 <= generation < len(status["generations"]) + 2,
                    f"{event.key}: unknown physical generation")
            backend = fields["temp_backend"]
            expected_backend = slot_backend(status, producer)
            if event.kind == "REQUEST":
                require((backend != 0xffffffff) == (fields["scope"] == 2),
                        f"{event.key}: temporary scope differs from native locator")
            require(backend in (0xffffffff, expected_backend),
                    f"{event.key}: foreign or unidentified temporary backend")
            if generation > 1:
                epoch = status["generations"][generation - 2]
                require(epoch["action"] in (1, 2) and fields["block"] >= epoch["first"] and
                        all(fields[key] == epoch[key] for key in PAGE_FIELDS[:-1]) and
                        (epoch["proc_number"] & 0xffffffff) == backend,
                        f"{event.key}: physical generation does not cover the page")
        last = 0
        for index, event in enumerate(events, 1):
            require(event.sequence == index and event.time_ns >= last,
                    f"producer {producer}: invalid local sequence or timestamp")
            last = event.time_ns
    for producer in expected:
        ordinals = sorted(item["ordinal"] for item in entries if item["producer"] == producer)
        require(ordinals == list(range(len(ordinals))), f"producer {producer}: segment gap")
    dictionary = capture_dictionary(by_producer)
    # JSON arrays deserialize as lists.
    dictionary["locators"] = [list(item) for item in dictionary["locators"]]
    require(manifest["dictionary"] == dictionary, "transaction, query or locator dictionary differs")
    verify_expected_inventory(manifest, status, by_producer)
    for producer, events in by_producer.items():
        for event in events:
            if event.kind == "AIO_SUBMIT":
                require(event.fields["io_owner"] == slots[producer - 1]["proc_number"],
                        f"{event.key}: native AIO owner differs from the producer")
    validate_transactions(by_producer, status)
    return manifest, by_producer


def aio_identity(event):
    return tuple(event.fields[key] for key in ("handle", "handle_generation", "buffer"))


def aio_dependencies(events):
    submitted = {}
    for event in events.values():
        if event.kind != "AIO_SUBMIT":
            continue
        identity = aio_identity(event)
        require(identity not in submitted and event.fields["handle_generation"] > 0,
                f"{event.key}: duplicate or invalid native AIO position")
        submitted[identity] = event
    dependencies = {}
    for event in events.values():
        if event.kind != "AIO_WAIT":
            continue
        if event.fields["handle_generation"] == 0:
            target = events.get((event.producer, event.fields["request"]))
            require(event.fields["handle"] == 0xFFFFFFFF and event.fields["buffer"] > 0 and
                    target is not None and target.kind == "REQUEST" and target.fields["scope"] != 2,
                    f"{event.key}: invalid unpublished native AIO wait sentinel")
            continue
        require(event.fields["handle"] != 0xFFFFFFFF,
                f"{event.key}: published native AIO wait carries invalid handle sentinel")
        source = submitted.get(aio_identity(event))
        require(source is not None and (
                    (source.producer != event.producer and source.time_ns <= event.time_ns) or
                    (source.producer == event.producer and source.sequence < event.sequence)),
                f"{event.key}: wait has no observed prior submission")
        origin = events.get((source.producer, source.fields["request"]))
        target = events.get((event.producer, event.fields["request"]))
        require(origin is not None and target is not None and origin.kind == target.kind == "REQUEST" and
                origin.fields["scope"] != 2 and target.fields["scope"] != 2 and
                all(origin.fields[key] == target.fields[key] for key in (*PAGE_FIELDS, "generation")),
                f"{event.key}: foreign wait disagrees with the submitted page")
        dependencies[event.key] = source.key
    return dependencies


def validate_transactions(sources, status):
    for producer, events in sources.items():
        transactions = {}
        swaps = []
        deletes = defaultdict(set)
        epochs = defaultdict(set)
        # Physical registry records the native backend/transaction even when
        # the operation has no matching logical DDL record.
        for epoch in status["generations"]:
            if epoch["producer"] == producer and epoch["fork"] == 0:
                locator = tuple(epoch[key] for key in ("spc", "db", "rel", "proc_number"))
                epochs[epoch["transaction"], locator].add(epoch["action"])
        for event in events:
            txn = event.transaction
            fields = event.fields
            if event.kind == "TRANSACTION":
                require(txn != 0 and txn == fields["transaction"],
                        f"{event.key}: transaction event lacks its native ID")
                action = fields["action"]
                sub = fields["subtransaction"]
                if action == 1:
                    require(txn not in transactions and sub == 1,
                            f"{event.key}: duplicate transaction root")
                    transactions[txn] = {1: [0, 0]}
                    continue
                tree = transactions.get(txn, {})
                if action == 5:
                    parent = fields["parent"]
                    require(sub not in tree and parent in tree and tree[parent][1] == 0,
                            f"{event.key}: unknown subtransaction parent")
                    tree[sub] = [parent, 0]
                else:
                    require(action in (2, 3, 4, 6, 7) and sub in tree and tree[sub][1] == 0 and
                            fields["parent"] == tree[sub][0], f"{event.key}: invalid transaction end")
                    tree[sub][1] = action
            elif event.kind in ("LOCATOR_SWAP", "STORAGE_DELETE"):
                require(event.subtransaction in transactions.get(txn, {}),
                        f"{event.key}: DDL has no observed transaction and subtransaction")
                if event.kind == "LOCATOR_SWAP":
                    swaps.append(event)
                else:
                    backend = fields["temp_backend"]
                    if backend == 0xffffffff:
                        backend = -1
                    locator = (fields["spc"], fields["db"], fields["rel"], backend)
                    tree = transactions[txn]
                    action = tree[event.subtransaction][1]
                    require(action in (2, 3, 7) and
                            fields["selected"] == int(bool(fields["at_commit"]) == (action == 2)),
                            f"{event.key}: delete decision differs from native xact outcome")
                    deletes[txn, locator].add((event.subtransaction, fields["at_commit"],
                                               fields["selected"]))
        seen = set()
        for swap in swaps:
            tree = transactions[swap.transaction]
            sub = swap.subtransaction
            disposition = 0
            while sub:
                parent, action = tree[sub]
                if action in (2, 3, 7):
                    disposition = action
                    break
                sub = parent
            old, new = (tuple(swap.fields[f"{side}_{key}"] for key in ("spc", "db", "rel")) +
                        (swap.fields[f"{side}_backend"]
                         if swap.fields[f"{side}_backend"] != 0xffffffff else -1,)
                        for side in ("old", "new"))
            key = swap.transaction, swap.fields["oid"]
            require(key not in seen and old != new and disposition in (2, 3, 7),
                    f"{swap.key}: ambiguous repeated swap or missing transaction decision")
            seen.add(key)
            old_actions = deletes[swap.transaction, old]
            new_actions = deletes[swap.transaction, new]
            commit = disposition == 2
            require((sub, 1, int(commit)) in old_actions and
                    (sub, 0, int(not commit)) in new_actions and
                    1 in epochs[swap.transaction, new] and
                    epochs[swap.transaction, old if commit else new].intersection((3, 4)),
                    f"{swap.key}: logical swap lacks matching physical creation/removal evidence")


def order_events(by_producer, reverse_ties=False):
    events = {event.key: event for items in by_producer.values() for event in items}
    aio_edges = aio_dependencies(events)
    predecessors = dict.fromkeys(events, 0)
    successors = defaultdict(list)
    for key, event in events.items():
        dependencies = set()
        if event.sequence > 1:
            dependencies.add((event.producer, event.sequence - 1))
        if event.kind == "EDGE":
            dependencies.add((event.fields["from_producer"], event.fields["from_sequence"]))
        if key in aio_edges and aio_edges[key][0] != event.producer:
            dependencies.add(aio_edges[key])
        for source in dependencies:
            require(source in events and source != key, f"{key}: invalid causal edge")
            if event.kind == "EDGE":
                require(events[source].time_ns <= event.time_ns,
                        f"{key}: causal barrier reverses observed time")
            predecessors[key] += 1
            successors[source].append(key)

    def order_key(key):
        event = events[key]
        producer = -event.producer if reverse_ties else event.producer
        return event.time_ns, producer, event.sequence, key

    ready = [order_key(key) for key, count in predecessors.items() if count == 0]
    heapq.heapify(ready)
    yielded = 0
    while ready:
        key = heapq.heappop(ready)[-1]
        yield events[key]
        yielded += 1
        for target in successors[key]:
            predecessors[target] -= 1
            if predecessors[target] == 0:
                heapq.heappush(ready, order_key(target))
    require(yielded == len(events), "causal cycle")


def validate(events, oracle=None):
    requests = {}
    origins = set()
    outcomes = {}
    pins = {}
    forwards = defaultdict(list)
    delivered_pins = set()
    aio_attempts = {}
    submissions = {}
    aio_positions = set()
    fatal_positions = set()
    current_phase = {}
    phases = {}
    for event in events:
        fields = event.fields
        if event.kind == "WINDOW":
            current_phase[event.producer] = fields["phase"]
        phases[event.key] = current_phase.get(event.producer)
        request = (event.producer, fields.get("request"))
        if event.kind == "REQUEST":
            origin = (event.producer, *(fields[k] for k in
                      ("stream", "cycle", "ordinal", "position")))
            require(origin not in origins, f"duplicate request origin {origin}")
            require(fields["ordinal"] > 0 and fields["position"] < fields["length"],
                    f"{event.key}: invalid request origin")
            require(fields["fork"] <= 3 and fields["block"] < 0xFFFFFFFF,
                    f"{event.key}: invalid page identity")
            require(fields["scope"] in (0, 1, 2, 3), f"{event.key}: invalid scope")
            require(bool(fields["ring"]) == bool(fields["ring_id"]),
                    f"{event.key}: inconsistent ring identity")
            origins.add(origin)
            requests[event.key] = event
        elif event.kind in TERMINAL:
            require(request in requests, f"{event.key}: missing request or capture error")
            require(request not in outcomes, f"{request}: multiple outcomes")
            outcomes[request] = event
        elif event.kind == "PIN":
            require(request in requests, f"{event.key}: pin has no request")
            if "generation" in fields:
                require(all(fields[key] == requests[request].fields[key]
                            for key in (*PAGE_FIELDS, "generation", "temp_backend")),
                        f"{event.key}: native pin identity differs from its request")
            require(fields["stream_owned"] in (0, 1), f"{event.key}: invalid pin owner")
            require(fields["owner"] > 0, f"{event.key}: pin lacks a native owner")
            pins[event.key] = request, fields["owner"]
        elif event.kind == "PIN_DELIVER":
            pin = (event.producer, fields["pin"])
            require(pins.get(pin) == (request, fields["owner"]) and pin not in delivered_pins and
                    request not in outcomes, f"{event.key}: invalid native pin delivery")
            delivered_pins.add(pin)
        elif event.kind == "UNPIN":
            pin = (event.producer, fields["pin"])
            require(pins.pop(pin, None) == (request, fields["owner"]), f"{event.key}: unmatched pin")
        elif event.kind in ("AIO_SUBMIT", "AIO_WAIT"):
            require(request in requests and request not in outcomes,
                    f"{event.key}: AIO refers to a missing or closed request")
            if event.kind == "AIO_SUBMIT":
                identity = (event.producer, fields["attempt"], fields["position"])
                require(fields["attempt"] > 0 and identity not in submissions,
                        f"{event.key}: invalid or repeated submitted position")
                submissions[identity] = event
        elif event.kind == "AIO_PAGE":
            require(request in requests and request not in outcomes and
                    fields["attempt"] > 0 and fields["handle_generation"] > 0 and
                    1 <= fields["status"] <= 5,
                    f"{event.key}: AIO position is not linked to a live request")
            attempt = (event.producer, fields["attempt"])
            physical = tuple(fields[key] for key in ("io_owner", "handle", "handle_generation"))
            require(aio_attempts.setdefault(attempt, physical) == physical,
                    f"{event.key}: one attempt names different native handles")
            position = attempt + (fields["position"],)
            submitted = submissions.get(position)
            require(submitted is not None and all(fields[k] == submitted.fields[k] for k in
                    ("request", "io_owner", "handle", "handle_generation")),
                    f"{event.key}: completion differs from submitted position")
            require(position not in aio_positions, f"{event.key}: duplicate AIO position")
            aio_positions.add(position)
            if fields["status"] in (4, 5):
                fatal_positions.add(request)
        elif event.kind == "FORWARD":
            require(request in requests and request not in outcomes,
                    f"{event.key}: orphaned or completed forwarded request")
            require(all(fields[key] == requests[request].fields[key] for key in
                        ("stream", "cycle", "ordinal", "length", "position", "ring_id", "block")),
                    f"{event.key}: repass context differs from original request")
            forwards[request].append(event)
    require(all(event.kind != "DISCARD" or event.fields["reason"] != 4 or
                requests[key].fields["mode"] == 257 for key, event in outcomes.items()),
            "intermediate extension discard is unrelated to extension")
    require(requests.keys() == outcomes.keys(), "request with no outcome")
    require(all(outcomes[key].kind == "DISCARD" and outcomes[key].fields["reason"] == 4
                for key, request in requests.items() if request.fields["mode"] == 257),
            "an internal extension buffer was presented as delivered")
    require(not pins, "unreleased observed pin")
    require(all(outcomes[key].kind == "ERROR" and outcomes[key].fields["reason"] == 2
                for key in fatal_positions), "fatal AIO position has no matching error")

    if oracle is not None:
        for record in oracle:
            proc = record["producer"]
            match = record.get("filter", {})
            case = record.get("case")
            phase = record.get("phase")
            scoped = [event for event in events if event.producer == proc and
                      (phase is None or phases[event.key] == phase)]
            selected = []
            for event in scoped:
                request_id = event.fields.get("request")
                source = requests.get((proc, request_id)) if request_id else event
                if source is not None and all(source.fields.get(k) == v for k, v in match.items()):
                    selected.append(event)
            visits = [event for event in selected if event.kind == "REQUEST"]
            require([event.fields["block"] for event in visits] == record["blocks"],
                    f"producer {proc}: unexpected requests")
            for kind, count in record["counts"].items():
                require(sum(event.kind == kind for event in selected) == count,
                        f"producer {proc}: independently counted {kind} differs")
            if case in ("C2-full", "C2-drain"):
                require(len(visits) == 4 and [e.fields["block"] for e in visits] == list(range(4)),
                        f"{case}: expected four native visits in order")
                head, second, forwarded, _ = visits
                require(head.fields["stream"] != 0 and all(
                    all(event.fields[key] == head.fields[key] for key in
                        ("stream", "cycle", "ring_id", "ring"))
                    and event.context == head.context for event in visits),
                    f"{case}: requests cross flow, cycle, context or ring")
                require(all(event.fields["ordinal"] == head.fields["ordinal"] and
                            event.fields["position"] == i and
                            event.fields["length"] == head.fields["length"]
                            for i, event in enumerate((head, second, forwarded))),
                        f"{case}: split prefix and repass have different origins")
                require([len(forwards[event.key]) for event in visits] == [0, 0, 1, 0],
                        f"{case}: request 2 was not the sole repass")
                expected = [("CONSUME", 0)] * 4 if case == "C2-full" else (
                    [("CONSUME", 0)] + [("DISCARD", 1)] * 3)
                require([(outcomes[event.key].kind, outcomes[event.key].fields["reason"])
                         for event in visits] == expected, f"{case}: wrong outcome by origin")
            if case in ("C1b", "C5-read", "C5-write"):
                page = record.get("dirty_page")
                require(phase is not None and isinstance(page, dict) and set(page) == set(PAGE_FIELDS),
                        f"{case}: missing native phase or complete dirty page")
                dirty = [event.fields for event in scoped if event.kind == "DIRTY" and
                         all(event.fields[key] == page[key] for key in PAGE_FIELDS[:-1])]
                expected = {"C1b": 2, "C5-read": 0, "C5-write": 1}[case]
                require(len(dirty) == expected and all(
                    all(fields[key] == page[key] for key in PAGE_FIELDS) for fields in dirty),
                        f"{case}: dirty marks differ by producer, phase or block")
    return requests, outcomes


def page_generations(events):
    """Infer only epochs comparable with each request under recorded causality."""
    aio_edges = aio_dependencies({event.key: event for event in events})
    local = defaultdict(dict)
    ancestry = {}
    lifecycle = defaultdict(list)
    requests = []
    for event in events:
        clock = local[event.producer].copy()
        sources = []
        if event.kind == "EDGE":
            sources.append((event.fields["from_producer"], event.fields["from_sequence"]))
        if event.key in aio_edges and aio_edges[event.key][0] != event.producer:
            sources.append(aio_edges[event.key])
        for source_id in sources:
            for producer, sequence in ancestry[source_id].items():
                clock[producer] = max(clock.get(producer, 0), sequence)
        clock[event.producer] = event.sequence
        ancestry[event.key] = clock
        local[event.producer] = clock
        if event.kind in ("REQUEST", "RELATION"):
            locator = tuple(event.fields[key] for key in ("spc", "db", "rel"))
            if event.kind == "RELATION":
                lifecycle[locator].append(event)
            else:
                requests.append((event, locator))

    def before(first, second):
        return ancestry[second.key].get(first.producer, 0) >= first.sequence

    for request, locator in requests:
        affected = (
            event for event in lifecycle[locator]
            if request.fields["scope"] != 2 and event.fields["action"] not in (4, 6, 7) and
            event.fields["fork"] in (request.fields["fork"], 255) and
            (event.fields["action"] != 2 or
             event.fields["current"] < event.fields["prior"] and
             request.fields["block"] >= event.fields["current"])
        )
        generation = "initial"
        last = None
        incomparable = False
        for event in affected:
            if before(request, event):
                continue
            if not before(event, request):
                incomparable = True
                continue
            if last is not None and not before(last, event):
                generation = None
                incomparable = True
                break
            last = event
            generation = (None if event.fields["action"] in (3, 5) else
                          f"{event.producer}.{event.sequence}")
        # Local temporary files have a producer-specific namespace.
        if generation is not None and request.fields["scope"] == 2:
            generation = f"local.{request.fields['temp_backend']}.{generation}"
        yield request.key, (generation, incomparable)

def export(events, outcomes, output):
    generation = dict(page_generations(events))
    output.mkdir()
    with (output / "requests.csv").open("w", newline="") as reqfile, \
         (output / "outcomes.csv").open("w", newline="") as resultfile:
        req = csv.writer(reqfile)
        result = csv.writer(resultfile)
        req.writerow(("producer", "request", "time_ns", *PAGE_FIELDS, "generation",
                      "scope", "stream", "cycle", "ordinal", "position", "outcome"))
        result.writerow(("producer", "request", "time_ns", "outcome", "reason"))
        for event in events:
            if event.kind == "REQUEST":
                native = event.fields["generation"]
                identity = (f"local.{event.fields['temp_backend']}.{native}"
                            if event.fields["scope"] == 2 else native)
                req.writerow((event.producer, event.sequence, event.time_ns,
                              *(event.fields[key] for key in PAGE_FIELDS), identity, event.fields["scope"],
                              *(event.fields[key] for key in
                                ("stream", "cycle", "ordinal", "position")),
                              outcomes[event.key].kind))
            elif event.kind in TERMINAL:
                result.writerow((event.producer, event.fields["request"], event.time_ns,
                                 event.kind, event.fields["reason"]))
    with (output / "shared-demand.csv").open("w", newline="") as file:
        demand = csv.writer(file)
        demand.writerow(("producer", "request", "time_ns", *PAGE_FIELDS,
                         "scope", "stream", "cycle", "ordinal", "position"))
        for event in events:
            if (event.kind == "REQUEST" and event.fields["scope"] == 1 and
                    event.fields["mode"] != 257):
                demand.writerow((event.producer, event.sequence, event.time_ns,
                                 *(event.fields[key] for key in PAGE_FIELDS),
                                 *(event.fields[key] for key in
                                   ("scope", "stream", "cycle", "ordinal", "position"))))
    with (output / "generation-diagnostics.csv").open("w", newline="") as file:
        diagnostic = csv.writer(file)
        diagnostic.writerow(("producer", "request", "unordered_lifecycle"))
        for key, (_, incomparable) in generation.items():
            diagnostic.writerow((*key, int(incomparable)))
    with (output / "events.jsonl").open("w") as file:
        for event in events:
            print(json.dumps(vars(event), separators=(",", ":")), file=file)


def legacy_rows(path, layout, source):
    with path.open("rb") as file:
        previous = 0
        ordinal = 0
        while raw := file.read(layout.size):
            require(len(raw) == layout.size, f"{path.name}: partial legacy record")
            ns, db, rel, block, fork, found, strategy, pad = layout.unpack(raw)
            require(ns >= previous and block < 0xFFFFFFFF and fork <= 3 and
                    found in (0, 1) and strategy in (0, 1) and pad == 0,
                    f"{path.name}: invalid legacy fields at record {ordinal}")
            previous = ns
            ordinal += 1
            yield (ns, source, ordinal, db, rel, block, fork, strategy)


def import_legacy(descriptor):
    info = json.loads(descriptor.read_text())
    require(info["format"] == "EXP-25" and
            info["commit"] == "62ee5bb754bb77b5955c10b25f09a6ac6b46f7b5" and
            info["scope"] and info["files"], "missing EXP-25 provenance")
    require(info["endian"] in ("little", "big"), "legacy byte order required")
    require(len(set(info["files"])) == len(info["files"]), "duplicate legacy source")
    layout = struct.Struct(("<" if info["endian"] == "little" else ">") + LEGACY_FIELDS)
    rows = heapq.merge(*(legacy_rows(descriptor.parent / path, layout, index)
                         for index, path in enumerate(info["files"], 1)))
    # Stage stdout until every source has passed validation.
    with tempfile.TemporaryFile(mode="w+") as staged:
        writer = csv.writer(staged)
        writer.writerow(("time_ns", "source", "ordinal", "db", "rel", "block", "fork",
                         "strategy_present", "order_ambiguous"))
        groups = itertools.groupby(rows, key=lambda row: row[0])
        for _, group in groups:
            tied = list(group)
            ambiguous = len({row[1] for row in tied}) > 1
            for row in tied:
                writer.writerow((*row, int(ambiguous)))
        staged.seek(0)
        for line in staged:
            sys.stdout.write(line)
    print("EXP-25 descriptive import; generation, tablespace, outcomes, writes, pins and "
          "capture completeness unknown", file=sys.stderr)


def assemble(descriptor, status_path, output):
    require(not output.exists(), "manifest destination exists")
    manifest = json.loads(descriptor.read_text())
    status = json.loads(status_path.read_text())
    require(manifest.get("coverage") == "development", "capture requires a coverage declaration")
    capture = uuid.UUID(manifest["capture_id"])
    slots = verify_inventory(status, capture)
    manifest["native_status"] = status
    manifest["refused_workers"] = status["refused_workers"]
    expected = [slot["id"] for slot in slots]
    manifest["expected_producers"] = expected
    manifest["format"] = "PGTRC002"
    manifest["segments"] = []
    manifest["reserved_bytes"] = status["reserved_bytes"]
    observed = {}
    for entry in status["producers"]:
        producer = entry["id"]
        require(entry["sealed"] and not entry["overflow"], f"producer {producer} incomplete")
        path = output.parent / f"producer-{producer}.trace"
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        events = list(segment(path, capture, producer, 0))
        observed[producer] = events
        counts = Counter(event.kind for event in events)
        manifest["segments"].append({
            "producer": producer, "ordinal": 0, "file": path.name,
            "sealed": entry["sealed"], "overflow": entry["overflow"],
            "bytes": entry["bytes"], "events": entry["events"], "counts": dict(counts),
            "sha256": digest,
        })
    manifest["dictionary"] = capture_dictionary(observed)
    del observed
    with tempfile.NamedTemporaryFile(mode="w", dir=output.parent, delete=False) as staged:
        json.dump(manifest, staged, indent=2)
        path = Path(staged.name)
    try:
        _, sources = read_capture(path)
        validate(list(order_events(sources)))
        os.link(path, output)
    finally:
        path.unlink()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("validate", "export"):
        command = sub.add_parser(name)
        command.add_argument("manifest", type=Path)
        command.add_argument("--oracle", type=Path)
        command.add_argument("--reverse-ties", action="store_true")
        if name == "export":
            command.add_argument("output", type=Path)
    sub.add_parser("legacy").add_argument("descriptor", type=Path)
    assembler = sub.add_parser("assemble")
    assembler.add_argument("descriptor", type=Path)
    assembler.add_argument("status", type=Path)
    assembler.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "legacy":
            import_legacy(args.descriptor)
        elif args.command == "assemble":
            assemble(args.descriptor, args.status, args.output)
        else:
            manifest, by_producer = read_capture(args.manifest)
            events = list(order_events(by_producer, args.reverse_ties))
            oracle = json.loads(args.oracle.read_text()) if args.oracle else None
            requests, outcomes = validate(events, oracle)
            # This reader can audit a partial instrumentation build, never certify it.
            require(manifest.get("coverage") == "development", "unsupported coverage declaration")
            if args.command == "export":
                export(events, outcomes, args.output)
            print(f"Development capture: {len(events)} events, {len(requests)} requests")
    except (InvalidTrace, OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"Trace refused: {error}\n")


if __name__ == "__main__":
    main()

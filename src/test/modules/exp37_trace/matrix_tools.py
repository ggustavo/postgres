#!/usr/bin/env python3
"""Prepare offline EXP-37 fixtures and summarize the predeclared C8 pairs."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import statistics
import struct

from trace_tool import FRAME, LAYOUTS, WIDTH_FORMAT, read_capture


def write_json(path, data):
    with path.open("x") as file:
        json.dump(data, file, indent=2)


def legacy_fixtures(output):
    output.mkdir()
    layout = struct.Struct("<QIIIBBBB")
    for name, hit in (("hit", 1), ("miss", 0)):
        path = output / f"{name}.trace"
        path.write_bytes(layout.pack(1, 1, 7, 7, 0, hit, 1, 0))
        write_json(output / f"{name}.json", {
            "format": "EXP-25",
            "commit": "62ee5bb754bb77b5955c10b25f09a6ac6b46f7b5",
            "scope": "C7 synthetic",
            "endian": "little",
            "files": [path.name],
        })
    (output / "partial.trace").write_bytes((output / "hit.trace").read_bytes()[:-1])
    descriptor = json.loads((output / "hit.json").read_text())
    descriptor["files"] = ["partial.trace"]
    write_json(output / "partial.json", descriptor)


def c6_mutations(original, output):
    manifest, sources = read_capture(original)
    if len(sources) != 1 or len(manifest["segments"]) != 1:
        raise ValueError("C6 mutations require the single-producer C1a capture")
    producer, originals = next(iter(sources.items()))
    entry = manifest["segments"][0]
    source = original.parent / entry["file"]
    output.mkdir()
    for corruption in ("truncated", "missing", "changed", "duplicate-origin"):
        dest = output / corruption
        dest.mkdir()
        trace = dest / source.name
        if corruption == "missing":
            pass
        elif corruption == "truncated":
            trace.write_bytes(source.read_bytes()[:-1])
        elif corruption == "changed":
            content = bytearray(source.read_bytes())
            content[-1] ^= 1
            trace.write_bytes(content)
        else:
            shutil.copyfile(source, trace)
        write_json(dest / "manifest.json", manifest)

    duplicated = output / "duplicate-origin"
    recorded = duplicated / source.name
    # The mismatch must be semantic: identical origin with a fresh request ID
    # and a new, consistent terminal event. The original references stay closed.
    request = next(event for event in originals if event.kind == "REQUEST")
    timestamp = originals[-1].time_ns
    sequence = originals[-1].sequence + 1
    fields = request.fields
    payload = struct.pack("<" + "".join(WIDTH_FORMAT[w] for w in LAYOUTS[6][1]),
                          *(fields[key] for key in LAYOUTS[6][2].split()))
    terminal = struct.pack("<QB", sequence, 0)
    with recorded.open("ab") as file:
        for number, content in ((6, payload), (7, terminal)):
            file.write(FRAME.pack(number, 0, FRAME.size + len(content), sequence,
                                  timestamp, request.context, request.transaction,
                                  request.subtransaction))
            file.write(content)
            sequence += 1
    counts = Counter(event.kind for event in originals)
    counts.update(("REQUEST", "CONSUME"))
    entry["counts"] = dict(counts)
    entry["events"] += 2
    entry["bytes"] = recorded.stat().st_size
    with recorded.open("rb") as file:
        entry["sha256"] = hashlib.file_digest(file, "sha256").hexdigest()
    slot = manifest["native_status"]["producers"][producer - 1]
    slot["events"] = entry["events"]
    slot["bytes"] = entry["bytes"]
    # Replace only the generated copy of the manifest.
    (duplicated / "manifest.json").write_text(json.dumps(manifest, indent=2))


def c8_summary(samples):
    pairs = json.loads(samples.read_text())
    if [pair.get("order") for pair in pairs] != ["AB", "BA", "AB"]:
        raise ValueError("C8 requires the three predeclared AB, BA, AB pairs")
    changes = []
    for pair in pairs:
        if not pair["window_valid"] or not all(pair[key] > 0 for key in ("off_ns", "on_ns")):
            raise ValueError("C8 invalid measurement window or duration")
        changes.append(100 * (pair["on_ns"] / pair["off_ns"] - 1))
    mean = statistics.mean(changes)
    half_width = 4.3026527299 * statistics.stdev(changes) / (len(changes) ** 0.5)
    high = mean + half_width
    verdict = ("failed" if mean > 10 or max(changes) > 20 else
               "inconclusive" if high > 10 else "accepted")
    print(json.dumps({"paired_pct": changes, "mean_pct": mean,
                      "student95_pct": [mean - half_width, high], "verdict": verdict}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    legacy = sub.add_parser("legacy-fixtures")
    legacy.add_argument("output", type=Path)
    mutations = sub.add_parser("mutations")
    mutations.add_argument("original", type=Path)
    mutations.add_argument("output", type=Path)
    report = sub.add_parser("cost")
    report.add_argument("samples", type=Path)
    args = parser.parse_args()
    if args.command == "legacy-fixtures":
        legacy_fixtures(args.output)
    elif args.command == "mutations":
        c6_mutations(args.original, args.output)
    else:
        c8_summary(args.samples)


if __name__ == "__main__":
    main()

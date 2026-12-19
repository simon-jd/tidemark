#!/usr/bin/env python3
"""Build pinned Go trees and replay the WAL-synced 1 GiB workload."""
import argparse
import fcntl
import io
import itertools
import json
import os
import platform
import subprocess
import tarfile
import tempfile
from statistics import median, stdev
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV = dict(os.environ, GOMAXPROCS="2", CGO_ENABLED="1", GOFLAGS="")


def run(*args, cwd=ROOT):
    return subprocess.check_output(args, cwd=cwd, env=ENV)


def build(rev, target):
    sha = run("git", "rev-parse", "--verify", "--end-of-options", rev + "^{commit}").decode().strip()
    archive = run("git", "archive", sha, "engine", "vfs", "go.mod", "go.sum", "bench/pebble")
    with tarfile.open(fileobj=io.BytesIO(archive)) as src:
        src.extractall(target, filter="data")
    binary = target / "enginebench"
    run("go", "build", "-trimpath", "-buildvcs=false", "-o", binary, ".", cwd=target / "bench/pebble")
    return sha, binary


def trial(build_info, seed, stem, scratch, pattern, profile=False):
    sha, binary = build_info
    flags = ["-qualify", "-root", scratch, "-backend", "tidemark", "-seed", str(seed),
             "-mib", "1024", "-reads", "100000", "-batch", "256", "-fill", pattern]
    if profile:
        prof = scratch / (stem.name + ".prof")
        flags.extend(["-cpuprofile", prof])
    result = json.loads(run(binary, *flags))
    result.update(revision=sha, system=platform.system(), arch=platform.machine(),
                  kernel=platform.release(), profile=profile)
    if (result["records"], result["synced_batches"], result["verified_readrandom"],
            result["gomaxprocs"]) != (262144, 1024, 100000, 2):
        raise ValueError("incomplete or different workload")
    stem.with_suffix(".json").write_text(json.dumps(result, indent=2) + "\n")
    if profile:
        stem.with_suffix(".txt").write_bytes(run("go", "tool", "pprof", "-top", "-cum", binary, prof))
    print(stem.name, "durable rows/s", round(result["timing"]["records_per_s_including_flush"]),
          "file bytes/user byte", round(result["write_amplification"], 3), flush=True)
    return result["timing"]["full_scan_sha256"]


def summarize(out, arms):
    """Validate every arm against the same seed and report within-run quantiles."""
    series = {arm: [] for arm in arms}
    for i in range(1, 7):
        hashes = set()
        for arm in series:
            row = json.loads((out / f"{i}-{arm}.json").read_text())
            if row["profile"] or row["seed"] != i:
                raise ValueError(f"invalid timing for {arm} in group {i}")
            hashes.add(row["timing"]["full_scan_sha256"])
            series[arm].append(row)
        if len(hashes) != 1:
            raise ValueError(f"state mismatch in group {i}")

    metrics = {
        "throughput": lambda x: x["timing"]["records_per_s_including_flush"],
        "VFS amplification": lambda x: x["write_amplification"],
        "CPU s": lambda x: x["timing"]["fill_cpu_ns"] / 1e9,
        "allocated GiB": lambda x: x["timing"]["fill_allocated_bytes"] / 2**30,
        "GC pause ms": lambda x: x["timing"]["fill_gc_pause_ns"] / 1e6,
        "peak RSS MiB": lambda x: x["process_max_rss_kib"] / 1024,
        "flush s": lambda x: x["flush_seconds"],
        "data blocks": lambda x: x["tidemark"]["BlockReads"],
        "compaction reads": lambda x: x["tidemark"].get("SequentialCalls", x["tidemark"]["BlockReads"]),
        "lookups/s": lambda x: x["read_ops_per_s"],
    }
    for index, label in enumerate(("p50", "p95", "p99", "p99.9", "max")):
        metrics["batch ms " + label] = lambda x, i=index: x["timing"]["sync_batch_ns"][i] / 1e6
        metrics["read us " + label] = lambda x, i=index: x["timing"]["read_ns"][i] / 1e3
    print("Medians (sample SD) |", " | ".join(series))
    for metric, get in metrics.items():
        display = []
        for rows in series.values():
            values = [get(row) for row in rows]
            display.append(f"{median(values):.4f} ({stdev(values):.4f})")
        print(metric, "|", " | ".join(display))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new folder on the disk being measured")
    parser.add_argument("baseline")
    parser.add_argument("candidate", nargs="?", help="omit for a baseline profile only")
    parser.add_argument("--fill", choices=["fillrandom", "fillseq"], default="fillrandom")
    parser.add_argument("--intermediate", help="also test a third revision in all six possible orders")
    args = parser.parse_args()
    if args.intermediate and not args.candidate:
        parser.error("--intermediate requires a candidate")
    out = args.output.resolve()
    out.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=out) as scratch, (ROOT / ".engine.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        scratch = Path(scratch)
        builds = {"before": build(args.baseline, scratch / "before")}
        if args.intermediate:
            builds["picker"] = build(args.intermediate, scratch / "picker")
        if args.candidate:
            builds["after"] = build(args.candidate, scratch / "after")
        orders = list(itertools.permutations(builds))
        for pair in range(7 if args.candidate else 1):
            arms = orders[(pair - 1) % len(orders)] if pair else tuple(builds)
            hashes = set()
            for name in arms:
                stem = out / f"{pair}-{name}"
                hashes.add(trial(builds[name], pair or 1, stem, scratch, args.fill, pair == 0))
            if len(hashes) != 1:
                raise ValueError(f"reopened states differ in group {pair}")
        if args.candidate:
            summarize(out, builds)


if __name__ == "__main__":
    main()

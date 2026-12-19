#!/usr/bin/env python3
"""Build pinned Go trees and replay the WAL-synced 1 GiB workload."""
import argparse
import fcntl
import io
import itertools
import json
import math
import os
import platform
import subprocess
import tarfile
import tempfile
from pathlib import Path
from statistics import median, stdev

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
    revisions = {}
    env = None
    previous = ""
    orders = list(itertools.permutations(series))
    for i in range(7):
        hashes = set()
        for arm in orders[(i - 1) % len(orders)] if i else series:
            path = out / f"{i}-{arm}.json"
            row = json.loads(path.read_text())
            timing = row["timing"]
            engine = row["tidemark"]
            ident = tuple(row[k] for k in ("arch", "kernel", "go", "system", "fill"))
            if env is None:
                env = ident
            if (ident != env or row["profile"] != (i == 0) or row["seed"] != (i or 1)
                    or row["revision"] != revisions.setdefault(arm, row["revision"])
                    or row["start_utc"] <= previous):
                raise ValueError(f"unexpected configuration, order or revision in {path}")
            previous = row["start_utc"]
            if (row["backend"] != "tidemark" or row["records"] != 262144
                    or row["mib"] != 1024 or row["reads"] != 100000
                    or row["fill"] not in {"fillseq", "fillrandom"}
                    or row["user_bytes"] != 2**30 or row["synced_batches"] != 1024
                    or row["batch"] != 256 or row["verified_readrandom"] != 100000
                    or row["gomaxprocs"] != 2 or engine["Pending"] != 0
                    or engine["DurableSequence"] != row["records"]
                    or engine["Sequence"] != row["records"] or engine["WALBytes"] == 0):
                raise ValueError(f"incomplete or changed workload in {path}")
            rate = row["records"] / (row["fill_seconds"] + row["flush_seconds"])
            total = sum(engine[key] for key in ("WALBytes", "SSTBytes", "ManifestBytes"))
            if (not math.isclose(rate, timing["records_per_s_including_flush"])
                    or not math.isclose(row["records"] / row["fill_seconds"], row["fill_ops_per_s"])
                    or not math.isclose(row["reads"] / row["read_seconds"], row["read_ops_per_s"])
                    or total != engine["BytesWritten"]
                    or not math.isclose(total / row["user_bytes"], row["write_amplification"])):
                raise ValueError(f"inconsistent throughput or byte counters in {path}")
            for metric in ("read_ns", "sync_batch_ns"):
                q = timing[metric]
                if len(q) != 5 or q != sorted(q) or q[0] <= 0:
                    raise ValueError(f"invalid latencies in {path}")
            hashes.add(timing["full_scan_sha256"])
            if i:
                series[arm].append(row)
            elif not path.with_suffix(".txt").is_file():
                raise ValueError(f"missing diagnostic profile for {arm}")
        if len(hashes) != 1 or len(hashes.pop()) != 64:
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
    parser.add_argument("baseline", nargs="?")
    parser.add_argument("--verify", action="store_true", help="check a saved series and print its medians")
    parser.add_argument("candidate", nargs="?", help="omit for a baseline profile only")
    parser.add_argument("--fill", choices=["fillrandom", "fillseq"], default="fillrandom")
    parser.add_argument("--intermediate", help="also test a third revision in all six possible orders")
    args = parser.parse_args()
    if args.verify:
        arms = ["before", "after"]
        if (args.output / "0-picker.json").is_file():
            arms.insert(1, "picker")
        summarize(args.output, arms)
        return
    if not args.baseline:
        parser.error("a baseline commit is required")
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

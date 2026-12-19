#!/usr/bin/env python3
"""Build two pinned Go trees and replay the WAL-synced 1 GiB workload."""
import argparse
import fcntl
import io
import json
import os
import platform
import subprocess
import tarfile
import tempfile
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new folder on the disk being measured")
    parser.add_argument("baseline")
    parser.add_argument("candidate", nargs="?", help="omit for a baseline profile only")
    parser.add_argument("--fill", choices=["fillrandom", "fillseq"], default="fillrandom")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=out) as scratch, (ROOT / ".engine.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        scratch = Path(scratch)
        builds = {"before": build(args.baseline, scratch / "before")}
        if args.candidate:
            builds["after"] = build(args.candidate, scratch / "after")
        for pair in range(7 if args.candidate else 1):
            arms = list(builds)
            if pair and pair % 2 == 0:
                arms.reverse()
            hashes = set()
            for name in arms:
                stem = out / f"{pair}-{name}"
                hashes.add(trial(builds[name], pair or 1, stem, scratch, args.fill, pair == 0))
            if len(hashes) != 1:
                raise ValueError(f"reopened states differ in pair {pair}")


if __name__ == "__main__":
    main()

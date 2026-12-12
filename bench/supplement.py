"""Validate and regenerate the recovery and standalone-engine reports."""
from argparse import ArgumentParser
from itertools import product
import json
from math import isclose
from pathlib import Path
import re

from score import interval


def require(statement, reason):
    if not statement:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_text())


def verify_kills(data):
    samples = data["samples"]
    require(len(samples) == 30, "incomplete failover series")
    for i, r in enumerate(samples, start=1):
        require(r["trial"] == i and r["revision"] == i, "missing write or skipped trial")
        before, after = r["leader_killed"], r["leader_elected"]
        require(1 <= before <= 3 and 1 <= after <= 3 and before != after, "bad leader change")
        require(r["until_ack_us"] > 0, "non-positive duration")
    times = sorted(x["until_ack_us"] for x in samples)
    require((data["p50_us"], data["p95_us"], data["max_us"]) == (times[14], times[28], times[29]),
            "nearest-rank summary differs from samples")


def verify_transfer(r):
    require(r["user_bytes"] == 2**31 and r["operations"] == 8192, "expected 2 GiB")
    require(300_000_000 <= r["offline_us"] and r["until_applied_us"] > 0, "short trial")
    require(0 < r["snapshot_index"] <= r["target_index"] and r["received_snapshot_bytes"] > 0,
            "no snapshot transfer")
    require(re.fullmatch(r"[0-9a-f]{64}", r["kv_sha256"]), "missing state digest")


def verify_engine(r, backend, fill, size, seed):
    require((r["backend"], r["fill"], r["mib"], r["seed"]) == (backend, fill, size, seed), "wrong dataset")
    n = size * 256
    reads = 100000 if fill == "fillrandom" else 0
    require(r["records"] == n and r["user_bytes"] == size << 20, "wrong record count")
    require(r["batch"] == 256 and r["synced_batches"] == size and r["gomaxprocs"] == 2, "settings")
    require(r["fill_seconds"] > 0 and r["flush_seconds"] >= 0 and
            isclose(r["fill_ops_per_s"], n / r["fill_seconds"]), "fill time")
    require(0 < r["sampled_peak_file_bytes"] <= 48 << 30, "disk sample")
    require(r["reads"] == r["verified_readrandom"] == reads, "incomplete reads")
    if reads:
        require(r["read_seconds"] > 0 and isclose(r["read_ops_per_s"], reads / r["read_seconds"]),
                "read throughput")
    if backend == "tidemark":
        stats = r["tidemark"]
        require(stats["DurableSequence"] == stats["Sequence"] == n and stats["Pending"] == 0, "flush")
        total = sum(stats[key] for key in ("WALBytes", "SSTBytes", "ManifestBytes"))
        require(total == stats["BytesWritten"] and stats["WALBytes"] > 0 and
                isclose(r["write_amplification"], total / r["user_bytes"]), "inconsistent writes")
        if reads:
            misses = r["data_block_misses"]
            all_blocks = r.get("data_block_hits", 0) + misses
            require(isclose(r["data_blocks_per_lookup"], all_blocks / reads) and
                    isclose(r["vfs_data_blocks_per_lookup"], misses / reads), "inconsistent block count")


def recovery(directory):
    kills = read(directory / "failover.json")
    transfer = read(directory / "catchup.json")
    verify_kills(kills)
    verify_transfer(transfer)
    table = "\n".join(
        f'| {x["trial"]} | {x["leader_killed"]} | {x["leader_elected"]} | {x["revision"]} | {x["until_ack_us"] / 1000:,.3f} |'
        for x in kills["samples"])
    text = f"""# Recovery on a three-node cluster

## Time to the next acknowledged write

Over [30 leader kills](failover.json), nearest-rank **p50 was {kills['p50_us']/1000:,.3f} ms, p95 was {kills['p95_us']/1000:,.3f} ms and the maximum was {kills['max_us']/1000:,.3f} ms**. These times include election, client rerouting and the replacement leader's first successful write. They do not measure election time in isolation.

One registered client issued a new value for the same key immediately after sending SIGKILL. The measurement began at signal dispatch. After receiving the acknowledgement, the driver checked the value and exact version with a linearizable read, restarted the killed process and waited for all three nodes to apply the write. The next trial started only after this verification. The 100 ms tick and randomized 10–20 tick election settings were unchanged.

| Trial | Killed | Elected | Revision | Until acknowledgement (ms) |
| ---: | ---: | ---: | ---: | ---: |
{table}

## Follower catch-up

Follower {transfer['follower']} was offline for {transfer['offline_us']/1e6:,.6f} s. The surviving pair accepted {transfer['operations']:,} unique keys with 256 KiB values, totaling {transfer['user_bytes']:,} bytes (2 GiB) of user values. After restart the follower reached applied index {transfer['target_index']:,} in **{transfer['until_applied_us']/1e6:,.6f} s**. Its snapshot index was {transfer['snapshot_index']:,}. The InstallSnapshot receiver counted **{transfer['received_snapshot_bytes']:,} payload bytes**. Transport framing and the remaining replicated log entries are outside this counter.

The driver polled for the target index after starting the process. It separately compared the revision and KV digests on the leader and restored follower. Their SHA-256 was `{transfer['kv_sha256']}`. [Raw observation](catchup.json).

## Reproduce

Follow the [protocol](PREREG.md). From the repository root, run `make -C bench build`. With `TM_DATA` pointing to the scratch disk, run `GOMAXPROCS=4 bin/recovery -bin bin -mode failover` and `GOMAXPROCS=4 bin/recovery -bin bin -mode catchup` separately. Collect stdout as `failover.json` and `catchup.json`. Run `python3 bench/supplement.py recovery /path/to/records` to verify and regenerate this page.

This is one host, one shared NVMe and loopback networking. Killing a process leaves the kernel page cache intact. The catch-up experiment has one observation.
"""
    (directory / "failover.md").write_text(text)


def engine(directory):
    target = directory / "amplification"
    primary = read(target / "primary.json")
    verify_engine(primary, "tidemark", "fillrandom", 20480, 1)
    stats = primary["tidemark"]
    rows = []
    for fill, backend in product(("fillseq", "fillrandom"), ("tidemark", "pebble")):
        runs = []
        for seed in range(1, 4):
            filename = f"{backend}-{fill}-{seed}.json"
            r = read(target / filename)
            verify_engine(r, backend, fill, 1024, seed)
            runs.append(r)
        summary = [interval([x[k] for x in runs], digits) if k in runs[0] else "—"
                   for k, digits in (("fill_ops_per_s", 0), ("flush_seconds", 3), ("read_ops_per_s", 0))]
        rows.append("| " + " | ".join([backend, fill] + summary) + " |")
    table = "\n".join(rows)
    text = f"""# Standalone LSM measurements

## Amplification on a 20 GiB random fill

Tidemark wrote **{primary['write_amplification']:.4f} bytes per user byte** at the virtual filesystem interface. The key and value totaled 4,096 bytes for each of {primary['records']:,} unique records. A single writer issued {primary['synced_batches']:,} WAL-synced batches of 256 records. After the final flush, all records were durable, with {stats['Flushes']:,} flushes and {stats['Compactions']:,} compactions.

| Counter | Bytes |
| --- | ---: |
| User keys and values | {primary['user_bytes']:,} |
| WAL | {stats['WALBytes']:,} |
| Sorted tables | {stats['SSTBytes']:,} |
| Manifest and other metadata | {stats['ManifestBytes']:,} |
| Total written | {stats['BytesWritten']:,} |

The driver reopened the database with an empty block cache and verified {primary['verified_readrandom']:,} uniformly sampled successful point lookups. It examined **{primary['data_blocks_per_lookup']:.5f} data blocks per lookup**. Of these, {primary['vfs_data_blocks_per_lookup']:.5f} required a VFS read. The cache recorded {primary.get('data_block_hits',0):,} hits and {primary['data_block_misses']:,} misses. Index and filter reads are excluded. The OS page cache remained warm, so these counts cannot be interpreted as physical SSD requests.

The [primary run](amplification/primary.json) sustained {primary['fill_ops_per_s']:,.0f} inserted records/s and {primary['read_ops_per_s']:,.0f} verified reads/s. The final flush and drain took {primary['flush_seconds']:.3f} s. The largest sampled sum of file sizes was {primary['sampled_peak_file_bytes']:,} bytes. Samples can miss short-lived peaks. Write counters include file rewrites and exclude filesystem journaling and SSD-internal work.

## Matched 1 GiB microbenchmarks

[All runs](amplification/) used seeds 1–3. Each cell shows the median and full observed [minimum–maximum]. Only the random fills are followed by verified random lookups. The last flush is timed separately from insertions.

| Engine | Load | Inserts/s | Final flush (s) | Verified reads/s |
| --- | --- | ---: | ---: | ---: |
{table}

The [driver](../../../bench/pebble/README.md) uses the same key permutation, deterministic values, batch size, WAL sync, two Go scheduler threads and level settings for both implementations. Insert rates include value generation, backpressure and sampled file sizes. Read rates include data verification. Tidemark drains eligible compactions on flush. Pebble v2.1.7 can continue background work. Its memtable and level selection policies also differ. These are whole-driver timings on one machine.

Reproduce with the commands and flags in the [measurement protocol](../bench/PREREG.md) and driver README. Save each stdout record as `amplification/primary.json` or `amplification/<backend>-<fill>-<seed>.json`. Run `python3 bench/supplement.py engine /path/to/engine` from the repository root.
"""
    (directory / "amplification.md").write_text(text)


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("kind", choices=("recovery", "engine"))
    cli.add_argument("directory", type=Path)
    args = cli.parse_args()
    {"engine": engine, "recovery": recovery}[args.kind](args.directory)

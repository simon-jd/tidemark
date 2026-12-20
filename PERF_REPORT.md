# Reducing standalone LSM compaction I/O

**Including the final flush, median throughput rose 43.5% from 23,921 to 34,319 records/s.** All 18 timed trials verified their reopened databases.

This experiment replays the existing [1 GiB random-fill protocol](bench/pebble/README.md) on a single writer with the engine WAL enabled. The end-to-end write rate includes draining all eligible compactions. The independent [20 GiB Linux fill](docs/evidence/engine/amplification.md) and [three-node RPC results](docs/evidence/bench/README.md) remain historical measurements on different paths.

## Measurements

| Label | Commit | Change |
|---|---|---|
| A | `8b32e46cadf1c7ab9fd83692007f7eb66d4273f3` | Original engine at `62c114c98d1b15b4c6c2a4af6652374bf9b9af85` with the measurement driver |
| B | `1960acdf757ad8c87dea2d8067b9c3c66b9cb9b8` | Choose by destination overlap |
| C | `ce495b3801b064a25b868e7836a739ef58d1d975` | Also merge contiguous compaction reads |

The [final series](docs/evidence/engine/replay/final/) covers all six orderings of A, B and C. Each value is the median of six runs. Parentheses give sample SD. Latencies are the medians of per-run nearest ranks.

| Measurement | A | B | C | C vs A |
|---|---:|---:|---:|---:|
| Records/s through final flush | 23,921 (2,929) | 28,443 (3,052) | 34,319 (4,005) | +43.5% |
| Records/s through last ACK | 32,907 | 36,306 | 41,282 | +25.5% |
| Final flush, seconds | 2.891 | 1.925 | 1.294 | -55.2% |
| File bytes per input byte | 7.513 (0.013) | 5.733 (0.026) | 5.733 (0.026) | -23.7% |
| SST GiB written | 6.511 | 4.730 | 4.730 | -27.3% |
| Compaction data blocks | 1,419,520 | 959,608 | 959,608 | -32.4% |
| Compaction ReadAt calls | 1,419,520 | 959,608 | 31,021 | -97.8% |
| Fill CPU seconds | 8.793 (0.770) | 7.194 (0.609) | 5.172 (0.759) | -41.2% |
| Allocated GiB during fill | 8.998 | 6.779 | 2.447 | -72.8% |
| Cumulative GC pauses, ms | 25.38 | 24.96 | 9.93 | -60.9% |
| Peak RSS, MiB | 590.1 | 589.1 | 569.4 | -3.5% |
| WAL-synced batch p50, ms | 4.982 | 4.992 | 4.999 | +0.3% |
| WAL-synced batch p95, ms | 8.250 | 8.071 | 8.334 | +1.0% |
| WAL-synced batch p99, ms | 12.861 (4.013) | 12.723 (3.725) | 12.416 (4.097) | -3.5% |
| WAL-synced batch p99.9, ms | 832.193 (231.978) | 498.141 (75.213) | 283.236 (74.237) | -66.0% |
| WAL-synced batch max, ms | 986.676 | 627.778 | 376.653 | -61.8% |
| Verified lookups/s | 134,250 (11,232) | 140,005 (10,937) | 138,512 (10,825) | +3.2% |
| Lookup p50, µs | 6.958 | 6.729 | 6.854 | -1.5% |
| Lookup p95, µs | 10.000 | 9.084 | 9.104 | -9.0% |
| Lookup p99, µs | 15.771 | 14.583 | 14.646 | -7.1% |
| Lookup p99.9, µs | 34.062 | 37.105 | 33.666 | -1.2% |
| Lookup max, µs | 1,023.521 | 823.021 | 952.438 | -6.9% |

C beat A on the primary throughput measure in all six seed-matched groups. The exact two-sided sign test gives p = 0.03125 under independent, exchangeable pairs. C beat B on throughput in five of six groups. In group 5, C reached 26,092 records/s versus B’s 28,264. C reduced compaction read calls, allocated bytes, CPU time and batch p99.9 against B in all six groups. Batch p95 increased 1.0% relative to A. The p99 and point-lookup changes were inconsistent across seeds.

## What the profiles showed

1. **Changing the merge inputs.** The original picker moved the oldest table in each over-budget level above L0, repeatedly pulling overlapping destination files through a merge. In the [A profile](docs/evidence/engine/replay/final/0-before.txt), compaction took 62.28% of CPU samples. SST output accounted for 6,991,108,532 of 8,067,259,389 file bytes written (86.7%). The new picker scans two sorted, disjoint levels in linear time, minimizing overlapping destination bytes per source byte with oldest ID as the tie-breaker. It keeps the existing L0 policy, level sizes, thresholds and complete destination overlap set.
2. **Batching the reads that remain.** In the [B profile](docs/evidence/engine/replay/final/0-picker.txt), positional reads still took 33.53% of CPU samples. The merge loop issued one read per data block. A private window of up to 128 KiB per sequential iterator now groups adjacent blocks. Oversized blocks are still read individually. Each checksum is verified before decoding, and a short read aborts the merge. The [C profile](docs/evidence/engine/replay/final/0-after.txt) put positional reads at 12.84% of CPU samples. Writes were then the largest cost at 68.90%. Eliminating all remaining positional-read CPU work would give at most a 1.15× CPU-time improvement under that fixed mix. This bound excludes wall-time effects from concurrent I/O. Profiles cover fill and drain, exclude lookups and include overlapping stacks.

The [first A/B series](docs/evidence/engine/replay/picker/) ran before changing the reader. All six pairs improved write throughput and reduced file traffic. Median durable throughput rose from 23,034 to 28,314 records/s. File amplification fell from 7.513 to 5.733. Verified random lookup throughput moved from 119,928 to 116,296/s. The final three-way replay is a separate series.

## Ordered-key control

The [sequential comparison](docs/evidence/engine/replay/sequential/) changes only key order. Both arms examined 451,584 data blocks per fill and wrote 3.766 bytes per logical byte. Adjacent reads reduced compaction calls to 14,594. The smaller gain on ordered keys limits how broadly the shuffled-fill speedup can be applied.

| Six alternating pairs | A | C |
|---|---:|---:|
| Records/s through final flush (sample SD) | 32,485 (1,100) | 34,487 (1,197) |
| WAL-synced batch p50 / p95 / p99 / p99.9, ms | 5.035 / 13.966 / 17.215 / 137.474 | 5.021 / 13.970 / 17.085 / 25.638 |
| CPU seconds / allocated GiB | 4.526 / 4.329 | 3.585 / 2.290 |
| Verified lookups/s | 120,870 | 138,135 |
| Lookup p50 / p95 / p99 / p99.9, µs | 7.813 / 10.438 / 18.396 / 39.396 | 6.833 / 9.105 / 15.646 / 36.125 |

## Limitations and checks

- Picking inexpensive ranges can postpone work on heavily overlapped tables, including reclaiming old values. Every over-budget level still drains. Sequential windows trade bounded per-input scratch memory for fewer calls and bypass the point lookup cache. VFS counters exclude device-internal writes and filesystem journaling.
- Batch latency starts before deterministic value generation and ends at the synchronous WAL acknowledgement. All 1,024 batches are included. P99.9 is the second highest observation. Background compaction can force synchronous writer assistance. Throughput includes file-size sampling and the final flush. Lookups use a fresh engine cache and retain the OS page cache. Peak RSS covers warmup through the verified random reads. Aggregated allocations cover the fill and drain.
- The picker is checked against exhaustive overlap calculations on 1,024 layouts. Read tests cover oversized values, deletes, short reads with and without an error, damaged checksums, cache isolation and borrowing across window boundaries. An interrupted compaction must leave the old file set readable, reject later writes and recover all acknowledged data and tombstones across restart.
- Linux process tests require parent-death signaling. [CI](https://github.com/simon-jd/tidemark/actions/workflows/ci.yml) runs the race detector, a five-million-step reference model, 100 crash cuts, three-member failover, all eight two-minute fault controls and one three-minute mixed trial with five server processes. The [Linux run](https://github.com/simon-jd/tidemark/actions/runs/50546928627) passed all four process integration cases and a separate three-minute mixed trial with 115,081 completed calls, 42,589 acknowledged writes, 16 fault windows and no unresolved calls.

## Five-member fault replay

[All 30 mixed trials](https://github.com/simon-jd/tidemark/actions/runs/50560275564) passed on `3c67a5328759aecf80935e2048a324c2340d5f44`. The [records](docs/evidence/chaos/replay/) cover 480 fault windows, 3,200,278 completed calls and 1,182,486 acknowledged mutations. Porcupine checked 65,417 histories. No call had an unknown outcome and no checker timed out. Every trial preserved acknowledged writes and the account total, and all five replicas converged to the same hash.

Each three-minute trial ran on one Linux VM. The call counts describe correctness coverage. The standalone engine comparison above uses a separate workload. The etcd benchmark grid was checked from its archive only. Run `python3 -B scripts/check_campaigns.py replay` for offline verification or `gh workflow run mixed.yml --ref main` to dispatch all 30 trials.

## Reproduce

Use a full clone, Python 3.12+, Git and Go with a C toolchain. The timing host was an Apple M3 Pro with six performance cores, six efficiency cores and 36 GB memory, running macOS 27.0.1 (Darwin 27.0.0, arm64) with Go 1.27.1. The script uses `GOMAXPROCS=2`, `CGO_ENABLED=1`, `go build -trimpath -buildvcs=false` and a new output directory on the measured filesystem. Scratch data was on the built-in Apple SSD AP0512Z using APFS. The machine was shared with other applications. No CPU affinity was set. The three-arm replay wrote 133 GiB at the VFS boundary across measurement and profiling, plus separate warmups. Each invocation removes its transient database.

~~~sh
python3 scripts/replay_engine.py bin/engine-replay \
  8b32e46cadf1c7ab9fd83692007f7eb66d4273f3 ce495b3801b064a25b868e7836a739ef58d1d975 \
  --intermediate 1960acdf757ad8c87dea2d8067b9c3c66b9cb9b8
~~~

The script warms up using a separate 64 MiB database. Each fresh measured database receives 262,144 shuffled 16-byte keys and 4,080-byte values with 256 records per WAL sync. The 64 MiB memtable, 64 MiB block cache, 32 MiB table target, L0 trigger of four and 256 MiB base level are identical. It reopens for 100,000 verified random lookups, then reopens outside timing for a byte-for-byte ordered scan against regenerated data. It requires equal digests per seed. Seeds 1–6 are timed. Group zero is a separate seed-1 CPU profile and is excluded. Use the following commands to check saved observations, rerun the first series or repeat the Linux gates.

~~~sh
python3 scripts/replay_engine.py --verify docs/evidence/engine/replay/final
python3 scripts/replay_engine.py --verify docs/evidence/engine/replay/picker
python3 scripts/replay_engine.py --verify docs/evidence/engine/replay/sequential
python3 scripts/replay_engine.py bin/picker-replay 8b32e46 1960acd
python3 scripts/replay_engine.py bin/ordered-replay 8b32e46 ce495b3 --fill fillseq
make test vet race check-campaigns
make -C bench test verify-evidence
(cd bench/pebble && go test -race ./... && go vet ./...)
GOMAXPROCS=2 go test ./engine -count=1 -timeout 30m -parallel 2 -v \
  -run '^Test(CrashMatrix|EngineModel)$' -args -engine-seeds=1000 -engine-steps=5000
export TM_DATA="$(mktemp -d)"
make integration
make chaos CHAOS_ARGS='--mode smoke --out bin/controls'
make chaos CHAOS_ARGS='--mode mixed --count 1 --out bin/mixed'
~~~

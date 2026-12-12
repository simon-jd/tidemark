# Single-host measurement protocol

Recorded before sampling either backend. The goal is to measure the complete RPC path under matched load, including replication, stable writes and the work done by each implementation. The unit of comparison is one three-node cluster.

## Host and builds

- Linux 7.0.0-42-generic, Intel Core i9-13900K, 24 physical cores / 32 logical CPUs, 129,209,044 KiB RAM. One Samsung SSD 990 EVO Plus 2 TB, ext4 on the NVMe data partition. All three member directories share the device. All networking uses loopback. The OS page cache stays enabled. Each KV server and the load process get GOMAXPROCS=4, with no CPU pinning.
- Tidemark uses Go 1.26.10. Build from the recorded local tree with default options, a 100 ms tick, 10–20 tick elections, a group size limit of 256, checkpoint thresholds of 32,768 entries or 96 MiB, and a 64 MiB memtable. The Raft log is synced before acknowledgement. The application has no second WAL.
- The comparison uses the [official etcd v3.6.17 release](https://github.com/etcd-io/etcd/releases/tag/v3.6.17), Linux amd64 archive, Go 1.26.11. Its SHA-256 is `5c6365e03d0c81f605458f3f9a115f6daaebca08d1fb42d3ab0f1a38fd30909c`. The fetch script checks the pinned digest against the release manifest and the downloaded bytes. The Go driver uses the matching v3 API. See the [etcd configuration reference](https://etcd.io/docs/v3.6/op-guide/configuration/).
- etcd keeps normal fsync, heartbeat, election and snapshot settings. Use an 8 GiB per-member backend quota. Every 50,000 new MVCC revisions, request logical compaction through the latest observed revision minus 10,000. This bounds historical storage for the write-heavy trials. It is extra work for etcd. Tidemark exposes only the latest value. Keep this distinction in the results.
- Fresh directories for each run. Check the ports and take the shared-host measurement lock first. Use one cluster at a time. Clean up the trial before the next one. No injected faults during throughput runs.

## Load and accounting

Each of five workloads runs with 10,000 preloaded keys. Use a finite Zipf distribution with exponent 0.99. Keys have fixed length. Values have either 256 or 4,096 bytes. Closed-loop client concurrency is 1, 8, 32 or 128. A fixed seed per repetition, stage and worker gives each driver the same stream prefix. Each backend starts at the elected leader. Reads are linearizable.

| Workload | Per logical operation |
| --- | --- |
| W-A | 50% GET, 50% PUT |
| W-B | 95% GET, 5% PUT |
| W-C | 100% GET |
| W-W | 100% PUT |
| W-T | Two distinct Zipf keys, test both versions greater than zero, two PUTs in the success branch. Require success. |

For each point, run three independent repetitions per backend, alternating which backend goes first. Warm up for 15 seconds. Drain the warm-up requests and reset the per-worker streams. Measure for 60 seconds. Stop issuing calls at the deadline and include the latency and short drain of the last accepted calls. No coordinated-omission correction. Record all successful end-to-end operation latencies in integer microseconds, minimum 1 µs, with three significant digits. Merge per-worker HDR histograms. Store compressed V2 HDR and JSON summaries, each below 5 MB. Reopen the histograms and verify counts and percentiles.

Report successful operations divided by elapsed seconds, p50, p99 and p99.9, and CPU as the sum of user and system CPU time for the three server processes divided by elapsed wall time (100% = one logical core). Report client CPU separately. Preserve the three raw results and give the median and observed minimum–maximum per metric. Flag request errors, wrong value sizes, failed comparisons, histogram overflow, process exits and incomplete trials. Investigate such runs and retain their failure record before rerunning an affected point. Never count an incomplete trial as valid. There are 40 points, two systems and 240 timed trials. No multi-host or production extrapolation.

## Failure and catch-up

Use default Tidemark elections. For 30 trials, identify a live leader, send SIGKILL and time until the first successfully acknowledged write through the normal retrying client. Confirm the previous leader returns to the committed state before the next trial. Use nearest-rank p50, p95 and maximum. Retain the individual latencies.

Stop one follower for five minutes. Pace 8,192 distinct 256 KiB values (2 GiB of user values) over that interval while the other members continue. Start the follower, then measure wall time until its applied index reaches the leader's final index. Record the received snapshot payload byte counter and compare the recovered user hash with the leader after catch-up. Exclude the hash read from latency. Report actual time, bytes and any deviation from the pacing target.

## Standalone engine

Use the [engine driver](../../../bench/pebble/README.md) with two Go scheduler threads and seed 1. Insert 20 GiB of 16-byte keys plus 4,080-byte values in shuffled order with one sync per 256-record batch. Drain the final flush and eligible compactions. Divide cumulative file bytes written (WAL, tables and metadata) by logical input bytes. This measures VFS write amplification. Device-internal writes and the filesystem journal are outside the counter. Reopen with an empty block cache and sample 100,000 random hits. Report mean data blocks examined and uncached reads per lookup.

For the optional comparison, run both engines with 1 GiB, seeds 1–3, sequential fills and random fills followed by 100,000 random verified reads. Preserve the final flush timing separately and disclose the different compaction policies.

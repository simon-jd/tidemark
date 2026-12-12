# Where the two three-member clusters differed

On this host, **the ranking changed as soon as the tested mix included writes**. Tidemark served more requests per second and had lower p99 latency at all eight read-only settings. The etcd cluster led on both metrics at all 32 settings containing writes, including the workload with 95% reads. The [full table](README.md) gives the three-run range at each point.

The table below takes the smallest and largest ratio across eight settings per row. Each ratio divides Tidemark's median by etcd's median at a fixed value size and client concurrency. For throughput a larger ratio is faster. For latency a smaller ratio is faster.

| Workload | Throughput ratio | p99 ratio | Total server CPU ratio |
| --- | ---: | ---: | ---: |
| W-A · Half reads, half writes | 0.048–0.310 | 2.50–20.14 | 0.29–0.78 |
| W-B · 95% reads | 0.112–0.698 | 2.08–8.89 | 0.24–1.02 |
| W-C · Linearizable reads | 1.022–2.431 | 0.33–0.98 | 1.18–1.45 |
| W-W · Writes | 0.133–0.337 | 3.17–8.55 | 0.25–0.52 |
| W-T · Two comparisons and two writes | 0.111–0.445 | 2.06–6.50 | 0.26–0.61 |

## Reading the numbers

- **Read throughput came with greater CPU use.** At 4 KiB with eight clients, Tidemark served 36,407 reads/s with a p99 of 425 µs. The etcd cluster served 14,978 reads/s at 1,299 µs. Across three servers CPU was 456.3% versus 386.0%, where one logical core accounts for 100%. At 256 B and 128 clients, throughput was much closer at 133,391 versus 130,515 reads/s. The three-run ranges at that point overlap.
- **Writes were the main weakness.** At 256 B with 128 clients splitting reads and writes equally, Tidemark served 669 operations/s at a p99 of 497,407 µs. The etcd cluster served 13,883 operations/s at 24,703 µs. At 4 KiB and 128 clients the two-write transaction reached 457 versus 3,138 transactions/s. The median of the per-run p99.9 latencies was 1,229,823 versus 454,399 µs.
- **Some measurements varied considerably.** With eight clients and 256 B values on the 50/50 mix, Tidemark's p99 ranged from 69,439 to 199,679 µs. Its median was 163,583 µs. The min–max interval shows the observed spread of three repetitions. It supplies no statistical confidence guarantee.

The [server loop](../../../server/node.go) drains calls already waiting when it builds a proposal batch. It can send replication traffic while saving locally. Follower success responses wait for the durability barrier. The [log](../../../raftlog/log.go) persists entries and publishes changes in hard state, including progress of the commit index. Linearizable reads instead wait for quorum confirmation and local application. Those paths give a starting point for profiling the write gap. This experiment did not separate time waiting for storage, queueing, RPCs and application work.

All members used loopback and shared one physical SSD. The clients were closed-loop and logged response time including internal retries. Tidemark kept current values and session replies. The etcd driver also requested logical compaction of version history, 207 times including warm-up. Neither the CPU comparison nor the raw count of calls establishes how independent hosts or devices would behave.

## Traceability

The [protocol](PREREG.md) was committed as `4edc4e1` before timing. Sampling began on 2026-12-12 at 11:10:10 UTC and finished at 16:28:09 UTC. All 240 requested trials completed in the planned order, with three repetitions per backend at each point. No full-duration attempts were excluded or repeated. A separate short lifecycle check is outside the results.

The [CSV](trials.csv) contains 120 rows for each system. Tidemark recorded 101,270,911 operations, including 99,820,316 reads, 1,114,966 puts and 335,629 transactions. The etcd cluster recorded 100,464,636 operations, including 90,561,719 reads, 7,774,597 puts and 2,128,320 transactions. These totals are dominated by the fastest workload. Compare the matched points individually.

| Input | Commit or SHA-256 |
| --- | --- |
| Tidemark source including benchmark | `92a2baa7d00c98689fb08fd4a3e791f82c90327f` |
| tidemarkd executable | `c586af7d348710efb7ae7c95e75ec25e7e72d1e032f7c24e280efea7342948b3` |
| tmbench executable | `9123c99707e5099c5816f0b70d0b274b79f837a13516571812d01ce2f19f3cfc` |
| recovery executable | `02dade0a9c875894678612f5342776717b7d48e44677a06f7b8c4a2ff1698abb` |
| etcd v3.6.17 executable | `b185e71ff67f3f35661fea57967bca11225b3e6268288fccae0cf5d23aecf8c8` |

Each [HDR file](raw/) accompanies a JSON summary. From the repository root, `make -C bench verify-evidence` checks the ordered inventory, decodes the histograms, reconciles operation counts, CPU ticks and percentiles, then regenerates the reports and plots in a temporary directory.

All the cluster comparisons and recovery trials finished on Linux `7.0.0-42-generic`. A reboot preceded the completed [standalone engine runs](../engine/observations.md) on `7.0.0-48-generic`. Each comparison keeps both systems on the same kernel. No interval includes samples from both kernels.

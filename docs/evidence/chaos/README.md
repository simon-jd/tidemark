# Five-process fault tests

Each run used fresh data and five local server processes. Each of the twenty directed peer paths had a separate TCP proxy. Five additional proxies sat between clients and servers. Proxies cut owned connections or dropped response DATA frames. The first and last 15 seconds of a trial had no injected faults. Default elections were used, with a checkpoint every 4,096 applied entries. The power-loss test truncates dirty file tails to their synced lengths before exit. It does not simulate failure of the physical NVMe device.

| Code | Fault |
| --- | --- |
| S | Random 2 / 3 split |
| I | Isolate the observed leader |
| B | Bridge between two groups of two |
| K | SIGKILL and restart |
| P | SIGSTOP and SIGCONT |
| F | Simulated power loss and restart |
| R | Rolling restart of all five members |
| D | Drop replies on the client path to the leader |

Sixteen concurrent clients used one session each. Twelve performed GET, PUT and version-CAS against eight registers. Four performed scans and conditional transfers across five accounts. Calls were paced with 9–22 ms of jitter after each response. At most 32 calls per client ran before a quiescent cut. The harness read all keys at each cut, checked every successful mutation against version deltas and used the previous cut as the next starting state. Each submitted request had a 25-second deadline including the client's transport retries. Unknown outcomes fail the trial. A retry is counted separately from its enclosing logical call.

Porcupine checked register operations by key and account operations against one full balance-and-version vector. The account sum had to equal 500 at every observation. A timed-out history failed the trial. After writes stopped, all five servers had to reach the same applied index, with no uncommitted suffix, and agree on the content hash covering user keys, values and metadata. This test has no cross-machine or independent-disk isolation.


## Two minutes per individual fault

8 of 8 trials passed all four checks under 80 fault windows. Clients completed 177,097 logical operations, including 132,818 register operations and 44,279 five-account operations. They acknowledged 64,885 mutations. There were 0 unresolved calls and 0 checker timeouts in 3,493 histories. The client observed 5,645 transport retries. The client proxies explicitly dropped 796 response frames.

The trial binaries were built from `15d6f5590388`. Each seed links to the observed timestamps, leader, targets, cut links, counts, balances and final SHA-256.

| Seed | Fault order | Operations | Mutations | Unknown | Histories | Linearizable | Acks retained | Sum | Equal hashes |
| ---: | --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| [7001](raw/seed-07001.json) | S S S S S S S S S S | 28,823 | 10,603 | 0 | 570 | pass | pass | 500 | 5/5 |
| [7002](raw/seed-07002.json) | I I I I I I I I I I | 29,804 | 10,926 | 0 | 592 | pass | pass | 500 | 5/5 |
| [7003](raw/seed-07003.json) | B B B B B B B B B B | 27,372 | 9,938 | 0 | 541 | pass | pass | 500 | 5/5 |
| [7004](raw/seed-07004.json) | K K K K K K K K K K | 22,430 | 8,191 | 0 | 440 | pass | pass | 500 | 5/5 |
| [7005](raw/seed-07005.json) | P P P P P P P P P P | 24,016 | 8,789 | 0 | 471 | pass | pass | 500 | 5/5 |
| [7006](raw/seed-07006.json) | F F F F F F F F F F | 23,232 | 8,595 | 0 | 459 | pass | pass | 500 | 5/5 |
| [7007](raw/seed-07007.json) | R R R R R R R R R R | 9,199 | 3,426 | 0 | 180 | pass | pass | 500 | 5/5 |
| [7008](raw/seed-07008.json) | D D D D D D D D D D | 12,221 | 4,417 | 0 | 240 | pass | pass | 500 | 5/5 |

## Replay

~~~sh
make chaos CHAOS_ARGS='--mode smoke --out bin/smoke'
make chaos CHAOS_ARGS='--mode mixed --out bin/mixed'
~~~

Set `TM_DATA` to a scratch directory on the test disk. To request one run add `--start 1 --count 1`. A seed fixes the planned choices. Live elections, time spent on recovery and message delivery remain subject to the OS scheduler.

The initial ten randomly timed power cuts in seed 7006 found zero dirty bytes. They tested restart without losing kernel-buffered bytes. The subsequent mixed schedule can pause an actual WAL write immediately before sync to exercise truncation of a real dirty suffix.

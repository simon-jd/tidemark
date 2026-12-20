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


## Three-minute mixed trials

30 of 30 trials passed all four checks under 480 fault windows. Clients completed 1,345,708 logical operations, including 1,009,281 register operations and 336,427 five-account operations. They acknowledged 494,153 mutations. There were 0 unresolved calls and 0 checker timeouts in 26,482 histories. The client observed 38,269 transport retries. The client proxies explicitly dropped 7,281 response frames.

The trial binaries were built from `90ab2ca89fdb`. Each seed links to the observed timestamps, leader, targets, cut links, counts, balances and final SHA-256.

| Seed | Fault order | Operations | Mutations | Unknown | Histories | Linearizable | Acks retained | Sum | Equal hashes |
| ---: | --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| [10001](raw/seed-10001.json) | S B F I R P K D D I F P R K S B | 43,071 | 15,793 | 0 | 853 | pass | pass | 500 | 5/5 |
| [10002](raw/seed-10002.json) | I S B D R K F P R F P K B S I D | 44,501 | 16,345 | 0 | 872 | pass | pass | 500 | 5/5 |
| [10003](raw/seed-10003.json) | B F I S P K R D K D R P B I S F | 44,875 | 16,733 | 0 | 881 | pass | pass | 500 | 5/5 |
| [10004](raw/seed-10004.json) | S R D B P K F I R I K B F S P D | 38,776 | 14,210 | 0 | 761 | pass | pass | 500 | 5/5 |
| [10005](raw/seed-10005.json) | S K P D F R I B P B F R S K D I | 44,179 | 16,149 | 0 | 872 | pass | pass | 500 | 5/5 |
| [10006](raw/seed-10006.json) | R K D S B F I P S P K I D B F R | 43,292 | 15,825 | 0 | 853 | pass | pass | 500 | 5/5 |
| [10007](raw/seed-10007.json) | R K S B D I P F D B R P I K F S | 44,939 | 16,617 | 0 | 881 | pass | pass | 500 | 5/5 |
| [10008](raw/seed-10008.json) | F D I P R S B K K P I D B F S R | 45,427 | 16,577 | 0 | 893 | pass | pass | 500 | 5/5 |
| [10009](raw/seed-10009.json) | I S D R K B F P K B P R S I F D | 46,552 | 17,104 | 0 | 913 | pass | pass | 500 | 5/5 |
| [10010](raw/seed-10010.json) | K I R F D P S B I P R D K F S B | 46,428 | 17,004 | 0 | 913 | pass | pass | 500 | 5/5 |
| [10011](raw/seed-10011.json) | P F B S I D K R K R D B P I S F | 45,953 | 16,868 | 0 | 900 | pass | pass | 500 | 5/5 |
| [10012](raw/seed-10012.json) | D P F I R B S K D K B S I P R F | 45,209 | 16,629 | 0 | 890 | pass | pass | 500 | 5/5 |
| [10013](raw/seed-10013.json) | R D S I B P K F D B P K I R F S | 43,275 | 15,872 | 0 | 855 | pass | pass | 500 | 5/5 |
| [10014](raw/seed-10014.json) | F P K I R S B D D F B P R K I S | 44,642 | 16,268 | 0 | 880 | pass | pass | 500 | 5/5 |
| [10015](raw/seed-10015.json) | F D S R K P B I S K R P B F D I | 43,746 | 16,011 | 0 | 863 | pass | pass | 500 | 5/5 |
| [10016](raw/seed-10016.json) | D F S R I B K P B P I D F R S K | 44,431 | 16,317 | 0 | 872 | pass | pass | 500 | 5/5 |
| [10017](raw/seed-10017.json) | I D F S R B P K S F K D B P R I | 46,778 | 17,296 | 0 | 920 | pass | pass | 500 | 5/5 |
| [10018](raw/seed-10018.json) | D R F P B K S I D P R K I B S F | 47,606 | 17,468 | 0 | 934 | pass | pass | 500 | 5/5 |
| [10019](raw/seed-10019.json) | D I F B P S K R D B I S F P R K | 45,358 | 16,669 | 0 | 894 | pass | pass | 500 | 5/5 |
| [10020](raw/seed-10020.json) | F B R P I K S D F D B R K I P S | 46,288 | 17,068 | 0 | 914 | pass | pass | 500 | 5/5 |
| [10021](raw/seed-10021.json) | K R D S I P B F R P F K B I S D | 47,175 | 17,376 | 0 | 930 | pass | pass | 500 | 5/5 |
| [10022](raw/seed-10022.json) | R I D F K S B P R F P B K S I D | 46,495 | 17,036 | 0 | 913 | pass | pass | 500 | 5/5 |
| [10023](raw/seed-10023.json) | B F I R D S K P B D I K S P R F | 45,305 | 16,555 | 0 | 893 | pass | pass | 500 | 5/5 |
| [10024](raw/seed-10024.json) | R I D S B K F P S F I P K R D B | 45,477 | 16,700 | 0 | 896 | pass | pass | 500 | 5/5 |
| [10025](raw/seed-10025.json) | F B R S D I P K K B R P I S D F | 44,841 | 16,434 | 0 | 883 | pass | pass | 500 | 5/5 |
| [10026](raw/seed-10026.json) | P D R F K S B I B P F S D I R K | 43,704 | 16,031 | 0 | 862 | pass | pass | 500 | 5/5 |
| [10027](raw/seed-10027.json) | S D R B K F P I B I F S P K R D | 45,110 | 16,607 | 0 | 893 | pass | pass | 500 | 5/5 |
| [10028](raw/seed-10028.json) | F D P R I B S K F I S P R D K B | 43,717 | 16,106 | 0 | 862 | pass | pass | 500 | 5/5 |
| [10029](raw/seed-10029.json) | S P F K D R B I K P R S F D I B | 44,016 | 16,113 | 0 | 861 | pass | pass | 500 | 5/5 |
| [10030](raw/seed-10030.json) | K I F S D P R B F R D S I K P B | 44,542 | 16,372 | 0 | 875 | pass | pass | 500 | 5/5 |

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

## Observing dirty writes

The first isolated power-loss trial passed ten restart cycles. Its ten cuts found zero unsynced tail bytes at the instant of the command. To exercise the storage boundary directly, an additional [two-minute trial](raw/seed-07006-wal.json) with the same seed waited for a real WAL write, held its next sync and issued the power-loss command. The ten cuts discarded 1,677 bytes. All four checks passed over 30,695 completed operations. This extra trial is separate from the eight original controls.

The mixed series also used the WAL barrier. All 60 process power cuts found real dirty bytes and truncated 7,550 bytes across the series. The counter includes any other dirty files observed by the virtual filesystem on that node. No data is added solely to trigger a cut.

## Check the recorded totals

`make check-campaigns` reads the 39 original process reports, the [30 mixed trials after the compaction changes](replay/) and the compressed simulation seed records, verifies coverage and reconciles the counters. This command checks recorded outcomes offline. Re-executing a trial with the commands above runs Porcupine against the new history. The current power-loss control also uses the dirty-WAL barrier. The unarmed control is retained here under its original seed.

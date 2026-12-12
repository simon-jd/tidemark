# Deterministic simulation

**10,000 of 10,000 seeds passed.** The run checked 2,000,000,000 queue events, including the scheduled healing suffix and any final drain. It recorded zero invariant violations, zero illegal histories and 0 checker timeouts. Each seed checked both workloads. The [summary](normal.json) and [per-seed records](normal.jsonl.gz) retain the full counts.

| Observation | Count |
| --- | ---: |
| Scheduled events, 200,000 for each seed | 2,000,000,000 |
| Additional drain events | 0 |
| Register operations | 30,158,494 |
| Five-account operations | 14,811,382 |
| Successful mutations, excluding setup | 21,953,087 |
| Histories passed to Porcupine | 314,923 |
| Leader elections | 1,521,934 |
| Local checkpoints | 1,192,461 |
| Snapshot installs | 339,689 |
| Application entries replayed after restart | 53,961,150 |

## Exposure

| Event family | Injections or proposals |
| --- | ---: |
| bridge | 306,680 |
| crash | 2,281,295 |
| delay | 126,189,373 |
| duplicate | 7,884,115 |
| fsync | 271,466 |
| isolate | 307,768 |
| loss | 20,348,496 |
| membership | 604,424 |
| one way | 307,544 |
| reply loss | 1,959,662 |
| split | 308,453 |
| torn | 1,275,090 |
| transfer | 211,981 |

Membership counts include 207,997 removal proposals, 199,563 learner additions and 196,864 promotions. Counts describe what the scheduler requested. A torn-tail selection can find a clean file, an isolated member can already have stepped down and proposals can lose elections. Configuration changes were applied 2,238,884 times across replicas.

Even seeds use three members and odd seeds use five. Six independent clients use real replicated sessions. Each client retries a timed-out request with the same sequence. The simulator follows the real WAL, application and engine code. A manual scheduler owns background maintenance. Every transition checks the affected logs against persistent prefix digests. There are explicit barriers for votes, appends, reads and current-term commitment. After healing, every in-flight call must have a response, all members must have the committed prefix, and user-state hashes and acknowledged key versions must match.

The model partitions get, put and version-CAS calls by key. Each transfer conditionally debits and credits two of five accounts. Every branch scans the whole ledger. The checker preserves the initial sum of 500 and uses the full vector of values and versions between quiescent cuts. A 60-second timeout fails that seed. The run used 16 independent single-threaded processes and all fault switches. A passing sample is evidence about these schedules, with no claim of exhaustive coverage.

## Defect found during development

In a protocol-only rotation stress run, seed 2 failed to settle after 50,000 events and another 20,000 drain events. A new leader could remove itself before a recently promoted voter learned that it could vote. The remaining members could then fail to elect a leader. Replication responses now carry the durable commit index and the leader delays a removal until retained voters have acknowledged the previous configuration. The reproducer is covered in `TestRemovalWaitsForPromotedSurvivorToKnowItCanVote`. The development schedule differed from the final KV generator. The post-fix rotation run passed 200 × 50,000 events.

## Replay

~~~sh
make sim-short
TM_DATA=/path/to/scratch make sim-long
go test -v ./sim -run '^TestSim$' -args -seed=2 -events=200000
~~~

The replay command writes the event trace. The simulation tests compare a repeated trace byte-for-byte via SHA-256. See the [deliberate mutations](planted-bugs.md) for independent controls.

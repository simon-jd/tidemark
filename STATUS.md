# Implementation status

- [x] T0.1 · 2026-12-12 UTC. Go 1.26.10, grpc-go 1.83.2, protobuf 1.36.12. The name search on GitHub, pkg.go.dev and crates.io found unrelated applications, including an object store and a directory differ, but no Raft KV with the same name. Kept Tidemark.
- Reserved loopback ports 26830–26839 (ten, checked free). Nodes share one gRPC port for KV and peers. Directional proxies can use separate loopback addresses on the same port. Control sockets use Unix domain sockets.
- [x] T0.2 · VFS conformance, crash boundaries, fail-stop sync tests.
- [x] T1.1–T1.4 · Skip list, WAL, sorted tables, leveled compaction, snapshot iteration and hard-linked checkpoints.
- [x] T1.5 · All 100 crash cuts and 1,000 reference-model seeds with 5,000 steps each passed.
- [x] T2.1–T2.4 · Elections and replication, segmented WAL, checkpoint transfer and recovery.
- [x] T3.1 · Protocol-only simulation passed 200 seeds × 50,000 events in 5.094 s on one Go scheduler thread. Trace repeatability is checked separately.
- [x] T4.1 · Branching transactions, atomic replay position, bytewise scans and checkpoint hashing.
- [x] T4.2 · Log-index session and lease IDs, deduplicated replies, acknowledgement watermarks and leader-local expiration scheduling.
- [x] T2.5 · ReadIndex heartbeat witnesses and leader transfers added to simulation. 200 × 50,000 plus deterministic replay and fault switches passed before integration.

- [x] T4.3 · Ready loop, bidirectional peers and checkpoint streams passed in-memory three-server tests. All four process tests passed in 11.104 s including a three-member power cycle, reply loss followed by a leader kill, expiration, and linearizable read after failover.
- [x] T4.4 · KV wire contract frozen at `f2954a4092c3fe3d3e22b442ce709f53e1ffb8af`. Changes to kv.proto must be additive. Client discovery, lost replies, contiguous acknowledgement under concurrency and expiration passed the race detector. The tmctl and faultproxy binaries build.
- [x] T2.6 · The core supports one membership change at a time. Continuous remove, catch-up and promotion exposed a liveness issue when the next leader removed itself before a promoted survivor learned the configuration. The leader now waits for durable commit acknowledgements from retained voters. The protocol run with rotation passed 200 × 50,000 in 4.597 s before merge.
- [x] T3.2 · 10,000 seeds × 200,000 events passed. 314,923 histories, zero invariant violations, illegal histories or timeouts. The integrated short run took 16.207 s.
- [x] T3.3 · All five compile-time mutations detected on seed 1. Each ran 2,000 seeds, with 9,500 non-passing schedules in total.
- [x] T5.1 · Eight two-minute controls passed all four checks in 177,097 calls with no unresolved outcomes or checker timeouts. The ten random power cuts landed on clean log tails. The mixed trials later held a dirty WAL sync before cutting power.
- [x] T6.0 · The comparison protocol was committed before any performance trial. The official etcd v3.6.17 Linux archive matched its SHA-256.
- [x] T2.6 administration · The optional local member socket supports learner addition, promotion and removal, including recovery after promotion and checkpoint.
- [x] T4.3 optional Watch · A separate, opt-in change stream replays complete local revisions in a bounded buffer. The original KV service schema remains unchanged. Stream replay, expired cursors, deduplicated transactions and lease-driven deletion passed under the race detector.
- [x] T5.2 · All 30 mixed trials passed the four checks across 480 fault windows, 1,345,708 logical operations, 494,153 acknowledged mutations and 26,482 histories. No unresolved calls or checker timeouts. All 60 power cuts discarded real dirty tails totaling 7,550 bytes. The separate dirty-WAL control discarded 1,677 bytes in ten cuts.
- [x] T4 interoperability · A real Node client lost the redirect detail when the leader was unknown. A [before/after check](docs/evidence/chaos/redirect.md) reproduced the empty detail on all ten calls and received `NOT_LEADER 0` on all ten calls after `3f3160c`. The service schema is unchanged.
- [x] T6.1 · Completed all 240 timed trials in order, using `92a2baa`. All 240 HDR/JSON pairs verified. Tidemark had higher median throughput and lower median p99 on the eight pure-read points. The etcd cluster led on both metrics at all 32 points with writes. See [observations](docs/evidence/bench/observations.md).
- [x] T6.2 · 30 SIGKILLs to first acknowledged write took 1,397.083 ms at p50, 1,910.414 ms at p95 and 2,014.033 ms at maximum. After 300.000316 s offline and 2 GiB of new values, the follower applied through index 8,194 in 5.989926 s. Received snapshot payload was 2,114,837,765 bytes. Revision and hash matched after catch-up.
- [x] T6.3 · [Amplification and engine comparison](docs/evidence/engine/amplification.md) verified all 5,242,880 records durable and all 100,000 random lookups correct. The file interface recorded 87.0635 bytes per user byte. The comparison includes all 12 smaller Tidemark and Pebble runs. The [reboot note](docs/evidence/engine/observations.md) explains the discarded first attempt and separate kernel versions.
- [x] T7.1 · The [project guide](README.md) links the architecture, defects, full comparison, recovery data, design notes and four decision records. The local example performed a conditional update and read back version two.
- [x] T7.2 · Final local verification passed on Linux 7.0.0-48-generic. Dependency checks, the short simulation, tests, vet, race detection, four process integration cases, both benchmark modules and offline evidence checks succeeded. All 240 HDR/JSON pairs and the regenerated tables and figures matched. The registered cluster timings remain on 7.0.0-42-generic.

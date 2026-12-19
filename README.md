# Tidemark

A transactional key-value store in Go. Tidemark replicates commands with Raft, stores the current state in a local LSM tree and runs the same protocol and storage code inside a deterministic simulator.

~~~mermaid
flowchart LR
  C["Client<br/>session + sequence"] -->|gRPC| L["Leader<br/>ReadIndex + proposals"]
  L <-->|entries / snapshots| R["Followers<br/>durable Raft logs"]
  L --> W["Raft WAL<br/>sync before reply"]
  W -->|committed| K["KV + leases<br/>cached replies"]
  K --> S["LSM tree<br/>data + applied index"]
  S -.->|checkpoint bounds truncation| W
~~~

### What the simulator caught

| Origin | Failure | First signal |
| --- | --- | --- |
| Development | A leader removed itself before a newly promoted survivor learned it could vote | Seed 2 failed to settle after healing |
| Injected | Granted a vote to a candidate with a stale log | Seed 1 · leader completeness |
| Injected | Committed earlier-term entries directly by replica count | Seed 1 · current-term rule |
| Injected | Kept the conflicting suffix of a follower's log | Seed 1 · durable append |
| Injected | Sent a vote before syncing it | Seed 1 · durable vote |
| Injected | Read without confirming a quorum | Seed 1 · read barrier |

[The fix and full simulation](docs/evidence/sim/README.md) · [Five mutation controls](docs/evidence/sim/planted-bugs.md)

### Tidemark and etcd v3.6.17 · three nodes on one disk

Tidemark had higher median throughput and lower p99 latency at all **8 read-only settings**. The etcd cluster led on both metrics at all **32 settings with writes**, even at 95% reads. Tidemark used more server CPU on the read-only workload. The [workload analysis](docs/evidence/bench/observations.md) explains how large those differences were.

This table fixes concurrency at 32 and covers each workload and value size. Values show the median [minimum–maximum] of three repetitions.

| Load | Bytes | Tidemark ops/s | etcd ops/s | Tidemark p99 µs | etcd p99 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| W-A | 256 | 235 [197–307] | 2,310 [2,196–4,743] | 463,359 [369,151–655,359] | 62,495 [20,831–65,439] |
| W-A | 4,096 | 590 [408–594] | 2,868 [2,613–3,125] | 128,703 [82,303–149,247] | 29,215 [19,535–32,367] |
| W-B | 256 | 1,200 [1,052–1,785] | 10,692 [7,104–10,733] | 69,759 [53,183–145,023] | 7,847 [7,339–14,439] |
| W-B | 4,096 | 1,509 [1,341–1,525] | 6,133 [5,766–6,438] | 62,847 [59,999–70,591] | 13,855 [11,031–15,527] |
| W-C | 256 | 92,373 [92,309–92,457] | 72,568 [72,371–72,704] | 972 [967–975] | 988 [987–993] |
| W-C | 4,096 | 89,521 [86,662–89,607] | 71,555 [71,232–72,003] | 813 [812–859] | 952 [925–954] |
| W-W | 256 | 620 [464–700] | 4,024 [3,136–5,670] | 207,871 [139,519–226,943] | 24,319 [12,015–44,639] |
| W-W | 4,096 | 371 [336–963] | 1,433 [1,426–3,626] | 261,887 [58,175–298,239] | 81,791 [18,607–92,863] |
| W-T | 256 | 281 [281–282] | 1,422 [1,406–1,524] | 268,287 [267,007–298,239] | 63,839 [55,615–77,119] |
| W-T | 4,096 | 247 [198–257] | 1,214 [1,171–1,244] | 518,143 [371,711–552,447] | 144,383 [120,831–145,279] |

W-A mixes reads and writes equally, W-B reads 95%, W-C only reads, W-W only writes and W-T makes two comparisons and two writes. The three nodes share one NVMe device. Both systems sync their logs. Tidemark serves current values. The etcd driver also requests compaction of MVCC history. [All 240 trials and CPU figures](docs/evidence/bench/README.md) · [Protocol](docs/evidence/bench/PREREG.md)

## Try a conditional write

Use Go 1.26 and a Linux host with Bash and Python 3. From a checkout with loopback ports 26830–26832 free, run the following.

~~~sh
make build
bash scripts/example.sh
~~~

The [example](scripts/example.sh) starts three local members in an isolated temporary directory and stops them on exit. It writes `demo=one`, replaces the value only if its version is 1, then reads the result. The last response should include `"version": "2"` and `"value": "dHdv"`, the base64 encoding of `two`. Set `TM_DATA` to use an existing scratch directory. To run your own cluster, keep the three server processes from the example alive in separate directories and use `bin/tmctl --help` to list commands.

## Evidence

- [Compaction replay](PERF_REPORT.md) compares the original picker, overlap-aware selection and bounded sequential reads on six matched 1 GiB shuffled fills. It includes WAL-synced batch tails and a full reopened scan.
- [Storage recovery](docs/evidence/engine/crash-matrix.md) covers 100 crash cuts and 5 million reference-model steps, including 100,926 simulated crashes.
- [Deterministic simulation](docs/evidence/sim/README.md) covers 10,000 seeds, 2 billion events and 314,923 Porcupine histories. No invariant violation, illegal history or timeout was observed in the unmodified build.
- [Five-process fault tests](docs/evidence/chaos/README.md) passed 30/30 three-minute mixed runs with 1,345,708 completed calls, 494,153 acknowledged mutations and zero unresolved outcomes. The eight two-minute individual controls and the additional dirty-log control are listed separately.
- [Throughput and latency](docs/evidence/bench/README.md) includes all 40 workload points and the raw HDR histograms. [Recovery](docs/evidence/bench/failover.md) covers 30 leader kills and a follower offline for five minutes.
- [Engine measurements](docs/evidence/engine/amplification.md) show a high write cost. The 20 GiB random fill wrote **87.0635 file bytes per input byte**. The engine examined 1.01728 data blocks per verified point lookup. The separate 1 GiB runs compare Tidemark with Pebble v2.1.7. The [engine run notes](docs/evidence/engine/observations.md) record a host reboot between the cluster and engine experiments. Each head-to-head comparison used one kernel version.

## Design

| Component | Design notes | Decision |
| --- | --- | --- |
| [Raft](raft/) | [Ready loop, leader changes, snapshots and membership](docs/design/raft.md) | [Pure protocol core](docs/adr/0001-pure-raft-core.md) |
| [Engine](engine/) | [WAL, memtables, sorted tables and compaction](docs/design/engine.md) | [Raft log as the replicated application's WAL](docs/adr/0002-raft-log-as-durability.md) |
| [KV](kv/) | [Conditional transactions, revisions, leases and Watch](docs/design/kv.md) | [Lease fencing](docs/adr/0003-lease-fencing.md) |
| [Client](client/) | [RPC contract](proto/tidemark/v1/kv.proto) | [Retry identity and session expiration](docs/adr/0004-client-sessions.md) |
| [Simulation](sim/) | [Determinism, model checks and process tests](docs/design/testing.md) | [Measurement protocol](docs/evidence/bench/PREREG.md) |

## Verification

~~~sh
make test vet race check-campaigns
TM_DATA=/path/to/scratch make integration
make -C bench test verify-evidence
(cd bench/pebble && go test ./...)
~~~

`make test` includes the dependency check and 200 seeds of 50,000 events each. `make check-campaigns` recalculates the simulation and fault-test totals from the published records without starting a cluster. `make -C bench verify-evidence` checks trial order, reopens all 240 HDR files and compares regenerated reports and plots byte for byte in a temporary directory. The integration and chaos tests start real processes and use the loopback range 26830–26839. Follow the linked evidence pages for longer campaigns. The two benchmark modules isolate etcd and Pebble from the server. See [provenance](PROVENANCE.md) and the [license](LICENSE).

## Scope

One Raft group serves the current keyspace. There is no sharding, joint consensus, historical KV read or clock-based lease read. Membership changes proceed one member at a time. To go from two voters to one, first transfer leadership to the voter that will remain. Watch is opt-in and replays only a bounded local history. An expired session leaves a pending write's outcome unknown. The client surfaces this case to the application.

This is an experimental system for an isolated network. The gRPC endpoints are unauthenticated. Keep them on loopback. Each comparison uses a single host. The replicated benchmarks use a shared NVMe device. The newer compaction replay uses its own local disk. Process kills and simulated power loss have different failure boundaries. Neither exercises a physical device outage.

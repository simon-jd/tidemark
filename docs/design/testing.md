# What the tests establish

Each layer has an independent oracle. A run with missing observations, an incomplete seed range, an outstanding write after healing or a checker timeout cannot earn a pass.

| Layer | What can fail | Oracle |
| --- | --- | --- |
| Filesystem and engine | A synchronized batch disappears, a tombstone resurrects a value, a manifest selects partial output | Shared filesystem conformance tests, a sorted map, retained snapshots and named [crash cuts](../evidence/engine/crash-matrix.md) |
| Raft | Two leaders in one term, divergent prefixes, a missing committed entry or a premature acknowledgement | Prefix digests, election history and the durable state at the send boundary |
| Application | Wrong transaction branch, partial publication, early lease loss or an unsafe replay | Pre-state comparisons, fencing, application position and an independent state hash |
| Client | A stale read or a duplicated mutation hidden by retries | Real-time histories and final per-key version deltas |
| Test harness | A broken rule could still pass easy workloads | [Five separate mutation builds](../evidence/sim/planted-bugs.md) |

## Virtual scheduler

Each seed initializes the network, disks, clients, core instances and a virtual clock. The heap breaks time ties by insertion sequence. Delays, duplicates, symmetric and directed cuts, failed syncs, restarts, replies, maintenance and configuration changes share that queue. A frozen Ready batch can wait for an explicit sync completion. The in-memory filesystem keeps separate volatile and durable state. Crashes can retain a torn suffix. The simulation reuses the engine, WAL and application code. Each step checks the participants whose state changed. Previously observed prefixes remain available even after members crash or compact.

Six clients have independent sessions and at most one logical request outstanding each. A lost response reuses the same sequence. The end of each schedule heals faults and drains real replies. The register checker partitions by key and matches successful writes to their previous versions. The account checker models five balances and their versions as one value. A conditional transfer always returns a scan from the same branch. This exposes a bad debit even when the total happens to be correct.

The checker splits only at points with no outstanding calls in the relevant history. A 60-second timeout is reported separately. Counters and replay instructions are in the [simulation report](../evidence/sim/README.md). Replaying a seed reproduces the current generator. Changing the scheduler or a mutation can change subsequent event order.

## Live processes

The process harness owns five node processes, twenty directed peer proxies, five client proxies and a fresh directory. The fault controller uses Unix sockets and direct child process signals. For a selected dirty cut, it can park the next real WAL sync, inspect the outstanding byte count and then issue the power-loss command. The node truncates unsynced tails before exiting. A normal SIGKILL does not remove kernel page cache.

Every trial checks a fully drained history, acknowledged versions, total balance and converged replica hashes. A hash comparison is performed only once the members have caught up. The [process evidence](../evidence/chaos/README.md) distinguishes failed RPC attempts from logical operations whose outcome is unknown. Live process timing remains nondeterministic.

## Limits

All servers run on one host. Independent disk failure, kernel faults, multiple datacenters and malicious peers are outside this evaluation. The measurement protocol, including the comparison system, was [fixed in advance](../evidence/bench/PREREG.md). No production SLO can be inferred from a loopback throughput result.

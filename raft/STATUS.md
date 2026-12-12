# Consensus implementation

- [x] T2.1 · Pure election state machine, deterministic pre-vote, recent-contact quorum checks, gRPC wire messages, and explicit Ready/Advance ownership. Unit tests include delayed/stale voting, rejoin and quorum loss.
- [x] T2.2 · Grouped durable entries, optimistic replication window, conflict-term skip, current-term barrier, and local post-sync quorum accounting. Figure 8, lost append, stale acknowledgement and race tests pass.
- [x] T2.3 · Framed segmented WAL, fail-stop persistence, atomic hard state and recovery. Tests cover 20 injected write failures, 16 compaction cut points, earlier-segment corruption, tail repair, vote/append reply order, and one WAL sync per group.
- [x] T2.4 · Snapshot installation, bounded chunk streaming (CRC32C per chunk, SHA-256 over metadata and files), retries, and log replay. Twenty-five generation switch cuts and eight malformed stream variants pass.
- [x] T2.5 · ReadIndex batching, fresh quorum acknowledgements, first-term barrier, deposed leader failures, and catch-up before TimeoutNow. All five simulator fault switches are isolated behind build tags.
- [x] T2.6 · Optional single-member changes. Learners receive appends and checkpoints without granting votes or read/commit quorums. Tests exercise stale-leader removal, promotion, replacement of an uncommitted change, and real WAL crashes before and after configuration commitment and checkpointing.
- [x] T2.6 follow-up · A development schedule repeatedly removing and rejoining peers found a promotion/removal liveness bug (seed 2). Require durable configuration knowledge from each surviving voter before removal. Regression: TestRemovalWaitsForPromotedSurvivorToKnowItCanVote.

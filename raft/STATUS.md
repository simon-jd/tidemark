# Consensus implementation

- [x] T2.1 · Pure election state machine, deterministic pre-vote, recent-contact quorum checks, gRPC wire messages, and explicit Ready/Advance ownership. Unit tests include delayed/stale voting, rejoin and quorum loss.
- [x] T2.2 · Grouped durable entries, optimistic replication window, conflict-term skip, current-term barrier, and local post-sync quorum accounting. Figure 8, lost append, stale acknowledgement and race tests pass.

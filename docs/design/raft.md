# Raft, the host loop and recovery

One server owns one Raft group. A single goroutine in [server/node.go](../../server/node.go) owns the consensus state and applies committed entries. The core in [raft](../../raft/) accepts ticks and messages. It has no file handles, network connections or clock. The simulator can stop a member at a persistence boundary because persistence is explicit.

## One Ready batch

1. The owner drains already queued client calls up to the batch limit. A new batch can include both writes and ReadIndex requests.
2. `Ready` freezes the core. An outgoing leader append can enter its peer queue immediately. The leader's self-match still refers to the last stable local entry.
3. `raftlog.Save` orders the barriers. If the term advanced it first publishes the new term and vote with the old commit index. It appends and syncs entries, then publishes any advanced commit. Hard state is a checksummed file installed by file sync, rename and parent-directory sync.
4. The host releases deferred messages, including granted votes and successful follower acknowledgements. It applies committed entries in order and answers reads whose barriers have completed and whose index is applied.
5. `Advance` publishes local progress and any new membership. The leader may now count its durable local append. This can produce another batch without a new external event.

A persistence error stops the node. A lost reply is recoverable through the replicated [client session](../adr/0004-client-sessions.md).

## Quorums and stale terms

PreVote tests whether a campaign could win before incrementing the term. CheckQuorum steps down a leader that can no longer contact a majority. A follower rejects a candidate with an older last term or, at equal terms, a shorter log. Conflicting appends back up by term. The leader probes one request at a time, pipelines up to eight in flight during replication and uses a snapshot when the necessary prefix has already been reclaimed.

The leader advances commit by counting matches only for its current term. Committing that position also commits the earlier prefix. A new leader appends an empty entry. Linearizable reads wait for a current-term commit, then take a read index and share a fresh heartbeat round. A later response can confirm an earlier round. An older response cannot confirm a later request. Step-down cancels pending barriers. Leader transfer catches the target up before sending TimeoutNow.

## Transport and images

Each directed peer has bounded queues for regular messages and snapshots. A saturated queue can lose a message. Raft's retry mechanism owns retransmission. Ordinary peer replies normally share the bidirectional gRPC stream. When directed routes are configured, ordinary responses use the reverse route so the fault tests can isolate each direction.

The WAL uses 64 MiB segments and CRC32C records. A partial or corrupt final record can be truncated only at the recoverable tail. Earlier corruption or a missing committed suffix blocks startup. Application checkpoints have explicit indexes, terms and membership. The sender pins an immutable image through a separate streaming RPC. Each 256 KiB chunk has a CRC, and a SHA-256 covers metadata, file names, boundaries and contents. A failed transfer is retried from the beginning.

A verified image must be durable before publishing the Raft snapshot. The working directory is a separate copy selected by `LIVE`. If the process dies after updating the WAL but before switching the working tree, startup compares the durable application index to the selected snapshot and restores the image. Old images can be retired only after their last sender releases them.

## Single-member changes

All potential member addresses must be in `--peers`. Use the same initial `--learners 4,5` list on every process if members 4 and 5 are joining without votes. Persisted membership takes precedence on recovery. Configure a different `--admin-socket` for each local process. Direct commands to the current leader.

~~~sh
bin/tmctl --admin-socket /path/to/leader.sock member promote 4
bin/tmctl --admin-socket /path/to/leader.sock member remove 4
bin/tmctl --admin-socket /path/to/leader.sock member add-learner 4
~~~

Allow replication to catch up before promotion. Admission requires the current-term barrier and at most one pending change. A removal waits for all retained voters to acknowledge the previous configuration. That can delay a change when one of them is unreachable. If reducing two voters to one, transfer leadership to the retained voter before removing its peer. The local control socket is opt-in. This design has no joint consensus, topology discovery or sharding.

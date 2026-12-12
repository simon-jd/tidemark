# KV semantics and client recovery

The [KV schema](../../proto/tidemark/v1/kv.proto) uses byte keys and values. Identifiers and revisions are unsigned 64-bit integers. JavaScript clients should preserve them as decimal strings or BigInt values. The default limits are 4 KiB per key, 1 MiB per value and 1.5 MiB per encoded log command. The transport also bounds RPC messages. Operators must choose the same limits and session timeout on all members.

## Read and compare

A Range with an empty end selects one key. A nonempty end is exclusive. A one-byte zero end means an unbounded upper range. The default path follows the leader through ReadIndex and waits for application. A serializable Range may return stale local data from a follower.

A transaction evaluates every compare against the state at its start. The selected branch executes in order, so later reads can observe preceding writes. A transaction with user changes advances the revision once. A newly created key starts at version one. Further puts increment its version and retain its creation revision. Deleting and recreating the key gives it a new creation revision. The state machine stores its applied index, logical time, user mutations, lease attachments and session reply in one engine batch. The transaction has a single replicated log position. A validation failure at admission cannot partially change the state.

## Client retries

A client registers a replicated session before mutating state. The registration log index is its ID. The Go client allocates one sequence per operation, reuses it across attempts and retires a contiguous prefix of consumed replies. This works with concurrent callers whose replies arrive out of order. A follower that knows the leader returns its ID and address as redirect hints. During an election the status is `FAILED_PRECONDITION` with the message `NOT_LEADER 0` and no address. Try another endpoint with the same request identity. The [cross-language probe](../evidence/chaos/redirect.md) shows why this message must not end in whitespace. Use a caller deadline to bound all attempts. A caller that loses the final outcome must reconcile the side effect before issuing a new write. See [ADR 0004](../adr/0004-client-sessions.md).

The default idle timeout is one hour. Each command includes a leader timestamp. The state machine takes the maximum with the prior timestamp, ensuring identical decisions when replaying a command. Expiration rejects the request. It cannot silently start a new session. Reply GC alone cannot bound memory when a client stops acknowledging the oldest outstanding request.

## Leases

Lease grant and revoke are log operations. Keepalive uses a bidirectional stream and a quorum read barrier. The current leader alone holds monotonic deadlines. A new leader first applies its current-term barrier and then grants every surviving lease a fresh TTL. Expiry takes effect through a replicated revoke that also removes attached keys. Holders must compare the owner key's modification revision on every guarded write. See [ADR 0003](../adr/0003-lease-fencing.md).

## Optional change feed

Start a node with a positive `--watch-bytes` limit to enable the separate [Watch service](../../proto/tidemark/watch/v1/changes.proto). Each response is the final set of changed keys in one locally applied revision, ordered by key. Duplicate session requests produce no extra changes. When the same key changes several times in a transaction, the stream carries its net effect. Deleted keys have a flag and no value.

A positive start revision is inclusive. Zero begins after the latest local revision at subscription. A client can resume after the last complete response. On `OUT_OF_RANGE`, take a new linearizable Range and resume at its revision plus one. Restarts, snapshot installs, oversized batches and slow consumers can exhaust the volatile history. The byte limit counts serialized payloads, with additional memory for bookkeeping and active streams. This local stream provides no historical Range operation.

# 0003 · Fence writers with an owner key

**Accepted.** Grant and revoke leases through consensus. Keep the deadline on the leader and extend it only on a successful keepalive. On leadership change, apply the barrier and give surviving leases a full new TTL. A delayed revocation can delay takeover.

A paused process can outlive its lease. The holder attaches an owner key to the lease and records the key's modification revision. Every guarded write compares that revision in its own transaction. Revocation deletes the key, and even recreation with the same value changes the revision. A stale writer's compare fails.

An external service cannot see the storage compare. Applications also need a pre-dispatch lease check, an idempotency key and a recovery policy for a call whose result was lost. Clock-based lease reads are outside the design. Ordinary linearizable reads use a quorum.

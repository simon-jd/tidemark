# 0001 · Run Raft as a deterministic state machine

**Accepted.** The core takes messages, proposals and logical ticks, then emits one frozen Ready batch. One owner makes the batch durable, releases messages, applies committed state, resolves read barriers and advances the core.

A follower's positive reply must reflect stable storage. An outgoing leader append can start in parallel with its own local sync. Separate immediate and deferred queues make this distinction testable. The local match index advances only after the sync.

The simulator can replace the clock, disks, delivery order and background scheduler without implementing a second consensus algorithm. The cost is explicit backpressure and strict ownership. A stalled disk stalls that member's event loop. The host must leave a failed Ready unadvanced and stop on a durability error.

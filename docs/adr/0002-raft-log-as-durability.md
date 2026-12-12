# 0002 · Recover replicated state from the Raft log

**Accepted.** The embedded engine supports a standalone WAL. Replicated state disables that WAL. An entry's application position and mutations share one atomic batch. Both survive a flush or both require replay.

A replicated write already has a durable record before application. A second log would add work to the critical path. The tradeoff is a strict reclamation rule. Publish an immutable checkpoint, read the engine's durable applied index and allow log compaction only through the covered prefix. Sync the snapshot metadata before releasing older segments.

On recovery the selected image and the durable application position decide where to begin replay. Look at [the storage engine](../design/engine.md) for the handling of manifest rotation, linked SSTs and open snapshots.

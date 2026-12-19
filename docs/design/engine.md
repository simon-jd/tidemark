# A sorted storage engine for replicated state

The standalone engine accepts a batch of sets and deletes. A read observes an atomic sequence boundary. Snapshot objects pin that boundary until released. The implemented interface lives under [engine](../../engine/) and uses the same [filesystem abstraction](../../vfs/) as the replication log.

## Write path

A 56-bit sequence and kind distinguish versions of one user key. Internal ordering groups revisions by user key with newer versions first. A standalone write appends the complete batch to a checksummed WAL and syncs before acknowledgement. Recovery replays complete records and handles an incomplete tail. Under Raft, the KV layer disables the engine WAL and persists the replay position in the batch itself. See [ADR 0002](../adr/0002-raft-log-as-durability.md).

The active skip list becomes immutable at an approximate 64 MiB threshold. A batch is never split at that boundary. The scheduler processes a flush or compaction per callback. The caller can assist with a backlog. During simulation, an explicit scheduler step owns background work and a crash discards the old queue.

A flush writes sorted tables before installing the manifest edit. The manifest tracks the file set for each version. Rotation publishes a new manifest through an atomic `CURRENT` switch. A crash before publication leaves the old version authoritative. Startup removes unreferenced files. The [crash matrix](../evidence/engine/crash-matrix.md) exercises both sides of publication.

## Read path

The reader searches the mutable and immutable tables and overlapping L0 files. Lower levels have disjoint user-key intervals, so a point lookup has at most one candidate table per level there. Each SST has a sparse index, 10-bit-per-key Bloom filter, CRC32C checks and a footer identifying format and version. Prefix compression with restart points permits seeking within a target 4 KiB block. A bounded LRU caches data blocks. Indexes, Bloom filters and live snapshots consume additional memory.

A merged iterator orders entries from each source, skips newer versions than the selected snapshot and suppresses keys hidden by a visible tombstone. The engine supports internal snapshot reads. The network API exposes the latest committed value.

## Compaction and checkpoints

L0 pressure is its file count divided by the trigger of four. Lower levels score their bytes against a 256 MiB L1 budget that grows tenfold per level. At a score of one or higher the picker drains L0 as a group. In L1 and below it chooses the source table with the fewest overlapping destination bytes per byte of source data. Older tables win ties. Every intersecting destination table participates. The sorted, disjoint user-key ranges in L1 through L6 allow a linear pass over the two levels. This policy can postpone work on expensive ranges.

During compaction each input iterator reads whole adjacent blocks into a private window of up to 128 KiB. Larger blocks are read individually. It checks each CRC before exposing any entries and bypasses the LRU. A short read fails the merge before publishing any output. See the [matched engine replay](../../PERF_REPORT.md) for measured effects.

For each key the compactor retains every version above the oldest pinned sequence plus the first visible version at or below it. That base version can be a tombstone. Dropping it is safe only if no deeper range could contain an older value. Long-lived snapshots therefore cost disk space.

A checkpoint seals and flushes the current state, links the immutable SST files into an empty directory on the same filesystem and copies the manifest. It publishes `CURRENT` last. Hard-linking the active manifest would allow future edits to alter the checkpoint. A receiving replica rebuilds an independent working directory and validates the applied index before selecting it.

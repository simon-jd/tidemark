# Interpreting the standalone engine runs

## Which records can be compared

The [protocol](../bench/PREREG.md) names the original host kernel. On December 12, 2026, a host reboot separated the cluster runs from the completed standalone runs. All times below are UTC.

| Sample | Linux kernel | Inclusion |
| --- | --- | --- |
| [Tidemark vs etcd](../bench/README.md) | 7.0.0-42-generic | All 240 timed runs finished by 16:28:09 |
| [Leader kills and follower catch-up](../bench/failover.md) | 7.0.0-42-generic | All 30 kills and the single catch-up finished by 16:44:57 |
| First 20 GiB attempt at 16:55:53 | 7.0.0-42-generic | Interrupted around 17:24, excluded |
| [20 GiB fill and 12 matched runs](amplification.md) | 7.0.0-48-generic | Fresh start at 17:34:07, last run ended 19:16:04 |

The first process exited with status 143 without producing a JSON sample. File sizes on disk cannot reconstruct the elapsed time or cumulative bytes written to files that were later removed. After the 17:26:30 boot, we discarded only that incomplete database. We checked the executable digest and repeated the original arguments against an empty directory. Each comparison used the same kernel for both engines and every repetition. We did not pool samples across the reboot. Kernel scheduling, filesystem behavior and page-cache contents can affect timing. There is no matched before-and-after kernel experiment.

The standalone driver was built from `3d7d3061455aafe26c1342f23573db2ee7bf97b6` with Go 1.26.10. Its SHA-256 was `36e773f567e423d8e15b0c1f7cefa80bcc33fdab9834a545590790052e2db1ee`. The restarted host still used an i9-13900K, 32 logical CPUs and the same ext4 partition on a Samsung SSD 990 EVO Plus 2 TB. The driver used two Go scheduler threads. For each 1 GiB load, Tidemark went first for seeds 1 and 3. Pebble went first for seed 2.

## Where the writes went

The [20 GiB sample](amplification/primary.json) recorded 1,848,144,638,634 bytes written to sorted tables, **98.85%** of the 1,869,673,944,011 bytes seen by the filesystem interface. The cumulative total includes repeated replacements of the same key ranges. It is distinct from the disk space occupied at any instant.

The [compaction picker](../../../engine/compaction/picker.go) takes all of level zero together. On later levels it picks the oldest table. Both paths also take every overlapping destination table. A shuffled fill can therefore cause broad rewrites even though all inserted keys are unique. The counters combine initial table creation and compaction output. They do not quantify the effect of any single picker rule. The high rewrite volume makes overlap and table selection useful targets for further measurement.

The standalone driver enables the engine WAL. The replicated service uses its Raft log for durability. Applying the standalone amplification factor to the cluster or to the SSD would mix different byte counters and durability paths. The verified reads sample existing keys only. The block-cache miss count excludes index and filter traffic, and the kernel can satisfy a read from cache.

## The smaller matched runs

At 1 GiB, Pebble had higher median insertion rates for both sequential keys (27,742 vs 13,133 records/s) and shuffled keys (16,531 vs 10,004). On the subsequent reads, Tidemark verified 251,218 values/s against Pebble's 161,910. These are single-writer fills and successful lookups with the OS page cache enabled. The median final flush after the shuffled fill took 7.960 s for Tidemark and 0.194 s for Pebble.

The [three-seed table](amplification.md) gives the full ranges and separate final-flush times. Timed inserts stop at the last acknowledged batch. Tidemark drains eligible compactions in its final flush, while Pebble may still compact in the background. The two fill rates alone cannot establish which system finishes all maintenance first.

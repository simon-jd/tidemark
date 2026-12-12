# Engine progress

- [x] T1.1 · Skip list, snapshot lower bounds and atomic WAL recovery. The red run failed to compile before implementation. The green run exercised all 101 retained-prefix lengths in the batch crash test and rejected bad checksums.
- [x] T1.2 · Red run found missing SST/cache APIs. Green round-trip and point-seek tests passed for 100,000 random entries including tombstones, plus corruption, restart, long-key and 1 MiB-value cases. Ten-bit Bloom filter produced 827 false positives over 100,000 negative probes and no false negatives.
- [x] T1.3 · Missing APIs were confirmed in the red run. Flush, CURRENT rotation at both rename boundaries, orphan cleanup, manual scheduling, L1–L6 validation, snapshot visibility, tombstone eligibility and fail-stop background errors passed.
- [x] T1.4 · Red run confirmed missing Scan and Checkpoint. Green tests cover bounded merging, concurrent reads against atomic batches, pinned historical views across compactions, independent checkpoint recovery, and real hard links for SSTs only. Targeted race tests and go vet passed.
- [x] T1.5 · Added model runner after its red test. Five crash sites recovered 100/100. The smoke model and seed 47 (5,000 steps) passed.
- [x] T1.5 · All 1,000 seeds passed 5,000 steps each, including 100,926 simulated crashes and 21,957 compactions.

# Standalone LSM measurements

## Amplification on a 20 GiB random fill

Tidemark wrote **87.0635 bytes per user byte** at the virtual filesystem interface. The key and value totaled 4,096 bytes for each of 5,242,880 unique records. A single writer issued 20,480 WAL-synced batches of 256 records. After the final flush, all records were durable, with 326 flushes and 1,363 compactions.

| Counter | Bytes |
| --- | ---: |
| User keys and values | 21,474,836,480 |
| WAL | 21,522,513,920 |
| Sorted tables | 1,848,144,638,634 |
| Manifest and other metadata | 6,791,457 |
| Total written | 1,869,673,944,011 |

The driver reopened the database with an empty block cache and verified 100,000 uniformly sampled successful point lookups. It examined **1.01728 data blocks per lookup**. Of these, 1.01273 required a VFS read. The cache recorded 455 hits and 101,273 misses. Index and filter reads are excluded. The OS page cache remained warm, so these counts cannot be interpreted as physical SSD requests.

The [primary run](amplification/primary.json) sustained 917 inserted records/s and 195,764 verified reads/s. The final flush and drain took 156.198 s. The largest sampled sum of file sizes was 21,827,043,441 bytes. Samples can miss short-lived peaks. Write counters include file rewrites and exclude filesystem journaling and SSD-internal work.

## Matched 1 GiB microbenchmarks

[All runs](amplification/) used seeds 1–3. Each cell shows the median and full observed [minimum–maximum]. Only the random fills are followed by verified random lookups. The last flush is timed separately from insertions.

| Engine | Load | Inserts/s | Final flush (s) | Verified reads/s |
| --- | --- | ---: | ---: | ---: |
| tidemark | fillseq | 13,133 [12,795–17,873] | 0.898 [0.843–0.928] | — |
| pebble | fillseq | 27,742 [20,113–31,200] | 0.043 [0.040–0.176] | — |
| tidemark | fillrandom | 10,004 [9,207–11,610] | 7.960 [6.995–8.175] | 251,218 [236,648–255,439] |
| pebble | fillrandom | 16,531 [15,489–19,185] | 0.194 [0.192–0.244] | 161,910 [155,273–169,873] |

The [driver](../../../bench/pebble/README.md) uses the same key permutation, deterministic values, batch size, WAL sync, two Go scheduler threads and level settings for both implementations. Insert rates include value generation, backpressure and sampled file sizes. Read rates include data verification. Tidemark drains eligible compactions on flush. Pebble v2.1.7 can continue background work. Its memtable and level selection policies also differ. These are whole-driver timings on one machine.

Reproduce with the commands and flags in the [measurement protocol](../bench/PREREG.md) and driver README. Save each stdout record as `amplification/primary.json` or `amplification/<backend>-<fill>-<seed>.json`. Run `python3 bench/supplement.py engine /path/to/engine` from the repository root.

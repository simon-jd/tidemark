# Engine crash and reference-model tests

The crash matrix uses the production engine with a deterministic in-memory
filesystem. Each case writes and flushes an initial state, commits an
overlapping batch of changes to the WAL, and cuts power during maintenance.
The test requires the selected fault to fire, opens the database without
calling Close, compares the complete sorted contents to an independent map,
flushes, crashes once more and checks again.

| Cut site | Recovered | What survives |
| --- | ---: | --- |
| Flush after the SST write, before its sync | 20/20 | WAL and previous version |
| Manifest edit before sync | 20/20 | A variable-length tail, possibly a complete edit |
| Immediately before renaming CURRENT | 20/20 | Previous CURRENT and WAL |
| After renaming CURRENT | 20/20 | Ten before directory sync and ten after it |
| Removing a retired input SST | 20/20 | Durable replacement, possibly stale source files |
| Total | **100/100** | |

~~~sh
go test ./engine -count=1 -v -run '^TestCrashMatrix$'
~~~

## Reference model

Every generated step compares the entire current key space in byte order
with a map and checks the sequence against the count of mutations. The
workload also performs bounded scans, point reads and reads from retained
snapshots. It includes deletes, multi-operation batches, explicit flushes,
scheduled maintenance, crashes with queued work, and recovery from the WAL.
It uses 64 KiB memtables, 24 KiB target files, a 96 KiB L1 limit, a 32 KiB
cache and a three-file L0 trigger. Snapshots are process-local.

~~~sh
GOMAXPROCS=2 go test ./engine -count=1 -timeout 30m -parallel 2 -v -run '^TestEngineModel$' \
  -args -engine-start=1 -engine-seeds=1000 -engine-steps=5000
~~~

For a reproduction set the failing seed in `-engine-start` and use
`-engine-seeds=1`. The short default is a unit-test check only.

The initial single-seed check at seed 47 completed all 5,000 steps,
including 98 crashes and 22 compactions. The full sweep passed **1,000/1,000 seeds** in 66.988 s. It compared 5,000,000 generated steps, with the following event counters from the model runner. A batch may contain multiple mutations, so these counters do not partition the steps.

| Counter | Observations |
| --- | ---: |
| Mutations | 3,900,512 |
| Crash and reopen | 100,926 |
| Flush | 54,886 |
| Compaction | 21,957 |
| Snapshot | 224,522 |
| Range read | 450,283 |
| Point read | 349,279 |

These are filesystem-model results. Physical power loss is outside this test.

## Additional checkpoint and concurrency checks

The race detector passed the concurrent read and checkpoint tests. Four
additional interrupted checkpoint operations covered linking the second
SST, copying the manifest, renaming CURRENT and syncing its directory.
All four recovered the source and left no durable CURRENT in the target.
A published checkpoint also reopened with its original contents after the
source was overwritten and compacted. A real filesystem test compared
inodes and found sharing only for immutable SSTs.

With a paused manual scheduler, 180 writes crossed the small memtable
threshold. Synchronous assistance limited the backlog to three immutable
memtables after each completed write and the callback queue to one. This
bounds queued tables, not total process memory. An oversized batch can
exceed the nominal memtable size. Indexes and Bloom filters remain resident,
open snapshots retain old versions, and compactions temporarily hold both
input and output tables. The amp driver records the actual process RSS high
water mark.

~~~sh
go test -race ./engine -run 'TestConcurrent|TestMergeSnapshot|TestCheckpoint|TestPowerCutDuringCheckpoint|TestBackpressure'
~~~

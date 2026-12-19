# Standalone engine benchmark

This nested Go module pins [Pebble v2.1.7](https://pkg.go.dev/github.com/cockroachdb/pebble/v2@v2.1.7)
as a comparison driver. It keeps the storage dependency out of Tidemark's
main module. Build from this directory.

~~~sh
mkdir -p ../../bin
go build -o ../../bin/enginebench .
go test .
~~~

Run one data set per invocation, taking the measurement lock and following
the committed measurement protocol. The executable writes one JSON object
to stdout. Each invocation creates and removes its own temporary directory
under `-root`. Benchmarks must run sequentially.

~~~sh
GOMAXPROCS=2 ../../bin/enginebench -backend=tidemark \
  -fill=fillrandom -mib=20480 -batch=256 -reads=100000 -seed=1 \
  -root=/mnt/dev-data/tidemark-data/engine
~~~

Both drivers use the same ordered or seeded-shuffled permutation of unique
16-byte keys. A seeded generator derives each 4,080-byte value from its key.
One writer issues 256 records per sync by default. The WAL stays enabled.
Both engines use 4 KiB target blocks, 64 MiB block caches, 64 MiB memtable
size settings, 32 MiB target files, 10-bit Bloom filters, a 256 MiB base
level, an L0 trigger setting of four and no block compression. Engine-specific
policies still differ, including memtable sizing, level selection and
background compaction.

- `fill_ops_per_s` counts records through the last acknowledged batch. It
  includes value generation, sync, backpressure and file-size sampling every
  256 MiB. It excludes key permutation, database open and the final flush.
- `flush_seconds` times the final flush separately. Tidemark drains eligible
  compactions. Pebble's Flush may leave background compaction work.
- `write_amplification` divides Tidemark's VFS bytes written after the final
  flush by the total key and value bytes. It includes WAL, SST and metadata
  writes. Device-internal writes and filesystem journal traffic are excluded.
- With `-reads` positive, the process reopens the data using a new engine
  cache. It leaves the operating system page cache intact. It samples
  uniform random keys with replacement and verifies each entire value.
  The measured read rate includes the expected value generation and check.
  The Tidemark read counters distinguish data blocks accessed per lookup
  from uncached blocks fetched from the VFS. Metadata reads are excluded.
- `sampled_peak_file_bytes` is the largest sampled sum of logical file
  lengths. It is a lower bound on the instantaneous peak. The process
  high-water RSS is reported separately in KiB on Linux and macOS.

For the small comparisons, use `-backend=tidemark` or `-backend=pebble`
with `-mib=1024`, `-fill=fillseq -reads=0` or
`-fill=fillrandom -reads=100000`, and the same seeds for each driver.


## Compaction replay

The [engine comparison](../../PERF_REPORT.md) uses this 1 GiB workload.
Use `-qualify` with Tidemark and positive `-reads` for the isolated warmup,
timing distributions and full reopened scan. It records both a fill-only
rate and the rate including full drain. The timing arrays give p50, p95,
p99, p99.9 and maximum in nanoseconds. The `-cpuprofile` option writes
the separate diagnostic profile to a new file.

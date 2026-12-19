// Command enginebench measures a single engine and fill pattern per process.
// Use separate invocations to avoid retaining one engine's cache during another.
package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/engine"
)

const rowBytes = 4096

type datum struct {
	key   [16]byte
	value [rowBytes - 16]byte
}

// Each key starts with a big-endian integer, making fillseq truly ordered.
// The suffix and value are deterministic independent of the permutation.
func (d *datum) generate(seed uint64, id uint32) {
	binary.BigEndian.PutUint64(d.key[:], uint64(id))
	rng := rand.NewPCG(seed, uint64(id))
	binary.BigEndian.PutUint64(d.key[8:], rng.Uint64())
	for i := 0; i < len(d.value); i += 8 {
		binary.LittleEndian.PutUint64(d.value[i:], rng.Uint64())
	}
}
func order(n int, seed uint64, pattern string) []uint32 {
	ids := make([]uint32, n)
	for i := range ids {
		ids[i] = uint32(i)
	}
	if pattern == "fillrandom" {
		rng := rand.New(rand.NewPCG(seed, 0x746d6b))
		rng.Shuffle(n, func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	}
	return ids
}

type config struct {
	Root    string `json:"-"`
	Backend string `json:"backend"`
	Fill    string `json:"fill"`
	MiB     int    `json:"mib"`
	Batch   int    `json:"batch"`
	Reads   int    `json:"reads"`
	Seed    uint64 `json:"seed"`
	Qualify bool   `json:"-"`
	Profile string `json:"-"`
}
type report struct {
	config
	Start            time.Time      `json:"start_utc"`
	Go               string         `json:"go"`
	Procs            int            `json:"gomaxprocs"`
	Records          uint64         `json:"records"`
	Users            uint64         `json:"user_bytes"`
	Batches          int            `json:"synced_batches"`
	FillSeconds      float64        `json:"fill_seconds"`
	FillRate         float64        `json:"fill_ops_per_s"`
	FlushSeconds     float64        `json:"flush_seconds"`
	Engine           *engine.Stats  `json:"tidemark,omitempty"`
	Amplification    float64        `json:"write_amplification,omitempty"`
	Verified         int            `json:"verified_readrandom"`
	ReadSeconds      float64        `json:"read_seconds,omitempty"`
	ReadRate         float64        `json:"read_ops_per_s,omitempty"`
	ReadBlocks       float64        `json:"data_blocks_per_lookup,omitempty"`
	VFSBlocks        float64        `json:"vfs_data_blocks_per_lookup,omitempty"`
	CacheHits        uint64         `json:"data_block_hits,omitempty"`
	CacheMisses      uint64         `json:"data_block_misses,omitempty"`
	SampledDiskBytes int64          `json:"sampled_peak_file_bytes"`
	MaxRSSKiB        int64          `json:"process_max_rss_kib"`
	Timing           *qualification `json:"timing,omitempty"`
}

func sample(dir string, out *report) error {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, e fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if e.IsDir() {
			return nil
		}
		info, err := e.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		return err
	}
	out.SampledDiskBytes = max(out.SampledDiskBytes, total)
	if total > 48<<30 {
		return errors.New("live files exceed 48 GiB safety margin")
	}
	return nil
}

func fill(dir string, out *report) (err error) {
	ids := order(int(out.Records), out.Seed, out.Fill)
	rows := make([]datum, out.Batch)
	db, err := openStore(dir, out.Backend, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	var batches []int64
	if out.Timing != nil {
		batches = make([]int64, 0, (len(ids)+len(rows)-1)/len(rows))
	}
	start := time.Now()
	nextSample := (256 << 20) / rowBytes
	for i := 0; i < len(ids); {
		var begin time.Time
		if batches != nil {
			begin = time.Now()
		}
		n := min(len(rows), len(ids)-i)
		for j := range n {
			rows[j].generate(out.Seed, ids[i+j])
		}
		if err = db.write(rows[:n]); err != nil {
			return err
		}
		if batches != nil {
			batches = append(batches, time.Since(begin).Nanoseconds())
		}
		out.Batches++
		i += n
		if i >= nextSample {
			if err = sample(dir, out); err != nil {
				return err
			}
			nextSample += (256 << 20) / rowBytes
		}
	}
	out.FillSeconds = time.Since(start).Seconds()
	out.FillRate = float64(out.Records) / out.FillSeconds
	flushStart := time.Now()
	if err = db.Flush(); err != nil {
		return err
	}
	out.FlushSeconds = time.Since(flushStart).Seconds()
	if batches != nil {
		out.Timing.BatchNS = quantiles(batches)
		out.Timing.IncludeFlushRate = float64(out.Records) / (out.FillSeconds + out.FlushSeconds)
	}
	if err = sample(dir, out); err != nil {
		return err
	}
	out.Engine = db.stats()
	if stats := out.Engine; stats != nil {
		if stats.Sequence != out.Records || stats.DurableSequence != out.Records || stats.Pending != 0 || stats.WALBytes == 0 {
			return errors.New("incomplete Tidemark flush or WAL")
		}
		out.Amplification = float64(stats.BytesWritten) / float64(out.Users)
	}
	return nil
}
func read(dir string, out *report) (err error) {
	db, err := openStore(dir, out.Backend, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	before := db.stats()
	rng := rand.New(rand.NewPCG(out.Seed, 0x72656164))
	var row datum
	var times []int64
	if out.Timing != nil {
		times = make([]int64, 0, out.Reads)
	}
	start := time.Now()
	for i := 0; i < out.Reads; i++ {
		var begin time.Time
		if times != nil {
			begin = time.Now()
		}
		id := rng.Uint32N(uint32(out.Records))
		row.generate(out.Seed, id)
		if err = db.verify(&row); err != nil {
			return fmt.Errorf("readrandom %d id %d: %w", i, id, err)
		}
		if times != nil {
			times = append(times, time.Since(begin).Nanoseconds())
		}
		out.Verified++
	}
	out.ReadSeconds = time.Since(start).Seconds()
	out.ReadRate = float64(out.Verified) / out.ReadSeconds
	if times != nil {
		out.Timing.ReadNS = quantiles(times)
	}
	if end := db.stats(); end != nil {
		out.CacheMisses = end.BlockReads - before.BlockReads
		out.CacheHits = end.CacheHits - before.CacheHits
		out.ReadBlocks = float64(out.CacheMisses+out.CacheHits) / float64(out.Verified)
		out.VFSBlocks = float64(out.CacheMisses) / float64(out.Verified)
	}
	return nil
}

func run(cfg config) (out report, err error) {
	if cfg.MiB < 1 || cfg.MiB > 20480 || cfg.Batch < 1 || cfg.Batch > 4096 || cfg.Reads < 0 || cfg.Root == "" ||
		cfg.Fill != "fillseq" && cfg.Fill != "fillrandom" || cfg.Backend != "tidemark" && cfg.Backend != "pebble" {
		return out, errors.New("invalid benchmark configuration")
	}
	if err = os.MkdirAll(cfg.Root, 0700); err != nil {
		return out, err
	}
	dir, err := os.MkdirTemp(cfg.Root, "enginebench-"+cfg.Backend+"-")
	if err != nil {
		return out, err
	}
	// Remove only this invocation's private data, never the supplied root.
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	out = report{config: cfg, Start: time.Now().UTC(), Go: runtime.Version(), Procs: runtime.GOMAXPROCS(0), Users: uint64(cfg.MiB) << 20}
	out.Records = out.Users / rowBytes
	if cfg.Qualify {
		if cfg.Backend != "tidemark" || cfg.Reads == 0 {
			return out, errors.New("qualification needs Tidemark and verified reads")
		}
		warm := config{Root: cfg.Root, Backend: cfg.Backend, Fill: cfg.Fill, Batch: cfg.Batch, MiB: 64, Reads: 4096, Seed: cfg.Seed}
		if _, err = run(warm); err != nil {
			return out, err
		}
		out.Timing = &qualification{}
	}
	if cfg.Profile != "" {
		f, e := os.OpenFile(cfg.Profile, os.O_EXCL|os.O_CREATE|os.O_WRONLY, 0600)
		if e != nil {
			return out, e
		}
		defer func() { err = errors.Join(err, f.Close()) }()
		if e = pprof.StartCPUProfile(f); e != nil {
			return out, e
		}
	}
	var before usage
	if cfg.Qualify {
		before, err = getUsage()
		if err != nil {
			return out, err
		}
	}
	err = fill(dir, &out)
	if cfg.Profile != "" {
		pprof.StopCPUProfile()
	}
	if err != nil {
		return out, err
	}
	if cfg.Qualify {
		after, e := getUsage()
		if e != nil {
			return out, e
		}
		out.Timing.CPUNS = after.cpu - before.cpu
		out.Timing.Allocated = after.alloc - before.alloc
		out.Timing.GCPauseNS = after.pause - before.pause
		out.Timing.Collections = after.cycles - before.cycles
	}
	if cfg.Reads > 0 {
		if err = read(dir, &out); err != nil {
			return out, err
		}
	}
	var usage syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return out, err
	}
	out.MaxRSSKiB = usage.Maxrss
	if runtime.GOOS == "darwin" {
		out.MaxRSSKiB /= 1024
	}
	if cfg.Qualify {
		out.Timing.Hash, err = checkAll(dir, out.Records, cfg.Seed)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func main() {
	var cfg config
	flag.StringVar(&cfg.Root, "root", "/mnt/dev-data/tidemark-data/engine", "parent of a newly-created temporary data directory")
	flag.StringVar(&cfg.Backend, "backend", "tidemark", "tidemark or pebble")
	flag.StringVar(&cfg.Fill, "fill", "fillrandom", "fillseq or fillrandom")
	flag.IntVar(&cfg.MiB, "mib", 1024, "logical MiB to fill, maximum 20480")
	flag.IntVar(&cfg.Batch, "batch", 256, "rows per WAL sync")
	flag.IntVar(&cfg.Reads, "reads", 100000, "uniform successful lookups after reopening, zero disables reads")
	flag.Uint64Var(&cfg.Seed, "seed", 1, "permutation and data seed")
	flag.BoolVar(&cfg.Qualify, "qualify", false, "warm up on a separate DB, time calls and verify the full reopened data set")
	flag.StringVar(&cfg.Profile, "cpuprofile", "", "record CPU profile of the fill and final flush")
	flag.Parse()
	out, err := run(cfg)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(out)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

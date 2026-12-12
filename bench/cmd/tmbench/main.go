// tmbench runs a declared interval of the paired series. A point includes a
// new cluster, preload, warm-up, timed phase, histogram validation and teardown.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/bench/internal/cluster"
	"github.com/simon-jd/tidemark/bench/internal/load"
)

type trial struct {
	load.Point
	Backend string `json:"backend"`
}

func (s trial) name() string {
	return fmt.Sprintf("%s-%s-%04d-c%03d-r%d", s.Backend, s.Workload, s.Bytes, s.Concurrency, s.Rep)
}

type record struct {
	trial
	load.Result
	Started        string  `json:"started_utc"`
	Warmup         int64   `json:"warmup_ms"`
	Duration       int64   `json:"duration_ms"`
	Servers        float64 `json:"server_cpu_percent"`
	Client         float64 `json:"client_cpu_percent"`
	ServerTicks    uint64  `json:"server_ticks"`
	ClientTicks    uint64  `json:"client_ticks"`
	TicksPerSecond uint64  `json:"ticks_per_second"`
	Compactions    int64   `json:"etcd_mvcc_compactions_including_warmup"`
}

func series() []trial {
	var points []trial
	a, b := "tidemark", "etcd"
	for _, name := range []string{"W-A", "W-B", "W-C", "W-W", "W-T"} {
		for _, size := range []int{256, 4096} {
			for _, workers := range []int{1, 8, 32, 128} {
				for rep := 1; rep <= 3; rep++ {
					p := load.Point{Workload: name, Bytes: size, Concurrency: workers, Rep: rep}
					points = append(points, trial{p, a}, trial{p, b})
					a, b = b, a
				}
			}
		}
	}
	return points
}
func write(dir string, r record, hdr []byte) error {
	if len(hdr) == 0 || len(hdr) > 5_000_000 {
		return errors.New("invalid HDR length")
	}
	b, e := json.MarshalIndent(r, "", "  ")
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0755); e != nil {
		return e
	}
	for _, pair := range []struct {
		ext  string
		data []byte
	}{{".hdr", hdr}, {".json", append(b, '\n')}} {
		fd, e := os.OpenFile(filepath.Join(dir, r.name()+pair.ext), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
		if e != nil {
			return e
		}
		_, e = fd.Write(pair.data)
		if e = errors.Join(e, fd.Close()); e != nil {
			return e
		}
	}
	return nil
}

type options struct {
	root, bin, etcd, out string
	warm, duration       time.Duration
	rate                 uint64
}

func (o options) measure(ctx context.Context, t trial) (res record, raw []byte, err error) {
	res.trial = t
	res.Started = time.Now().UTC().Format(time.RFC3339Nano)
	res.Duration = o.duration.Milliseconds()
	res.Warmup = o.warm.Milliseconds()
	setup, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	g, e := cluster.Open(setup, t.Backend, o.root, o.bin, o.etcd)
	if e != nil {
		return res, nil, e
	}
	defer func() { err = errors.Join(g.WithLogs(err), g.Close()) }()
	if e = g.Preload(setup, t.Bytes); e != nil {
		return res, nil, e
	}
	cancel()
	if _, _, e = load.Measure(ctx, t.Point, g.Driver, o.warm, 0); e != nil {
		return res, nil, e
	}
	before, e := g.Sample(o.rate)
	if e != nil {
		return res, nil, e
	}
	res.Result, raw, e = load.Measure(ctx, t.Point, g.Driver, o.duration, 1)
	if e != nil {
		return res, nil, e
	}
	after, e := g.Sample(o.rate)
	if e != nil {
		return res, nil, e
	}
	if g.Etcd != nil {
		res.Compactions = g.Etcd.Compactions.Load()
	}
	res.ServerTicks = after.Servers - before.Servers
	res.ClientTicks = after.Driver - before.Driver
	res.TicksPerSecond = o.rate
	res.Servers = 100 * float64(res.ServerTicks) / float64(o.rate) / res.Seconds
	res.Client = 100 * float64(res.ClientTicks) / float64(o.rate) / res.Seconds
	return res, raw, nil
}

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() error {
	var o options
	flag.StringVar(&o.root, "root", os.Getenv("TM_DATA"), "required scratch directory")
	flag.StringVar(&o.bin, "bin", "../bin", "directory containing tidemarkd")
	flag.StringVar(&o.etcd, "etcd", "../.tools/etcd/etcd", "verified etcd executable")
	flag.StringVar(&o.out, "out", "../docs/evidence/bench/raw", "new result directory")
	flag.DurationVar(&o.warm, "warmup", 15*time.Second, "warm-up length")
	flag.DurationVar(&o.duration, "duration", time.Minute, "timed length")
	start := flag.Int("start", 1, "first trial number (1-based)")
	count := flag.Int("count", 0, "trial count, default to end")
	list := flag.Bool("list", false, "print ordered trial names")
	check := flag.Bool("verify", false, "verify existing full-duration JSON and HDR records without starting servers")
	flag.Parse()
	samples := series()
	if *list {
		for i, p := range samples {
			fmt.Printf("%d %s\n", i+1, p.name())
		}
		return nil
	}
	if o.root == "" && !*check || *start < 1 || *count < 0 || *start > len(samples) || *start-1+*count > len(samples) {
		return errors.New("set root and a valid interval")
	}
	if *count == 0 {
		*count = len(samples) - *start + 1
	}
	if *check {
		for _, t := range samples[*start-1 : *start-1+*count] {
			if e := verify(o.out, t); e != nil {
				return fmt.Errorf("%s: %w", t.name(), e)
			}
		}
		fmt.Printf("validated %d JSON and HDR pairs\n", *count)
		return nil
	}
	rate, e := cluster.ClockRate()
	if e != nil || rate == 0 {
		return fmt.Errorf("clock rate: %v", e)
	}
	o.rate = rate
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	for i := *start - 1; i < *start-1+*count; i++ {
		t := samples[i]
		if e := ctx.Err(); e != nil {
			return e
		}
		for _, ext := range []string{".json", ".hdr"} {
			path := filepath.Join(o.out, t.name()+ext)
			if _, e = os.Lstat(path); e == nil {
				return fmt.Errorf("existing output %s", path)
			} else if !errors.Is(e, os.ErrNotExist) {
				return e
			}
		}
		fmt.Printf("%s trial %d/%d %s\n", time.Now().UTC().Format(time.RFC3339), i+1, len(samples), t.name())
		res, hdr, e := o.measure(ctx, t)
		if e != nil {
			return fmt.Errorf("trial %d %s: %w", i+1, t.name(), e)
		}
		if e = write(o.out, res, hdr); e != nil {
			return e
		}
		fmt.Printf("OK %s operations=%d ops/s=%.2f p50=%d p99=%d p99.9=%d cpu=%.2f%%\n", t.name(), res.Operations, res.Throughput, res.P50, res.P99, res.P999, res.Servers)
	}
	return nil
}

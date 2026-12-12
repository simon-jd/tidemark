// Package load defines a single closed-loop workload for both systems.
package load

import (
	"context"
	"errors"
	"fmt"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

const Keys = 10000

type Kind uint8

const (
	Read Kind = iota
	Write
	Transaction
)

type Request struct {
	Kind              Kind
	Key, Other, Value []byte
}
type Point struct {
	Workload    string `json:"workload"`
	Bytes       int    `json:"value_bytes"`
	Concurrency int    `json:"concurrency"`
	Rep         int    `json:"rep"`
}
type Result struct {
	Operations   int64   `json:"operations"`
	Reads        int64   `json:"reads"`
	Puts         int64   `json:"puts"`
	Transactions int64   `json:"transactions"`
	Seconds      float64 `json:"seconds"`
	Throughput   float64 `json:"ops_per_s"`
	P50          int64   `json:"p50_us"`
	P99          int64   `json:"p99_us"`
	P999         int64   `json:"p999_us"`
}
type Driver interface {
	Execute(context.Context, Request) error
}

var keys [Keys][]byte
var cdf [Keys]float64
var values [256][]byte

func init() {
	// math/rand's unbounded Zipf constructor requires an exponent above one.
	// Build a normalized finite CDF to sample exactly theta=0.99.
	total := 0.0
	for i := range Keys {
		keys[i] = []byte(fmt.Sprintf("k%015d", i))
		total += math.Pow(float64(i+1), -0.99)
		cdf[i] = total
	}
	for i := range Keys {
		cdf[i] /= total
	}
	random := rand.New(rand.NewPCG(19, 47))
	for i := range values {
		values[i] = make([]byte, 4096)
		for j := range values[i] {
			values[i][j] = byte(random.Uint64())
		}
	}
}

func Key(i int) []byte         { return keys[i] }
func Value(i, size int) []byte { return values[i%len(values)][:size] }

type Generator struct {
	name string
	size int
	rng  *rand.Rand
}

func GeneratorFor(workload string, size, rep, stage, worker int) *Generator {
	return &Generator{workload, size, rand.New(rand.NewPCG(1+uint64(rep)*100+uint64(stage), uint64(worker+1)))}
}
func (g *Generator) sample() int {
	x := g.rng.Float64()
	return sort.Search(Keys, func(i int) bool { return cdf[i] > x })
}
func (g *Generator) Next() Request {
	i := g.sample()
	q := Request{Kind: Write, Key: Key(i), Value: Value(g.rng.IntN(256), g.size)}
	switch g.name {
	case "W-A":
		if g.rng.IntN(100) < 50 {
			q.Kind = Read
		}
	case "W-B":
		if g.rng.IntN(100) < 95 {
			q.Kind = Read
		}
	case "W-C":
		q.Kind = Read
	case "W-W":
	case "W-T":
		q.Kind = Transaction
		j := g.sample()
		for j == i {
			j = g.sample()
		}
		q.Other = Key(j)
	default:
		panic("invalid workload")
	}
	return q
}

func histogram() *hdr.Histogram { return hdr.New(1, 60_000_000, 3) }

type local struct {
	samples *hdr.Histogram
	counts  [3]int64
	err     error
}

func Measure(ctx context.Context, p Point, driver Driver, d time.Duration, stage int) (Result, []byte, error) {
	if d <= 0 || p.Concurrency < 1 {
		return Result{}, nil, errors.New("invalid duration or concurrency")
	}
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	ready.Add(p.Concurrency)
	parts := make([]local, p.Concurrency)
	var end time.Time
	sub, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := range parts {
		w := &parts[i]
		workers.Go(func() {
			g := GeneratorFor(p.Workload, p.Bytes, p.Rep, stage, i)
			w.samples = histogram()
			ready.Done()
			<-start
			for sub.Err() == nil {
				op := g.Next()
				t := time.Now()
				if !t.Before(end) {
					break
				}
				call, done := context.WithTimeout(sub, 20*time.Second)
				e := driver.Execute(call, op)
				latency := time.Since(t)
				done()
				if e != nil {
					w.err = e
					cancel()
					return
				}
				if e = w.samples.RecordValue(max(1, latency.Microseconds())); e != nil {
					w.err = e
					cancel()
					return
				}
				w.counts[op.Kind]++
			}
		})
	}
	ready.Wait()
	at := time.Now()
	end = at.Add(d)
	close(start)
	workers.Wait()
	r := Result{Seconds: time.Since(at).Seconds()}
	h := histogram()
	var err error
	for _, w := range parts {
		if w.err != nil {
			err = errors.Join(err, w.err)
		}
		if h.Merge(w.samples) > 0 {
			return r, nil, errors.New("HDR overflow")
		}
		r.Reads += w.counts[Read]
		r.Puts += w.counts[Write]
		r.Transactions += w.counts[Transaction]
	}
	r.Operations = h.TotalCount()
	if e := errors.Join(ctx.Err(), err); e != nil {
		return r, nil, e
	}
	if r.Operations == 0 || r.Reads+r.Puts+r.Transactions != r.Operations {
		return r, nil, errors.New("inconsistent operation counts")
	}
	r.Throughput = float64(r.Operations) / r.Seconds
	r.P50 = h.ValueAtQuantile(50)
	r.P99 = h.ValueAtQuantile(99)
	r.P999 = h.ValueAtQuantile(99.9)
	b, e := h.Encode(hdr.V2CompressedEncodingCookieBase)
	if e != nil {
		return r, nil, e
	}
	check, e := hdr.Decode(b)
	if e != nil || check.TotalCount() != r.Operations || check.ValueAtQuantile(50) != r.P50 || check.ValueAtQuantile(99) != r.P99 || check.ValueAtQuantile(99.9) != r.P999 {
		return r, nil, errors.New("HDR round trip failed")
	}
	return r, b, nil
}

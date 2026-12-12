// recovery measures availability disruptions using a normal session client.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/lab"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

type sample struct {
	Trial    int    `json:"trial"`
	Before   int    `json:"leader_killed"`
	After    int    `json:"leader_elected"`
	Micros   int64  `json:"until_ack_us"`
	Revision uint64 `json:"revision"`
}
type failover struct {
	Samples []sample `json:"samples"`
	P50     int64    `json:"p50_us"`
	P95     int64    `json:"p95_us"`
	Max     int64    `json:"max_us"`
}
type transfer struct {
	Follower      int    `json:"follower"`
	UserBytes     int64  `json:"user_bytes"`
	Operations    int    `json:"operations"`
	Offline       int64  `json:"offline_us"`
	UntilApplied  int64  `json:"until_applied_us"`
	SnapshotBytes uint64 `json:"received_snapshot_bytes"`
	Applied       uint64 `json:"target_index"`
	Installed     uint64 `json:"snapshot_index"`
	Hash          string `json:"kv_sha256"`
}

func rank(values []int64, p int) int64 {
	copy := slices.Clone(values)
	slices.Sort(copy)
	return copy[(p*len(copy)+99)/100-1]
}
func gap(i, total int, d time.Duration) time.Duration {
	return time.Duration(i) * d / time.Duration(total)
}
func catches(target, applied, numBytes uint64) bool { return applied >= target && numBytes > 0 }

type test struct {
	g *lab.Cluster
	c *client.Client
}

func (h test) close() error { return errors.Join(h.c.Close(), h.g.Close()) }
func pause(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (h test) observe(ctx context.Context, id int, target uint64, snapshot bool) (*pb.StatusResponse, error) {
	for {
		if !h.g.Process(id).Alive() {
			return nil, fmt.Errorf("member %d exited: %v", id, h.g.Process(id).ExitError())
		}
		st, e := h.g.Status(ctx, id, false)
		if e == nil && st.Applied >= target && (!snapshot || catches(target, st.Applied, st.ReceivedSnapshotBytes)) {
			return st, nil
		}
		if e = pause(ctx, 10*time.Millisecond); e != nil {
			return nil, e
		}
	}
}
func (h test) fail(ctx context.Context, n int) (failover, error) {
	var result failover
	var samples []int64
	for i := 1; i <= n; i++ {
		old, e := h.g.Leader(ctx)
		if e != nil {
			return result, e
		}
		op := &pb.PutRequest{Key: []byte("failover"), Value: []byte(fmt.Sprintf("write-%d", i))}
		before := time.Now()
		if e = h.g.Process(old).Signal(syscall.SIGKILL); e != nil {
			return result, e
		}
		response, e := h.c.Put(ctx, op)
		elapsed := time.Since(before).Microseconds()
		if e != nil {
			return result, e
		}
		if e = h.g.Kill(old); e != nil {
			return result, e
		}
		leader, e := h.g.Leader(ctx)
		if e != nil {
			return result, e
		}
		value, e := h.c.Range(ctx, &pb.RangeRequest{Key: op.Key})
		if e != nil {
			return result, e
		}
		if leader == old || len(value.Kvs) != 1 || value.Kvs[0].Version != uint64(i) || !bytes.Equal(value.Kvs[0].Value, op.Value) {
			return result, errors.New("failover verification failed")
		}
		st, e := h.g.Status(ctx, leader, false)
		if e != nil {
			return result, e
		}
		if e = h.g.Start(old); e != nil {
			return result, e
		}
		for j := 1; j <= 3; j++ {
			if _, e = h.observe(ctx, j, st.Applied, false); e != nil {
				return result, e
			}
		}
		samples = append(samples, elapsed)
		result.Samples = append(result.Samples, sample{i, old, leader, elapsed, response.Revision})
		fmt.Fprintf(os.Stderr, "trial %d: %d -> %d, %d us\n", i, old, leader, elapsed)
	}
	result.P50 = rank(samples, 50)
	result.P95 = rank(samples, 95)
	result.Max = rank(samples, 100)
	return result, nil
}
func (h test) catch(ctx context.Context, n int, offline time.Duration) (transfer, error) {
	var result transfer
	leader, e := h.g.Leader(ctx)
	if e != nil {
		return result, e
	}
	id := leader%3 + 1
	result.Follower = id
	st, e := h.g.Status(ctx, leader, false)
	if e != nil {
		return result, e
	}
	if _, e = h.observe(ctx, id, st.Applied, false); e != nil {
		return result, e
	}
	if e = h.g.Kill(id); e != nil {
		return result, e
	}
	lostAt := time.Now()
	random := rand.New(rand.NewSource(1))
	value := make([]byte, 256<<10)
	for i := range n {
		if e = pause(ctx, time.Until(lostAt.Add(gap(i, n, offline)))); e != nil {
			return result, e
		}
		if _, e = random.Read(value); e != nil {
			return result, e
		}
		q := &pb.PutRequest{Key: []byte(fmt.Sprintf("chunk-%08d", i)), Value: value}
		if _, e = h.c.Put(ctx, q); e != nil {
			return result, e
		}
		result.Operations++
		result.UserBytes += int64(len(value))
		if (i+1)%1024 == 0 {
			fmt.Fprintf(os.Stderr, "values=%d bytes=%d elapsed=%v\n", i+1, result.UserBytes, time.Since(lostAt))
		}
	}
	leader, e = h.g.Leader(ctx)
	if e != nil {
		return result, e
	}
	st, e = h.g.Status(ctx, leader, false)
	if e != nil {
		return result, e
	}
	if st.Snapshot == 0 {
		return result, errors.New("no checkpoint to transfer")
	}
	result.Applied = st.Applied
	if e = pause(ctx, time.Until(lostAt.Add(offline))); e != nil {
		return result, e
	}
	start := time.Now()
	result.Offline = start.Sub(lostAt).Microseconds()
	if e = h.g.Start(id); e != nil {
		return result, e
	}
	recovered, e := h.observe(ctx, id, st.Applied, true)
	if e != nil {
		return result, e
	}
	result.UntilApplied = time.Since(start).Microseconds()
	result.Installed = recovered.Snapshot
	result.SnapshotBytes = recovered.ReceivedSnapshotBytes
	for _, node := range []int{leader, id} {
		r, e := h.g.Peer(node).Status(ctx, &pb.StatusRequest{Hash: true})
		if e != nil {
			return result, e
		}
		if r.Hash == "" || result.Hash != "" && r.Hash != result.Hash || r.Revision != uint64(n) {
			return result, fmt.Errorf("hash or revision mismatch at %d", node)
		}
		result.Hash = r.Hash
	}
	return result, nil
}

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() (err error) {
	mode := flag.String("mode", "failover", "failover or catchup")
	root := flag.String("root", os.Getenv("TM_DATA"), "scratch directory")
	bin := flag.String("bin", "../bin", "directory containing tidemarkd")
	trials := flag.Int("trials", 30, "failover repetitions")
	values := flag.Int("values", 8192, "256 KiB values written while offline")
	offline := flag.Duration("offline", 5*time.Minute, "follower downtime")
	flag.Parse()
	if *root == "" || *trials < 1 || *values < 1 || *offline <= 0 {
		return errors.New("invalid parameters")
	}
	parent, shutdown := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer shutdown()
	ctx, cancel := context.WithTimeout(parent, 20*time.Minute)
	defer cancel()
	g, e := lab.New(*root, *bin, 3)
	if e != nil {
		return e
	}
	c, e := client.New(client.Options{Endpoints: g.Addresses})
	if e != nil {
		g.Close()
		return e
	}
	h := test{g, c}
	defer func() {
		if err != nil {
			for id := 1; id <= 3; id++ {
				raw, _ := os.ReadFile(fmt.Sprintf("%s/n%d.log", g.Dir, id))
				if len(raw) > 0 {
					fmt.Fprintf(os.Stderr, "node-%d %s\n", id, raw[max(0, len(raw)-800):])
				}
			}
		}
		err = errors.Join(err, h.close())
	}()
	if e = g.StartAll(); e != nil {
		return e
	}
	setup, end := context.WithTimeout(ctx, 30*time.Second)
	defer end()
	if _, e = c.Register(setup); e != nil {
		return e
	}
	var result any
	switch *mode {
	case "failover":
		result, err = h.fail(ctx, *trials)
	case "catchup":
		result, err = h.catch(ctx, *values, *offline)
	default:
		return errors.New("invalid mode")
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return errors.Join(err, enc.Encode(result))
}

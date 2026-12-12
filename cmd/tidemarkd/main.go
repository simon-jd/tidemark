// tidemarkd serves Raft and KV on one gRPC port. Plaintext transport is
// for trusted test networks. The default listener is loopback only.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "tidemarkd:", err)
		os.Exit(1)
	}
}
func run() error {
	var c server.Config
	var peers, routes, listen string
	var ttl time.Duration
	flag.Uint64Var(&c.ID, "id", 1, "local member ID")
	flag.StringVar(&peers, "peers", "1=127.0.0.1:26830", "comma-separated ID=host:port list")
	flag.StringVar(&routes, "routes", "", "outbound peer overrides, ID=host:port")
	flag.StringVar(&listen, "listen", "", "gRPC address, defaults to peer map entry")
	flag.StringVar(&c.Data, "data", "", "exclusive data directory for this member")
	flag.DurationVar(&c.Tick, "tick", 100*time.Millisecond, "Raft tick interval")
	flag.DurationVar(&ttl, "session-ttl", time.Hour, "session idle time, same on every member")
	flag.IntVar(&c.KV.MaxEntryBytes, "max-entry-bytes", 1536<<10, "maximum encoded command size")
	flag.IntVar(&c.KV.MaxKeyBytes, "max-key-bytes", 4096, "maximum key size")
	flag.IntVar(&c.KV.MaxValueBytes, "max-value-bytes", 1<<20, "maximum value size")
	flag.Uint64Var(&c.SnapshotEntries, "snapshot-entries", 32768, "entries between automatic checkpoints")
	flag.Uint64Var(&c.SnapshotBytes, "snapshot-bytes", 96<<20, "applied log bytes between checkpoints")
	flag.IntVar(&c.MaxBatch, "max-batch", 256, "maximum queued calls per Ready group")
	flag.Parse()
	if c.Data == "" || ttl.Milliseconds() < 1 || c.Tick <= 0 {
		return errors.New("set --data, positive --tick and --session-ttl >= 1ms")
	}
	c.KV.SessionTTLMillis = uint64(ttl.Milliseconds())
	var err error
	c.Peers, err = server.ParsePeers(peers)
	if err != nil {
		return err
	}
	if routes != "" {
		c.Routes, err = server.ParsePeers(routes)
		if err != nil {
			return err
		}
	}
	if listen == "" {
		listen = c.Peers[c.ID]
	}
	if listen == "" {
		return errors.New("local ID absent from peer list")
	}
	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer lis.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return server.Serve(ctx, lis, c)
}

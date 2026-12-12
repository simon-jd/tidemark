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
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/internal/control"
	"github.com/simon-jd/tidemark/server"
	"github.com/simon-jd/tidemark/vfs"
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
	flag.IntVar(&c.WatchBytes, "watch-bytes", 0, "retained change payload bytes for the optional Watch stream")
	faultfs := flag.Bool("faultfs", false, "enable simulated loss of dirty file tails (tests only)")
	socket := flag.String("control", "", "private Unix socket for fault injection")
	adminSocket := flag.String("admin-socket", "", "optional private Unix socket for member changes")
	learners := flag.String("learners", "", "comma-separated initial learner IDs in --peers")
	flag.Parse()
	if *learners != "" {
		for _, text := range strings.Split(*learners, ",") {
			id, e := strconv.ParseUint(text, 10, 64)
			if e != nil || id == 0 {
				return errors.New("invalid --learners list")
			}
			c.Learners = append(c.Learners, id)
		}
	}
	if *faultfs != (*socket != "") {
		return errors.New("use --faultfs and --control together")
	}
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
	if *adminSocket != "" {
		c.Admin = new(server.Admin)
		l, e := control.Listen(ctx, *adminSocket, adminHandler(ctx, c.Admin))
		if e != nil {
			return e
		}
		defer l.Close()
	}
	var cutting atomic.Bool
	if *faultfs {
		power := vfs.NewPowerFS(vfs.OS{})
		c.FS = power
		busy := errors.New("already shutting down")
		l, e := control.ListenAfter(ctx, *socket, func(line string) (string, error) {
			if line == "hold-next-wal" {
				pending, release, e := power.HoldNextWAL()
				if e != nil {
					return "", e
				}
				select {
				case n := <-pending:
					// A disconnected test controller must not leave a writer parked forever.
					time.AfterFunc(5*time.Second, release)
					return strconv.FormatInt(n, 10), nil
				case <-time.After(3 * time.Second):
					release()
					return "", errors.New("no WAL write during hold interval")
				case <-ctx.Done():
					release()
					return "", ctx.Err()
				}
			}
			if line != "powerloss" {
				return "", errors.New("expected powerloss")
			}
			if !cutting.CompareAndSwap(false, true) {
				return "", busy
			}
			lost, e := power.Cut()
			fmt.Fprintf(os.Stderr, "powerloss lost_bytes=%d error=%v\n", lost, e)
			return "", e
		}, func(line string, e error) {
			if line == "powerloss" && e != busy {
				if e != nil {
					os.Exit(87)
				}
				os.Exit(86)
			}
		})
		if e != nil {
			return e
		}
		defer l.Close()
	}
	err = server.Serve(ctx, lis, c)
	// A concurrent writer can observe the fail-stop barrier first. The
	// controller must finish truncation and send its reply before exiting.
	if cutting.Load() {
		select {}
	}
	return err
}

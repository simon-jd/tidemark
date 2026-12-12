// Package server owns all concurrency, networking and time on behalf of
// the pure Raft core and the serialized KV state machine.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/simon-jd/tidemark/kv"
	"github.com/simon-jd/tidemark/vfs"
)

const MaxRPCBytes = 64 << 20

type Config struct {
	ID       uint64
	Peers    map[uint64]string
	Learners []uint64
	Admin    *Admin
	// Routes optionally replaces the outbound address of each peer without
	// affecting discovery. Used by the directed fault proxy.
	Routes                         map[uint64]string
	Data                           string
	FS                             vfs.FS
	Dialer                         func(context.Context, string) (net.Conn, error)
	Tick                           time.Duration
	SnapshotEntries, SnapshotBytes uint64
	MaxBatch                       int
	WatchBytes                     int
	KV                             kv.Options
}

func ParsePeers(spec string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	for _, part := range strings.Split(spec, ",") {
		k, v, ok := strings.Cut(part, "=")
		id, e := strconv.ParseUint(k, 10, 64)
		if e != nil || !ok || id == 0 || out[id] != "" {
			return nil, fmt.Errorf("invalid member %q", part)
		}
		if _, _, e := net.SplitHostPort(v); e != nil {
			return nil, e
		}
		out[id] = v
	}
	return out, nil
}
func (c Config) ids() []uint64 {
	ids := make([]uint64, 0, len(c.Peers))
	for id := range c.Peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
func (c *Config) defaults() error {
	if c.Data == "" || c.ID == 0 || c.Peers[c.ID] == "" {
		return errors.New("member ID, peer map and directory required")
	}
	for id, addr := range c.Peers {
		if id == 0 || addr == "" {
			return errors.New("invalid peer")
		}
	}
	for _, id := range c.Learners {
		if c.Peers[id] == "" {
			return fmt.Errorf("unknown learner %d", id)
		}
	}
	for id := range c.Routes {
		if c.Peers[id] == "" {
			return fmt.Errorf("unknown route %d", id)
		}
	}
	if c.FS == nil {
		c.FS = vfs.OS{}
	}
	if c.Tick == 0 {
		c.Tick = 100 * time.Millisecond
	}
	if c.Tick < 0 || c.MaxBatch < 0 || c.WatchBytes < 0 {
		return errors.New("negative tick or batch size")
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = 256
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 32768
	}
	if c.SnapshotBytes == 0 {
		c.SnapshotBytes = 96 << 20
	}
	return nil
}

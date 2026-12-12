package server

import (
	"context"
	"sync"

	"github.com/simon-jd/tidemark/kv"
	watchpb "github.com/simon-jd/tidemark/proto/tidemark/watch/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A bounded, volatile change stream. Subscribers wait outside the apply loop.
// The byte limit counts serialized payloads. A slow consumer must rescan
// when it falls behind the oldest retained revision.
type feed struct {
	watchpb.UnimplementedChangeFeedServer
	mu          sync.Mutex
	entries     map[uint64]*watchpb.Revision
	low, high   uint64
	used, limit int
	notify      chan struct{}
}

func newFeed(limit int) *feed {
	return &feed{entries: map[uint64]*watchpb.Revision{}, low: 1, limit: limit, notify: make(chan struct{})}
}
func (f *feed) wake() {
	close(f.notify)
	f.notify = make(chan struct{})
}
func (f *feed) reset(rev uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.entries)
	f.low, f.high, f.used = rev+1, rev, 0
	f.wake()
}
func (f *feed) append(rev uint64, batch []kv.Change) {
	entry := &watchpb.Revision{Revision: rev}
	for _, v := range batch {
		entry.Changes = append(entry.Changes, &watchpb.Change{Key: v.Key, Deleted: v.Value == nil, Kv: v.Value})
	}
	size := proto.Size(entry)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.high+1 != rev {
		clear(f.entries)
		f.low = rev
		f.used = 0
	}
	f.high = rev
	if size > f.limit || size > MaxRPCBytes {
		clear(f.entries)
		f.low, f.used = rev+1, 0
	} else {
		for f.used+size > f.limit {
			f.used -= proto.Size(f.entries[f.low])
			delete(f.entries, f.low)
			f.low++
		}
		f.used += size
		f.entries[rev] = entry
	}
	f.wake()
}
func (f *feed) next(ctx context.Context, rev uint64) (*watchpb.Revision, error) {
	for {
		f.mu.Lock()
		low := f.low
		item, changed := f.entries[rev], f.notify
		f.mu.Unlock()
		if rev < low {
			return nil, status.Errorf(codes.OutOfRange, "requested revision %d, oldest available %d", rev, low)
		}
		if item != nil {
			return item, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
func (f *feed) Watch(q *watchpb.WatchRequest, stream grpc.ServerStreamingServer[watchpb.Revision]) error {
	start := q.StartRevision
	if start == 0 {
		f.mu.Lock()
		start = f.high + 1
		f.mu.Unlock()
	}
	for cursor := start; ; cursor++ {
		batch, e := f.next(stream.Context(), cursor)
		if e != nil {
			return e
		}
		if e = stream.Send(batch); e != nil {
			return e
		}
	}
}

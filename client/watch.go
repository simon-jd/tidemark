package client

import (
	"context"

	watchpb "github.com/simon-jd/tidemark/proto/tidemark/watch/v1"
	"google.golang.org/grpc"
)

// Watch starts a local, ordered stream. A positive revision is inclusive.
// On disconnect the caller can resume from last+1. On OutOfRange it must
// read a fresh snapshot. Watch does not substitute for a linearizable Range.
func (c *Client) Watch(ctx context.Context, from uint64) (grpc.ServerStreamingClient[watchpb.Revision], error) {
	addr, _, _, e := c.pick("", nil)
	if e != nil {
		return nil, e
	}
	c.mu.Lock()
	conn := c.conns[addr]
	c.mu.Unlock()
	return watchpb.NewChangeFeedClient(conn).Watch(ctx, &watchpb.WatchRequest{StartRevision: from})
}

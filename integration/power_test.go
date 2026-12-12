//go:build integration

package integration

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/lab"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

func TestPowerCycleAllReplicaLogs(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g, e := lab.New(os.Getenv("TM_DATA"), os.Getenv("TM_BIN"), 3, "--faultfs", "--snapshot-entries", "8")
	check(t, e)
	defer g.Close()
	for id := 1; id <= g.N; id++ {
		g.Extra[id] = []string{"--control", g.ControlPath(id)}
	}
	check(t, g.StartAll())
	c, e := client.New(client.Options{Endpoints: g.Addresses})
	check(t, e)
	defer c.Close()
	for i := range 20 {
		_, e = c.Put(ctx, &pb.PutRequest{Key: []byte("durable"), Value: []byte{byte(i)}})
		check(t, e)
	}
	for id := 1; id <= g.N; id++ {
		_, e := lab.Control(g.ControlPath(id), "powerloss")
		check(t, e)
		e = g.Process(id).Wait(4 * time.Second)
		var exit *exec.ExitError
		if !errors.As(e, &exit) || exit.ExitCode() != 86 {
			t.Fatalf("node %d expected power cut: %v", id, e)
		}
	}
	check(t, g.StartAll())
	v, e := c.Range(ctx, &pb.RangeRequest{Key: []byte("durable")})
	check(t, e)
	if len(v.Kvs) != 1 || v.Kvs[0].Version != 20 || v.Kvs[0].Value[0] != 19 {
		t.Fatal(v)
	}
}

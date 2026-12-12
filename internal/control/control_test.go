package control

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func TestAfterReply(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	path := filepath.Join(t.TempDir(), "a")
	event := make(chan string, 1)
	l, e := ListenAfter(ctx, path, func(line string) (string, error) { return "", nil }, func(line string, e error) { event <- line })
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	c, e := net.Dial("unix", path)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	if _, e := io.WriteString(c, "powerloss\n"); e != nil {
		t.Fatal(e)
	}
	b, e := io.ReadAll(c)
	if e != nil || string(b) != "OK\n" {
		t.Fatal(e, string(b))
	}
	select {
	case cmd := <-event:
		if cmd != "powerloss" {
			t.Fatal(cmd)
		}
	case <-time.After(time.Second):
		t.Fatal("no exit hook")
	}
}

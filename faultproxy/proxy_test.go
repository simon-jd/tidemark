package faultproxy

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/test/bufconn"
)

func TestControlAndReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := bufconn.Listen(1 << 16)
	p := New("unused", 7)
	p.Raw = true
	p.Dialer = func(context.Context, string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() { defer b.Close(); _, _ = io.Copy(b, b) }()
		return a, nil
	}
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, l) }()
	control := func(cmd string) {
		t.Helper()
		if _, e := p.Command(cmd); e != nil {
			t.Fatal(e)
		}
	}
	for _, bad := range []string{"", "cut", "delay -1", "drop NaN", "drop 1.2", "drop", "unblock now"} {
		if _, e := p.Command(bad); e == nil {
			t.Fatal(bad)
		}
	}
	open := func() net.Conn {
		c, e := l.DialContext(ctx)
		if e != nil {
			t.Fatal(e)
		}
		c.SetDeadline(time.Now().Add(time.Second))
		return c
	}
	exchange := func(c net.Conn) error {
		if _, e := c.Write([]byte("abc")); e != nil {
			return e
		}
		var b [3]byte
		_, e := io.ReadFull(c, b[:])
		if e == nil && string(b[:]) != "abc" {
			t.Fatal(b)
		}
		return e
	}
	control("delay 7")
	c := open()
	at := time.Now()
	if e := exchange(c); e != nil || time.Since(at) < 7*time.Millisecond {
		t.Fatal(e)
	}
	control("block")
	if exchange(c) == nil {
		t.Fatal("active connection remained usable")
	}
	c.Close()
	for _, cmd := range []string{"block", "drop 1", "drop-replies"} {
		control("unblock")
		control(cmd)
		c = open()
		if exchange(c) == nil {
			t.Fatal(cmd)
		}
		c.Close()
	}
	control("unblock")
	c = open()
	if e := exchange(c); e != nil {
		t.Fatal(e)
	}
	c.Close()
	cancel()
	if e := <-done; e != nil {
		t.Fatal(e)
	}
}

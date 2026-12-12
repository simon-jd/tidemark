// Package faultproxy injects faults on owned TCP links without kernel
// configuration. A selected loss resets a connection so gRPC must retry.
// A dropped gRPC reply is selected at HTTP/2 DATA framing, never on a
// SETTINGS frame, ping, window update or TCP read boundary.
package faultproxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Stats struct {
	Connections    int `json:"connections"`
	Requests       int `json:"upstream_reads"`
	DroppedReplies int `json:"dropped_replies"`
	DataReplies    int `json:"data_replies"`
	Resets         int `json:"resets"`
	Held           int `json:"held"`
}
type policy struct {
	block, dropReplies, next, hold bool
	delay                          time.Duration
	probability                    float64
}
type pair struct{ a, b net.Conn }

func (p *pair) close() { _ = p.a.Close(); _ = p.b.Close() }

type Proxy struct {
	Target  string
	Dialer  func(context.Context, string) (net.Conn, error)
	Raw     bool
	mu      sync.Mutex
	current policy
	rng     *rand.Rand
	open    map[*pair]bool
	stats   Stats
}

func New(target string, seed int64) *Proxy {
	return &Proxy{Target: target, rng: rand.New(rand.NewSource(seed)), open: make(map[*pair]bool), Dialer: func(ctx context.Context, addr string) (net.Conn, error) {
		return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", addr)
	}}
}
func (p *Proxy) Stats() Stats { p.mu.Lock(); defer p.mu.Unlock(); return p.stats }
func (p *Proxy) Command(line string) (string, error) {
	fields := strings.Fields(line)
	bad := errors.New("use block, unblock, delay <ms>, drop <0..1>, drop-replies, drop-next-reply, hold-replies or stats")
	if len(fields) < 1 || len(fields) > 2 {
		return "", bad
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(fields) == 2 {
		switch fields[0] {
		case "delay":
			v, e := strconv.Atoi(fields[1])
			if e != nil || v < 0 || v > 600000 {
				return "", bad
			}
			p.current.delay = time.Duration(v) * time.Millisecond
		case "drop":
			v, e := strconv.ParseFloat(fields[1], 64)
			if e != nil || math.IsNaN(v) || v < 0 || v > 1 {
				return "", bad
			}
			p.current.probability = v
		default:
			return "", bad
		}
		return "", nil
	}
	switch fields[0] {
	case "block":
		p.current.block = true
		for c := range p.open {
			c.close()
		}
	case "unblock":
		p.current = policy{}
	case "drop-replies":
		p.current.hold = false
		p.current.dropReplies = true
	case "drop-next-reply":
		p.current.next = true
	case "hold-replies":
		p.current.hold = true
	case "stats":
		s, _ := json.Marshal(p.stats)
		return string(s), nil
	default:
		return "", bad
	}
	return "", nil
}
func (p *Proxy) Serve(ctx context.Context, l net.Listener) error {
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer func() {
		cancel()
		stop()
		l.Close()
		p.mu.Lock()
		for c := range p.open {
			c.close()
		}
		p.mu.Unlock()
		wg.Wait()
	}()
	for {
		c, e := l.Accept()
		if e != nil {
			if ctx.Err() != nil || errors.Is(e, net.ErrClosed) {
				return nil
			}
			return e
		}
		wg.Go(func() { p.forward(ctx, c) })
	}
}
func (p *Proxy) forward(ctx context.Context, c net.Conn) {
	defer c.Close()
	p.mu.Lock()
	blocked := p.current.block
	p.mu.Unlock()
	if blocked {
		return
	}
	backend, e := p.Dialer(ctx, p.Target)
	if e != nil {
		return
	}
	active := &pair{c, backend}
	defer active.close()
	p.mu.Lock()
	if p.current.block || ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	p.stats.Connections++
	p.open[active] = true
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.open, active); p.mu.Unlock() }()
	local, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { p.pipe(local, backend, c, false); cancel(); active.close(); close(done) }()
	p.pipe(local, c, backend, true)
	cancel()
	active.close()
	<-done
}
func (p *Proxy) allow(ctx context.Context, reverse, data bool) bool {
	p.mu.Lock()
	if !reverse {
		p.stats.Requests++
	}
	if reverse && data {
		p.stats.DataReplies++
		if p.current.hold {
			p.stats.Held++
			for p.current.hold && !p.current.block && ctx.Err() == nil {
				p.mu.Unlock()
				time.Sleep(2 * time.Millisecond)
				p.mu.Lock()
			}
			p.stats.Held--
		}
		if p.current.dropReplies || p.current.next {
			p.current.next = false
			p.stats.DroppedReplies++
			p.mu.Unlock()
			return false
		}
	}
	if p.current.block || p.current.probability != 0 && p.rng.Float64() < p.current.probability {
		p.stats.Resets++
		p.mu.Unlock()
		return false
	}
	d := p.current.delay
	p.mu.Unlock()
	if d > 0 {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
		}
	}
	return true
}
func (p *Proxy) pipe(ctx context.Context, dst, src net.Conn, reverse bool) {
	buf := make([]byte, 32<<10)
	for {
		var n int
		var e error
		data := true
		if reverse && !p.Raw {
			if _, e = io.ReadFull(src, buf[:9]); e != nil {
				return
			}
			size := int(buf[0])<<16 | int(buf[1])<<8 | int(buf[2])
			n = size + 9
			data = buf[3] == 0 && size > 0
			if n > len(buf) {
				larger := make([]byte, n)
				copy(larger, buf[:9])
				buf = larger
			}
			if _, e = io.ReadFull(src, buf[9:n]); e != nil {
				return
			}
		} else {
			n, e = src.Read(buf)
		}
		if n > 0 {
			if !p.allow(ctx, reverse, data) {
				return
			}
			if w, err := dst.Write(buf[:n]); err != nil || w != n {
				return
			}
		}
		if e != nil {
			return
		}
	}
}

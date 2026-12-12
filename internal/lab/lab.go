// Package lab owns only the child processes it starts. The caller selects
// a fresh directory and port range and must call Close.
package lab

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

const Base = 26830

type Process struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func Launch(path, log string, args ...string) (*Process, error) {
	f, e := os.OpenFile(log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	c := exec.Command(path, args...)
	c.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	c.Stdout = f
	c.Stderr = f
	if err := c.Start(); err != nil {
		return nil, err
	}
	p := &Process{cmd: c, done: make(chan struct{})}
	go func() { p.err = c.Wait(); close(p.done) }()
	return p, nil
}
func (p *Process) Signal(sig os.Signal) error {
	if p == nil {
		return errors.New("no process")
	}
	return p.cmd.Process.Signal(sig)
}
func (p *Process) PID() int { return p.cmd.Process.Pid }
func (p *Process) Wait(timeout time.Duration) error {
	select {
	case <-p.done:
		return p.err
	case <-time.After(timeout):
		return errors.New("child did not exit")
	}
}
func (p *Process) Kill() error {
	if p == nil {
		return nil
	}
	e := p.Signal(os.Kill)
	if e != nil && !errors.Is(e, os.ErrProcessDone) {
		return e
	}
	select {
	case <-p.done:
		return nil
	case <-time.After(10 * time.Second):
		return errors.New("failed to reap child")
	}
}
func (p *Process) Alive() bool {
	if p == nil {
		return false
	}
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}
func (p *Process) ExitError() error {
	if p.Alive() {
		return nil
	}
	return p.err
}

func Control(socket, command string) (string, error) {
	c, e := net.DialTimeout("unix", socket, 2*time.Second)
	if e != nil {
		return "", e
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, e = fmt.Fprintln(c, command); e != nil {
		return "", e
	}
	b, e := io.ReadAll(io.LimitReader(c, 65536))
	if e != nil {
		return "", e
	}
	msg := strings.TrimSpace(string(b))
	if !strings.HasPrefix(msg, "OK") {
		return msg, fmt.Errorf("control %q: %q", command, msg)
	}
	return msg, nil
}
func Reserve(addrs []string) error {
	var held []net.Listener
	defer func() {
		for _, l := range held {
			l.Close()
		}
	}()
	for _, a := range addrs {
		l, e := net.Listen("tcp", a)
		if e != nil {
			return fmt.Errorf("address %s unavailable: %w", a, e)
		}
		held = append(held, l)
	}
	return nil
}
func Addr(i int) string { return "127.0.0.1:" + strconv.Itoa(Base+i-1) }

type Cluster struct {
	Dir, Bin  string
	N         int
	Args      []string
	Extra     map[int][]string
	Addresses []string
	mu        sync.Mutex
	children  map[int]*Process
	conns     map[int]*grpc.ClientConn
}

func New(root, bin string, n int, args ...string) (*Cluster, error) {
	if root == "" || bin == "" || n < 1 || n > 5 {
		return nil, errors.New("invalid cluster parameters")
	}
	if e := os.MkdirAll(root, 0700); e != nil {
		return nil, e
	}
	dir, err := os.MkdirTemp(root, "group-")
	if err != nil {
		return nil, err
	}
	c := &Cluster{Dir: dir, Bin: bin, N: n, Args: args, Extra: map[int][]string{}, children: map[int]*Process{}, conns: map[int]*grpc.ClientConn{}}
	for id := 1; id <= n; id++ {
		c.Addresses = append(c.Addresses, Addr(id))
	}
	if e := Reserve(c.Addresses); e != nil {
		c.Close()
		return nil, e
	}
	return c, nil
}
func (c *Cluster) ControlPath(id int) string {
	return filepath.Join(c.Dir, fmt.Sprintf("n%d.sock", id))
}
func (c *Cluster) Start(id int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id < 1 || id > c.N || c.children[id].Alive() {
		return errors.New("invalid or running member")
	}
	peers := make([]string, c.N)
	for i, a := range c.Addresses {
		peers[i] = fmt.Sprintf("%d=%s", i+1, a)
	}
	args := []string{"--id", strconv.Itoa(id), "--peers", strings.Join(peers, ","), "--data", filepath.Join(c.Dir, fmt.Sprintf("data-%d", id))}
	args = append(args, c.Args...)
	args = append(args, c.Extra[id]...)
	p, e := Launch(filepath.Join(c.Bin, "tidemarkd"), filepath.Join(c.Dir, fmt.Sprintf("n%d.log", id)), args...)
	if e != nil {
		return e
	}
	c.children[id] = p
	if c.conns[id] == nil {
		c.conns[id], e = grpc.NewClient("passthrough:///"+c.Addresses[id-1], grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 30 * time.Millisecond, Multiplier: 1.5, Jitter: 0.2, MaxDelay: 300 * time.Millisecond}, MinConnectTimeout: time.Second}), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	}
	return e
}
func (c *Cluster) StartAll() error {
	for i := 1; i <= c.N; i++ {
		if err := c.Start(i); err != nil {
			return err
		}
	}
	return nil
}
func (c *Cluster) Peer(id int) pb.KVClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	return pb.NewKVClient(c.conns[id])
}
func (c *Cluster) Process(id int) *Process { c.mu.Lock(); defer c.mu.Unlock(); return c.children[id] }
func (c *Cluster) Kill(id int) error       { return c.Process(id).Kill() }
func (c *Cluster) Status(ctx context.Context, id int, hash bool) (*pb.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.Peer(id).Status(ctx, &pb.StatusRequest{Hash: hash})
}
func (c *Cluster) Leader(ctx context.Context) (int, error) {
	for {
		var best int
		var term uint64
		for id := 1; id <= c.N; id++ {
			if !c.Process(id).Alive() {
				continue
			}
			probe, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			st, e := c.Status(probe, id, false)
			cancel()
			if e == nil && st.Leader == uint64(id) && st.Applied > 0 && st.Term > term {
				best = id
				term = st.Term
			}
		}
		if best != 0 {
			return best, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}
func (c *Cluster) StopAll() error {
	var err error
	for id := 1; id <= c.N; id++ {
		err = errors.Join(err, c.Kill(id))
	}
	return err
}
func (c *Cluster) Close() error {
	if c == nil {
		return nil
	}
	e := c.StopAll()
	for _, cc := range c.conns {
		if cc != nil {
			e = errors.Join(e, cc.Close())
		}
	}
	if e != nil {
		return e
	}
	return os.RemoveAll(c.Dir)
}

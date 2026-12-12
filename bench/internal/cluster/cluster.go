// Package cluster owns the three local members of one timed point. All
// cleanup is restricted to processes and temporary directories it created.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/simon-jd/tidemark/bench/internal/load"
	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/lab"
	etcd "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Group struct {
	*lab.Cluster
	PIDs    []int
	Driver  load.Driver
	TM      *client.Client
	Etcd    *Etcd
	conns   []*grpc.ClientConn
	servers []*lab.Process
}

func (g *Group) Close() error {
	var err error
	if g.TM != nil {
		err = g.TM.Close()
	}
	for _, c := range g.conns {
		err = errors.Join(err, c.Close())
	}
	for _, p := range g.servers {
		err = errors.Join(err, p.Kill())
	}
	return errors.Join(err, g.Cluster.Close())
}
func (g *Group) WithLogs(err error) error {
	if err == nil {
		return nil
	}
	for id := 1; id <= 3; id++ {
		b, _ := os.ReadFile(filepath.Join(g.Dir, fmt.Sprintf("n%d.log", id)))
		if len(b) > 0 {
			err = fmt.Errorf("%w\nmember %d: %s", err, id, b[max(0, len(b)-700):])
		}
	}
	return err
}
func Open(ctx context.Context, backend, root, bin, etcdPath string) (*Group, error) {
	c, e := lab.New(root, bin, 3)
	if e != nil {
		return nil, e
	}
	g := &Group{Cluster: c}
	switch backend {
	case "tidemark":
		e = g.openTM(ctx)
	case "etcd":
		e = g.openEtcd(ctx, etcdPath)
	default:
		e = errors.New("unknown backend")
	}
	if e != nil {
		return nil, errors.Join(g.WithLogs(e), g.Close())
	}
	return g, nil
}
func (g *Group) openTM(ctx context.Context) error {
	if e := g.StartAll(); e != nil {
		return e
	}
	for i := 1; i <= 3; i++ {
		g.PIDs = append(g.PIDs, g.Process(i).PID())
	}
	if _, e := g.Leader(ctx); e != nil {
		return e
	}
	c, e := client.New(client.Options{Endpoints: g.Addresses, Attempt: 10 * time.Second})
	if e != nil {
		return e
	}
	g.TM = c
	if _, e = c.Register(ctx); e != nil {
		return e
	}
	g.Driver = Tidemark{c}
	return nil
}

func members() string {
	var spec []string
	for i := 1; i <= 3; i++ {
		spec = append(spec, fmt.Sprintf("e%d=http://%s", i, lab.Addr(i+3)))
	}
	return strings.Join(spec, ",")
}

func (g *Group) openEtcd(ctx context.Context, path string) error {
	// Reject unregistered environment configuration rather than silently
	// changing the measured settings.
	for _, s := range os.Environ() {
		if strings.HasPrefix(s, "ETCD_") {
			return errors.New("clear ETCD_* environment variables before measuring")
		}
	}
	if e := lab.Reserve([]string{lab.Addr(4), lab.Addr(5), lab.Addr(6)}); e != nil {
		return e
	}
	for id := 1; id <= 3; id++ {
		name := fmt.Sprintf("e%d", id)
		endpoint := "http://" + lab.Addr(id)
		peer := "http://" + lab.Addr(id+3)
		p, e := lab.Launch(path, filepath.Join(g.Dir, fmt.Sprintf("n%d.log", id)),
			"--name", name, "--data-dir", filepath.Join(g.Dir, name),
			"--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
			"--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
			"--initial-cluster", members(), "--initial-cluster-token", filepath.Base(g.Dir),
			"--quota-backend-bytes", "8589934592", "--log-level", "warn")
		if e != nil {
			return e
		}
		g.servers = append(g.servers, p)
		g.PIDs = append(g.PIDs, p.PID())
		cc, e := grpc.NewClient("passthrough:///"+lab.Addr(id), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if e != nil {
			return e
		}
		g.conns = append(g.conns, cc)
	}
	for {
		leader := -1
		ready := 0
		for i, cc := range g.conns {
			if !g.servers[i].Alive() {
				return fmt.Errorf("member %d exited: %v", i, g.servers[i].ExitError())
			}
			sub, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			r, e := etcd.NewMaintenanceClient(cc).Status(sub, &etcd.StatusRequest{})
			cancel()
			if e != nil || r.Leader == 0 {
				continue
			}
			if r.Version != "3.6.17" {
				return fmt.Errorf("wrong etcd version %s", r.Version)
			}
			ready++
			if r.Leader == r.Header.MemberId {
				leader = i
			}
		}
		if ready == 3 && leader >= 0 {
			g.Etcd = &Etcd{api: etcd.NewKVClient(g.conns[leader])}
			g.Driver = g.Etcd
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

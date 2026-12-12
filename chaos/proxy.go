package chaos

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/simon-jd/tidemark/internal/lab"
)

// Since the member endpoints are 127.0.0.1:26830-34, different loopback
// addresses can provide 20 directed listeners without widening the port range.
// Source zero denotes a client-facing proxy, used for reply-loss tests.
type link struct{ from, to int }

func (l link) name() string                 { return fmt.Sprintf("%d-%d", l.from, l.to) }
func (l link) addr() string                 { return fmt.Sprintf("127.0.%d.%d:%d", 10+l.from, l.to, lab.Base+5) }
func (l link) socket(g *lab.Cluster) string { return filepath.Join(g.Dir, l.name()+".sock") }
func links() []link {
	var result []link
	for i := 1; i <= 5; i++ {
		for j := 1; j <= 5; j++ {
			if i != j {
				result = append(result, link{i, j})
			}
		}
	}
	return result
}
func (h *harness) route(ctx context.Context, s string) (net.Conn, error) {
	for i, address := range h.group.Addresses {
		if s == address {
			return (&net.Dialer{}).DialContext(ctx, "tcp", link{0, i + 1}.addr())
		}
	}
	return nil, errors.New("unexpected member address")
}
func (h *harness) connect(ctx context.Context) error {
	g := h.group
	all := links()
	for id := 1; id <= 5; id++ {
		all = append(all, link{0, id})
	}
	var addrs []string
	var routes [6][]string
	for _, l := range all {
		addrs = append(addrs, l.addr())
		routes[l.from] = append(routes[l.from], fmt.Sprintf("%d=%s", l.to, l.addr()))
	}
	if e := lab.Reserve(addrs); e != nil {
		return e
	}
	for i, l := range all {
		p, e := lab.Launch(filepath.Join(g.Bin, "faultproxy"), filepath.Join(g.Dir, l.name()+".log"),
			"--target", g.Addresses[l.to-1], "--listen", l.addr(), "--control", l.socket(g), "--seed", fmt.Sprint(h.c.Seed*100+uint64(i)))
		if e != nil {
			return e
		}
		h.proxies = append(h.proxies, p)
	}
	for i, l := range all {
		for {
			if !h.proxies[i].Alive() {
				return fmt.Errorf("proxy %s exited: %v", l.name(), h.proxies[i].ExitError())
			}
			if _, e := lab.Control(l.socket(g), "stats"); e == nil {
				break
			}
			if e := wait(ctx, 20*time.Millisecond); e != nil {
				return e
			}
		}
	}
	for id := 1; id <= g.N; id++ {
		g.Extra[id] = []string{"--routes", strings.Join(routes[id], ","), "--control", g.ControlPath(id)}
	}
	return g.StartAll()
}

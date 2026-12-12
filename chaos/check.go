package chaos

import (
	"context"
	"fmt"
	"time"

	"github.com/simon-jd/tidemark/internal/history"
)

func (h *harness) converge(parent context.Context, r *Report) error {
	g := h.group
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	for {
		for _, p := range h.proxies {
			if !p.Alive() {
				return fmt.Errorf("proxy %d exited unexpectedly", p.PID())
			}
		}
		var index uint64
		var hash string
		same := true
		for i := 1; i <= g.N; i++ {
			if !g.Process(i).Alive() {
				return fmt.Errorf("member %d stopped unexpectedly", i)
			}
			st, e := g.Status(ctx, i, true)
			if e != nil || st.Hash == "" || st.Applied != st.Commit || st.Applied != st.LastIndex || st.Leader == 0 {
				same = false
				break
			}
			if i > 1 && (hash != st.Hash || index != st.Applied) {
				same = false
				break
			}
			hash = st.Hash
			index = st.Applied
		}
		if same {
			all, e := h.clients[0].Range(ctx, history.All())
			if e != nil {
				return e
			}
			end, e := history.Decode(all)
			if e != nil {
				return e
			}
			if end != h.final {
				return fmt.Errorf("state changed after the final epoch")
			}
			r.Converged = true
			r.Applied = index
			r.Hash = hash
			return nil
		}
		if e := wait(ctx, 100*time.Millisecond); e != nil {
			return fmt.Errorf("replicas failed to converge: %w", e)
		}
	}
}

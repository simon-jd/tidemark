package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/history"
)

const clients = 16

func (h *harness) initialize(ctx context.Context) error {
	if _, e := h.group.Leader(ctx); e != nil {
		return e
	}
	for range clients {
		c, e := client.New(client.Options{Endpoints: h.group.Addresses, Attempt: 800 * time.Millisecond, Dialer: h.route,
			OnTransportRetry: func() { h.retries.Add(1) }})
		if e != nil {
			return e
		}
		h.clients = append(h.clients, c)
		if _, e = c.Register(ctx); e != nil {
			return e
		}
	}
	r, e := h.clients[0].Txn(ctx, history.Bootstrap())
	if e != nil {
		return e
	}
	if !r.Succeeded {
		return errors.New("expected fresh bank")
	}
	return nil
}

func execute(ctx context.Context, c *client.Client, op history.Op) (history.Answer, error) {
	if op.ReadOnly() {
		r, e := c.Range(ctx, op.Read())
		if e != nil {
			return history.Answer{}, e
		}
		return op.ReadResult(r)
	}
	r, e := c.Txn(ctx, op.Txn())
	if e != nil {
		return history.Answer{}, e
	}
	return op.WriteResult(r)
}

type stream struct {
	rng     *rand.Rand
	seen    history.Snapshot
	records []history.Record
	err     error
	unknown int
}

func (h *harness) work(ctx context.Context, start time.Time, r *Report) error {
	var streams [clients]stream
	for i := range streams {
		streams[i] = stream{rng: rand.New(rand.NewPCG(h.c.Seed, uint64(i+1))), seen: history.Initial()}
	}
	end := start.Add(h.c.Duration)
	state := history.Initial()
	for time.Now().Before(end) {
		var wg sync.WaitGroup
		for i := range streams {
			st := &streams[i]
			st.records = st.records[:0]
			wg.Go(func() {
				for range 32 {
					if !time.Now().Before(end) {
						return
					}
					op := history.Generate(st.rng, st.seen, i >= 12)
					// RPC retries share the original invocation interval. A lost response
					// never becomes a successful operation by discarding a timeout.
					sub, cancel := context.WithTimeout(ctx, 25*time.Second)
					invoke := time.Since(start).Nanoseconds()
					a, e := execute(sub, h.clients[i], op)
					ret := time.Since(start).Nanoseconds()
					cancel()
					if e != nil {
						st.err = e
						if errors.Is(e, client.ErrOutcomeUnknown) || errors.Is(e, context.DeadlineExceeded) {
							st.unknown++
						}
						return
					}
					st.seen.Observe(op, a)
					st.records = append(st.records, history.Record{Client: i, Call: invoke, Return: ret, In: op, Out: a})
					if e = wait(ctx, time.Duration(9+st.rng.IntN(14))*time.Millisecond); e != nil {
						st.err = e
						return
					}
				}
			})
		}
		wg.Wait()
		log := make([]history.Record, 0, clients*32)
		var clientErr error
		for _, stream := range streams {
			log = append(log, stream.records...)
			r.Unknown += stream.unknown
			clientErr = errors.Join(clientErr, stream.err)
		}
		r.Completed += len(log)
		if clientErr != nil {
			return fmt.Errorf("epoch %d: %w", r.Epochs, clientErr)
		}
		// No request crosses this cut. This read is both the last observation
		// of this epoch and the initial state for the next set of checks.
		scan, done := context.WithTimeout(ctx, 25*time.Second)
		all, e := h.clients[0].Range(scan, history.All())
		done()
		if e != nil {
			return e
		}
		next, e := history.Decode(all)
		if e != nil {
			return e
		}
		stats, e := history.Check(state, log, next, 60*time.Second)
		r.Histories += stats.Histories
		r.Timeouts += stats.Timeouts
		if e != nil {
			return fmt.Errorf("epoch %d: %w", r.Epochs, e)
		}
		r.Epochs++
		r.Writes += stats.Writes
		r.Registers += stats.RegisterOps
		r.Accounts += stats.AccountOps
		state = next
	}
	h.final = state
	r.Balances = state.Bank
	r.Conserved = state.Bank.Valid()
	r.Linearizable = r.Timeouts == 0 && r.Histories > 0
	r.Acknowledged = r.Unknown == 0 && r.Completed == r.Registers+r.Accounts
	return nil
}

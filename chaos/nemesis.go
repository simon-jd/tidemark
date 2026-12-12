package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/internal/lab"
)

var Nemeses = []string{"split", "isolate", "bridge", "kill", "pause", "powerloss", "rolling", "reply-loss"}

type event struct {
	Kind         string
	Start, Hold  time.Duration
	Order        []int
	TargetLeader bool
}
type Fault struct {
	Kind    string   `json:"kind"`
	Offset  int64    `json:"start_ms"`
	End     int64    `json:"end_ms"`
	Leader  int      `json:"leader"`
	Targets []int    `json:"targets,omitempty"`
	Links   []string `json:"links,omitempty"`
	Dropped int      `json:"dropped_replies,omitempty"`
}

func schedule(c Config) []event {
	rng := rand.New(rand.NewPCG(c.Seed, 0xbadc0ffee))
	active := c.Duration - 2*c.Quiet
	n := max(1, int(active/(9*time.Second)))
	step := active / time.Duration(n)
	var out []event
	var names []string
	for i := range n {
		if len(names) == 0 {
			names = slices.Clone(Nemeses)
			rng.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
		}
		name := names[0]
		names = names[1:]
		if c.Kind != "" && c.Kind != "mixed" {
			name = c.Kind
		}
		order := rng.Perm(5)
		for k := range order {
			order[k]++
		}
		hold := min(step/2, time.Duration(2100+rng.IntN(1700))*time.Millisecond)
		if name == "reply-loss" {
			hold = min(hold, 650*time.Millisecond)
		}
		out = append(out, event{name, c.Quiet + time.Duration(i)*step, hold, order, rng.IntN(2) == 0})
	}
	return out
}
func partition(kind string, leader int, order []int) []link {
	var left [6]bool
	via := 0
	switch kind {
	case "isolate":
		left[leader] = true
	case "split":
		left[order[0]], left[order[1]] = true, true
	case "bridge":
		via = order[0]
		left[order[1]], left[order[2]] = true, true
	}
	var blocked []link
	for _, l := range links() {
		if left[l.from] != left[l.to] && l.from != via && l.to != via {
			blocked = append(blocked, l)
		}
	}
	return blocked
}
func waitUntil(ctx context.Context, at time.Time) error {
	if d := time.Until(at); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return ctx.Err()
}
func wait(ctx context.Context, d time.Duration) error { return waitUntil(ctx, time.Now().Add(d)) }

func (h *harness) recover(ctx context.Context, id int, atLeast uint64) error {
	if e := h.group.Start(id); e != nil {
		return e
	}
	for {
		p := h.group.Process(id)
		if !p.Alive() {
			return fmt.Errorf("restarting member %d exited: %v", id, p.ExitError())
		}
		sub, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		st, e := h.group.Status(sub, id, false)
		cancel()
		if e == nil && st.Applied >= atLeast && st.Leader != 0 {
			return nil
		}
		if e = wait(ctx, 40*time.Millisecond); e != nil {
			return e
		}
	}
}
func (h *harness) inject(ctx context.Context, ev event, report *Fault) error {
	g := h.group
	leader, e := g.Leader(ctx)
	if e != nil {
		return fmt.Errorf("find leader before %s: %w", ev.Kind, e)
	}
	report.Leader = leader
	target := ev.Order[0]
	if ev.TargetLeader {
		target = leader
	}
	report.Targets = []int{target}
	switch ev.Kind {
	case "split", "isolate", "bridge":
		report.Targets = nil
		links := partition(ev.Kind, leader, ev.Order)
		for _, l := range links {
			if _, e = lab.Control(l.socket(g), "block"); e != nil {
				return e
			}
			report.Links = append(report.Links, l.name())
		}
		pause := wait(ctx, ev.Hold)
		for _, l := range links {
			if _, e = lab.Control(l.socket(g), "unblock"); e != nil {
				return e
			}
		}
		return pause
	case "pause":
		if e = g.Process(target).Signal(syscall.SIGSTOP); e != nil {
			return e
		}
		pause := wait(ctx, ev.Hold)
		return errors.Join(pause, g.Process(target).Signal(syscall.SIGCONT))
	case "kill", "powerloss":
		if ev.Kind == "powerloss" {
			if _, e = lab.Control(g.ControlPath(target), "powerloss"); e != nil {
				return e
			}
			e = g.Process(target).Wait(5 * time.Second)
			var exit *exec.ExitError
			if !errors.As(e, &exit) || exit.ExitCode() != 86 {
				return fmt.Errorf("power cut exit: %v", e)
			}
		} else if e = g.Kill(target); e != nil {
			return e
		}
		if e = wait(ctx, ev.Hold); e != nil {
			return e
		}
		return h.recover(ctx, target, 1)
	case "rolling":
		report.Targets = nil
		for _, id := range ev.Order {
			s, e := g.Status(ctx, id, false)
			if e != nil {
				return e
			}
			report.Targets = append(report.Targets, id)
			if e = g.Process(id).Signal(syscall.SIGTERM); e != nil {
				return e
			}
			if e = g.Process(id).Wait(5 * time.Second); e != nil {
				return fmt.Errorf("graceful member %d: %w", id, e)
			}
			if e = wait(ctx, ev.Hold/10); e != nil {
				return e
			}
			if e = h.recover(ctx, id, s.Applied); e != nil {
				return e
			}
		}
		return nil
	case "reply-loss":
		report.Targets = []int{leader}
		sock := link{0, leader}.socket(g)
		drops := func() (int, error) {
			raw, err := lab.Control(sock, "stats")
			if err != nil {
				return 0, err
			}
			var stats struct {
				Drops int `json:"dropped_replies"`
			}
			err = json.Unmarshal([]byte(strings.TrimPrefix(raw, "OK ")), &stats)
			return stats.Drops, err
		}
		before, e := drops()
		if e != nil {
			return e
		}
		if _, e = lab.Control(sock, "drop-replies"); e != nil {
			return e
		}
		pause := wait(ctx, ev.Hold)
		if _, e = lab.Control(sock, "unblock"); e != nil {
			return e
		}
		after, e := drops()
		if e != nil {
			return e
		}
		report.Dropped = after - before
		if report.Dropped == 0 {
			return errors.New("no reply crossed the selected proxy")
		}
		return pause
	}
	return fmt.Errorf("unsupported fault %q", ev.Kind)
}

func (h *harness) disturb(ctx context.Context, start time.Time) (faults []Fault, err error) {
	final := start.Add(h.c.Duration - h.c.Quiet)
	active, cancel := context.WithDeadline(ctx, final)
	defer cancel()
	for _, ev := range schedule(h.c) {
		if err = waitUntil(active, start.Add(ev.Start)); err != nil {
			return
		}
		report := Fault{Kind: ev.Kind, Offset: time.Since(start).Milliseconds()}
		err = h.inject(active, ev, &report)
		report.End = time.Since(start).Milliseconds()
		faults = append(faults, report)
		if err != nil {
			err = fmt.Errorf("%s after %d ms: %w", ev.Kind, report.Offset, err)
			return
		}
	}
	return
}

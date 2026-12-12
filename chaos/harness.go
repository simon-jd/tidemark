// Package chaos drives five independent processes over directed, user-space
// proxy connections. It has no privileged operations or system-wide cleanup.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/history"
	"github.com/simon-jd/tidemark/internal/lab"
)

type Config struct {
	Seed            uint64
	Kind            string // empty or mixed rotates all nemeses
	Duration, Quiet time.Duration
	Root, Bin       string
}
type Report struct {
	Seed         uint64           `json:"seed"`
	Mode         string           `json:"mode"`
	Started      string           `json:"started_utc"`
	Duration     int64            `json:"duration_ms"`
	Quiet        int64            `json:"quiet_ms"`
	Faults       []Fault          `json:"faults"`
	Completed    int              `json:"completed"`
	Unknown      int              `json:"unknown"`
	AttemptsLost uint64           `json:"rpc_transport_retries"`
	Registers    int              `json:"register_ops"`
	Accounts     int              `json:"account_ops"`
	Writes       int              `json:"acked_writes"`
	Epochs       int              `json:"epochs"`
	Histories    int              `json:"histories"`
	Timeouts     int              `json:"timeouts"`
	Applied      uint64           `json:"applied"`
	Hash         string           `json:"kv_sha256"`
	Balances     history.Balances `json:"balances"`
	Linearizable bool             `json:"linearizable"`
	Acknowledged bool             `json:"acknowledged_preserved"`
	Conserved    bool             `json:"conserved"`
	Converged    bool             `json:"same_hash"`
	Error        string           `json:"error,omitempty"`
}

func (r Report) Passed() bool {
	return r.Error == "" && r.Linearizable && r.Acknowledged && r.Conserved && r.Converged && r.Unknown == 0 && r.Timeouts == 0 && r.Registers > 0 && r.Accounts > 0 && r.Writes > 0 && len(r.Faults) > 0
}

type harness struct {
	group   *lab.Cluster
	proxies []*lab.Process
	c       Config
	clients []*client.Client
	retries atomic.Uint64
	final   history.Snapshot
}

func (h *harness) close() error {
	var e error
	for _, client := range h.clients {
		e = errors.Join(e, client.Close())
	}
	for _, p := range h.proxies {
		e = errors.Join(e, p.Kill())
	}
	return errors.Join(e, h.group.Close())
}
func (h *harness) logs(err error) error {
	if err == nil {
		return nil
	}
	for id := 1; id <= 5; id++ {
		path := filepath.Join(h.group.Dir, fmt.Sprintf("n%d.log", id))
		b, _ := os.ReadFile(path)
		if len(b) > 0 {
			err = fmt.Errorf("%w\nmember %d: %s", err, id, b[max(0, len(b)-1024):])
		}
	}
	return err
}

func Run(parent context.Context, c Config) (report Report, err error) {
	if c.Kind == "" {
		c.Kind = "mixed"
	}
	report = Report{Mode: c.Kind, Seed: c.Seed, Duration: c.Duration.Milliseconds(), Quiet: c.Quiet.Milliseconds()}
	defer func() {
		if err != nil {
			report.Error = err.Error()
		}
	}()
	if c.Kind != "mixed" && !slices.Contains(Nemeses, c.Kind) || c.Duration <= 2*c.Quiet || c.Quiet < 0 {
		return report, errors.New("invalid duration, quiet interval or fault")
	}
	g, err := lab.New(c.Root, c.Bin, 5, "--faultfs", "--snapshot-entries", "4096")
	if err != nil {
		return report, err
	}
	h := &harness{group: g, c: c}
	defer func() { err = errors.Join(h.logs(err), h.close()) }()
	init, cancel := context.WithTimeout(parent, 35*time.Second)
	defer cancel()
	if err = h.connect(init); err != nil {
		return report, err
	}
	if err = h.initialize(init); err != nil {
		return report, err
	}
	ctx, stop := context.WithCancel(parent)
	defer stop()
	start := time.Now()
	report.Started = start.UTC().Format(time.RFC3339Nano)
	var faults []Fault
	var faultErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		faults, faultErr = h.disturb(ctx, start)
		if faultErr != nil {
			stop()
		}
	}()
	err = h.work(ctx, start, &report)
	if err != nil {
		stop()
	}
	<-done
	report.Faults = faults
	report.AttemptsLost = h.retries.Load()
	if err = errors.Join(faultErr, err); err != nil {
		return report, err
	}
	if err = h.converge(ctx, &report); err != nil {
		return report, err
	}
	if !report.Passed() {
		return report, errors.New("incomplete four-check report")
	}
	return report, nil
}

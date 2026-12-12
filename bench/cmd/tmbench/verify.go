package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

func verify(dir string, item trial) error {
	base := filepath.Join(dir, item.name())
	raw, e := os.ReadFile(base + ".json")
	if e != nil {
		return e
	}
	var r record
	if e = json.Unmarshal(raw, &r); e != nil {
		return e
	}
	if r.trial != item || r.Duration != 60000 || r.Warmup != 15000 || r.Seconds < 60 || r.TicksPerSecond == 0 {
		return errors.New("trial does not match protocol")
	}
	if r.Operations <= 0 || r.Operations != r.Puts+r.Reads+r.Transactions || math.Abs(r.Throughput-float64(r.Operations)/r.Seconds) > 0.0001 {
		return errors.New("inconsistent operation totals")
	}
	switch r.Workload {
	case "W-T":
		if r.Transactions != r.Operations {
			return errors.New("expected only transactions")
		}
	case "W-C":
		if r.Reads != r.Operations {
			return errors.New("expected only reads")
		}
	case "W-W":
		if r.Puts != r.Operations {
			return errors.New("expected only puts")
		}
	default:
		if r.Transactions != 0 {
			return errors.New("unexpected transactions")
		}
	}
	scale := 100 / float64(r.TicksPerSecond) / r.Seconds
	if math.Abs(r.Servers-float64(r.ServerTicks)*scale) > 0.0001 || math.Abs(r.Client-float64(r.ClientTicks)*scale) > 0.0001 {
		return errors.New("CPU mismatch")
	}
	b, e := os.ReadFile(base + ".hdr")
	if e != nil {
		return e
	}
	if len(b) < 16 || len(b) > 5_000_000 {
		return errors.New("invalid histogram size")
	}
	h, e := hdr.Decode(b)
	if e != nil {
		return e
	}
	if h.TotalCount() != r.Operations || h.ValueAtQuantile(50) != r.P50 || h.ValueAtQuantile(99) != r.P99 || h.ValueAtQuantile(99.9) != r.P999 {
		return fmt.Errorf("histogram mismatch: %s", base)
	}
	return nil
}

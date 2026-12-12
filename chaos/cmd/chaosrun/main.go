// chaosrun runs complete trials sequentially. Each completed result is
// immutable. Start a new directory for a rerun after correcting any failure.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/simon-jd/tidemark/chaos"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() error {
	bin := flag.String("bin", "./bin", "directory with tidemarkd and faultproxy")
	root := flag.String("root", os.Getenv("TM_DATA"), "directory for temporary per-trial state")
	output := flag.String("out", "bin/chaos", "directory for individual trial results")
	mode := flag.String("mode", "mixed", "mixed, smoke or a single fault name")
	start := flag.Int("start", 1, "one-based trial index")
	count := flag.Int("count", 0, "number of runs, default 30 mixed, all smoke or one single")
	duration := flag.Duration("duration", 0, "override run length")
	quiet := flag.Duration("quiet", 15*time.Second, "no fault at each end")
	flag.Parse()
	if *root == "" || *start < 1 || *count < 0 {
		return errors.New("set TM_DATA, a positive start and nonnegative count")
	}
	if *count == 0 {
		switch *mode {
		case "mixed":
			*count = 30
		case "smoke":
			*count = len(chaos.Nemeses)
		default:
			*count = 1
		}
	}
	if *duration == 0 {
		*duration = 3 * time.Minute
		if *mode == "smoke" {
			*duration = 2 * time.Minute
		}
	}
	if e := os.MkdirAll(*output, 0700); e != nil {
		return e
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	for i := *start; i < *start+*count; i++ {
		kind, seed := *mode, uint64(10000+i)
		if kind == "smoke" {
			if i > len(chaos.Nemeses) {
				return errors.New("invalid smoke trial")
			}
			kind, seed = chaos.Nemeses[i-1], uint64(7000+i)
		}
		dest := filepath.Join(*output, fmt.Sprintf("seed-%05d.json", seed))
		if _, e := os.Lstat(dest); e == nil {
			return fmt.Errorf("refusing to replace %s", dest)
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		fmt.Printf("%s trial %d seed %d %s\n", time.Now().UTC().Format(time.RFC3339), i, seed, kind)
		r, e := chaos.Run(ctx, chaos.Config{Seed: seed, Kind: kind, Duration: *duration, Quiet: *quiet, Root: *root, Bin: *bin})
		b, err := json.MarshalIndent(r, "", "  ")
		if err != nil {
			return err
		}
		if err = os.WriteFile(dest, append(b, '\n'), 0600); err != nil {
			return err
		}
		if e != nil {
			return e
		}
		if !r.Passed() {
			return fmt.Errorf("failed checks %s", dest)
		}
		fmt.Printf("PASS seed %d ops=%d unknown=%d writes=%d histories=%d faults=%d\n", seed, r.Completed, r.Unknown, r.Writes, r.Histories, len(r.Faults))
	}
	return nil
}

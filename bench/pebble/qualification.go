package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"syscall"
)

type qualification struct {
	BatchNS          [5]int64 `json:"sync_batch_ns"`
	ReadNS           [5]int64 `json:"read_ns"`
	IncludeFlushRate float64  `json:"records_per_s_including_flush"`
	CPUNS            int64    `json:"fill_cpu_ns"`
	Allocated        uint64   `json:"fill_allocated_bytes"`
	GCPauseNS        uint64   `json:"fill_gc_pause_ns"`
	Collections      uint32   `json:"fill_gc_count"`
	Hash             string   `json:"full_scan_sha256"`
}

// Nearest ranks in the order p50, p95, p99, p99.9, maximum.
func quantiles(values []int64) (q [5]int64) {
	slices.Sort(values)
	for i, p := range []int{500, 950, 990, 999, 1000} {
		q[i] = values[(p*len(values)-1)/1000]
	}
	return q
}

type usage struct {
	cpu          int64
	alloc, pause uint64
	cycles       uint32
}

func getUsage() (usage, error) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		return usage{}, err
	}
	return usage{r.Utime.Nano() + r.Stime.Nano(), m.TotalAlloc, m.PauseTotalNs, m.NumGC}, nil
}

// Check every key and byte, including those missed by the random sample.
// Reopen after timings and close before the scratch directory is removed.
func checkAll(dir string, count, seed uint64) (digest string, err error) {
	store, err := openStore(dir, "tidemark", true)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	h := sha256.New()
	var expected datum
	var n uint64
	var mismatch bool
	if err = store.(tm).Scan(nil, nil, func(k, v []byte) bool {
		expected.generate(seed, uint32(n))
		if n >= count || !bytes.Equal(k, expected.key[:]) || !bytes.Equal(v, expected.value[:]) {
			mismatch = true
			return false
		}
		h.Write(k)
		h.Write(v)
		n++
		return true
	}); err != nil {
		return "", err
	}
	if mismatch || n != count {
		return "", fmt.Errorf("verified %d records, want %d", n, count)
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

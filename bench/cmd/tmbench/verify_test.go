package main

import (
	"os"
	"path/filepath"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/simon-jd/tidemark/bench/internal/load"
)

func TestVerifySavedMetrics(t *testing.T) {
	dir := t.TempDir()
	item := series()[0]
	h := hdr.New(1, 60000000, 3)
	if e := h.RecordValue(301); e != nil {
		t.Fatal(e)
	}
	raw, e := h.Encode(hdr.V2CompressedEncodingCookieBase)
	if e != nil {
		t.Fatal(e)
	}
	r := record{trial: item, Result: load.Result{Operations: 1, Reads: 1, Seconds: 60, Throughput: 1.0 / 60, P50: 301, P99: 301, P999: 301}, Warmup: 15000, Duration: 60000, TicksPerSecond: 100}
	if e = write(dir, r, raw); e != nil {
		t.Fatal(e)
	}
	if e = verify(dir, item); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, item.name()+".hdr"), []byte("bad"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = verify(dir, item); e == nil {
		t.Fatal("accepted bad histogram")
	}
}

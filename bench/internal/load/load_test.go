package load

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

func TestGenerator(t *testing.T) {
	for _, name := range []string{"W-A", "W-B", "W-C", "W-W", "W-T"} {
		a, b := GeneratorFor(name, 4096, 1, 0, 0), GeneratorFor(name, 4096, 1, 0, 0)
		reads, hot := 0, 0
		for range 10000 {
			x, y := a.Next(), b.Next()
			if x.Kind == Read {
				reads++
			}
			if string(x.Key) == string(Key(0)) {
				hot++
			}
			if x.Kind == Transaction && (string(x.Key) == string(x.Other) || name != "W-T") {
				t.Fatal("same key or unexpected transaction")
			}
			if len(x.Value) != 4096 || len(x.Key) != 16 || !reflect.DeepEqual(x, y) {
				t.Fatal("sequence differs")
			}
		}
		if hot < 780 || hot > 1200 {
			t.Fatalf("hottest key has %d samples", hot)
		}
		switch name {
		case "W-A":
			if reads < 4800 || reads > 5200 {
				t.Fatal(reads)
			}
		case "W-B":
			if reads < 9400 || reads > 9600 {
				t.Fatal(reads)
			}
		case "W-C":
			if reads != 10000 {
				t.Fatal(reads)
			}
		default:
			if reads != 0 {
				t.Fatal(reads)
			}
		}
	}
}

type fake struct{ fail bool }

func (f fake) Execute(ctx context.Context, q Request) error {
	if f.fail {
		return errors.New("intentional refusal")
	}
	time.Sleep(100 * time.Microsecond)
	return nil
}
func TestMergedHistogramAndFailedRequest(t *testing.T) {
	p := Point{Workload: "W-A", Bytes: 256, Concurrency: 3, Rep: 2}
	r, b, e := Measure(t.Context(), p, fake{}, 15*time.Millisecond, 1)
	if e != nil {
		t.Fatal(e)
	}
	h, e := hdr.Decode(b)
	if e != nil || h.TotalCount() != r.Operations || h.ValueAtQuantile(99) != r.P99 || r.Operations <= 1 {
		t.Fatal(r, e)
	}
	if _, _, e = Measure(t.Context(), p, fake{true}, 10*time.Millisecond, 1); e == nil {
		t.Fatal("silent refusal")
	}
}

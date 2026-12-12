package chaos

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestFaultSchedule(t *testing.T) {
	for seed := uint64(1); seed <= 4; seed++ {
		c := Config{Seed: seed, Duration: 180 * time.Second, Quiet: 15 * time.Second}
		a := schedule(c)
		if !reflect.DeepEqual(a, schedule(c)) {
			t.Fatal("seed does not replay")
		}
		seen := map[string]int{}
		for _, ev := range a {
			seen[ev.Kind]++
			if ev.Start < 15*time.Second || ev.Start+ev.Hold > 165*time.Second {
				t.Fatalf("fault outside quiet window: %+v", ev)
			}
		}
		for _, name := range Nemeses {
			if seen[name] < 1 {
				t.Fatal("missing", name)
			}
		}
	}
}
func TestDirectedLinksAndBridge(t *testing.T) {
	if got := len(links()); got != 20 {
		t.Fatal(got)
	}
	unique := map[string]bool{}
	for _, l := range links() {
		if l.from == l.to || unique[l.addr()] {
			t.Fatal(l)
		}
		unique[l.addr()] = true
	}
	for _, tc := range []struct {
		name  string
		count int
	}{{"isolate", 8}, {"split", 12}, {"bridge", 8}} {
		links := partition(tc.name, 4, []int{5, 4, 2, 3, 1})
		if len(links) != tc.count {
			t.Fatalf("%s: %v", tc.name, links)
		}
		for _, l := range links {
			if tc.name == "isolate" && l.from != 4 && l.to != 4 {
				t.Fatal(l)
			}
			if tc.name == "bridge" && (l.from == 5 || l.to == 5) {
				t.Fatal(l)
			}
		}
	}
}
func TestRespectCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitUntil(ctx, time.Now().Add(time.Minute)) == nil {
		t.Fatal("uncancelled")
	}
}

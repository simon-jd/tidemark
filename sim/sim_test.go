package sim

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

var (
	seed      = flag.Int("seed", -1, "replay this seed and emit the event trace")
	seeds     = flag.Int("seeds", 3, "number of independent schedules")
	events    = flag.Int("events", 50000, "events per schedule")
	first     = flag.Int("first", 1, "first non-replay seed")
	stride    = flag.Int("stride", 1, "stride for splitting runs across processes")
	output    = flag.String("output", "", "append one JSON record per seed")
	disable   = flag.String("disable", "", "comma-separated fault families to omit")
	keepGoing = flag.Bool("keep-going", false, "record all failures and return nonzero at end")
)

func TestDeterminism(t *testing.T) {
	for _, s := range []uint64{71, 1987} {
		a, b := sha256.New(), sha256.New()
		c := Config{Seed: s, Events: 15000, Trace: a}
		left, e := Run(c)
		if e != nil {
			t.Fatal(e)
		}
		c.Trace = b
		right, e := Run(c)
		if e != nil {
			t.Fatal(e)
		}
		if !reflect.DeepEqual(left, right) || !reflect.DeepEqual(a.Sum(nil), b.Sum(nil)) {
			t.Fatalf("seed %d trace differs %x vs %x", s, a.Sum(nil), b.Sum(nil))
		}
		if left.Events < c.Events || left.Acknowledged == 0 || left.Elections == 0 {
			t.Fatalf("empty simulation: %+v", left)
		}
	}
}
func TestFaultSwitches(t *testing.T) {
	off := map[string]bool{}
	for _, name := range Faults {
		off[name] = true
	}
	result, e := Run(Config{Seed: 93, Events: 7500, Disable: off})
	if e != nil {
		t.Fatal(e)
	}
	for _, name := range Faults {
		if result.Faults[name] != 0 {
			t.Fatalf("disabled %s fired", name)
		}
	}
}
func TestSim(t *testing.T) {
	var out *os.File
	if *output != "" {
		f, e := os.OpenFile(*output, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
		if e != nil {
			t.Fatal(e)
		}
		out = f
		defer f.Close()
	}
	c := Config{Events: *events, Disable: map[string]bool{}}
	for _, family := range strings.Split(*disable, ",") {
		if family != "" {
			c.Disable[family] = true
		}
	}
	count, start := *seeds, *first
	if *seed >= 0 {
		count, start = 1, *seed
		w := bufio.NewWriter(os.Stdout)
		defer w.Flush()
		c.Trace = w
	}
	failures := 0
	for j := range count {
		c.Seed = uint64(start + j*(*stride))
		r, e := Run(c)
		if out != nil {
			if err := json.NewEncoder(out).Encode(r); err != nil {
				t.Fatal(err)
			}
		}
		if e != nil {
			failures++
			if failures == 1 {
				t.Logf("%v\nreplay: go test -v ./sim -run '^TestSim$' -args -seed=%d -events=%d", e, c.Seed, c.Events)
			}
			if !*keepGoing {
				t.FailNow()
			}
		} else if *seed >= 0 {
			fmt.Printf("summary %+v\n", r)
		}
	}
	if failures != 0 {
		t.Errorf("%d/%d schedules failed", failures, count)
	}
}

func TestVoterRotation(t *testing.T) {
	var changes int
	for seed := uint64(1); seed <= 5; seed++ {
		r, e := Run(Config{Seed: seed, Events: 20000, RaftOnly: true})
		if e != nil {
			t.Fatal(e)
		}
		changes += r.Promotions
	}
	if changes == 0 {
		t.Fatal("no learner was promoted")
	}
}

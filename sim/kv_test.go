package sim

import "testing"

func TestKVWorkloadIncludesBothHistoryModels(t *testing.T) {
	r, e := Run(Config{Seed: 10, Events: 15000})
	if e != nil {
		t.Fatal(e)
	}
	if r.Registers == 0 || r.Transfers == 0 || r.Histories < 2 || r.Timeouts != 0 || r.AckedWrites == 0 || r.Checkpoints == 0 || r.Replays == 0 {
		t.Fatalf("incomplete workload: %+v", r)
	}
}

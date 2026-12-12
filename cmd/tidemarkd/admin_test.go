package main

import (
	"github.com/simon-jd/tidemark/raft"
	"testing"
)

func TestChangeCommand(t *testing.T) {
	for _, s := range []string{"", "remove", "remove 0", "promote 2 extra", "force 3"} {
		if _, e := parseChange(s); e == nil {
			t.Fatal(s)
		}
	}
	for name, k := range map[string]raft.ConfigChangeType{"add-learner": raft.AddLearner, "promote": raft.PromoteLearner, "remove": raft.RemoveMember} {
		c, e := parseChange(name + " 4")
		if e != nil || c.ID != 4 || c.Type != k {
			t.Fatal(c, e)
		}
	}
}

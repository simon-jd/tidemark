package manifest

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

func TestSwitchIsAtomic(t *testing.T) {
	power := errors.New("power loss")
	for _, cut := range []string{"before", "after", "done"} {
		t.Run(cut, func(t *testing.T) {
			m := vfs.NewMem()
			if err := m.MkdirAll("db"); err != nil {
				t.Fatal(err)
			}
			armed, renamed := false, false
			f := vfs.NewFault(m, func(op, name string) error {
				if !armed {
					return nil
				}
				if op == "rename" && filepath.Base(name) == "CURRENT" {
					if cut == "before" {
						return power
					}
					renamed = true
				}
				if renamed && op == "sync" && name == "db" && cut == "after" {
					return power
				}
				return nil
			})
			log, v, err := Open(f, "db", 1)
			if err != nil {
				t.Fatal(err)
			}
			e := Edit{Durable: 7}
			v, err = v.With(e)
			if err != nil {
				t.Fatal(err)
			}
			if err = log.Append(e, v); err != nil {
				t.Fatal(err)
			}
			armed = true
			e = Edit{Durable: 9}
			v, err = v.With(e)
			if err != nil {
				t.Fatal(err)
			}
			err = log.Append(e, v)
			if cut == "done" && err != nil || cut != "done" && !errors.Is(err, power) {
				t.Fatal(err)
			}
			m.Crash()
			reopened, state, err := Open(m, "db", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			want := uint64(7)
			if cut == "done" {
				want = 9
			}
			if state.Durable != want {
				t.Fatalf("recovered %d want %d", state.Durable, want)
			}
		})
	}
}
func TestRejectOverlappingRangesOutsideLevelZero(t *testing.T) {
	for level := range 7 {
		v := Version{}
		_, err := v.With(Edit{Add: []File{
			{ID: 2, Level: level, First: []byte("a"), Last: []byte("b"), Size: 11},
			{ID: 3, Level: level, First: []byte("b"), Last: []byte("c"), Size: 18},
		}})
		if (err == nil) != (level == 0) {
			t.Fatalf("level %d, err %v", level, err)
		}
	}
}

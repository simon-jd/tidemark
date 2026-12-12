package cluster

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// Fields 14 and 15 count a process's own user and system CPU ticks.
func ticks(b []byte) (uint64, error) {
	s := string(b)
	close := strings.LastIndexByte(s, ')')
	if close < 0 {
		return 0, errors.New("missing process name")
	}
	tail := strings.Fields(s[close+1:])
	if len(tail) < 13 {
		return 0, errors.New("incomplete process CPU data")
	}
	u, e := strconv.ParseUint(tail[11], 10, 64)
	if e != nil {
		return 0, e
	}
	k, e := strconv.ParseUint(tail[12], 10, 64)
	if e != nil {
		return 0, e
	}
	return u + k, nil
}
func cpu(pids []int) (uint64, error) {
	var n uint64
	for _, pid := range pids {
		b, e := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if e != nil {
			return 0, e
		}
		total, e := ticks(b)
		if e != nil {
			return 0, e
		}
		n += total
	}
	return n, nil
}

type CPU struct {
	Rate            uint64
	Servers, Driver uint64
}

func ClockRate() (uint64, error) {
	b, e := exec.Command("getconf", "CLK_TCK").Output()
	if e != nil {
		return 0, e
	}
	return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
}
func (g *Group) Sample(rate uint64) (CPU, error) {
	r := CPU{Rate: rate}
	var e error
	r.Servers, e = cpu(g.PIDs)
	if e != nil {
		return r, e
	}
	r.Driver, e = cpu([]int{os.Getpid()})
	return r, e
}

package cluster

import (
	"os"
	"testing"
)

func TestTickParsing(t *testing.T) {
	x, e := ticks([]byte("937 (etcd (three)) S 0 0 0 0 0 0 0 0 0 0 175 102 99 0"))
	if e != nil || x != 277 {
		t.Fatal(x, e)
	}
	if _, e = ticks([]byte("incomplete")); e == nil {
		t.Fatal("no CPU fields")
	}
	z, e := cpu([]int{os.Getpid()})
	if e != nil || z < 0 {
		t.Fatal(z, e)
	}
}
func TestEtcdPorts(t *testing.T) {
	s := members()
	want := "e1=http://127.0.0.1:26833,e2=http://127.0.0.1:26834,e3=http://127.0.0.1:26835"
	if s != want {
		t.Fatal(s)
	}
}

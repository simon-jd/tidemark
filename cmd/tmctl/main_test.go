package main

import "testing"

func TestTxnInput(t *testing.T) {
	q, e := parseTxn(`{"compare":[{"key":"eA==","target":"VERSION","revision":"1"}],"success":[{"put":{"key":"eA==","value":"Mg=="}}]}`)
	if e != nil || string(q.Success[0].GetPut().Value) != "2" {
		t.Fatal(q, e)
	}
	if _, e = parseTxn(`{"session":{"seq":1}}`); e == nil {
		t.Fatal("client must own session")
	}
	if _, e = parseTxn(`{"succeed":[]}`); e == nil {
		t.Fatal("unknown JSON field")
	}
}

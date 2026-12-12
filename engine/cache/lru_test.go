package cache

import "testing"

func TestBytesAndRecency(t *testing.T) {
	c := New(6)
	c.Add(1, 0, []byte("abc"))
	c.Add(2, 0, []byte("def"))
	if v := c.Get(1, 0); string(v) != "abc" {
		t.Fatal(v)
	}
	c.Add(2, 3, []byte("ghi"))
	if c.Get(2, 0) != nil || c.Get(1, 0) == nil || c.Get(2, 3) == nil {
		t.Fatal("expected to evict file 2, offset 0")
	}
	c.Add(1, 4, []byte("oversized"))
	if c.Get(1, 4) != nil || c.Get(1, 0) == nil {
		t.Fatal("oversized block evicted a cached block")
	}
}

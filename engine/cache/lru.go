// Package cache stores verified immutable SST data blocks by file and offset.
package cache

import (
	"container/list"
	"sync"
)

type key struct {
	file uint64
	off  int64
}
type item struct {
	key
	data []byte
}
type LRU struct {
	mu        sync.Mutex
	max, used int
	items     map[key]*list.Element
	recency   list.List
}

func New(maxBytes int) *LRU {
	if maxBytes <= 0 {
		return nil
	}
	return &LRU{max: maxBytes, items: make(map[key]*list.Element)}
}
func (c *LRU) Get(file uint64, off int64) []byte {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el := c.items[key{file, off}]; el != nil {
		c.recency.MoveToFront(el)
		return el.Value.(item).data
	}
	return nil
}

// Add retains immutable data by reference. A block larger than the cache
// bypasses it completely so that a large scan cannot evict the whole cache.
func (c *LRU) Add(file uint64, off int64, data []byte) {
	if c == nil || len(data) == 0 || len(data) > c.max {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	k := key{file, off}
	if el := c.items[k]; el != nil {
		c.recency.MoveToFront(el)
		return
	}
	for c.used+len(data) > c.max {
		old := c.recency.Back()
		x := c.recency.Remove(old).(item)
		delete(c.items, x.key)
		c.used -= len(x.data)
	}
	c.items[k] = c.recency.PushFront(item{k, data})
	c.used += len(data)
}

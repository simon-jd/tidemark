package engine

import "sync"

// Scheduler executes a callback once. The DB queues at most one callback at
// a time. Each one publishes a single flush or compaction before requeueing.
type Scheduler interface{ Schedule(func()) }
type asyncScheduler struct{}

func (asyncScheduler) Schedule(fn func()) { go fn() }

type InlineScheduler struct{}

func (InlineScheduler) Schedule(fn func()) { fn() }

// ManualScheduler lets the simulator advance maintenance by an explicit
// event. On a simulated crash discard this queue along with the old DB.
type ManualScheduler struct {
	mu    sync.Mutex
	queue []func()
}

func (s *ManualScheduler) Schedule(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, fn)
}
func (s *ManualScheduler) Step() bool {
	s.mu.Lock()
	if len(s.queue) == 0 {
		s.mu.Unlock()
		return false
	}
	fn := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.mu.Unlock()
	fn()
	return true
}
func (s *ManualScheduler) Drain() {
	for s.Step() {
	}
}

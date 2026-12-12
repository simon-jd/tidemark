package engine

import (
	"github.com/simon-jd/tidemark/engine/compaction"
	"github.com/simon-jd/tidemark/engine/iterator"
	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/memtable"
)

type immutable struct {
	mem  *memtable.Table
	seq  uint64
	logs []string
}

func (d *DB) sealLocked() error {
	if d.mem.Bytes() == 0 {
		return nil
	}
	if d.log != nil {
		if err := d.log.Close(); err != nil {
			return err
		}
		d.log = nil
	}
	d.pending = append(d.pending, &immutable{d.mem, d.seq, d.logs})
	d.mem, d.logs = memtable.New(), nil
	return nil
}

func (d *DB) flushTable(f *immutable) error {
	out := tableOutput{d: d, level: 0}
	defer out.close()
	for it := f.mem.Seek(nil); it.Valid(); it.Next() {
		if err := out.emit(it.Key(), it.Value()); err != nil {
			return err
		}
	}
	if err := out.finish(); err != nil {
		return err
	}
	return d.publish(manifest.Edit{Durable: f.seq, Add: out.tables}, f)
}

func (d *DB) compact(p compaction.Plan, oldest uint64) error {
	out := tableOutput{d: d, level: p.Level + 1}
	defer out.close()
	edit := manifest.Edit{Durable: d.version.Durable}
	inputs := make([]iterator.Source, 0, len(p.Inputs))
	for _, f := range p.Inputs {
		edit.Remove = append(edit.Remove, f.ID)
		inputs = append(inputs, d.readers[f.ID].Sequential())
	}
	err := compaction.Stream(iterator.Merge(inputs...), d.version, out.level, oldest, out.emit)
	if err != nil {
		return err
	}
	if err = out.finish(); err != nil {
		return err
	}
	edit.Add = out.tables
	return d.publish(edit, nil)
}

func (d *DB) pickLocked() (compaction.Plan, bool) {
	return compaction.Pick(d.version, d.opts.L0Trigger, d.opts.LevelBaseBytes)
}
func (d *DB) moreLocked() bool {
	if d.errLocked() != nil {
		return false
	}
	if len(d.pending) > 0 {
		return true
	}
	_, ok := d.pickLocked()
	return ok
}

// step executes one immutable job outside the hot write lock. Only one
// worker may change a version at a time. Tables in that version therefore
// stay open during the merge. Snapshots acquired later have a newer sequence.
func (d *DB) step() error {
	d.mu.RLock()
	if err := d.errLocked(); err != nil {
		d.mu.RUnlock()
		return err
	}
	plan, compact := d.pickLocked()
	oldest := d.seq
	for _, seq := range d.snapshots {
		oldest = min(oldest, seq)
	}
	var frozen *immutable
	if len(d.pending) > 0 {
		frozen = d.pending[0]
	}
	d.mu.RUnlock()
	var err error
	if compact {
		err = d.compact(plan, oldest)
	} else if frozen != nil {
		err = d.flushTable(frozen)
	}
	if err != nil {
		d.mu.Lock()
		if d.fatal == nil {
			d.fatal = err
		}
		d.mu.Unlock()
	}
	return err
}
func (d *DB) runJob() {
	d.work.Lock()
	_ = d.step()
	d.mu.Lock()
	again := d.moreLocked()
	d.scheduled = again
	d.mu.Unlock()
	d.work.Unlock()
	if again {
		d.opts.Scheduler.Schedule(d.runJob)
	}
}

// bound the immutable backlog even if a producer consistently outruns the
// scheduler. Assistance is synchronous only on the slow path.
func (d *DB) assist() error {
	d.work.Lock()
	defer d.work.Unlock()
	for {
		d.mu.RLock()
		slow := len(d.pending) >= 4
		d.mu.RUnlock()
		if !slow {
			return d.Err()
		}
		if err := d.step(); err != nil {
			return err
		}
	}
}

// Flush synchronously publishes all completed batches. The maintenance
// lock also serializes an in-progress background edit with this barrier.
func (d *DB) Flush() error {
	d.writer.Lock()
	defer d.writer.Unlock()
	d.work.Lock()
	defer d.work.Unlock()
	return d.flushLocked()
}
func (d *DB) flushLocked() error {
	d.mu.Lock()
	if err := d.errLocked(); err != nil {
		d.mu.Unlock()
		return err
	}
	if err := d.sealLocked(); err != nil {
		d.fatal = err
		d.mu.Unlock()
		return err
	}
	d.mu.Unlock()
	for {
		d.mu.RLock()
		more := d.moreLocked()
		d.mu.RUnlock()
		if !more {
			return d.Err()
		}
		if err := d.step(); err != nil {
			return err
		}
	}
}

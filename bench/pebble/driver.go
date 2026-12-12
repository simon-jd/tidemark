package main

import (
	"bytes"
	"errors"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/simon-jd/tidemark/engine"
	"github.com/simon-jd/tidemark/vfs"
)

const (
	cacheSize    = 64 << 20
	memtableSize = 64 << 20
	targetSize   = 32 << 20
	baseSize     = 256 << 20
)

// Both backends copy a record into the current batch, sync the WAL once per
// batch, flush before closing, and reopen with a fresh block cache for reads.
type store interface {
	write([]datum) error
	verify(*datum) error
	stats() *engine.Stats
	Flush() error
	Close() error
}

func openStore(dir, backend string, readOnly bool) (store, error) {
	switch backend {
	case "tidemark":
		db, err := engine.Open(vfs.OS{}, dir, engine.Options{
			MemtableBytes: memtableSize, CacheBytes: cacheSize, TargetFileBytes: targetSize, LevelBaseBytes: baseSize, L0Trigger: 4,
		})
		if err != nil {
			return nil, err
		}
		return tm{db}, nil
	case "pebble":
		opts := &pebble.Options{MemTableSize: memtableSize, CacheSize: cacheSize, LBaseMaxBytes: baseSize, L0CompactionThreshold: 4, ReadOnly: readOnly}
		for i := range opts.Levels {
			opts.Levels[i].BlockSize = 4096
			opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
			opts.TargetFileSizes[i] = targetSize
		}
		opts.ApplyCompressionSettings(func() pebble.DBCompressionSettings { return pebble.DBCompressionNone })
		db, err := pebble.Open(dir, opts)
		if err != nil {
			return nil, err
		}
		return peb{db}, nil
	default:
		return nil, errors.New("unknown backend")
	}
}

type tm struct{ *engine.DB }

func (t tm) write(rows []datum) error {
	var b engine.Batch
	for i := range rows {
		b.Set(rows[i].key[:], rows[i].value[:])
	}
	return t.Apply(&b)
}
func (t tm) verify(row *datum) error {
	got, ok, err := t.Get(row.key[:])
	if err != nil {
		return err
	}
	if !ok || !bytes.Equal(got, row.value[:]) {
		return errors.New("missing or incorrect Tidemark value")
	}
	return nil
}
func (t tm) stats() *engine.Stats { s := t.Stats(); return &s }

type peb struct{ *pebble.DB }

func (p peb) write(rows []datum) (err error) {
	b := p.NewBatch()
	defer func() { err = errors.Join(err, b.Close()) }()
	for i := range rows {
		if err = b.Set(rows[i].key[:], rows[i].value[:], nil); err != nil {
			return err
		}
	}
	return b.Commit(pebble.Sync)
}
func (p peb) verify(row *datum) error {
	got, closer, err := p.Get(row.key[:])
	if err != nil {
		return err
	}
	if !bytes.Equal(got, row.value[:]) {
		err = errors.New("incorrect Pebble value")
	}
	return errors.Join(err, closer.Close())
}
func (p peb) stats() *engine.Stats { return nil }

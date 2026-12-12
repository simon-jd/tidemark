package engine

// Options controls one DB. Zero values use the defaults below.
type Options struct {
	// DisableWAL delegates crash recovery of unflushed batches to the caller.
	DisableWAL bool
	// MemtableBytes is an approximate limit, never a batch split point.
	MemtableBytes   int       // 64 MiB
	LevelBaseBytes  int64     // L1: 256 MiB, each next level 10x larger
	TargetFileBytes int64     // 32 MiB, never splitting versions of one user key
	CacheBytes      int       // 64 MiB, negative disables the block cache
	L0Trigger       int       // four files
	ManifestEdits   int       // 128 records including the initial version
	Scheduler       Scheduler // asynchronous by default
}

func (o *Options) defaults() {
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 64 << 20
	}
	if o.LevelBaseBytes <= 0 {
		o.LevelBaseBytes = 256 << 20
	}
	if o.TargetFileBytes <= 0 {
		o.TargetFileBytes = 32 << 20
	}
	if o.CacheBytes == 0 {
		o.CacheBytes = 64 << 20
	}
	if o.L0Trigger <= 0 {
		o.L0Trigger = 4
	}
	if o.Scheduler == nil {
		o.Scheduler = asyncScheduler{}
	}
}

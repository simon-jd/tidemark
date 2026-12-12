# Provenance

The Raft protocol, log, LSM engine, replicated state machine, simulator and
test harness are written from scratch for this project. No Raft or storage
implementation code was copied. Design references are limited to the
[Raft paper](https://raft.github.io/raft.pdf), [Ongaro's dissertation](https://github.com/ongardie/dissertation),
[LevelDB design](https://github.com/google/leveldb/blob/main/doc/impl.md),
[RocksDB design](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)
and the [etcd Raft README and design documentation](https://github.com/etcd-io/raft).
The protobuf bindings are generated. gRPC provides transport and Porcupine
checks recorded histories. Comparison software belongs to the separate
bench module. See go.mod and go.sum for dependency versions.

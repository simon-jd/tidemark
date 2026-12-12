# Tidemark

Tidemark is an experimental transactional key-value store in Go. A deterministic Raft core replicates commands, an LSM tree stores the local state, and a simulator exercises the same code under network and disk faults.

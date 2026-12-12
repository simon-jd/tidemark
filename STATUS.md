# Implementation status

- [x] T0.1 · 2026-12-12 UTC. Go 1.26.10, grpc-go 1.83.2, protobuf 1.36.12. The name search on GitHub, pkg.go.dev and crates.io found unrelated applications, including an object store and a directory differ, but no Raft KV with the same name. Kept Tidemark.
- Reserved loopback ports 26830–26839 (ten, checked free). Nodes share one gRPC port for KV and peers. Directional proxies can use separate loopback addresses on the same port. Control sockets use Unix domain sockets.
- [x] T0.2 · VFS conformance, crash boundaries, fail-stop sync tests.

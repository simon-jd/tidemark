# Developed on Go 1.26.10. Set GO to select a local 1.26 installation.
GO ?= $(shell command -v go)
export PATH := $(CURDIR)/.tools/bin:$(PATH)
.PHONY: test race vet sim-short sim-long chaos deps-check bench proto tools build
deps-check:
	@! grep -Ei 'etcd|hashicorp/raft|dragonboat|pebble|badger|bbolt|leveldb|rocksdb|goraft|boltdb|raft-rs' go.mod || { echo "disallowed dependency in main module"; exit 1; }
test: deps-check sim-short
	$(GO) test ./...
race:
	$(GO) test -race ./...
vet:
	$(GO) vet ./...
tools:
	GOBIN=$(CURDIR)/.tools/bin $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(CURDIR)/.tools/bin $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.0
proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/tidemark/v1/*.proto proto/tidemark/watch/v1/*.proto
build:
	mkdir -p bin
	$(GO) build -o bin/ ./cmd/...
sim-short:
	$(GO) test ./sim -run '^TestSim$$' -count=1 -timeout 5m -args -seeds=200 -events=50000
sim-long:
	bash scripts/sim-long.sh
chaos: build
	TM_DATA=$(TM_DATA) $(GO) run ./chaos/cmd/chaosrun $(CHAOS_ARGS)
bench:
	$(MAKE) -C bench

.PHONY: integration
TM_DATA ?= /mnt/dev-data/tidemark-data
integration: build
	TM_DATA=$(TM_DATA) TM_BIN=$(CURDIR)/bin $(GO) test -tags integration -count=1 -timeout=5m -v ./integration

.PHONY: sim-mutations
sim-mutations:
	@set -e; for bug in vote_ignores_log commit_old_term no_truncate vote_before_fsync readindex_no_quorum; do \
		BUG=$$bug bash scripts/sim-long.sh; \
	done

.PHONY: check-campaigns
check-campaigns:
	python3 -B -m unittest discover -s scripts
	python3 -B scripts/check_campaigns.py

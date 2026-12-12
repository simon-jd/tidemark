GO ?= go
TM_DATA ?= /mnt/dev-data/tidemark-data
.PHONY: build test fetch list run
build:
	$(MAKE) -C .. build
	$(GO) build -o ../bin/ ./cmd/...
test:
	$(GO) test ./...
	$(GO) vet ./...
	python3 -B -m unittest test_score test_supplement
fetch:
	bash etcd/fetch.sh
list: build
	../bin/tmbench -list
run: build
	TM_DATA=$(TM_DATA) GOMAXPROCS=4 ../bin/tmbench $(BENCH_ARGS)

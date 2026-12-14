.DEFAULT_GOAL := build
PYTHON ?= python3
ETCD_BIN ?= $(shell command -v etcd)
.PHONY: build check replay integration build-web lab ui-test live-console load-local fault-matrix

fault-matrix:
	@ETCD_BIN="$(ETCD_BIN)" $(PYTHON) -B tools/fault_matrix.py

build-web:
	npm --prefix web ci --no-audit --no-fund
	npm --prefix web run build

lab: build-web
	go run ./cmd/lab

load-local: build
	test -x "$(ETCD_BIN)"
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_BIN="$(CURDIR)/bin/infershift" $(PYTHON) -B tests/load_local.py

live-console: build
	test -x "$(ETCD_BIN)"
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_BIN="$(CURDIR)/bin/infershift" $(PYTHON) -B tests/live_console.py

ui-test: build
	go build -o bin/infershift-lab ./cmd/lab
	npm --prefix web test

build:
	CGO_ENABLED=0 go build -mod=readonly -trimpath -o bin/ ./cmd/infershift ./cmd/agent ./cmd/router ./cmd/scale

check:
	go mod verify
	go vet ./...
	go test -race -count=1 ./...
	$(PYTHON) -B -m unittest discover -s tests -v

replay: build
	bin/infershift -mode replay -bundle examples/control/bundle.json -evaluation examples/control/evaluation.json

integration: build
	test -x "$(ETCD_BIN)"
	ETCD_BIN="$(ETCD_BIN)" go test -race -count=1 -run '^Test(Quorum|BlobGC|LargeAtomicStore)' -skip '^TestBlobGCDayHistory$$' ./internal/store
	ETCD_BIN="$(ETCD_BIN)" go test -race -count=1 -run '^TestGuarded(Quorum|AuditFailure)' ./internal/control
	ETCD_BIN="$(ETCD_BIN)" go test -race -count=1 -run '^TestBudgetFleetScale$$' ./internal/insights
	ETCD_BIN="$(ETCD_BIN)" $(PYTHON) -B -m unittest discover -s tests -p test_recovery_etcd.py -v
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_BIN="$(CURDIR)/bin/infershift" $(PYTHON) -B tests/issuer_local.py
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_BIN="$(CURDIR)/bin/infershift" $(PYTHON) -B tests/integration.py
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_BIN="$(CURDIR)/bin/infershift" $(PYTHON) -B tests/router_gc.py

.PHONY: soak-probe soak-local
soak-probe:
	CGO_ENABLED=0 go build -trimpath -o bin/soakblob ./tests/soakblob
	go test -c -o bin/control.test ./internal/control
	go test -c -o bin/compute.test ./internal/compute
	go test -c -o bin/edge.test ./internal/edge
	go test -c -o bin/application.test ./internal/application

soak-local: build soak-probe
	test -x "$(ETCD_BIN)" && test -n "$(STATUS)"
	$(PYTHON) -B tests/soak_local.py --etcd "$(ETCD_BIN)" --probe "$(CURDIR)/tests/soak_probe.sh" --status "$(STATUS)" $(SOAK_ARGS)

.PHONY: renewal-stress
renewal-stress:
	test -x "$(ETCD_BIN)"
	GOMAXPROCS=2 ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_RENEWAL_STRESS=1 INFERSHIFT_LARGE_TEST=1 INFERSHIFT_FULL_WINDOWS=1 INFERSHIFT_REMOTE_SIGNER=1 go test -v -count=1 -run '^TestAtomicDelivery4096$$' ./internal/compute

.PHONY: atomic-scale
atomic-scale:
	test -x "$(ETCD_BIN)"
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_LARGE_TEST=1 go test -v -count=1 -run '^TestBlobGCDayHistory$$' ./internal/store
	ETCD_BIN="$(ETCD_BIN)" INFERSHIFT_LARGE_TEST=1 INFERSHIFT_FULL_WINDOWS=1 INFERSHIFT_REMOTE_SIGNER=1 go test -v -count=1 -run '^TestAtomicDelivery(2000|4096)$$' ./internal/compute

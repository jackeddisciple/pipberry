# Pipberry: one entry point for humans, CI and tooling.

# Loops use explicit `|| exit 1` because Make 3.81 on macOS ignores .SHELLFLAGS.
SHELL := bash
.DEFAULT_GOAL := help

GO            ?= go
GOLANGCI_LINT ?= golangci-lint
MODULES       := . verifier
FUZZTIME      ?= 1m
MINIO_PORT    ?= 19000
COMPOSE       := docker compose -f deploy/docker-compose.yml
VERSION       ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS       := -s -w -X main.version=$(VERSION)

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## ---- everyday ---------------------------------------------------------------

.PHONY: check
check: fmt-check vet lint pipberrylint tidy-check test ## Everything that must pass before a commit

.PHONY: fmt
fmt: ## Format all Go code
	@gofmt -w $$(git ls-files --cached --others --exclude-standard '*.go')

.PHONY: fmt-check
fmt-check: ## Fail if any Go file is not gofmt'ed
	@out="$$(gofmt -l $$(git ls-files --cached --others --exclude-standard '*.go'))"; \
	if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

.PHONY: vet
vet: ## go vet every module, integration tests included
	@for m in $(MODULES); do (cd $$m && $(GO) vet -tags integration ./...) || exit 1; done

.PHONY: lint
lint: ## golangci-lint every module
	@command -v $(GOLANGCI_LINT) >/dev/null || { echo "golangci-lint not found: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0"; exit 1; }
	@for m in $(MODULES); do (cd $$m && $(GOLANGCI_LINT) run --config $(CURDIR)/.golangci.yml ./...) || exit 1; done

.PHONY: pipberrylint
pipberrylint: ## Determinism analyzer: no clocks or global randomness in the core
	@$(GO) run ./tools/pipberrylint/cmd/pipberrylint ./...

.PHONY: tidy-check
tidy-check: ## Fail if go.mod or go.sum are not tidy
	@for m in $(MODULES); do (cd $$m && $(GO) mod tidy -diff) || exit 1; done

.PHONY: test
test: ## Unit, property and golden tests with the race detector
	@for m in $(MODULES); do (cd $$m && $(GO) test -race -shuffle=on -count=1 ./...) || exit 1; done

.PHONY: cover
cover: ## Test coverage report for the engine module
	@$(GO) test -count=1 -coverprofile=coverage.out ./...
	@$(GO) tool cover -func=coverage.out | tail -1

.PHONY: golden
golden: ## Regenerate golden files (review the diff before committing)
	@$(GO) test ./internal/format/ -run Golden -update

.PHONY: fuzz
fuzz: ## Run every fuzz target for FUZZTIME each (default 1m)
	@scripts/fuzz.sh $(FUZZTIME)

## ---- object store -----------------------------------------------------------

.PHONY: minio-up
minio-up: ## Start MinIO on 127.0.0.1:$(MINIO_PORT) and wait until it is ready
	@PIPBERRY_MINIO_PORT=$(MINIO_PORT) $(COMPOSE) up -d minio
	@for i in $$(seq 1 60); do \
		curl -fs -o /dev/null http://127.0.0.1:$(MINIO_PORT)/minio/health/live 2>/dev/null && exit 0; sleep 0.5; \
	done; echo "minio did not become ready"; $(COMPOSE) logs minio; exit 1

.PHONY: minio-down
minio-down: ## Stop MinIO and drop its data
	@$(COMPOSE) down -v

.PHONY: test-int
test-int: minio-up ## Store conformance, chain, request counting and end to end reads against MinIO
	@PIPBERRY_S3_ENDPOINT=http://127.0.0.1:$(MINIO_PORT) $(GO) test -tags integration -count=1 -run Integration ./internal/store/s3/ ./internal/e2e/ ./cmd/pipberry/

.PHONY: build
build: ## Build pipberry and pipberry-verify into bin/
	@$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o bin/pipberry ./cmd/pipberry
	@cd verifier && $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o ../bin/pipberry-verify ./cmd/pipberry-verify

## ---- not built yet: these succeed so CI wiring can land first ------------------

NOT_YET := sim-smoke sim-nightly corpus verify-fixtures bench lab ts-check web
.PHONY: $(NOT_YET)
$(NOT_YET): ## Placeholder until the subsystem exists
	@echo "make $@: not yet implemented"

.PHONY: clean
clean: ## Remove build and coverage output
	@$(GO) clean -testcache
	@rm -f coverage.out bin/pipberry bin/pipberry-verify

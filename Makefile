# Pipberry: one entry point for humans, CI and tooling.

# Loops use explicit `|| exit 1` because Make 3.81 on macOS ignores .SHELLFLAGS.
SHELL := bash
.DEFAULT_GOAL := help

GO            ?= go
GOLANGCI_LINT ?= golangci-lint
BUF           ?= buf
BUF_VERSION   := v1.76.0
PROTOC_GEN_GO := v1.36.12
PROTOC_GEN_CONNECT_GO := v1.21.1
TOXIPROXY     := v2.13.0
GOVULNCHECK   := v1.11.0
BASE          ?= main
MODULES       := . verifier bench/kafka
FUZZTIME      ?= 1m
MINIO_PORT    ?= 19000
QUORUM_PORT   ?= 19100
COMPOSE       := docker compose -f deploy/docker-compose.yml
VERSION       ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS       := -s -w -X main.version=$(VERSION)

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## ---- everyday ---------------------------------------------------------------

.PHONY: check
check: fmt-check vet lint pipberrylint tidy-check proto-check ts-check test test-core test-planted ## Everything that must pass before a commit

.PHONY: fmt
fmt: ## Format all Go code
	@gofmt -w $$(git ls-files --cached --others --exclude-standard '*.go')

.PHONY: fmt-check
fmt-check: ## Fail if any Go file is not gofmt'ed
	@out="$$(gofmt -l $$(git ls-files --cached --others --exclude-standard '*.go'))"; \
	if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

.PHONY: vet
vet: ## go vet every module, integration tests and planted bugs included
	@for m in $(MODULES); do (cd $$m && $(GO) vet -tags integration ./... && $(GO) vet -tags integration,planted ./...) || exit 1; done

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
test: ## Unit, property and golden tests with the race detector, or a SHARD=i/n of the packages
	@for m in $(MODULES); do (cd $$m && $(GO) test -race -shuffle=on -count=1 -timeout 30m \
	  $$($(GO) list ./... | awk -v s=$(SHARD) 'BEGIN {split(s, p, "/")} NR % p[2] == p[1] % p[2]')) || exit 1; done

.PHONY: test-core
test-core: ## Every round of the core's property tests, without the race detector: nothing in there runs at once
	@$(GO) test -shuffle=on -count=1 ./internal/core/...

.PHONY: test-planted
test-planted: ## Every bug planted in the core trips the invariant it breaks
	@$(GO) test -tags planted -count=1 -run Plant ./internal/env/ ./internal/sim/ ./internal/check/ ./internal/minimize/ ./internal/zoo/

# promtool of the PATH if there is one, or else that of the image.
PROMTOOL ?= $(shell command -v promtool || echo docker run --rm -v $(CURDIR)/deploy/prometheus:/rules:ro -w /rules --entrypoint promtool $$(awk '/image: prom.prometheus/ {print $$2}' deploy/docker-compose.yml))

.PHONY: test-alerts
test-alerts: ## Every alert goes off when it should and stays quiet when it should not
	@cd deploy/prometheus && $(PROMTOOL) check rules pipberry.rules.yml && $(PROMTOOL) test rules pipberry.rules_test.yml

.PHONY: cover
cover: ## Test coverage report for the engine module
	@$(GO) test -count=1 -coverprofile=coverage.out ./...
	@$(GO) tool cover -func=coverage.out | tail -1

.PHONY: golden
golden: ## Regenerate golden files and trace hashes (review the diff before committing)
	@$(GO) test ./internal/format/ -run Golden -update
	@$(GO) test ./internal/campaign/ -run Golden -update
	@$(GO) test ./internal/trace/ -run Schema -update
	@$(GO) test ./internal/inspect/ -run Golden -update
	@$(GO) test ./internal/server/ -run Golden -update

.PHONY: evidence
evidence: ## Regenerate docs/evidence from the tests that hold it
	@$(GO) test ./internal/core/writer/ -run TestBoundaryMatrixDocIsCurrent -update
	@$(GO) test ./internal/evidence/ -update

.PHONY: fuzz
fuzz: ## Run every fuzz target for FUZZTIME each (default 1m), or a SHARD=i/n of them
	@scripts/fuzz.sh $(FUZZTIME) $(SHARD)

.PHONY: vuln
vuln: ## Fail on known vulnerabilities in what Pipberry calls
	@for m in $(MODULES); do (cd $$m && $(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK) ./...) || exit 1; done

## ---- api -----------------------------------------------------------------------

.PHONY: tools
tools: ## Install pinned buf and protobuf generators into GOBIN
	@$(GO) install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	@$(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO)
	@$(GO) install connectrpc.com/connect/cmd/protoc-gen-connect-go@$(PROTOC_GEN_CONNECT_GO)

# protoc-gen-es comes with the packages of the workspace.
BUF_TS := PATH="$(CURDIR)/sdk/ts/node_modules/.bin:$$PATH" $(BUF) generate --template buf.gen.ts.yaml

.PHONY: proto
proto: node_modules ## Regenerate api/gen and sdk/ts/src/gen from api/proto
	@$(BUF) generate
	@$(BUF_TS)

# Generates into bin/_proto-check: ignored by git, and by go ./... for the underscore.
.PHONY: proto-check
proto-check: node_modules ## buf lint, buf format, and fail if api/gen or sdk/ts/src/gen is stale
	@command -v $(BUF) >/dev/null || { echo "buf not found: make tools"; exit 1; }
	@$(BUF) lint
	@$(BUF) format --diff --exit-code
	@$(BUF) generate -o bin/_proto-check && $(BUF_TS) -o bin/_proto-check
	@for d in api/gen sdk/ts/src/gen; do diff -r bin/_proto-check/$$d $$d || { echo "$$d is stale: run make proto"; exit 1; }; done

.PHONY: proto-breaking
proto-breaking: ## Fail on wire or JSON breaking changes against BASE (default main)
	@if git cat-file -e $(BASE):api/proto/pipberry/v1/log.proto 2>/dev/null; then \
		$(BUF) breaking --against ".git#ref=$(BASE)"; \
	else echo "no api at $(BASE): nothing to compare"; fi

## ---- object store -----------------------------------------------------------

.PHONY: minio-up
minio-up: ## Start MinIO on 127.0.0.1:$(MINIO_PORT), unless one is there, and wait until it is ready
	@curl -fs -o /dev/null http://127.0.0.1:$(MINIO_PORT)/minio/health/live 2>/dev/null || PIPBERRY_MINIO_PORT=$(MINIO_PORT) $(COMPOSE) up -d minio
	@for i in $$(seq 1 60); do \
		curl -fs -o /dev/null http://127.0.0.1:$(MINIO_PORT)/minio/health/live 2>/dev/null && exit 0; sleep 0.5; \
	done; echo "minio did not become ready"; $(COMPOSE) logs minio; exit 1

.PHONY: minio-down
minio-down: ## Stop MinIO and drop its data
	@$(COMPOSE) down -v

.PHONY: quorum-up
quorum-up: ## Start four MinIO nodes on 127.0.0.1:$(QUORUM_PORT) that can lose their quorum
	@PIPBERRY_QUORUM_PORT=$(QUORUM_PORT) $(COMPOSE) --profile quorum up -d quorum1 quorum2 quorum3 quorum4
	@PIPBERRY_QUORUM_PORT=$(QUORUM_PORT) scripts/quorum.sh off

.PHONY: quorum-down
quorum-down: ## Stop the four nodes and drop their data
	@$(COMPOSE) --profile quorum rm -fsv quorum1 quorum2 quorum3 quorum4

.PHONY: observe-up
observe-up: ## Prometheus, Grafana and Jaeger for the agents on this machine
	@$(COMPOSE) --profile observe up -d prometheus grafana jaeger
	@for at in 19090/-/ready 13000/api/health 16686/; do \
		for i in $$(seq 1 90); do curl -fs -o /dev/null http://127.0.0.1:$$at 2>/dev/null && continue 2; sleep 1; done; \
		echo "nobody answers at $$at"; $(COMPOSE) --profile observe logs --tail 50; exit 1; \
	done
	@echo "dashboard http://127.0.0.1:13000/d/pipberry, alerts http://127.0.0.1:19090/alerts, traces http://127.0.0.1:16686"

.PHONY: observe-down
observe-down: ## Stop them and drop what they have seen
	@$(COMPOSE) --profile observe rm -fsv prometheus grafana jaeger

.PHONY: test-observe
test-observe: observe-up ## A real agent is scraped, every query of the dashboard and the alerts works, and traces arrive
	@PIPBERRY_OBSERVE=0.0.0.0:9090 $(GO) test -tags integration -count=1 -run TestIntegrationObserve ./cmd/pipberry/

# Built from its pinned module and never linked in, so go.mod stays as it is.
bin/toxiproxy-server:
	@mkdir -p bin/_toxiproxy
	@GOBIN=$(CURDIR)/bin/_toxiproxy $(GO) install github.com/Shopify/toxiproxy/v2/cmd/server@$(TOXIPROXY)
	@mv bin/_toxiproxy/server $@ && rmdir bin/_toxiproxy

.PHONY: test-int
test-int: minio-up bin/toxiproxy-server ## Store conformance, faults on the wire, end to end, the API, the SDK and CLI scripts against MinIO
	@PIPBERRY_S3_ENDPOINT=http://127.0.0.1:$(MINIO_PORT) $(GO) test -tags integration -count=1 -run Integration ./internal/faultproxy/ ./internal/providerlab/ ./internal/simreal/ ./internal/store/s3/ ./deploy/policies/ ./internal/roles/ ./internal/collect/ ./internal/e2e/ ./internal/server/ ./sdk/go/ ./cmd/pipberry/ ./deploy/playground/

.PHONY: playground-use
playground-use: node_modules bin/pipberry ## Start the playground in containers of its own and do what a stranger does there
	@scripts/playground-check.sh

## ---- benchmarks -------------------------------------------------------------

BENCH_PLANS ?= $(sort $(wildcard bench/plans/*.yaml))
BENCH_ARGS  ?=
BENCH_WHERE ?= same machine

# Load and agents run in a container next to the store: on a Mac, the way into Docker's VM is slower
# than what runs in there. They need nothing from an image, so that of the store will do.
BENCH_BUILD := CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath
BENCH_RUN   := docker run --rm --init --user $$(id -u):$$(id -g) -v $(CURDIR):$(CURDIR) -w $(CURDIR)
MINIO_IMAGE := $(shell sed -n 's/.*image: *//p' deploy/docker-compose.yml | head -1)
KAFKA       := docker compose -f bench/kafka/docker-compose.yml
KAFKA_IMAGE := $(shell sed -n 's/.*image: *//p' bench/kafka/docker-compose.yml)

# R2 takes a human and bench run --allow-spend.
.PHONY: bench
bench: minio-up ## Measure the plans in bench/plans on MinIO, BENCH_PLANS=... for some of them, and write bench/results
	@$(BENCH_BUILD) -ldflags '$(LDFLAGS)' -o bin/linux/pipberry ./cmd/pipberry
	@$(BENCH_RUN) --network container:$$($(COMPOSE) ps -q minio) --entrypoint $(CURDIR)/bin/linux/pipberry \
		-e PIPBERRY_S3_ACCESS_KEY=pipberry -e PIPBERRY_S3_SECRET_KEY=pipberry-local-only -e PIPBERRY_STORAGE_ENDPOINT=http://127.0.0.1:9000 \
		$(MINIO_IMAGE) bench run $(BENCH_PLANS) --out bench/results --where '$(MINIO_IMAGE), $(BENCH_WHERE)' $(BENCH_ARGS)

.PHONY: bench-quick
bench-quick: ## The first of the targets alone, for half a minute, into bench-out
	@$(MAKE) --no-print-directory bench BENCH_PLANS=bench/plans/b00.yaml \
		BENCH_ARGS='--only appends --runs 1 --warmup 5s --measure 20s --out bench-out'

# The same plan on pipberry is make bench BENCH_PLANS=bench/plans/b13.yaml.
.PHONY: bench-kafka
bench-kafka: ## B-13: the same load on three Kafka brokers in Docker, which go again afterwards
	@cd bench/kafka && $(BENCH_BUILD) -o ../../bin/linux/bench-kafka .
	@$(KAFKA) up -d
	@$(BENCH_RUN) --network pipberry-kafka_default --entrypoint $(CURDIR)/bin/linux/bench-kafka $(KAFKA_IMAGE) \
		-engine '$(subst apache/kafka:,Kafka ,$(KAFKA_IMAGE))' -where 'three copies, acks=all, $(BENCH_WHERE)' -out bench/results $(BENCH_ARGS) bench/plans/b13.yaml; \
		failed=$$?; $(KAFKA) down -v; exit $$failed

.PHONY: bench-report
bench-report: bin/pipberry ## Rewrite docs/evidence/benchmarks.md from bench/results
	@bin/pipberry bench report bench/results --doc docs/evidence/benchmarks.md

SOAK      ?= 24h
SOAK_ARGS ?=

.PHONY: soak
soak: minio-up bin/pipberry bin/pipberry-verify bin/toxiproxy-server ## B-15: load, kills and faults for SOAK=24h on MinIO, into bench/results/soak
	@PIPBERRY_MINIO_PORT=$(MINIO_PORT) scripts/soak.sh $(SOAK) bench/results/soak/minio.json $(SOAK_ARGS)

.PHONY: soak-report
soak-report: bin/pipberry ## Rewrite docs/evidence/b15-soak.md from bench/results/soak
	@bin/pipberry bench soak report bench/results/soak/minio.json --doc docs/evidence/b15-soak.md

## ---- provider lab -----------------------------------------------------------

LAB_OUT   ?= lab-out
LAB_ARGS  ?=
LAB_NOTE  := $(shell sed -n 's/.*image: *//p' deploy/docker-compose.yml | head -1)
EVIDENCE  := docs/evidence/providers
LAB       := PIPBERRY_S3_ACCESS_KEY=pipberry PIPBERRY_S3_SECRET_KEY=pipberry-local-only bin/pipberry provider test --profile minio --create-bucket --note '$(LAB_NOTE)'

# A paid or remote provider is never a target here: that takes a human and
# pipberry provider test --allow-spend.
.PHONY: lab
lab: build minio-up quorum-up bin/toxiproxy-server ## Every provider suite on MinIO: a plain and a versioned bucket, and four nodes that lose their quorum
	@mkdir -p $(LAB_OUT) && rm -f $(LAB_OUT)/*.json
	@$(LAB) --endpoint http://127.0.0.1:$(MINIO_PORT) --bucket pipberry-lab $(LAB_ARGS) --out $(LAB_OUT)/minio.json
	@$(LAB) --endpoint http://127.0.0.1:$(MINIO_PORT) --bucket pipberry-lab-versioned --versioned $(LAB_ARGS) --out $(LAB_OUT)/minio-versioned.json
	@PIPBERRY_QUORUM_PORT=$(QUORUM_PORT) $(LAB) --endpoint http://127.0.0.1:$(QUORUM_PORT) --bucket pipberry-lab --variant 'four nodes' --degrade scripts/quorum.sh --suites PL-01,PL-01Q,PL-02,PL-04,PL-05 --trials 200 --out $(LAB_OUT)/minio-four-nodes.json
	@bin/pipberry provider report $(LAB_OUT) --doc $(LAB_OUT)/providers.md

.PHONY: provider-evidence
provider-evidence: bin/pipberry ## Rewrite docs/evidence/providers.md and the profiles from the raw results
	@bin/pipberry provider report $(EVIDENCE) --doc docs/evidence/providers.md --profiles profiles

.PHONY: acceptance
acceptance: minio-up ## Append, read, kill -9, restart, read on MinIO through the CLI
	@PIPBERRY_S3_ENDPOINT=http://127.0.0.1:$(MINIO_PORT) $(GO) test -tags integration -count=1 -run 'TestIntegrationScripts/acceptance' ./cmd/pipberry/

.PHONY: build
build: bin/pipberry bin/pipberry-verify ## Build pipberry and pipberry-verify into bin/

## ---- simulation -------------------------------------------------------------

SIM_SEEDS    ?= 2000
SIM_FROM     ?= 0
CG_SIZES     ?= 1 4 16
SIM_ARGS     ?=
SHARD        ?= 1/1
SEEDS        ?= 100000
SCENARIO     ?= swarm
DOUBLE_SEEDS ?= 1000
SIM_OUT      ?= sim-out

# Built rather than run, so bundles record the commit that made them.
.PHONY: bin/pipberry
bin/pipberry:
	@$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o bin/pipberry ./cmd/pipberry

.PHONY: bin/pipberry-verify
bin/pipberry-verify:
	@cd verifier && $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o ../bin/pipberry-verify ./cmd/pipberry-verify

.PHONY: sim-smoke
sim-smoke: build ## A SIM_SEEDS (2,000) seed campaign across every scenario, half of it audited by the verifier
	@bin/pipberry sim campaign --scenario all --seeds $(SIM_SEEDS) --from $(SIM_FROM) --verify 2 --bundles $(SIM_OUT)/bundles --report $(SIM_OUT)/smoke.json

.PHONY: sim-calibrated
sim-calibrated: build ## SIM_SEEDS seeds across every scenario on a store as fast as the lab measured MinIO
	@bin/pipberry sim campaign --scenario all --seeds $(SIM_SEEDS) --latency minio --verify 10 --bundles $(SIM_OUT)/calibrated-bundles --report $(SIM_OUT)/calibrated.json

.PHONY: sim-groups
sim-groups: build ## SIM_SEEDS seeds across every scenario at each of CG_SIZES (1 4 16) partitions a group, a fifth audited
	@for n in $(CG_SIZES); do bin/pipberry sim campaign --scenario all --cg-size $$n --seeds $(SIM_SEEDS) --from $(SIM_FROM) --verify 5 \
	  --bundles $(SIM_OUT)/bundles --report $(SIM_OUT)/groups-$$n.json || exit 1; done

.PHONY: sim-campaign
sim-campaign: build ## 1,000 seeds per scenario, or its SHARD=i/n, a tenth audited, with bundles and a report in SIM_OUT
	@mkdir -p $(SIM_OUT)
	@bin/pipberry sim campaign --scenario all --seeds 15000 --shard $(SHARD) --verify 10 --bundles $(SIM_OUT)/bundles --report $(SIM_OUT)/campaign.json

.PHONY: sim-nightly
sim-nightly: build ## SEEDS (100,000) seeds of today's own for SCENARIO (swarm), or their SHARD=i/n, every 19th audited, changed by SIM_ARGS
	@mkdir -p $(SIM_OUT)
	@bin/pipberry sim campaign --scenario $(SCENARIO) --seeds $(SEEDS) --from $$(date -u +%Y%m%d)0000000 --shard $(SHARD) --verify 19 --bundles $(SIM_OUT)/bundles --report $(SIM_OUT)/nightly.json $(SIM_ARGS)

.PHONY: campaign-evidence
campaign-evidence: ## docs/evidence/campaigns.md, after adding the reports of nightly run RUN for release FOR if they are given
	@if [ -n "$(RUN)" ]; then scripts/campaigns.sh "$(RUN)" "$(FOR)"; fi
	@$(GO) run ./cmd/pipberry sim report docs/evidence/campaigns --doc docs/evidence/campaigns.md

.PHONY: sim-double
sim-double: bin/pipberry ## DOUBLE_SEEDS (1,000) seeds twice in one process and in two, GOMAXPROCS 1 then more: traces must agree
	@bin/pipberry sim campaign --scenario all --seeds $(DOUBLE_SEEDS) --double
	@d=$$(GOMAXPROCS=1 bin/pipberry sim campaign --scenario all --seeds $(DOUBLE_SEEDS) --parallel 1 | awk '/^digest/ {print $$2}'); \
	 GOMAXPROCS=2 bin/pipberry sim campaign --scenario all --seeds $(DOUBLE_SEEDS) --expect-digest "$$d" >/dev/null && echo "two processes agree on $$d"

.PHONY: sim-real
sim-real: minio-up ## SC-01 and SC-09 on the simulator and on MinIO, side by side, into docs/evidence/sim-real.md
	@$(GO) run ./tools/simreal --endpoint http://127.0.0.1:$(MINIO_PORT) --doc docs/evidence/sim-real.md

.PHONY: sim-bench
sim-bench: ## B-12: seeds/min and events/s for each scenario on one core
	@GOMAXPROCS=1 $(GO) test -run '^$$' -bench BenchmarkSimulator -benchtime 200x -cpu 1 ./internal/sim/

.PHONY: zoo
zoo: ## Seeds to detection and smallest counterexample of every planted bug, into docs/evidence/bug-zoo.md and testdata/zoo
	@$(GO) build -tags planted -trimpath -ldflags '$(LDFLAGS)' -o bin/pipberry-planted ./cmd/pipberry
	@bin/pipberry-planted sim zoo --bugs all --out testdata/zoo --doc docs/evidence/bug-zoo.md

.PHONY: corpus
corpus: ## Replay every bundle in testdata/corpus: planted bugs still caught, fixed ones still fixed
	@$(GO) run ./cmd/pipberry sim replay --corpus testdata/corpus

## ---- verifier ---------------------------------------------------------------

HISTORIES := testdata/histories/*.tar.gz
MATRIX := ../docs/evidence/detection-matrix.md

.PHONY: verify-fixtures
verify-fixtures: ## Damage simulated buckets in every known way: the verifier must name each one and nothing else
	@cd verifier && $(GO) run ./cmd/corpus -seeds 10 -check $(MATRIX) $(HISTORIES)

.PHONY: detection-matrix
detection-matrix: ## Rewrite docs/evidence/detection-matrix.md
	@cd verifier && $(GO) run ./cmd/corpus -seeds 10 -write $(MATRIX) $(HISTORIES)

.PHONY: histories
histories: ## Rebuild the simulated buckets the corpus starts from
	@$(GO) run ./tools/histories verifier/testdata/histories SC-05:3 SC-11:3 SC-12:3 SC-12:4 SC-12:12 SC-13:3 SC-14:4 SC-14:5 SC-14:6

.PHONY: verify-bench
verify-bench: minio-up bin/pipberry-verify ## B-11: objects/s, requests and cost of an audit on MinIO, by mode and reads in flight
	@$(GO) run ./tools/verifybench -endpoint http://127.0.0.1:$(MINIO_PORT)

.PHONY: gc-bench
gc-bench: minio-up bin/pipberry-verify ## B-16: what a collection on MinIO frees and what its requests cost, alone and with others
	@$(GO) run ./tools/gcbench -endpoint http://127.0.0.1:$(MINIO_PORT)

## ---- site ----------------------------------------------------------------------

# Only those who change pipberry need Node, never those who build or run it.
NODE_WANTED := $(shell cat .nvmrc)
PNPM        ?= $(if $(shell command -v corepack),corepack pnpm,pnpm)
export COREPACK_ENABLE_DOWNLOAD_PROMPT := 0
export ASTRO_TELEMETRY_DISABLED        := 1

.PHONY: node_modules
node_modules:
	@node -e 'process.exit(parseInt(process.versions.node) < $(NODE_WANTED) ? 1 : 0)' 2>/dev/null || \
		{ echo "node $(NODE_WANTED) or later needed, found $$(node --version 2>/dev/null || echo none): https://nodejs.org"; exit 1; }
	@$(PNPM) install --frozen-lockfile --prefer-offline --loglevel error

.PHONY: ts-check
ts-check: node_modules ## Lint, types and tests of all TypeScript
	@$(PNPM) run '/^(lint|types|test)$$/'

.PHONY: inspector
inspector: node_modules ## Bundle web/inspector for the Go code that embeds it, to be committed
	@$(PNPM) --filter @pipberry/inspector run bundle

.PHONY: inspector-use
inspector-use: node_modules bin/pipberry ## Read every kept bundle in the inspector, in the BROWSERS (chromium), and compare it with its pictures
	@$(PNPM) --filter @pipberry/inspector exec playwright-core install chromium-headless-shell
	@$(PNPM) --filter @pipberry/inspector run use

COUNTEREXAMPLES := web/site/public/counterexamples

.PHONY: counterexamples
counterexamples: bin/pipberry ## Draw the run of each planted bug, alone and beside the run without it, and of each real one that is fixed
	@mkdir -p $(COUNTEREXAMPLES)
	@for b in $$(ls -d testdata/zoo/*) $$(dirname $$(grep -l '"expect": "clean"' testdata/corpus/*/bundle.json)); do \
	  bin/pipberry sim inspect --html $$b > $(COUNTEREXAMPLES)/$$(basename $$b).html || exit 1; done
	@for b in testdata/zoo/*; do \
	  bin/pipberry sim diff --without-plant --html $$b > $(COUNTEREXAMPLES)/$$(basename $$b)-side-by-side.html || exit 1; done

.PHONY: web
web: node_modules counterexamples ## Build the site into web/site/dist and follow every link on it
	@$(PNPM) run build

.PHONY: web-use
web-use: node_modules ## Go through web/site/dist in Chrome, with a pointer, a keyboard and a finger
	@$(PNPM) --filter @pipberry/site run use

.PHONY: client-use
client-use: node_modules ## Pack the TypeScript client and use it in Node, Bun, Deno, a Worker and the BROWSERS (chrome)
	@$(PNPM) --filter @pipberry/client run use

.PHONY: clean
clean: ## Remove build and coverage output
	@$(GO) clean -testcache
	@rm -f coverage.out bin/pipberry bin/pipberry-planted bin/pipberry-verify

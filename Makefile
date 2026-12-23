MODULES := contracts pkg tools $(wildcard services/*) $(wildcard tests/*/go.mod)
MODULES := $(MODULES:%/go.mod=%)
PACKAGES := $(MODULES:%=./%/...)
SERVICES := $(notdir $(wildcard services/*))
WITH_ENV := set -a && . ./.env && set +a &&

.PHONY: build build-standalone images test lint fmt fmt-check tidy-check vet vulncheck up infra down logs \
	integration-test e2e-test fault-test load-test dlq-list \
	$(MODULES:%=standalone-%) $(MODULES:%=tidy-%) $(MODULES:%=vuln-%)

build: ## Build every service into bin/
	go build -o bin/ $(foreach s,$(SERVICES),./services/$(s)/cmd/$(s))

build-standalone: $(MODULES:%=standalone-%) ## Check that each module builds without the workspace

$(MODULES:%=standalone-%): standalone-%:
	cd $* && GOWORK=off go build -o /dev/null ./...

images: ## Build the container images
	docker compose build

test: ## Unit tests; no infrastructure needed
	go test -race -cover $(filter-out ./tests/%,$(PACKAGES))

lint:
	golangci-lint run $(PACKAGES)

fmt:
	gofmt -w $(MODULES)

fmt-check:
	@files=$$(gofmt -l $(MODULES)); [ -z "$$files" ] || { echo "run make fmt:"; echo "$$files"; exit 1; }

tidy-check: $(MODULES:%=tidy-%)

$(MODULES:%=tidy-%): tidy-%:
	cd $* && GOWORK=off go mod tidy -diff

vet:
	go vet -tags integration,e2e,fault $(PACKAGES)

vulncheck: $(patsubst %,vuln-%,$(filter-out tests/%,$(MODULES))) ## Look for known vulnerabilities in dependencies

$(MODULES:%=vuln-%): vuln-%:
	cd $* && GOWORK=off go run golang.org/x/vuln/cmd/govulncheck@latest ./...

.env: FORCE
	@go run ./tools/cmd/initenv
FORCE:

infra: .env ## Start only the infrastructure
	docker compose up -d --wait mongodb kafka redis prometheus grafana

up: .env ## Build and start everything, and wait until it is healthy
	docker compose up -d --build --wait $(SERVICES) prometheus grafana jaeger redis-exporter

down: ## Stop everything; data volumes are kept
	docker compose down

logs:
	docker compose logs -f $(SERVICES)

integration-test: ## Needs make infra
	$(WITH_ENV) go test -race -count=1 -tags integration $(filter-out ./tests/e2e/% ./tests/fault/%,$(PACKAGES))

e2e-test: ## Needs make up
	$(WITH_ENV) go test -count=1 -tags e2e ./tests/e2e/...

fault-test: ## Needs make up; stops and restarts containers
	$(WITH_ENV) go test -count=1 -tags fault -timeout 15m ./tests/fault/...

PROFILE ?= normal
SECONDS ?= 30
LIMITS := RATE_LIMIT_AUTH_PER_MINUTE=100000 RATE_LIMIT_READ_PER_MINUTE=10000000 RATE_LIMIT_WRITE_PER_MINUTE=10000000

load-test: ## Needs make up; PROFILE=normal|sustained|spike|concurrency|reads|orders
	$(LIMITS) docker compose up -d --no-build --wait gateway
	docker run --rm --network host --env-file .env -e PROFILE=$(PROFILE) -e SECONDS=$(SECONDS) -v $(CURDIR)/tests/load:/load:ro ghcr.io/grafana/k6:2.4.0 run --quiet /load/load.js; \
		status=$$?; docker compose up -d --no-build --wait gateway; exit $$status

dlq-list: ## Show dead letters
	go run ./tools/cmd/dlq list

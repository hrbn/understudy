# Targets are added in the milestone that creates their inputs (design item 2).

GO                 ?= go
FUZZTIME           ?= 30s
PG_PRIMARY_VERSION ?= 18
PG_SHADOW_VERSION  ?= 19

export PG_PRIMARY_VERSION PG_SHADOW_VERSION

.PHONY: build test fuzz lint it it-aa-full conformance bench demo demo-aa demo-down docker check-links

build:
	$(GO) build ./...

test:
	$(GO) test -race ./...

# Runs each fuzz target on its own, because go test -fuzz accepts one target
# per package run.
fuzz:
	@set -e; \
	for package in $$($(GO) list ./...); do \
		for target in $$($(GO) test -list '^Fuzz' $$package | grep '^Fuzz' || true); do \
			echo "fuzz $$package $$target"; \
			$(GO) test -run '^$$' -fuzz "^$$target$$" -fuzztime $(FUZZTIME) $$package; \
		done; \
	done

lint:
	golangci-lint run --build-tags integration,conformance

# CI sets a shorter limit, so a hang prints every goroutine's stack before
# the job's runner gives out.
IT_TIMEOUT ?= 120m

it:
	$(GO) test -tags integration -timeout $(IT_TIMEOUT) -count 1 ./...

# The A/A run at 1 million shadowed reads (G3), on equal majors. About two
# hours at the load generator's default rate.
it-aa-full:
	PG_SHADOW_VERSION=$(PG_PRIMARY_VERSION) UNDERSTUDY_IT_AA_SHADOWED=1000000 \
		$(GO) test -tags integration -timeout 4h -count 1 -v -run '^TestAAReplica$$' ./test/integration/

# pgx's and psycopg's tests, a psql session and pgbench through the proxy
# (design item 78).
# Needs Docker, git and network access to clone pgx and install psycopg.
conformance:
	$(GO) test -tags conformance -timeout 60m -count 1 -v ./test/conformance/

# Latency added by the proxy (design item 86): writes docs/benchmark-results.md.
# About 45 minutes with the defaults; see bench/run.sh for the settings.
bench:
	bench/run.sh

COMPOSE = docker compose -f deploy/compose/docker-compose.yml

# The demo: a Postgres 18 primary, a Postgres 19 shadow with planted
# defects, the proxy, the load generator, Prometheus (:9090) and Grafana
# (:3000). Reports are written to deploy/compose/reports.
demo:
	deploy/compose/gen-certs.sh
	$(COMPOSE) up --build

# The A/A demo: a Postgres 18 shadow with the primary's schema, in its own
# Compose project so its volumes don't mix with the demo's.
demo-aa:
	deploy/compose/gen-certs.sh
	UNDERSTUDY_SHADOW_VERSION=18 UNDERSTUDY_SHADOW_SCHEMA=primary $(COMPOSE) -p understudy-aa up --build

demo-down:
	$(COMPOSE) down -v
	$(COMPOSE) -p understudy-aa down -v

docker:
	docker build -f deploy/docker/Dockerfile.proxy -t understudy:dev .
	docker build -f deploy/docker/Dockerfile.loadgen -t understudy-loadgen:dev .

# G8: every path the README's skills table links to exists.
check-links:
	scripts/check-links.sh

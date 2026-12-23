# Targets are added in the milestone that creates their inputs (design item 2).

GO                 ?= go
FUZZTIME           ?= 30s
PG_PRIMARY_VERSION ?= 18
PG_SHADOW_VERSION  ?= 19

export PG_PRIMARY_VERSION PG_SHADOW_VERSION

.PHONY: build test fuzz lint it conformance bench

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

it:
	$(GO) test -tags integration -timeout 60m -count 1 ./...

# pgx's tests, a psql session and pgbench through the proxy (design item 78).
# Needs Docker, git and network access to clone pgx.
conformance:
	$(GO) test -tags conformance -timeout 60m -count 1 -v ./test/conformance/

# Latency added by the proxy (design item 86): writes docs/benchmark-results.md.
# About 45 minutes with the defaults; see bench/run.sh for the settings.
bench:
	bench/run.sh

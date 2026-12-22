# Targets are added in the milestone that creates their inputs (design item 2).

GO                 ?= go
FUZZTIME           ?= 30s
PG_PRIMARY_VERSION ?= 18
PG_SHADOW_VERSION  ?= 19

export PG_PRIMARY_VERSION PG_SHADOW_VERSION

.PHONY: build test fuzz lint it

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
	golangci-lint run --build-tags integration

it:
	$(GO) test -tags integration -timeout 60m -count 1 ./...

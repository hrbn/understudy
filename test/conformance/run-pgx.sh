#!/usr/bin/env bash
# Runs pgx's own pgx and pgconn test packages against PGX_TEST_DATABASE (the
# proxy) and prints `go test -json` events on stdout. conformance_test.go
# compares the failures with expected-failures-pgx.txt.
#
# The pgx tag matches the pgx version in go.mod. The clone is cached in
# UNDERSTUDY_CONFORMANCE_CACHE (default ~/.cache/understudy).
set -euo pipefail

: "${PGX_TEST_DATABASE:?set PGX_TEST_DATABASE to a connection string through the proxy}"
pgx_tag="${PGX_TAG:-v5.13.0}"
cache="${UNDERSTUDY_CONFORMANCE_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/understudy}"
checkout="$cache/pgx-$pgx_tag"

if [ ! -d "$checkout/.git" ]; then
	mkdir -p "$cache"
	git clone --quiet --depth 1 --branch "$pgx_tag" https://github.com/jackc/pgx.git "$checkout" >&2
fi

cd "$checkout"
# -p 1: the packages share one database, and some tests create and drop the
# same tables.
go test -count=1 -p 1 -timeout 20m -json . ./pgconn

#!/usr/bin/env bash
# Runs psycopg 3's own test suite against the DSN in $1 and prints pytest's
# short summary. conformance_test.go runs it in a python image on the host
# network, once directly against the primary and once through the proxy,
# and compares the failures with expected-failures-psycopg.txt.
#
# The installed psycopg uses its bundled libpq (psycopg[binary]). Tests
# marked slow, timing or flakey are left out, and pytest-randomly is off so
# both runs use the same order.
set -euo pipefail

dsn="${1:?usage: run-psycopg.sh DSN}"
version="${PSYCOPG_VERSION:-3.3.11}"

pip install --quiet --disable-pip-version-check --root-user-action=ignore \
	"psycopg[binary,pool,test]==$version" >&2

cd /tmp
python - "$version" >&2 <<'PYTHON'
import io, sys, tarfile, urllib.request
version = sys.argv[1]
url = f"https://github.com/psycopg/psycopg/archive/refs/tags/{version}.tar.gz"
with urllib.request.urlopen(url, timeout=60) as response:
    tarfile.open(fileobj=io.BytesIO(response.read())).extractall(".", filter="data")
PYTHON
cd "psycopg-$version"

# pytest exits 1 when a test fails; the caller compares the failures.
python -m pytest tests --test-dsn "$dsn" -p no:randomly \
	-m "not slow and not timing and not flakey" -q --tb=line -rfE || true

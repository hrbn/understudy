#!/usr/bin/env bash
# Copies the primary's key from the read-only mount to a file owned by
# postgres with mode 0600, which Postgres requires, then runs the image's
# entrypoint.
set -euo pipefail
install -o postgres -g postgres -m 0600 /certs/primary.key /var/lib/postgresql/server.key
install -o postgres -g postgres -m 0644 /certs/primary.pem /var/lib/postgresql/server.crt
exec docker-entrypoint.sh "$@"

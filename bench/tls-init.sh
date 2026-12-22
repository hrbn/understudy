#!/bin/sh
# Runs once while the image initializes the data directory: installs the
# certificate with the ownership and mode Postgres requires and turns TLS on.
set -e
cp /certs/server.crt /certs/server.key "$PGDATA/"
chmod 600 "$PGDATA/server.key"
cat >> "$PGDATA/postgresql.conf" <<CONF
ssl = on
ssl_cert_file = 'server.crt'
ssl_key_file = 'server.key'
CONF

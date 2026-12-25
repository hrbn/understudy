#!/usr/bin/env bash
# Generates the demo's TLS files in deploy/compose/certs: a CA, and one
# certificate for the primary whose names include the proxy's hostname. The
# proxy presents the primary's certificate and key, so SCRAM-SHA-256-PLUS
# channel binding (tls-server-end-point) matches on both legs.
#
# The files are for a local demo and aren't committed. Run again with -f to
# replace them.
set -euo pipefail

directory="$(cd "$(dirname "$0")" && pwd)/certs"
mkdir -p "$directory"
if [[ -f "$directory/primary.pem" && "${1:-}" != "-f" ]]; then
  echo "certificates exist in $directory (pass -f to replace them)"
  exit 0
fi

cd "$directory"
openssl req -x509 -newkey rsa:2048 -nodes -days 825 -subj "/CN=Understudy demo CA" \
  -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=primary" \
  -keyout primary.key -out primary.csr 2>/dev/null
cat > primary.ext <<'NAMES'
subjectAltName = DNS:primary, DNS:proxy, DNS:localhost, IP:127.0.0.1
extendedKeyUsage = serverAuth
NAMES
openssl x509 -req -in primary.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 825 \
  -extfile primary.ext -out primary.pem 2>/dev/null
rm -f primary.csr primary.ext ca.srl
# The proxy requires the key to be 0600. entrypoint.sh copies it, as root,
# to a postgres-owned file with mode 0600 for the primary.
chmod 0644 ca.pem primary.pem
chmod 0600 ca.key primary.key
echo "wrote $directory"

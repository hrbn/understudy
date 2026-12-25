#!/usr/bin/env bash
# The demo's setup job. On the primary: the schema, the seed data, the
# ledger role, pg_stat_statements, the publication and the proxy's roles. On
# the shadow: the schema, the subscription and the proxy's roles. Then it
# waits until every subscribed table has finished its initial copy.
#
# It runs once: a primary that already has the publication is left alone.
set -euo pipefail

: "${PGPASSWORD:?}" "${UNDERSTUDY_SHADOW_SCHEMA:=shadow}"
primary=(psql -X -q -v ON_ERROR_STOP=1 "host=primary dbname=ledger user=postgres sslmode=verify-full sslrootcert=/certs/ca.pem")
shadow=(psql -X -q -v ON_ERROR_STOP=1 "host=shadow dbname=ledger user=postgres sslmode=disable")

for host in primary shadow; do
  until pg_isready -q -h "$host" -U postgres; do sleep 1; done
done

if [[ "$("${primary[@]}" -tAc "SELECT count(*) FROM pg_publication WHERE pubname = 'understudy_pub'")" == 1 ]]; then
  echo "setup: already done"
  exit 0
fi

# Planted defect 2 needs the ICU collation on the shadow.
if [[ "$UNDERSTUDY_SHADOW_SCHEMA" == shadow && \
      "$("${shadow[@]}" -tAc "SELECT count(*) FROM pg_collation WHERE collname = 'en-US-x-icu'")" != 1 ]]; then
  echo "setup: the shadow has no en-US-x-icu collation, which planted defect 2 needs" >&2
  exit 1
fi

echo "setup: primary schema and seed"
"${primary[@]}" -f /schemas/primary.sql
"${primary[@]}" -f /setup/seed.sql
"${primary[@]}" -v ledger_password="$LEDGER_PASSWORD" -f /setup/app-role.sql
"${primary[@]}" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
"${primary[@]}" -f /setup/publication.sql
"${primary[@]}" -v pub=understudy_pub -f /roles/roles-primary.sql

echo "setup: shadow schema ($UNDERSTUDY_SHADOW_SCHEMA) and subscription"
"${shadow[@]}" -f "/schemas/$UNDERSTUDY_SHADOW_SCHEMA.sql"
"${shadow[@]}" -v repl_password="$UNDERSTUDY_REPL_PASSWORD" -f /setup/subscription.sql
"${shadow[@]}" -v sub=understudy_sub -f /roles/roles-shadow.sql

echo "setup: waiting for the initial copy"
until [[ "$("${shadow[@]}" -tAc "SELECT count(*) FILTER (WHERE srsubstate <> 'r') FROM pg_subscription_rel")" == 0 ]]; do
  sleep 2
done
echo "setup: done"

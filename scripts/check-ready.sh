#!/usr/bin/env bash
# Read-only readiness check, before setup-db.sh and again before registering connectors.
# Changes nothing. Runs the 00 readiness scripts of CDC_PROFILE against both databases and
# checks that Kafka Connect has the Debezium plugins and ksqlDB answers.
#   CDC_PROFILE=wajar scripts/check-ready.sh            # databases + platform
#   CDC_PROFILE=wajar scripts/check-ready.sh db         # databases only
#   CDC_PROFILE=wajar scripts/check-ready.sh platform   # Connect + ksqlDB only
# Look for MISSING, WRONG, BLOCKS, NOT RUNNING and RESTART in the output.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
WHAT=${1:-all}

if [ "$WHAT" != platform ]; then
  echo "== SQL Server $MSSQL_HOST:$MSSQL_PORT/$MSSQL_DB ($SQL_DIR/mssql-00-readiness.sql)"
  if command -v sqlcmd >/dev/null; then SQLCMD=(sqlcmd)
  else SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')"); fi
  "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -W -s '|' \
    -i /dev/stdin < "$SQL_DIR/mssql-00-readiness.sql" || echo "!! sqlcmd failed: check host, port, login and that the firewall allows this machine"

  echo; echo "== PostgreSQL $PG_HOST:$PG_PORT/$PG_DB ($SQL_DIR/postgres-00-readiness.sql)"
  if command -v psql >/dev/null; then PSQL=(psql); else PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql); fi
  PGPASSWORD="$PG_PASSWORD" "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$PG_DB" \
    < "$SQL_DIR/postgres-00-readiness.sql" || echo "!! psql failed: check host, port, login and pg_hba.conf"
fi

[ "$WHAT" = db ] && exit 0
echo; echo "== Kafka Connect $CONNECT_URL"
CA=(); [ -n "$CONNECT_USER" ] && CA=(-u "$CONNECT_USER:$CONNECT_PWD")
if info=$(curl -sSf ${CA[@]+"${CA[@]}"} "$CONNECT_URL/" 2>&1); then
  echo "worker: $(jq -r '"Kafka \(.version), cluster \(.kafka_cluster_id)"' <<<"$info")"
  plugins=$(curl -sSf ${CA[@]+"${CA[@]}"} "$CONNECT_URL/connector-plugins?connectorsOnly=false")
  for c in io.debezium.connector.sqlserver.SqlServerConnector io.debezium.connector.postgresql.PostgresConnector \
           io.debezium.connector.jdbc.JdbcSinkConnector io.debezium.transforms.ExtractNewRecordState \
           io.debezium.transforms.TimezoneConverter org.apache.kafka.connect.transforms.ReplaceField\$Value; do
    v=$(jq -r --arg c "$c" '[.[] | select(.class == $c) | .version] | first // empty' <<<"$plugins")
    printf '  %-60s %s\n' "$c" "${v:-MISSING}"
  done
  echo "  existing connectors: $(curl -sSf ${CA[@]+"${CA[@]}"} "$CONNECT_URL/connectors" | jq -r 'map(select(startswith("wajar") or startswith("poc"))) | join(", ") | if . == "" then "none" else . end')"
else
  echo "MISSING: Connect REST API not reachable ($info)"
fi

echo; echo "== ksqlDB $KSQLDB_URL"
KA=(); [ -n "$KSQLDB_USER" ] && KA=(-u "$KSQLDB_USER:$KSQLDB_PASSWORD")
if info=$(curl -sSf ${KA[@]+"${KA[@]}"} "$KSQLDB_URL/info" 2>&1); then
  jq -r '.KsqlServerInfo | "server \(.version), status \(.serverStatus)"' <<<"$info"
else
  echo "MISSING: ksqlDB REST API not reachable ($info)"
fi

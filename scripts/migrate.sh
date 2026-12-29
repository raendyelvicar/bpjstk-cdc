#!/usr/bin/env bash
# Applies a change of wajar/tables.json (a column added to or widened in the mapping) to a running setup.
#   python3 scripts/gen-outbox.py              # first: regenerate wajar/outbox from tables.json
#   bash scripts/migrate.sh                    # pause sinks, setup-db.sh, update connectors, resume
#   bash scripts/migrate.sh --drop-old-capture # later: drop SQL Server capture instances replaced by a migration
# Order:
#   1. Pause every wajar-ob-to-* sink. A sink still on the old include list would drop the new column's
#      values; paused, the messages wait in Kafka.
#   2. setup-db.sh: adds or widens out_/in_ columns, re-creates the triggers, and on SQL Server enables a new
#      CDC capture instance for every outbox whose columns changed (Debezium switches to it by itself).
#   3. register-connectors.sh: the sinks get the new include lists.
#   4. Resume the sinks, then show wajar_sync.schema_drift on both sides (should be empty or UNMAPPED only).
# Columns removed from the mapping stay in out_/in_ (nullable, no longer filled); nothing is dropped.
# The old capture instance stays until --drop-old-capture: run it once Debezium has read a change made after
# the migration (its log says it switched), since SQL Server keeps at most two per table.
# WAJAR_OUT: use the scripts and configs in that folder instead of wajar/outbox.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh

if command -v sqlcmd >/dev/null; then
  SQLCMD=(sqlcmd)
else
  SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')")
fi
ms() { "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -b -d "$MSSQL_DB" -W -s '|' -Q "$1"; }
if command -v psql >/dev/null; then PSQL=(psql); else PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql); fi
export PGPASSWORD="$PG_PASSWORD"
pg() { "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 -c "$1"; }

if [ "${1:-}" = "--drop-old-capture" ]; then
  ms "EXEC wajar_sync.drop_old_capture_instances;"
  exit 0
fi

CURL_AUTH=()
[ -n "$CONNECT_USER" ] && CURL_AUTH=(-u "$CONNECT_USER:$CONNECT_PWD")
api() { curl -sS -f ${CURL_AUTH[@]+"${CURL_AUTH[@]}"} "$@"; }
sinks=$(api "$CONNECT_URL/connectors" | jq -r '.[] | select(startswith("wajar-ob-to-"))')

resume() {
  for c in $sinks; do
    api -X PUT "$CONNECT_URL/connectors/$c/resume" >/dev/null || echo "resume $c failed" >&2
    # A task that failed (e.g. on a column the old config still sent) gets another try with the new config.
    api -X POST "$CONNECT_URL/connectors/$c/restart?includeTasks=true&onlyFailed=true" >/dev/null || true
  done
}
# Whatever happens below, the sinks do not stay paused.
trap resume EXIT

echo "== Pausing $(wc -w <<<"$sinks" | tr -d ' ') sink(s)"
for c in $sinks; do api -X PUT "$CONNECT_URL/connectors/$c/pause" >/dev/null; done
# A task finishes the batch in hand before it pauses.
for _ in $(seq 30); do
  busy=0
  for c in $sinks; do
    api "$CONNECT_URL/connectors/$c/status" | jq -e '[.tasks[].state] | all(. == "PAUSED")' >/dev/null || busy=1
  done
  [ $busy = 0 ] && break
  sleep 1
done

bash scripts/setup-db.sh
bash scripts/register-connectors.sh
trap - EXIT
echo "== Resuming sinks"
resume
# The new configs take effect when the tasks restart: a wrong login or include list shows up here.
failed=""
for _ in $(seq 20); do
  sleep 1
  failed=$(for c in $sinks; do
    api "$CONNECT_URL/connectors/$c/status" | jq -r 'select([.connector.state, .tasks[].state] | any(. == "FAILED")) | .name'
  done)
  [ -z "$failed" ] || break
done

echo "== Schema drift, SQL Server"
ms "SELECT * FROM wajar_sync.schema_drift ORDER BY 1, 2;"
echo "== Schema drift, PostgreSQL"
pg "SELECT * FROM wajar_sync.schema_drift ORDER BY 1, 2;"
if [ -n "$failed" ]; then
  echo "FAILED after the migration (see GET $CONNECT_URL/connectors/<name>/status):" $failed >&2
  exit 1
fi
echo "Done. Once a change made now has reached the other side: bash scripts/migrate.sh --drop-old-capture"

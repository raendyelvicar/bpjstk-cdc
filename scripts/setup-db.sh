#!/usr/bin/env bash
# WAJAR outbox/inbox flow: creates the wajar_sync tables and triggers on both databases.
# Refuses while the triggers of the old db_login flow exist.
#   bash scripts/setup-db.sh              # databases from .env.$APP_ENV
#   bash scripts/setup-db.sh --fixtures   # Docker stack only: test tables + roles first
# Then: bash scripts/register-connectors.sh
set -e
cd "$(dirname "$0")/.."
. scripts/env.sh
check_sink_logins
FIXTURES=false; [ "${1:-}" = "--fixtures" ] && FIXTURES=true

if command -v sqlcmd >/dev/null; then
  SQLCMD=(sqlcmd)
else
  SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')")
fi
run_mssql() { "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -b "${@:2}" -i /dev/stdin < "$1"; }
if command -v psql >/dev/null; then PSQL=(psql); else PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql); fi
export PGPASSWORD="$PG_PASSWORD"
run_pg() { "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "${3:-$PG_DB}" -v ON_ERROR_STOP=1 ${2:+"$2"} < "$1"; }

if $FIXTURES; then
  case "$MSSQL_HOST$PG_HOST" in localhost*localhost|127.0.0.1*127.0.0.1) ;; *)
    echo "--fixtures creates test tables: local databases only." >&2; exit 1 ;; esac
  echo "== fixtures"
  run_mssql wajar/test/mssql-fixture.sql
  "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '$PG_DB'" | grep -q 1 \
    || "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d postgres -c "CREATE DATABASE $PG_DB"
  run_pg wajar/test/postgres-fixture.sql
  tmp=$(mktemp)
  cat > "$tmp" <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$PG_SINK_USER') THEN CREATE ROLE "$PG_SINK_USER" LOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium_replication') THEN CREATE ROLE debezium_replication LOGIN REPLICATION; END IF;
END \$\$;
ALTER ROLE "$PG_SINK_USER" PASSWORD '$PG_SINK_PASSWORD';
ALTER ROLE debezium_replication PASSWORD '$PG_USER_PASSWORD';
SQL
  run_pg "$tmp"; rm -f "$tmp"
fi

# The old flow and this one on the same tables would replicate every change twice. Checked on both sides before
# anything is changed.
OLD="triggers of the old db_login flow are still on the business tables. Remove its connectors and triggers first."
run_mssql <(cat <<SQL
USE [diansipinter];
IF EXISTS (SELECT 1 FROM sys.triggers WHERE name LIKE N'tr[_]%[_]wajar[_]cdc') THROW 50000, N'$OLD', 1;
SQL
)
run_pg <(cat <<SQL
DO \$\$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'zz_wajar_cdc') THEN RAISE EXCEPTION '$OLD'; END IF;
END \$\$;
SQL
)

echo "== SQL Server ($MSSQL_HOST:$MSSQL_PORT/$MSSQL_DB)"
run_mssql wajar/outbox/sql/mssql-10-outbox.sql -v SINK_USER="$MSSQL_SINK_USER" SINK_PW="$MSSQL_SINK_PASSWORD"
echo "== PostgreSQL ($PG_HOST:$PG_PORT/$PG_DB)"
run_pg wajar/outbox/sql/postgres-10-outbox.sql "-vsink_user=$PG_SINK_USER"
# The source role gets PG_USER_PASSWORD when it is the source login.
if [ "$PG_USER" = debezium_replication ]; then
  run_pg <(echo "ALTER ROLE debezium_replication PASSWORD :'pw';") "-vpw=$PG_USER_PASSWORD"
fi
echo "Done."

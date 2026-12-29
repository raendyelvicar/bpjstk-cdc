#!/usr/bin/env bash
# WAJAR outbox/inbox flow: creates the wajar_sync tables and triggers on both databases.
# Refuses while the triggers of the old db_login flow exist.
#   bash scripts/setup-db.sh              # databases from .env.$APP_ENV
# The business tables must exist; on development and Docker, scripts/init-db.sh creates them.
# Then: bash scripts/register-connectors.sh. After a change to wajar/tables.json, use scripts/migrate.sh.
# Safe to run again: it only adds or widens wajar_sync columns, and adds a CDC capture instance when an
# outbox changed. WAJAR_OUT: read the scripts from that folder instead of wajar/outbox (gen-outbox.py's).
set -e
cd "$(dirname "$0")/.."
OB_DIR=${WAJAR_OUT:-wajar/outbox}
. scripts/env.sh
check_sink_logins

if command -v sqlcmd >/dev/null; then
  SQLCMD=(sqlcmd)
else
  SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')")
fi
run_mssql() { "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -b "${@:2}" -i /dev/stdin < "$1"; }
if command -v psql >/dev/null; then PSQL=(psql); else PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql); fi
export PGPASSWORD="$PG_PASSWORD"
run_pg() { "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "${3:-$PG_DB}" -v ON_ERROR_STOP=1 ${2:+"$2"} < "$1"; }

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
run_mssql "$OB_DIR/sql/mssql-10-outbox.sql" -v SINK_USER="$MSSQL_SINK_USER" SINK_PW="$MSSQL_SINK_PASSWORD"
echo "== PostgreSQL ($PG_HOST:$PG_PORT/$PG_DB)"
run_pg "$OB_DIR/sql/postgres-10-outbox.sql" "-vsink_user=$PG_SINK_USER"
# The source role gets PG_USER_PASSWORD when it is the source login.
if [ "$PG_USER" = debezium_replication ]; then
  run_pg <(echo "ALTER ROLE debezium_replication PASSWORD :'pw';") "-vpw=$PG_USER_PASSWORD"
fi
echo "Done."

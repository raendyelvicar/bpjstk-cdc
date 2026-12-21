#!/usr/bin/env bash
# Creates what the client's servers already have, where it is missing: both WAJAR databases, the
# eight business tables (empty) and the PostgreSQL logins of the sink and the Debezium source.
# For development and the Docker stack only; refuses APP_ENV=staging.
#   APP_ENV=docker bash scripts/init-db.sh
#   APP_ENV=development bash scripts/init-db.sh --allow-remote   # required for non-local hosts
# Safe to re-run: existing databases, tables and logins (with their passwords) are left as they are.
# Admins need: SQL Server CREATE DATABASE; PostgreSQL CREATEDB, and for new logins CREATEROLE and
# REPLICATION (or superuser).
# Then: scripts/check-ready.sh db, scripts/setup-db.sh, scripts/register-connectors.sh
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh

[ "$APP_ENV" != staging ] || { echo "init-db: staging already has its databases and tables; nothing is created there." >&2; exit 1; }
case "$MSSQL_HOST $PG_HOST" in
  "localhost localhost"|"127.0.0.1 127.0.0.1") ;;
  *) [ "${1:-}" = "--allow-remote" ] || { echo "init-db: $ENV_FILE points at remote databases; pass --allow-remote to create them there." >&2; exit 1; } ;;
esac
# The generated SQL Server scripts name the database themselves (USE [...]).
want=$(jq -r .mssql.db wajar/tables.json)
[ "$MSSQL_DB" = "$want" ] || { echo "init-db: MSSQL_DB must be $want (wajar/tables.json), not $MSSQL_DB." >&2; exit 1; }

if command -v sqlcmd >/dev/null; then SQLCMD=(sqlcmd)
else SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')"); fi
if command -v psql >/dev/null; then PSQL=(psql); else PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql); fi
export PGPASSWORD="$PG_PASSWORD"
ms() { "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -b "$@"; }
pg() { local db=$1; shift; "${PSQL[@]}" -X -q -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$db" -v ON_ERROR_STOP=1 "$@"; }

# Reach both servers before creating anything on either.
ms -Q "SET NOCOUNT ON; SELECT 1" >/dev/null
pg postgres -c "SELECT 1" >/dev/null

echo "== SQL Server ($MSSQL_HOST:$MSSQL_PORT/$MSSQL_DB)"
ms -i /dev/stdin < wajar/init/mssql-01-tables.sql
ms -d "$MSSQL_DB" -h -1 -W -Q "SET NOCOUNT ON; SELECT CONCAT(COUNT(*), ' of 8 tables') FROM sys.tables WHERE schema_id = SCHEMA_ID('dbo') AND name IN ($(jq -r '[.tables[].mssql | "'"'"'\(.)'"'"'"] | join(", ")' wajar/tables.json))"

echo "== PostgreSQL ($PG_HOST:$PG_PORT/$PG_DB)"
pg postgres -v db="$PG_DB" <<'SQL'
SELECT format('CREATE DATABASE %I', :'db') WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db') \gexec
SQL
pg "$PG_DB" -c "SET client_min_messages = warning" -f - < wajar/init/postgres-01-tables.sql
pg "$PG_DB" -tA -c "SELECT count(*) || ' of 8 tables' FROM pg_tables WHERE schemaname = 'public' AND tablename IN ($(jq -r '[.tables[].pg | "'"'"'\(.)'"'"'"] | join(", ")' wajar/tables.json))"

# Logins belong to the whole server and may be in use elsewhere: create only, never change.
new_login() { # name, password, options
  pg "$PG_DB" -tA -v name="$1" -v pw="$2" -v opts="$3" <<'SQL'
SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'name') AS found \gset
\if :found
  \echo login :name: exists, left as it is
\else
  CREATE ROLE :"name" LOGIN :opts PASSWORD :'pw';
  \echo login :name: created
\endif
SQL
}
new_login "$PG_SINK_USER" "$PG_SINK_PASSWORD" ""
new_login "$PG_USER" "$PG_USER_PASSWORD" "REPLICATION"
echo "Done. Next: scripts/check-ready.sh db, scripts/setup-db.sh, scripts/register-connectors.sh"

#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/.."
. scripts/env.sh
check_sink_logins
# Hosts, ports and logins come from .env.$APP_ENV via scripts/env.sh (MSSQL_HOST, PG_HOST,
# MSSQL_ADMIN_USER, PG_ADMIN_USER, *_SINK_USER ...). Run from a machine that can
# reach the databases; the admins must be able to enable CDC and create logins.
# debezium_replication gets PG_USER_PASSWORD when it is the source login (PG_USER).

# sqlcmd: use a local install, else borrow the one in the local sqlserver container.
if command -v sqlcmd >/dev/null; then
  SQLCMD=(sqlcmd)
else
  SQLCMD=(docker exec -i "$MSSQL_CONTAINER" "$(docker exec "$MSSQL_CONTAINER" sh -c 'ls /opt/mssql-tools18/bin/sqlcmd 2>/dev/null || ls /opt/mssql-tools/bin/sqlcmd')")
fi
run_mssql() {
  "${SQLCMD[@]}" -S "$MSSQL_HOST,$MSSQL_PORT" -U "$MSSQL_ADMIN_USER" -P "$MSSQL_PASSWORD" -C -I -b "${@:2}" -i /dev/stdin < "$1"
}

# psql: use a local install, else the one in the local postgres container.
if command -v psql >/dev/null; then
  PSQL=(psql)
else
  PSQL=(docker exec -i -e PGPASSWORD "$PG_CONTAINER" psql)
fi
export PGPASSWORD="$PG_PASSWORD"
run_pg() {
  "${PSQL[@]}" -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 "${@:2}" < "$1"
}

# Scripts 01, 02, 03 and 05 of each side, from SQL_DIR (sql/ for the POC, wajar/sql for WAJAR,
# picked by CDC_PROFILE). 00 (readiness) is run by scripts/check-ready.sh. 04 (relax FKs) runs
# only with RELAX_FK=true: with one sink per table a child row can reach the target before its
# parent, and an enforced FK then fails that sink's task (restart it once the parent is there).
STEPS='0[1235]'; [ "$RELAX_FK" = true ] && STEPS='0[12345]'
echo "RELAX_FK=$RELAX_FK: running scripts $STEPS"
echo "== SQL Server ($MSSQL_HOST:$MSSQL_PORT) [$SQL_DIR]"
for f in "$SQL_DIR"/mssql-$STEPS-*.sql; do
  echo "-- $f"
  run_mssql "$f" -v SINK_USER="$MSSQL_SINK_USER" SINK_PW="$MSSQL_SINK_PASSWORD"
done

echo "== PostgreSQL ($PG_HOST:$PG_PORT/$PG_DB) [$SQL_DIR]"
PG_VARS=(-v sink_user="$PG_SINK_USER" -v sink_pw="$PG_SINK_PASSWORD")
# debezium_replication gets PG_USER_PASSWORD only when it is the source login; otherwise
# the source logs in as $PG_USER and the role's password is left alone.
[ "$PG_USER" = debezium_replication ] && PG_VARS+=(-v pw="$PG_USER_PASSWORD")
for f in "$SQL_DIR"/postgres-$STEPS-*.sql; do
  echo "-- $f"
  run_pg "$f" "${PG_VARS[@]}"
done

echo "Done."

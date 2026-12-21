# WAJAR outbox/inbox flow

Replaces the `db_login` loop filter and the control columns of the WAJAR flow with triggers and new
tables. **No column of a business table is added, dropped or changed.** Covers the eight tables of
`wajar/tables.json`.

```
app write ─► AFTER trigger ─► wajar_sync.out_<table> ─► Debezium (outbox only) ─► Kafka
                                                                                    │
business table ◄─ inbox trigger (last-writer-wins) ◄─ wajar_sync.in_<table> ◄─ JDBC sink (other side)
```

| Problem | Old flow | Outbox/inbox |
| --- | --- | --- |
| Loopback | `db_login` column + ksqlDB filter | Rows applied by the inbox trigger write no outbox row (SQL Server: `TRIGGER_NESTLEVEL`; PostgreSQL: transaction-local `wajar_sync.applying`). No ksqlDB. |
| Last-writer-wins | `ldate` / `luser` columns added on SQL Server, `INSTEAD OF` trigger | `wajar_sync.row_meta` (time in epoch ms UTC + origin per row). Equal times: PostgreSQL wins on both sides. `cdc_ts` is always at least `last_ts + 1` for a row, so several changes within one millisecond keep their order. |
| Redelivery by Kafka Connect | — | Inbox key = `cdc_seq` of the other side's outbox: an upsert of an applied row is not applied again. After the inbox row is cleaned up, `row_meta` (never cleaned) marks it `skipped`. |
| Deletes carry the sync key | `REPLICA IDENTITY FULL` | The trigger copies the key from the deleted row |
| Sink writes PostgreSQL identity keys | identity `ALWAYS` → `BY DEFAULT` | `OVERRIDING SYSTEM VALUE` in the inbox trigger |
| Rows PostgreSQL would reject (`to_pg_checks`) | ksqlDB routes them to a DLQ topic | Inbox error (see below) |
| Child before parent (foreign keys) | Disable FKs (script 04) or the sink fails | Inbox error, retried every minute |
| Sink rights | DML + `ALTER` on business tables | `SELECT, INSERT, UPDATE` on the inbox tables only (triggers run as owner) |
| Dedicated sink login | Required (loop filter) | Not needed for loop prevention |
| SQL Server apps | `SCOPE_IDENTITY()` broken by `INSTEAD OF` | `AFTER` trigger: `SCOPE_IDENTITY()` works |

New objects, schema `wajar_sync` on both sides: `out_<table>`, `in_<table>`, `row_meta`,
`inbox_errors`, `retry_errors`, `cleanup`. Schedules: SQL Server Agent jobs `wajar_sync_cleanup_<db>`
(hourly) and `wajar_sync_retry_<db>` (every minute); on PostgreSQL pg_cron when installed, otherwise
cron (`SELECT wajar_sync.cleanup()` hourly, `SELECT wajar_sync.retry_errors()` every minute).
Retention: 4320 minutes (3 days), the same as the SQL Server CDC cleanup job. Still changed outside
the columns: one `AFTER` trigger per business table, and PostgreSQL identity sequences moved to
1,000,000,000 (sequences, not columns).

## What a trigger does not send

- Changes made by the inbox trigger (replicated rows).
- Rows whose sync key is NULL (e.g. `users` without `npp`): they cannot be synced, and an
  application's write must never fail because of the outbox.
- Updates that change no synced column (e.g. only `users.email`, or only `flag_status`).
- `ref_pegawai` deletes (`to_mssql_deletes: false`).

`users` rows new on PostgreSQL are not created on SQL Server (`to_mssql_inserts: false` in
`tables.json`, pending a decision): the SQL Server inbox marks them error 50011. After enabling it,
regenerate, re-run the setup and retry them. An update of `ref_pegawai.nama` reaches `users`; if
`npp` matches more than one `users` row the change is an error (50010) instead of updating them all.

## Errors

A change the business table rejects (value too long, out of range, NULL key, constraint) never stops
the sink. Inbox columns are wider than the business columns, so the sink's insert always succeeds;
the inbox trigger then applies the change inside a savepoint (SQL Server) or an `EXCEPTION` block
(PostgreSQL). On failure it rolls back that change only and marks the inbox row:

```sql
SELECT * FROM wajar_sync.inbox_errors;          -- table, cdc_seq, sync_key, cdc_attempts, cdc_error
-- fix the cause, or the inbox row itself, then retry:
UPDATE wajar_sync.in_<table> SET cdc_result = NULL WHERE cdc_result = 'error';
-- or: EXEC wajar_sync.retry_errors @fk_only = 0;   /   SELECT wajar_sync.retry_errors(fk_only => false);
```

Foreign-key errors (SQL Server Msg 547, PostgreSQL 23503: a child before its parent, or a parent
deleted before its children) are retried automatically every minute, up to 60 attempts; other errors
wait for a fix. A retry still goes through last-writer-wins (an older change is `skipped`) and writes
no outbox row. Rows in error are kept by the retention cleanup. Only an error that dooms the whole
SQL Server transaction is raised; the sink then fails that batch and retries it.

## Readiness check

Run before setup on the client's servers; read-only, generated with the rest from `tables.json`.
Look for WRONG, MISSING, BLOCKS, RESTART and REVIEW.

```bash
sqlcmd -S <host>,<port> -U <admin> -C -I -d diansipinter -i wajar/outbox/sql/mssql-00-readiness.sql -W -s "|"
psql -h <host> -p <port> -U <admin> -d smartcorpu_wajar_db -f wajar/outbox/sql/postgres-00-readiness.sql
```

Checked: server (version, edition, `wal_level`, free slots, SQL Server Agent, time zone), mapped columns
(an outbox column is declared from `tables.json`: a longer or other-typed business column makes
application writes fail once the trigger is on), NOT NULL columns outside the mapping, sync keys
(unique, identity, SQL Server's IDENTITY counter below the PostgreSQL range), existing triggers (the
old flow's are WRONG), names the flow creates, and the setup login's rights.

## Run locally

```bash
docker compose --env-file .env.local up -d --build sqlserver postgres kafka kafka-connect
export CDC_PROFILE=wajar MSSQL_DB=diansipinter PG_DB=smartcorpu_wajar_db
python3 scripts/gen-outbox.py                       # regenerate (all tables; or e.g. pemb prog)
bash scripts/setup-outbox.sh --fixtures             # --fixtures: local test tables and roles first
bash scripts/register-connectors.sh wajar/outbox/configs/source/*.json wajar/outbox/configs/sink/*.json
.venv/bin/python tests/test_outbox.py               # O-01 … O-22
```

Do not run the old WAJAR connectors and triggers on the same tables at the same time.

## Open decisions

- `users`: may PostgreSQL create `users` rows, or only change `nama`? Is `npp` unique in `users`?
- `map_wajar_kursus_enroll.id_legacy` and `trans_wajar_pembelajaran_migrasi.id_pembelajaran_migrasi`
  are not identity columns: rows new on PostgreSQL need the application to set them, at or above
  1,000,000,000 so they do not collide with SQL Server's keys. Today any value is copied as is.

## Known limits

- Do not reset `cdc_seq` or recreate an outbox without emptying the matching inbox on the other side: a
  reused number looks like a redelivery and the new change is not applied.
- Clocks: last-writer-wins compares the two servers' clocks; keep both on NTP.
- Every application write gets one extra insert (outbox) and one upsert (`row_meta`).
- If a business table gains a column, regenerate and re-run the setup (outbox, inbox, triggers).
- Connector downtime longer than the retention loses changes, as with CDC today.
- Changing `users.npp` is sent as a delete of the old `npp` and an insert of the new one.

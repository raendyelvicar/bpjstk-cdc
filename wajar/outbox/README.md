# WAJAR outbox/inbox flow

Two-way sync of the eight tables in `wajar/tables.json` between SQL Server (`diansipinter`) and
PostgreSQL (`smartcorpu_wajar_db`), using triggers, Debezium and Kafka. **No column of a business
table is added, dropped or changed.** ksqlDB is not used.

## How it works

```
app write ─► AFTER trigger ─► wajar_sync.out_<table> ─► Debezium (outbox only) ─► Kafka
                                                                                    │
business table ◄─ inbox trigger (last-writer-wins) ◄─ wajar_sync.in_<table> ◄─ JDBC sink (other side)
```

The same path runs in both directions.

| Concern | How it is handled |
| --- | --- |
| Loopback | A change applied by the inbox trigger writes no outbox row (SQL Server: `TRIGGER_NESTLEVEL`; PostgreSQL: transaction-local `wajar_sync.applying`), so it is never sent back. |
| Conflicts | Last writer wins. `wajar_sync.row_meta` keeps the time (epoch ms, UTC) and origin of the last change per row. On equal times PostgreSQL wins, on both sides. |
| Several changes in one millisecond | `cdc_ts` is always at least `last_ts + 1` for a row, so each change is newer than the one before and all are applied. |
| Redelivery by Kafka Connect | The inbox key is `cdc_seq` of the other side's outbox: an upsert of a finished row does not apply it again. Once that inbox row is cleaned up, `row_meta` marks the change `skipped`. |
| Deletes | The trigger copies the sync key from the deleted row into an outbox row with `cdc_op = 'D'`. `REPLICA IDENTITY` stays `DEFAULT`. |
| Child before parent (foreign keys) | Inbox error, retried every minute. Foreign keys stay on. |
| PostgreSQL identity keys | Stay `GENERATED ALWAYS`; the inbox trigger uses `OVERRIDING SYSTEM VALUE`. |
| SQL Server applications | The triggers are `AFTER` triggers, so `SCOPE_IDENTITY()` still works. |

## Tables

| Short name | SQL Server (`dbo`) | PostgreSQL (`public`) | Sync key |
| --- | --- | --- | --- |
| `prog` | `Wajar_RefProgPembelajaran` | `wajar_ref_prog_pembelajaran` | `KdProgPembelajaran` / `kd_prog_pembelajaran` |
| `jns_eviden` | `Wajar_RefJnsEviden` | `ref_wajar_jenis_eviden` | `KdJnsEviden` / `kode_jenis_eviden` |
| `pemb` | `Wajar_Pembelajaran` | `trans_wajar_pembelajaran` | `IDPembelajaran` / `id_pembelajaran` |
| `pemb_tgl` | `Wajar_Pembelajaran_Tgl` | `trans_wajar_pembelajaran_tanggal` | `IDPembelajaranTgl` / `id_pembelajaran_tanggal` |
| `pemb_eviden` | `Wajar_Pembelajaran_Eviden` | `trans_wajar_pembelajaran_eviden` | `IDPembelajaranEviden` / `id_pembelajaran_eviden` |
| `pemb_migrasi` | `Wajar_Pembelajaran_Migrasi` | `trans_wajar_pembelajaran_migrasi` | `IDPembelajaranMigrasi` / `id_pembelajaran_migrasi` |
| `kursus_enroll` | `kursusenrollwajar` | `map_wajar_kursus_enroll` | `id` / `id_legacy` |
| `pegawai` | `users` | `ref_pegawai` | `npp` / `npp` |

Not sent:

- Rows whose sync key is NULL (e.g. `users` without `npp`): they cannot be synced, and an
  application's write must never fail because of the outbox.
- Updates that change no synced column (e.g. only `users.email`, or only `flag_status`).
- `ref_pegawai` deletes (`to_mssql_deletes: false`).
- `TRUNCATE`, which does not run the triggers. Do not use it on the business tables.

`users` / `ref_pegawai` is limited: rows new on PostgreSQL are not created on SQL Server
(`to_mssql_inserts: false`, pending a decision), and the SQL Server inbox marks them error 50011. After
enabling it, regenerate, re-run the setup and retry them. An update of `ref_pegawai.nama` reaches
`users`; if `npp` matches more than one `users` row, the change is an error (50010) instead of updating
them all.

## What the setup creates

In schema `wajar_sync`, on both databases:

| Object | Purpose |
| --- | --- |
| `out_<table>` (8) | Outbox: one row per local change. The only tables Debezium reads. |
| `in_<table>` (8) | Inbox: changes from the other side, with `cdc_result`, `cdc_error` and `cdc_attempts`. |
| `row_meta` | Last change per row. Never cleaned up. |
| `heartbeat` (PostgreSQL only) | One row, updated every minute by the source connector so its replication slot keeps moving. |
| `inbox_errors` | View over the errors of all eight inboxes. |
| `schema_drift` | View: business tables and outboxes that no longer match `tables.json` (see Schema changes). |
| `ddl_log`, `settings` | Log of `ALTER` / `DROP` / rename of the business tables, and the guard's mode. |
| `fit_column`, `drop_old_capture_instances` (SQL Server) | Used by the setup and `scripts/migrate.sh`. |
| `retry_errors`, `cleanup` | Run on a schedule, see below. |

Outside that schema:

- One `AFTER` trigger per business table: `tr_<table>_wajar_ob` on SQL Server, `zz_wajar_ob` on
  PostgreSQL.
- The identity sequences of `prog`, `pemb`, `pemb_tgl` and `pemb_eviden` on PostgreSQL move to
  1,000,000,000, so new keys do not collide with SQL Server's. This changes sequences, not columns.
- SQL Server: CDC enabled on the database and on the outbox tables only; two Agent jobs; the sink login;
  the database DDL trigger `wajar_sync_ddl_guard`.
- PostgreSQL: the event triggers `wajar_sync_ddl_guard` and `wajar_sync_ddl_guard_drop`, only when the setup
  runs as a superuser (otherwise a NOTICE says so, and `schema_drift` is the only check).
- PostgreSQL: publication `wajar_ob_publication` (outbox tables and heartbeat only) and role `debezium_replication`.
  Debezium creates the slot `wajar_ob_slot` when the source first starts.

Kafka Connect runs 18 connectors:

| Connector | Reads | Writes |
| --- | --- | --- |
| `wajar-ob-mssql-source` | SQL Server outboxes | `mssql-wajar-ob.diansipinter.wajar_sync.out_<SQL Server table>` |
| `wajar-ob-postgres-source` | PostgreSQL outboxes | `pg-wajar-ob.wajar_sync.out_<PostgreSQL table>` |
| `wajar-ob-to-pg-<short>` (8) | `mssql-wajar-ob.*` | PostgreSQL inbox |
| `wajar-ob-to-mssql-<short>` (8) | `pg-wajar-ob.*` | SQL Server inbox |

In connector names `_` in the short name becomes `-`, e.g. `wajar-ob-to-pg-pemb-tgl`. A record
that Kafka Connect cannot read or transform goes to `dlq.wajar-ob.to-pg.<table>` or
`dlq.wajar-ob.to-mssql.<table>`; these are normally empty. A record that the database refuses to store in
the inbox does not go there: it stops that sink (see Errors). The heartbeat also writes to
`__debezium-heartbeat.pg-wajar-ob`; if the cluster does not create topics by itself, create it too.

Accounts:

| Account | Rights | Created by |
| --- | --- | --- |
| Setup | SQL Server: sysadmin. PostgreSQL: owner of the business tables, or superuser | DBA |
| Source, SQL Server | Read the outbox tables and the `cdc` schema, `VIEW DATABASE STATE` | DBA (`MSSQL_USER`; defaults to the admin login) |
| Source, PostgreSQL | `debezium_replication`: replication, read the outbox tables | Setup, with `PG_USER_PASSWORD` when it is `PG_USER`. When the SQL file is run by hand, set the password yourself |
| Sink, SQL Server | `SELECT, INSERT, UPDATE` on the inbox tables | Setup |
| Sink, PostgreSQL | `SELECT, INSERT, UPDATE` on the inbox tables | DBA creates the role, the setup grants the rights |

The sinks need no rights on the business tables: the inbox triggers run as their owner.
Use dedicated sink logins; the scripts warn when a sink uses the admin login.

## Install

All SQL and connector files here are generated from `wajar/tables.json`. Do not edit them by hand.

**Docker stack on this machine** (`init-db.sh` creates the databases, tables and logins). `.env.docker` needs
`MSSQL_PASSWORD`, `PG_PASSWORD`, `MSSQL_DB=diansipinter` and `PG_DB=smartcorpu_wajar_db`. Close any SSH tunnel on the same ports first.

```bash
export APP_ENV=docker
docker compose --env-file .env.docker up -d --build sqlserver postgres kafka kafka-connect
python3 scripts/gen-outbox.py                       # only after changing tables.json or the generator
bash scripts/init-db.sh
bash scripts/setup-db.sh
bash scripts/register-connectors.sh
.venv/bin/python tests/test_outbox.py
```

**A server:** `local` (VPS, the default), `development` or `staging`, with settings in `.env.<name>` (see
`.env.example`; not committed). If the old flow (`db_login` columns, ksqlDB loop filter)
is installed there, remove its connectors and triggers first: the setup refuses while they exist.

**Development only, once:** `APP_ENV=development bash scripts/init-db.sh --allow-remote` creates both databases,
the eight empty business tables and the PostgreSQL logins where they are missing. The tables follow the
mapping document, not a dump of the client's databases. The script refuses staging.

1. Run the readiness check below and fix what it reports.
2. Create the accounts marked DBA above.
3. Install the objects, then register the connectors:

```bash
export APP_ENV=<name>
bash scripts/setup-db.sh
bash scripts/register-connectors.sh --dry-run
bash scripts/register-connectors.sh
```

4. Without pg_cron, schedule the two PostgreSQL jobs (see Retention and schedules).

**Update:** re-run `scripts/setup-db.sh`. It is safe to re-run and keeps the data in the outboxes and
inboxes. Register the connectors again only if their configs changed, after the setup. Do it at a quiet time: each
PostgreSQL trigger is dropped and created again, and a write in between would not be recorded. After a change
of `tables.json`, use `scripts/migrate.sh` instead (see Schema changes).

### Readiness check

Read-only. `bash scripts/check-ready.sh db` runs both files, or run them by hand. Look for WRONG, MISSING, BLOCKS, RESTART and REVIEW.

```bash
sqlcmd -S <host>,<port> -U <admin> -C -I -d diansipinter -i wajar/outbox/sql/mssql-00-readiness.sql -W -s "|"
psql -h <host> -p <port> -U <admin> -d smartcorpu_wajar_db -f wajar/outbox/sql/postgres-00-readiness.sql
```

It checks:

- The server: version, edition, `wal_level`, free slots, SQL Server Agent, time zone.
- The mapped columns. The most important check: outbox columns are declared from `tables.json`, so a
  business column that is longer or has another type makes application writes fail once the trigger is on.
- NOT NULL columns outside the mapping.
- Sync keys: unique, identity, and SQL Server's IDENTITY counter below the PostgreSQL range.
- Existing triggers (the old flow's are WRONG) and the names the setup creates.
- The rights of the setup login.

## Schema changes

Kafka and Debezium carry a new column only as far as the outbox: the outbox and inbox are declared from
`tables.json`, the triggers list their columns, and the sinks only pass the columns of their include list.
A change of a business table therefore goes through `tables.json`.

**Detect.** `SELECT * FROM wajar_sync.schema_drift;` on each side lists only what needs attention:

| `status` | Meaning |
| --- | --- |
| `MISSING TABLE`, `MISSING COLUMN` | A mapped table or column is gone or renamed: application writes fail (the trigger names it) |
| `TYPE DIFFERS`, `LONGER` | The business column no longer fits the outbox column: longer values make application writes fail |
| `OUTBOX OUTDATED` | `tables.json` changed, the migration has not run |
| `CDC OUTDATED` (SQL Server) | The outbox changed, its newest capture instance does not have the change |
| `UNMAPPED` | A business column that is not synced. Information only |

`ALTER TABLE`, `DROP TABLE` and renames of the eight business tables are also written to
`wajar_sync.ddl_log` (who, when, the command). To refuse them until the mapping is updated:

```sql
UPDATE wajar_sync.settings SET value = 'block' WHERE name = 'ddl_guard';   -- back: 'log'
```

In block mode SQL Server still logs the attempt (`blocked = 1`); PostgreSQL only reports the error to whoever
ran it. On PostgreSQL this needs the event triggers, so a setup run as superuser.

**Migrate.** For a column added to the mapping, or a synced column made longer:

1. Change the business tables, then `wajar/tables.json`.
2. `python3 scripts/gen-outbox.py`, then `bash scripts/check-ready.sh db`.
3. `bash scripts/migrate.sh`. It pauses the sinks (a sink still on the old include list would drop the new
   column's values), runs `setup-db.sh`, registers the connectors, resumes the sinks, restarts any failed
   task, and shows `schema_drift`. The setup adds or widens the `out_` / `in_` columns and re-creates the
   triggers; on SQL Server it enables a new CDC capture instance (`wajar_sync_out_<table>_<time>`) for each
   outbox whose columns changed, and Debezium switches to it by itself.
4. Once a change made after the migration has reached the other side, `bash scripts/migrate.sh
   --drop-old-capture`. SQL Server keeps at most two capture instances per table: until the old one is
   dropped, a second migration of the same table stops with an error that says so.

A column removed from the mapping stays in `out_` / `in_`, nullable and no longer filled; nothing is
dropped. A renamed column is a removal plus an addition. Changing a key column or a column's type
category (e.g. `int` to `varchar`) is not covered: plan it as a new setup of that table.

## Errors

A change the business table rejects (value too long, out of range, NULL key, constraint) does not stop
the sink. Inbox columns are wider than the business columns, so the change is stored first and applied
second. If applying it fails, only that change is rolled back and its inbox row is marked.

| `cdc_result` | Meaning |
| --- | --- |
| `applied` | Written to the business table |
| `skipped` | Not newer than the row's last change |
| `error` | Rejected; the reason is in `cdc_error` |
| NULL | Not processed yet |

```sql
SELECT * FROM wajar_sync.inbox_errors;
-- fix the cause, or the inbox row itself, then retry:
UPDATE wajar_sync.in_<table> SET cdc_result = NULL WHERE cdc_result = 'error';
-- or all tables: EXEC wajar_sync.retry_errors @fk_only = 0;   /   SELECT wajar_sync.retry_errors(fk_only => false);
```

Foreign-key errors (SQL Server Msg 547, PostgreSQL 23503: a child before its parent, or a parent deleted
before its children) are retried every minute, up to 60 attempts. Other errors wait for a fix. A retry
still goes through last-writer-wins and writes no outbox row. An error that dooms the whole SQL Server
transaction is raised instead; the sink then fails that batch and retries it.

If the inbox itself refuses a record (missing column or right, value longer than the inbox column), the
sink's task goes to `FAILED` and the other tables go on. The reason is in the task's trace. Fix the cause,
then restart the task; it continues where it stopped, without losing changes:

```bash
curl -s $CONNECT_URL/connectors/<name>/status | jq -r '.tasks[].trace'
curl -X POST "$CONNECT_URL/connectors/<name>/restart?includeTasks=true&onlyFailed=true"
```

## Retention and schedules

| Job | Every | SQL Server Agent | PostgreSQL |
| --- | --- | --- | --- |
| Cleanup | hour | `wajar_sync_cleanup_diansipinter` | `SELECT wajar_sync.cleanup()` |
| Retry foreign-key errors | minute | `wajar_sync_retry_diansipinter` | `SELECT wajar_sync.retry_errors()` |

On PostgreSQL the setup schedules both when pg_cron is installed. Otherwise schedule them with cron on a
host that reaches the database.

Cleanup deletes rows older than 4320 minutes (3 days, the default retention of SQL Server CDC):

- Outbox rows by `cdc_ts`, whatever their `cdc_op`.
- Inbox rows by `cdc_received`, only when `applied` or `skipped`. Errors and unprocessed rows are kept.

It never touches a business table or `row_meta`, and its deletes are not replicated
(`skipped.operations` on the sources). A row with `cdc_op = 'D'` therefore always means that a business
row was deleted: here if it is in the outbox, on the other side if it is in the inbox. That history is
also gone after 3 days; copy the rows elsewhere if an audit needs them.

## Tests

`tests/test_outbox.py` runs O-01 to O-25 end to end: both directions on every table, conflicts, loopback,
deletes, errors and retries, retention, several changes in one millisecond, redelivery, the heartbeat, the
DDL guard and a migration (O-25 adds a column to `prog` on both sides and removes it again). Pass test
names to run only those, e.g. `tests/test_outbox.py O-21`.

It writes test rows and deletes them at the end, and also deletes **all** inbox rows in error. It refuses
hosts other than localhost unless `--allow-remote` is given. An SSH tunnel to a server looks like
localhost, and `APP_ENV=local` (the default) is such a server: set `APP_ENV=docker` for the Docker stack.

## Open decisions

- `users`: may PostgreSQL create `users` rows, or only change `nama`? Is `npp` unique in `users`?
- `map_wajar_kursus_enroll.id_legacy` and `trans_wajar_pembelajaran_migrasi.id_pembelajaran_migrasi`
  are not identity columns: rows new on PostgreSQL need the application to set them, at or above
  1,000,000,000 so they do not collide with SQL Server's keys. Today any value is copied as is.

## Known limits

- Do not reset `cdc_seq` or recreate an outbox without emptying the matching inbox on the other side: a
  reused number looks like a redelivery, and the new change is not applied. This includes removing
  `wajar_sync` on one database only and installing it again.
- Last-writer-wins compares the two servers' clocks; keep both on NTP.
- Every application write gets one extra insert (outbox) and one upsert (`row_meta`).
- A business table change reaches the other side only after `tables.json` and `scripts/migrate.sh` (see
  Schema changes); until then `schema_drift` shows it. Columns are never dropped from `out_` / `in_`.
- While the PostgreSQL source is stopped or failed, its slot keeps all WAL of the server and can fill the
  disk. Monitor `pg_replication_slots`, or set `max_slot_wal_keep_size`. When you remove the connector for
  good, also drop the slot: `SELECT pg_drop_replication_slot('wajar_ob_slot');`.
- A source connector that is down longer than the retention loses changes.
- Changing `users.npp` on SQL Server is sent as a delete of the old `npp` and an insert of the new one.
  On PostgreSQL, changing a sync key is refused.
- A scheduled job that archives (deletes) old business rows counts as real deletes and is replicated.

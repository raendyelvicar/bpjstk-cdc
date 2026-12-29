# BPJS TK WAJAR CDC: SQL Server ⇄ PostgreSQL

Two-way sync of the eight WAJAR tables between SQL Server and PostgreSQL, with triggers, Debezium and
Kafka. No column of a business table is added, dropped or changed.

**How it works, installation, readiness check, errors, retention and limits:
[wajar/outbox/README.md](wajar/outbox/README.md).** This page covers the settings, the Docker stack and
the project layout.

## Prerequisites

- `bash`, `curl` and `jq` (on macOS: `brew install jq`).
- `psql` and `sqlcmd`. Without them, the scripts use the copies inside the Docker stack's containers.
- Python 3.9+ for the generator and the tests.
- For the Docker stack: Docker with Compose v2 and 6–8 GB of RAM. On Apple Silicon the SQL Server image
  runs as `linux/amd64`; turn on Rosetta emulation in Docker Desktop.

## Environments

Settings live in one file per environment, picked with `APP_ENV`:

| `APP_ENV` | File | Target |
| --- | --- | --- |
| `local` (default) | `.env.local` | Personal VPS, through an SSH tunnel |
| `development` | `.env.development` | Kodehive servers |
| `staging` | `.env.staging` | Client's servers |

> `local` is a remote server that looks like localhost. Without `APP_ENV`, every script and test here
> works on it.

[.env.example](.env.example) lists the settings and their defaults; all other `.env*` files are
git-ignored. A variable set in the shell wins over the file, and `ENV_FILE=<file>` selects another file.

- **Hosts.** `MSSQL_HOST` / `PG_HOST` are the databases as this machine reaches them. The Connect worker
  uses the same values unless you set `CONNECT_MSSQL_HOST` / `CONNECT_PG_HOST`.
- **Passwords.** [scripts/render-config.sh](scripts/render-config.sh) writes them into the connector
  configs, so anyone with access to the Connect REST API can read them. With `CONNECT_SECRETS=worker` they
  stay `${env:...}`, and the Connect worker must have them set.
- **Preview** what would be sent, with passwords masked: `bash scripts/register-connectors.sh --dry-run`.

## Docker stack on this machine

For tests; not one of the three environments. Create `.env.docker`:

```dotenv
MSSQL_PASSWORD=YourStr0ng!Passw0rd
PG_PASSWORD=postgres_password
MSSQL_DB=diansipinter
PG_DB=smartcorpu_wajar_db
```

The SQL Server password must meet its complexity rules. Close any SSH tunnel on ports 1433, 5432 and 8083
first.

```bash
export APP_ENV=docker
docker compose --env-file .env.docker up -d --build
curl -s localhost:8083/ | jq .          # Connect returns its version once it is ready
bash scripts/init-db.sh                 # databases, empty business tables, logins
bash scripts/setup-db.sh                # outbox and inbox
bash scripts/register-connectors.sh
```

| Service | URL / port | Purpose |
| --- | --- | --- |
| `sqlserver` | `localhost:1433` | SQL Server 2019 (Agent enabled) |
| `postgres` | `localhost:5432` | PostgreSQL 18 (`wal_level=logical`) |
| `kafka` | `localhost:9092` | Kafka broker (KRaft, single node) |
| `kafka-connect` | http://localhost:8083 | Kafka Connect REST API with Debezium |
| `kafka-ui` | http://localhost:8080 | Topics and connectors |

Tests:

```bash
python3 -m venv .venv
.venv/bin/pip install psycopg2-binary pymssql requests
.venv/bin/python tests/test_outbox.py          # or selected tests: ... O-01 O-05
```

Stop with `docker compose --env-file .env.docker down`; add `-v` to delete all data too.

## Troubleshooting

- **SQL Server changes don't replicate.** CDC needs SQL Server Agent to be running.
- **A connector shows `FAILED`.** Read the error with `curl $CONNECT_URL/connectors/<name>/status`, then
  restart it with `curl -X POST "$CONNECT_URL/connectors/<name>/restart?includeTasks=true"`.
- **A change does not arrive.** Look in `wajar_sync.inbox_errors` on the receiving side, then check that
  the sink's task is not `FAILED`, then the `dlq.wajar-ob.*` topics (see [Errors](wajar/outbox/README.md#errors)).
- **You changed a connector config.** Run `register-connectors.sh` again, or pass just that file. It
  updates the connector in place and keeps its offsets.

## Project layout

```
wajar/tables.json     Tables and column mapping: the source for everything generated
wajar/outbox/         Generated SQL and connector configs, and the main README
wajar/init/           Generated business tables, for servers that do not have them
scripts/              env.sh (settings), init-db.sh, check-ready.sh, setup-db.sh,
                      register-connectors.sh, render-config.sh, gen-outbox.py (generator),
                      migrate.sh (after a change of tables.json)
tests/test_outbox.py  End-to-end tests
docker-compose.yaml   Docker stack; Dockerfile.connect adds the JDBC sink to Debezium Connect
```

The earlier POC (`bpjsk` tables) and the first WAJAR flow (`db_login`, ksqlDB) were removed. They are in
the git history, last in commit `6604a84`.

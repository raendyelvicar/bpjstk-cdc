#!/usr/bin/env python3
"""WAJAR active-active CDC tests, driven by wajar/tables.json.

    CDC_PROFILE=wajar python tests/test_wajar.py            # all tests
    python tests/test_wajar.py W-03 W-07                   # selected tests
    python tests/test_wajar.py --allow-remote               # required for non-local databases

Settings come from .env.$APP_ENV (or $ENV_FILE), like tests/test_cdc.py.
The tests insert, change and delete rows marked with luser/text values starting 'CDCT'
and keys of their own, then delete them. Run them on a simulation or staging copy only.

  W-01  insert SQL Server -> PostgreSQL, every table, every mapped column
  W-02  insert PostgreSQL -> SQL Server, every table
  W-03  update both ways, every table; ldate stamped by the trigger
  W-04  no loopback: no .to-* topic carries a change written by a sink login
  W-05  concurrent updates of one row on both sides converge to the same row
  W-06  time zone: SQL Server WIB datetime <-> PostgreSQL timestamptz, dates unchanged
  W-07  pre-check: a too long / NULL NPP goes to the DLQ, not to PostgreSQL
  W-08  key ranges: SQL Server identity stays below the PostgreSQL range
  W-09  deletes both ways (ref_pegawai deletes are not copied to users)
  W-10  every connector and ksqlDB query is RUNNING, DLQs hold only test rejects
"""
import datetime as dt
import json
import os
import random
import re
import sys
import time
import uuid

import psycopg2
import pymssql
import requests

try:
    from kafka import KafkaConsumer
except ImportError:
    KafkaConsumer = None

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_env(path=os.getenv("ENV_FILE", ".env." + os.getenv("APP_ENV", "local"))):
    if os.path.exists(path):
        for line in open(path):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


load_env()
M = json.load(open(os.path.join(ROOT, "wajar", "tables.json")))
T = {t["short"]: t for t in M["tables"]}
E = os.environ.get
if "--allow-remote" not in sys.argv and any(E(h, "localhost") not in ("localhost", "127.0.0.1") for h in ("MSSQL_HOST", "PG_HOST")):
    sys.exit("Refusing to write to non-local databases without --allow-remote.")

MS_SINK = E("MSSQL_SINK_USER", "cdc_sink").lower()
PG_SINK = E("PG_SINK_USER", "cdc_sink").lower()
CONNECT = E("CONNECT_URL", "http://localhost:8083")
KSQL = E("KSQLDB_URL", "http://localhost:8088")
CONNECT_AUTH = (E("CONNECT_USER"), E("CONNECT_PWD", "")) if E("CONNECT_USER") else None
KSQL_AUTH = (E("KSQLDB_USER"), E("KSQLDB_PASSWORD", "")) if E("KSQLDB_USER") else None
KAFKA = E("KAFKA_BOOTSTRAP", "localhost:9092")
WIB = dt.timezone(dt.timedelta(hours=7))
TIMEOUT = 60
RANGE = M["pg_key_range_start"]

ms_conn = pymssql.connect(server=E("MSSQL_HOST", "localhost"), port=int(E("MSSQL_PORT", "1433")),
                          user=E("MSSQL_ADMIN_USER", "sa"), password=E("MSSQL_PASSWORD"),
                          database=E("MSSQL_DB", M["mssql"]["db"]), autocommit=True)
pg_conn = psycopg2.connect(host=E("PG_HOST", "localhost"), port=int(E("PG_PORT", "5432")),
                           user=E("PG_ADMIN_USER", "postgres"), password=E("PG_PASSWORD"),
                           dbname=E("PG_DB", M["pg"]["db"]))
pg_conn.autocommit = True


def ms(sql, *args, fetch=True):
    c = ms_conn.cursor()
    c.execute(sql, args or None)
    return c.fetchall() if fetch and c.description else None


def pg(sql, *args, fetch=True):
    c = pg_conn.cursor()
    c.execute(sql, args or None)
    return c.fetchall() if fetch and c.description else None


def cols(t, side):
    i = 0 if side == "ms" else 1
    return [c[i] for c in t["columns"]]


def row(side, t, key):
    i = 0 if side == "ms" else 1
    names = cols(t, side)
    if side == "ms":
        r = ms(f"SELECT {', '.join('[' + n + ']' for n in names)} FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", key)
    else:
        r = pg(f"SELECT {', '.join(names)} FROM public.{t['pg']} WHERE {t['key'][1]} = %s", key)
    return dict(zip([c[1] for c in t["columns"]], r[0])) if r else None


def norm(v, side):
    """Comparable form: SQL Server datetimes are WIB wall clock, PostgreSQL ones are instants."""
    if isinstance(v, dt.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=WIB if side == "ms" else dt.timezone.utc)
        return v.astimezone(dt.timezone.utc)
    if isinstance(v, float):
        return round(v, 9)
    return v


def same(a, b):
    if isinstance(a, dt.datetime) and isinstance(b, dt.datetime):
        return abs((a - b).total_seconds()) <= 0.004  # datetime keeps 1/300 s
    return a == b


def diff(t, key, cols_only=None):
    a, b = row("ms", t, key), row("pg", t, key)
    if a is None or b is None:
        return f"row {key} on SQL Server: {a is not None}, on PostgreSQL: {b is not None}"
    out = [f"{k}: ms={a[k]!r} pg={b[k]!r}" for k in a if (cols_only is None or k in cols_only)
           and not same(norm(a[k], "ms"), norm(b[k], "pg"))]
    return "; ".join(out) or None


def wait(pred, what, timeout=TIMEOUT):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        last = pred()
        if last is None or last is True:
            return
        time.sleep(1)
    raise AssertionError(f"{what}: {last}")


def tag():
    return "CDCT" + uuid.uuid4().hex[:6]


def sample(t, side, parent=None):
    """Values for every mapped column except identity keys and the modified time."""
    vals = {}
    for c in t["columns"]:
        name = c[0] if side == "ms" else c[1]
        ty = c[2]
        if c[0] == t["key"][0]:
            if (side == "ms" and t["mssql_key_identity"]) or (side == "pg" and t["pg_key_identity"]):
                continue
            if ty.startswith(("varchar", "nvarchar")):
                vals[name] = "T" + uuid.uuid4().hex[:7]
            else:
                vals[name] = random.randint(RANGE + 1, RANGE + 10 ** 8) if side == "pg" else random.randint(10 ** 6, 10 ** 8)
            continue
        if c[0] == t["ts"][0]:
            continue
        if c[0].lower() == "idpembelajaran" and parent is not None:
            vals[name] = parent
            continue
        m = re.fullmatch(r"n?varchar\((\d+)\)", ty)
        if m:
            vals[name] = (tag() + "-" + name)[: min(int(m.group(1)), 40)]
        elif ty == "int":
            vals[name] = random.randint(1, 10 ** 6)
        elif ty == "tinyint":
            vals[name] = random.randint(1, 200)
        elif ty == "bool":
            vals[name] = random.choice([True, False])
        elif ty == "float":
            vals[name] = round(random.uniform(0, 100), 3)
        elif ty == "date":
            vals[name] = dt.date(2026, 12, 15)
        elif ty == "datetime":
            vals[name] = dt.datetime(2026, 12, 15, 10, 0, 0) if side == "ms" else dt.datetime(2026, 12, 15, 3, 0, 0, tzinfo=dt.timezone.utc)
    return vals


def insert(side, t, vals):
    names = list(vals)
    if side == "ms":
        ms(f"INSERT INTO dbo.[{t['mssql']}] ({', '.join('[' + n + ']' for n in names)}) VALUES ({', '.join(['%s'] * len(names))})",
           *vals.values(), fetch=False)
        if t["mssql_key_identity"]:
            return int(ms("SELECT @@IDENTITY")[0][0])  # SCOPE_IDENTITY() is NULL behind the INSTEAD OF trigger
        return vals[t["key"][0]]
    r = pg(f"INSERT INTO public.{t['pg']} ({', '.join(names)}) VALUES ({', '.join(['%s'] * len(names))}) RETURNING {t['key'][1]}",
           *vals.values())
    return r[0][0]


PARENTS = {}


def parent(side):
    """A Wajar_Pembelajaran row that exists on both sides, for child tables' IDPembelajaran."""
    if side not in PARENTS:
        t = T["pemb"]
        k = insert(side, t, sample(t, side))
        wait(lambda: diff(t, k), f"parent pembelajaran {k} replicated")
        PARENTS[side] = k
    return PARENTS[side]


CREATED = {}  # (short, side) -> key


def needs_parent(t):
    return any(c[0].lower() == "idpembelajaran" for c in t["columns"]) and t["short"] != "pemb"


def w01():
    for s, t in T.items():
        k = insert("ms", t, sample(t, "ms", parent("ms") if needs_parent(t) else None))
        CREATED[(s, "ms")] = k
    for s, t in T.items():
        wait(lambda: diff(t, CREATED[(s, "ms")]), f"{t['mssql']} -> {t['pg']}")
        assert row("pg", t, CREATED[(s, "ms")]) is not None


def w02():
    for s, t in T.items():
        k = insert("pg", t, sample(t, "pg", parent("pg") if needs_parent(t) else None))
        CREATED[(s, "pg")] = k
    for s, t in T.items():
        wait(lambda: diff(t, CREATED[(s, "pg")]), f"{t['pg']} -> {t['mssql']}")


def text_col(t):
    """A column to update: text if the table has one, else a number (never the key, LWW or parent columns)."""
    skip = (t["key"][0], t["ts"][0], t["usr"][0])
    cands = [c for c in t["columns"] if c[0] not in skip and c[0].lower() != "idpembelajaran"]
    for c in cands:
        if c[2].startswith(("varchar", "nvarchar")):
            return c
    for c in cands:
        if c[2] in ("int", "float", "tinyint"):
            return c
    raise AssertionError(f"{t['short']}: no column to update")


def new_value(c):
    if c[2].startswith(("varchar", "nvarchar")):
        return (tag() + "-upd")[:8 if "(8)" in c[2] else 40]
    return random.randint(1, 200) if c[2] == "tinyint" else random.randint(1, 10 ** 6)


def w03():
    for s, t in T.items():
        for side in ("ms", "pg"):
            k = CREATED[(s, side)]
            c = text_col(t)
            v = new_value(c)
            before = row(side, t, k)[t["ts"][1]]
            if side == "ms":
                ms(f"UPDATE dbo.[{t['mssql']}] SET [{c[0]}] = %s WHERE [{t['key'][0]}] = %s", v, k, fetch=False)
            else:
                pg(f"UPDATE public.{t['pg']} SET {c[1]} = %s WHERE {t['key'][1]} = %s", v, k, fetch=False)
            other = "pg" if side == "ms" else "ms"
            wait(lambda: None if row(other, t, k)[c[1]] == v else row(other, t, k)[c[1]], f"{t['short']} update {side} -> {other}")
            wait(lambda: diff(t, k), f"{t['short']} rows equal after update from {side}")
            after = row(side, t, k)[t["ts"][1]]
            assert after is not None and (before is None or norm(after, side) > norm(before, side)), \
                f"{t['short']}: {t['ts'][1]} not stamped by the trigger ({before} -> {after})"


def consume(topic, seconds=8):
    if KafkaConsumer is None:
        raise AssertionError("pip install kafka-python")
    c = KafkaConsumer(topic, bootstrap_servers=KAFKA, auto_offset_reset="earliest", enable_auto_commit=False,
                      consumer_timeout_ms=seconds * 1000, group_id=None)
    msgs = list(c)
    c.close()
    return msgs


def topics():
    ms_prefix = f"{M['mssql']['topic_prefix']}.{M['mssql']['db']}.dbo."
    pg_prefix = f"{M['pg']['topic_prefix']}.public."
    return ([ms_prefix + t["mssql"] + ".to-pg" for t in T.values()],
            [pg_prefix + t["pg"] + ".to-mssql" for t in T.values()])


def w04():
    to_pg, to_ms = topics()
    bad = []
    for topic, sink in [(x, MS_SINK) for x in to_pg] + [(x, PG_SINK) for x in to_ms]:
        for m in consume(topic, 4):
            try:
                after = json.loads(m.value)["payload"]["after"] or {}
            except Exception:
                continue
            if (after.get("db_login") or "").lower() == sink:
                bad.append(topic)
    assert not bad, f"sink writes leaked into: {sorted(set(bad))}"
    # On the target the sink login wrote the row; on the origin the test login did.
    t = T["pemb"]
    k = CREATED[("pemb", "ms")]
    o = ms(f"SELECT db_login FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k)[0][0]
    d = pg(f"SELECT db_login FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k)[0][0]
    assert o.lower() != MS_SINK and d.lower() == PG_SINK, f"db_login origin={o} target={d}"


def w05():
    t = T["pemb"]
    k = CREATED[("pemb", "ms")]
    for _ in range(3):
        ms(f"UPDATE dbo.[{t['mssql']}] SET Catatan = %s WHERE IDPembelajaran = %s", tag() + "-ms", k, fetch=False)
        pg(f"UPDATE public.{t['pg']} SET catatan = %s WHERE id_pembelajaran = %s", tag() + "-pg", k, fetch=False)
    wait(lambda: diff(t, k), "both sides converge after concurrent updates")
    time.sleep(10)
    assert diff(t, k) is None, f"diverged again: {diff(t, k)}"


def w06():
    t = T["pemb"]
    k = CREATED[("pemb", "ms")]
    ms(f"UPDATE dbo.[{t['mssql']}] SET FDate = '2026-12-15T10:00:00', TglMulai = '2026-12-15' WHERE IDPembelajaran = %s", k, fetch=False)
    want = dt.datetime(2026, 12, 15, 3, 0, tzinfo=dt.timezone.utc)
    wait(lambda: None if row("pg", t, k)["fdate"] == want else row("pg", t, k)["fdate"], "FDate 10:00 WIB arrives as 03:00 UTC")
    assert row("pg", t, k)["tanggal_mulai"] == dt.date(2026, 12, 15), "date shifted"
    k2 = CREATED[("pemb", "pg")]
    pg(f"UPDATE public.{t['pg']} SET fdate = '2026-12-16T01:30:00+00', tanggal_akhir = '2026-12-16' WHERE id_pembelajaran = %s", k2, fetch=False)
    want2 = dt.datetime(2026, 12, 16, 8, 30)
    wait(lambda: None if row("ms", t, k2)["fdate"] == want2 else row("ms", t, k2)["fdate"], "01:30 UTC arrives as 08:30 WIB")
    assert row("ms", t, k2)["tanggal_akhir"] == dt.date(2026, 12, 16), "date shifted"


def w07():
    t = T["pegawai"]
    long_npp = "T" + uuid.uuid4().hex[:9]  # 10 characters, target allows 8
    ms("INSERT INTO dbo.users (npp, nama, luser) VALUES (%s, %s, 'CDCT')", long_npp, tag(), fetch=False)
    ms("INSERT INTO dbo.users (npp, nama, luser) VALUES (NULL, %s, 'CDCT')", tag() + "-nullnpp", fetch=False)
    time.sleep(15)
    assert not pg("SELECT 1 FROM public.ref_pegawai WHERE npp = %s", long_npp[:8]), "too long NPP reached PostgreSQL"
    dlq_topic = f"{M['dlq_prefix']}.to-pg.{t['pg']}"
    found = [m for m in consume(dlq_topic) if long_npp in m.value.decode()]
    assert found, f"too long NPP not in {dlq_topic}"
    assert any('"npp":null' in m.value.decode().replace(" ", "") for m in consume(dlq_topic)), "NULL NPP not in the DLQ"
    ms("DELETE FROM dbo.users WHERE luser = 'CDCT' AND (npp = %s OR npp IS NULL)", long_npp, fetch=False)


def w08():
    for t in T.values():
        if t["mssql_key_identity"]:
            cur = ms(f"SELECT IDENT_CURRENT('dbo.{t['mssql']}')")[0][0]
            assert cur is None or cur < RANGE, f"{t['mssql']} identity at {cur}, inside PostgreSQL's range"
        if t["pg_key_identity"]:
            k = CREATED[(t["short"], "pg")]
            assert k >= RANGE, f"{t['pg']} generated {k}, below {RANGE}"


def w09():
    for s, t in reversed(list(T.items())):
        for side in ("ms", "pg"):
            k = CREATED.pop((s, side), None)
            if k is None:
                continue
            if side == "ms":
                ms(f"DELETE FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k, fetch=False)
            else:
                pg(f"DELETE FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k, fetch=False)
            if side == "pg" and not t["to_mssql_deletes"]:
                time.sleep(8)
                assert row("ms", t, k) is not None, f"{t['pg']} delete reached {t['mssql']}"
                ms(f"DELETE FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k, fetch=False)
            wait(lambda: None if row("ms", t, k) is None and row("pg", t, k) is None else "still there",
                 f"{t['short']} delete from {side}")
    for side, k in PARENTS.items():
        ms("DELETE FROM dbo.Wajar_Pembelajaran WHERE IDPembelajaran = %s", k, fetch=False)
        pg("DELETE FROM public.trans_wajar_pembelajaran WHERE id_pembelajaran = %s", k, fetch=False)


def w10():
    st = requests.get(f"{CONNECT}/connectors?expand=status", auth=CONNECT_AUTH, timeout=10).json()
    names = [n for n in st if n.startswith(M["name_prefix"] + "-")]
    assert len(names) == 2 + 2 * len(T), f"expected {2 + 2 * len(T)} connectors, found {len(names)}"
    bad = [n for n in names if st[n]["status"]["connector"]["state"] != "RUNNING"
           or any(x["state"] != "RUNNING" for x in st[n]["status"]["tasks"])]
    assert not bad, f"not RUNNING: {bad}"
    r = requests.post(f"{KSQL}/ksql", json={"ksql": "SHOW QUERIES;"}, auth=KSQL_AUTH, timeout=10).json()
    q = [x for x in r[0]["queries"] if x.get("state") == "RUNNING"]
    assert len(q) >= 2 * len(T), f"only {len(q)} ksqlDB queries RUNNING"


TESTS = [("W-01", w01), ("W-02", w02), ("W-03", w03), ("W-04", w04), ("W-05", w05), ("W-06", w06),
         ("W-07", w07), ("W-08", w08), ("W-09", w09), ("W-10", w10)]

if __name__ == "__main__":
    only = {a for a in sys.argv[1:] if a.startswith("W-")}
    failed = 0
    for name, fn in TESTS:
        if only and name not in only:
            continue
        t0 = time.time()
        try:
            fn()
            print(f"PASS {name} ({time.time() - t0:.0f}s)")
        except Exception as e:
            failed += 1
            print(f"FAIL {name}: {e}")
    sys.exit(1 if failed else 0)

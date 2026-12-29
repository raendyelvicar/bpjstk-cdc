#!/usr/bin/env python3
"""End-to-end tests of the WAJAR outbox/inbox prototype (Wajar_Pembelajaran <-> trans_wajar_pembelajaran).

    python tests/test_outbox.py                 # all tests, on the databases of .env.$APP_ENV
    python tests/test_outbox.py O-05            # selected tests

Needs scripts/setup-db.sh and the wajar-ob-* connectors (wajar/outbox/configs). Local databases
only unless --allow-remote. Test rows have an NPP starting with 'CDCO'; they are deleted at the end.

  O-01  insert SQL Server -> PostgreSQL, every synced column, WIB -> UTC, ldate/luser on PostgreSQL
  O-02  insert PostgreSQL -> SQL Server; key from PostgreSQL's range, SQL Server IDENTITY not moved
  O-03  update both ways
  O-04  no loopback: replicated changes write no outbox row, and nothing keeps bouncing
  O-05  conflict: the same row changed on both sides while the sinks are paused -> newest wins on both
  O-06  delete both ways
  O-07  business tables keep their columns (no column added or changed)
  O-08  SCOPE_IDENTITY() still returns the new key to SQL Server applications
  O-09  an update of a column that is not synced sends nothing
  O-10  retention: cleanup removes old outbox / inbox rows, and those deletes are not replicated
  O-11  every wajar-ob connector and task is RUNNING
  O-12  a change SQL Server rejects (tinyint overflow) is marked 'error' in the inbox; the sink goes on
  O-13  retry (cdc_result = NULL after fixing the row) applies it, without an echo
  O-14  the same on PostgreSQL (value too long), straight into the inbox
  O-15  retention keeps inbox rows in error
  O-16  every table: insert both ways (users: SQL Server -> PostgreSQL only), all synced columns
  O-17  users <-> ref_pegawai: email-only updates and rows without npp send nothing; nama both ways;
        new pegawai on PostgreSQL is not created in users (error, retryable); PostgreSQL deletes stay there
  O-18  foreign key: a child that arrives before its parent is an error, then applied by retry_errors
  O-19  to_pg_checks (NULL IDPembelajaran, NPP > 8) end as inbox errors; non-FK errors are not auto-retried
  O-20  a SQL Server update that changes no value sends nothing
  O-21  several changes of one row within the same millisecond all arrive, both ways
  O-22  a redelivered change is not applied twice: inbox row still there, and after its cleanup
  O-23  heartbeat: the PostgreSQL slot moves past WAL that has nothing to do with WAJAR
  O-24  drift guard: ALTER of a business table is logged and shown as UNMAPPED; refused in block mode
  O-25  migration (scripts/migrate.sh): a column added to the mapping syncs both ways after a new CDC capture
        instance; the old one is dropped; removed again the same way (changes the prog tables while it runs)
"""
import datetime as dt
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time

import psycopg2
import pymssql
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for line in open(os.getenv("ENV_FILE", os.path.join(ROOT, ".env." + os.getenv("APP_ENV", "local")))):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())
E = os.environ.get
M = json.load(open(os.path.join(ROOT, "wajar", "tables.json")))
T = next(t for t in M["tables"] if t["short"] == "pemb")
COLS = [c for c in T["columns"] if c[0] not in T["add_mssql"] and c[1] not in T["add_pg"]]
MK, PK = T["key"]
RANGE = M["pg_key_range_start"]
WIB = dt.timezone(dt.timedelta(hours=7))
CONNECT = E("CONNECT_URL", "http://localhost:8083")
AUTH = (E("CONNECT_USER"), E("CONNECT_PWD", "")) if E("CONNECT_USER") else None
SINKS = ["wajar-ob-to-pg-pemb", "wajar-ob-to-mssql-pemb"]
CONNECTORS = ["wajar-ob-mssql-source", "wajar-ob-postgres-source"] + SINKS
TIMEOUT = 60
if "--allow-remote" not in sys.argv and any(E(h, "localhost") not in ("localhost", "127.0.0.1") for h in ("MSSQL_HOST", "PG_HOST")):
    sys.exit("Refusing to write to non-local databases without --allow-remote.")

msc = pymssql.connect(server=E("MSSQL_HOST", "localhost"), port=int(E("MSSQL_PORT", "1433")), user=E("MSSQL_ADMIN_USER", "sa"),
                      password=E("MSSQL_PASSWORD"), database=E("MSSQL_DB", M["mssql"]["db"]), autocommit=True)
pgc = psycopg2.connect(host=E("PG_HOST", "localhost"), port=int(E("PG_PORT", "5432")), user=E("PG_ADMIN_USER", "postgres"),
                       password=E("PG_PASSWORD"), dbname=E("PG_DB", M["pg"]["db"]))
pgc.autocommit = True


def ms(sql, *a):
    c = msc.cursor()
    c.execute(sql, a or None)
    return c.fetchall() if c.description else None


def pg(sql, *a):
    c = pgc.cursor()
    c.execute(sql, a or None)
    return c.fetchall() if c.description else None


def ms_row(k):
    r = ms(f"SELECT {', '.join('[' + c[0] + ']' for c in COLS)} FROM dbo.[{T['mssql']}] WHERE [{MK}] = %s", k)
    return dict(zip([c[1] for c in COLS], r[0])) if r else None


def pg_row(k):
    r = pg(f"SELECT {', '.join(c[1] for c in COLS)} FROM public.{T['pg']} WHERE {PK} = %s", k)
    return dict(zip([c[1] for c in COLS], r[0])) if r else None


def norm(v, side):
    if isinstance(v, dt.datetime):
        return (v.replace(tzinfo=WIB if side == "ms" else dt.timezone.utc) if v.tzinfo is None else v).astimezone(dt.timezone.utc)
    return round(v, 9) if isinstance(v, float) else v


def diff(k):
    a, b = ms_row(k), pg_row(k)
    if a is None or b is None:
        return f"row {k}: on SQL Server {a is not None}, on PostgreSQL {b is not None}"
    bad = []
    for n in a:
        x, y = norm(a[n], "ms"), norm(b[n], "pg")
        ok = abs((x - y).total_seconds()) <= 0.004 if isinstance(x, dt.datetime) and isinstance(y, dt.datetime) else x == y
        if not ok:
            bad.append(f"{n}: ms={a[n]!r} pg={b[n]!r}")
    return "; ".join(bad) or None


def wait(pred, what, timeout=TIMEOUT):
    end, last = time.time() + timeout, None
    while time.time() < end:
        last = pred()
        if last is None or last is True:
            return
        time.sleep(1)
    raise AssertionError(f"{what}: {last}")


def npp():
    return "CDCO" + "".join(random.choices("0123456789", k=4))


def ms_insert(**v):
    names = ", ".join(f"[{n}]" for n in v)
    r = ms(f"INSERT INTO dbo.[{T['mssql']}] ({names}) VALUES ({', '.join(['%s'] * len(v))}); SELECT CAST(SCOPE_IDENTITY() AS INT)", *v.values())
    return r[0][0]


def pg_insert(**v):
    return pg(f"INSERT INTO public.{T['pg']} ({', '.join(v)}) VALUES ({', '.join(['%s'] * len(v))}) RETURNING {PK}", *v.values())[0][0]


def connect(method, path):
    r = requests.request(method, CONNECT + path, auth=AUTH, timeout=15)
    r.raise_for_status()
    return r.json() if r.text else None


def outbox(side, k):
    if side == "ms":
        return ms(f"SELECT COUNT(*) FROM wajar_sync.[out_{T['mssql']}] WHERE [{MK}] = %s", k)[0][0]
    return pg(f"SELECT count(*) FROM wajar_sync.out_{T['pg']} WHERE {PK} = %s", k)[0][0]


def inbox(side, k):
    if side == "ms":
        return ms(f"SELECT cdc_result FROM wajar_sync.[in_{T['mssql']}] WHERE [{MK}] = %s ORDER BY cdc_seq", k)
    return pg(f"SELECT cdc_result FROM wajar_sync.in_{T['pg']} WHERE {PK} = %s ORDER BY cdc_seq", k)


S = {}  # keys shared between tests


def o01():
    k = ms_insert(NPP=npp(), KdProgPembelajaran=7, NamaPembelajaran="CDCO insert dari SQL Server", Penyelenggara="BPJS",
                  Lokasi="Jakarta", Content_JamPembelajaran=1.5, ContentEviden="a.pdf", Catatan="catatan",
                  TglMulai=dt.date(2026, 12, 1), TglAkhir=dt.date(2026, 12, 3), ContentKonversi=2.25, Status=2,
                  NppAtasan="CDCO9999", FlagPenyesuaian=1, CatatanPenyesuaian="x" * 1000, UserPenyesuaian="u1",
                  TglPenyesuaian=dt.datetime(2026, 12, 18, 10, 0, 0), FDate=dt.datetime(2026, 12, 18, 9, 30, 0))
    S["ms"] = k
    wait(lambda: diff(k), "row not equal on PostgreSQL")
    tp = pg(f"SELECT tanggal_penyesuaian, ldate, luser FROM public.{T['pg']} WHERE {PK} = %s", k)[0]
    assert tp[0] == dt.datetime(2026, 12, 18, 3, 0, tzinfo=dt.timezone.utc), f"10:00 WIB should be 03:00 UTC, got {tp[0]}"
    assert tp[2] == E("MSSQL_ADMIN_USER", "sa"), f"luser should be the SQL Server login, got {tp[2]}"
    assert abs((tp[1] - dt.datetime.now(dt.timezone.utc)).total_seconds()) < 120, f"ldate should be the change time, got {tp[1]}"


def o02():
    before = ms(f"SELECT CAST(IDENT_CURRENT('dbo.{T['mssql']}') AS BIGINT)")[0][0]
    k = pg_insert(npp=npp(), nama_pembelajaran="CDCO insert dari PostgreSQL", tanggal_mulai=dt.date(2026, 12, 5),
                  tanggal_penyesuaian=dt.datetime(2026, 12, 18, 3, 0, tzinfo=dt.timezone.utc), status_pembelajaran=1)
    S["pg"] = k
    assert k >= RANGE, f"PostgreSQL key {k} should be >= {RANGE}"
    wait(lambda: diff(k), "row not equal on SQL Server")
    after = ms(f"SELECT CAST(IDENT_CURRENT('dbo.{T['mssql']}') AS BIGINT)")[0][0]
    assert after == before and after < RANGE, f"SQL Server IDENTITY moved: {before} -> {after}"
    tp = ms(f"SELECT TglPenyesuaian FROM dbo.[{T['mssql']}] WHERE [{MK}] = %s", k)[0][0]
    assert tp == dt.datetime(2026, 12, 18, 10, 0), f"03:00 UTC should be 10:00 WIB, got {tp}"


def o03():
    ms(f"UPDATE dbo.[{T['mssql']}] SET Lokasi = 'Bandung', Status = 3 WHERE [{MK}] = %s", S["pg"])
    wait(lambda: diff(S["pg"]), "SQL Server update not on PostgreSQL")
    pg(f"UPDATE public.{T['pg']} SET lokasi = 'Surabaya', content_konversi = 9.75 WHERE {PK} = %s", S["ms"])
    wait(lambda: diff(S["ms"]), "PostgreSQL update not on SQL Server")


def o04():
    time.sleep(8)  # give any echo time to show up
    # S["ms"]: SQL Server insert, PostgreSQL update. S["pg"]: PostgreSQL insert, SQL Server update.
    got = {"ms outbox of ms-row": outbox("ms", S["ms"]), "pg outbox of ms-row": outbox("pg", S["ms"]),
           "ms outbox of pg-row": outbox("ms", S["pg"]), "pg outbox of pg-row": outbox("pg", S["pg"])}
    want = {"ms outbox of ms-row": 1, "pg outbox of ms-row": 1, "ms outbox of pg-row": 1, "pg outbox of pg-row": 1}
    assert got == want, f"outbox rows (each side should hold only its own changes): {got}"
    n = (len(inbox("ms", S["ms"])), len(inbox("pg", S["ms"])))
    time.sleep(8)
    assert (len(inbox("ms", S["ms"])), len(inbox("pg", S["ms"]))) == n == (1, 1), f"inbox rows keep growing: {n}"


def o05():
    k = S["ms"]
    for s in SINKS:
        connect("PUT", f"/connectors/{s}/pause")
    try:
        time.sleep(3)
        ms(f"UPDATE dbo.[{T['mssql']}] SET Catatan = 'versi SQL Server (lebih lama)' WHERE [{MK}] = %s", k)
        time.sleep(0.5)
        pg(f"UPDATE public.{T['pg']} SET catatan = 'versi PostgreSQL (lebih baru)' WHERE {PK} = %s", k)
        time.sleep(5)  # both outbox rows reach Kafka while the sinks are paused
    finally:
        for s in SINKS:
            connect("PUT", f"/connectors/{s}/resume")
    want = "versi PostgreSQL (lebih baru)"
    wait(lambda: None if (ms_row(k)["catatan"], pg_row(k)["catatan"]) == (want, want)
         else (ms_row(k)["catatan"], pg_row(k)["catatan"]), "did not converge to the newest change")
    wait(lambda: None if inbox("pg", k)[-1][0] == "skipped" and inbox("ms", k)[-1][0] == "applied"
         else (inbox("ms", k), inbox("pg", k)), "inbox results")
    assert diff(k) is None, diff(k)


def o06():
    ms(f"DELETE FROM dbo.[{T['mssql']}] WHERE [{MK}] = %s", S["ms"])
    wait(lambda: None if pg_row(S["ms"]) is None else "still on PostgreSQL", "SQL Server delete")
    pg(f"DELETE FROM public.{T['pg']} WHERE {PK} = %s", S["pg"])
    wait(lambda: None if ms_row(S["pg"]) is None else "still on SQL Server", "PostgreSQL delete")


def o07():
    msc_ = [r[0] for r in ms(f"SELECT name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.{T['mssql']}') ORDER BY column_id")]
    pgc_ = [r[0] for r in pg(f"SELECT attname FROM pg_attribute WHERE attrelid = 'public.{T['pg']}'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum")]
    assert msc_ == [c[0] for c in COLS], f"SQL Server columns changed: {msc_}"
    assert not {"db_login", "ldate", "luser"} & set(msc_), msc_
    assert "db_login" not in pgc_, pgc_
    ident = pg(f"SELECT attidentity FROM pg_attribute WHERE attrelid = 'public.{T['pg']}'::regclass AND attname = %s", PK)[0][0]
    assert ident == "a", f"{PK} should stay GENERATED ALWAYS, is {ident!r}"
    ri = pg(f"SELECT relreplident FROM pg_class WHERE oid = 'public.{T['pg']}'::regclass")[0][0]
    assert ri == "d", f"replica identity should stay DEFAULT, is {ri!r}"


def o08():
    k = ms_insert(NPP=npp(), NamaPembelajaran="CDCO scope identity")
    assert k is not None and k < RANGE, f"SCOPE_IDENTITY() returned {k}"
    real = ms(f"SELECT MAX([{MK}]) FROM dbo.[{T['mssql']}] WHERE [{MK}] < %s", RANGE)[0][0]
    assert k == real, f"SCOPE_IDENTITY() {k} <> new key {real}"
    S["scope"] = k
    wait(lambda: diff(k), "row not on PostgreSQL")


def o09():
    k = S["scope"]
    n = outbox("pg", k)
    pg(f"UPDATE public.{T['pg']} SET flag_status = 0, fuser = 'CDCO' WHERE {PK} = %s", k)
    assert outbox("pg", k) == n, "an update of non-synced columns wrote an outbox row"


def o10():
    pg("SELECT wajar_sync.cleanup()")        # rows of earlier runs that just passed the retention
    old_ms = int((time.time() - 4 * 86400) * 1000)
    k = S["scope"]
    ms(f"UPDATE wajar_sync.[out_{T['mssql']}] SET cdc_ts = %s WHERE [{MK}] = %s", old_ms, k)
    pg(f"UPDATE wajar_sync.in_{T['pg']} SET cdc_received = now() - interval '4 days' WHERE {PK} = %s", k)
    in_pg_before = pg(f"SELECT count(*) FROM wajar_sync.in_{T['pg']}")[0][0]
    ms("EXEC wajar_sync.cleanup")
    pg("SELECT wajar_sync.cleanup()")
    assert outbox("ms", k) == 0, "old SQL Server outbox row not removed"
    assert inbox("pg", k) == [], "old PostgreSQL inbox row not removed"
    time.sleep(8)
    in_pg_after = pg(f"SELECT count(*) FROM wajar_sync.in_{T['pg']}")[0][0]
    assert in_pg_after == in_pg_before - 1, f"outbox delete was replicated: inbox {in_pg_before} -> {in_pg_after}"
    assert diff(k) is None, f"data changed by cleanup: {diff(k)}"


def o11():
    bad = []
    for c in CONNECTORS:
        st = connect("GET", f"/connectors/{c}/status")
        states = [st["connector"]["state"]] + [t["state"] for t in st["tasks"]]
        if any(s != "RUNNING" for s in states):
            bad.append(f"{c}: {states}")
    assert not bad, bad


def ms_inbox_row(k):
    r = ms(f"SELECT cdc_seq, cdc_result, cdc_error FROM wajar_sync.[in_{T['mssql']}] WHERE [{MK}] = %s ORDER BY cdc_seq", k)
    return r[-1] if r else None


def o12():
    k = pg_insert(npp=npp(), nama_pembelajaran="CDCO status di luar tinyint", status_pembelajaran=300)
    S["bad"] = k
    wait(lambda: None if (ms_inbox_row(k) or (0, None))[1] == "error" else f"inbox row: {ms_inbox_row(k)}",
         "no error recorded in the SQL Server inbox")
    seq, _, err = ms_inbox_row(k)
    S["bad_seq"] = seq
    assert "overflow" in err.lower(), f"unexpected error text: {err}"
    assert ms_row(k) is None, "the failed change reached the business table"
    assert ms("SELECT COUNT(*) FROM wajar_sync.row_meta WHERE table_name = %s AND sync_key = %s", T["mssql"], str(k))[0][0] == 0, \
        "row_meta was updated for a failed change"
    assert ms("SELECT COUNT(*) FROM wajar_sync.inbox_errors WHERE cdc_seq = %s", seq)[0][0] == 1, \
        "change not listed in wajar_sync.inbox_errors"
    # The sink keeps going: the next change is applied.
    k2 = pg_insert(npp=npp(), nama_pembelajaran="CDCO sesudah error", status_pembelajaran=1)
    wait(lambda: diff(k2), "change after the error not applied")
    st = connect("GET", "/connectors/wajar-ob-to-mssql-pemb/status")
    assert [st["connector"]["state"]] + [t["state"] for t in st["tasks"]] == ["RUNNING", "RUNNING"], st


def o13():
    k, seq = S["bad"], S["bad_seq"]
    ms(f"UPDATE wajar_sync.[in_{T['mssql']}] SET [Status] = 3, cdc_result = NULL WHERE cdc_seq = %s", seq)
    r = ms_inbox_row(k)
    assert r[1] == "applied" and r[2] is None, f"retry not applied: {r}"
    assert ms_row(k)["status_pembelajaran"] == 3, ms_row(k)
    time.sleep(3)
    assert outbox("ms", k) == 0, "a retried change wrote an outbox row (loop)"


def o14():
    # Straight into the PostgreSQL inbox: an NPP longer than varchar(8).
    seq, k = -900001, RANGE - 1000
    ts = int(time.time() * 1000)
    out_before = outbox("pg", k)  # earlier runs' cleanup deletes leave rows for this key
    pg(f"DELETE FROM wajar_sync.in_{T['pg']} WHERE cdc_seq = %s", seq)
    pg(f"INSERT INTO wajar_sync.in_{T['pg']} (cdc_seq, cdc_op, cdc_ts, cdc_login, {PK}, npp, nama_pembelajaran) "
       "VALUES (%s, 'I', %s, 'test', %s, 'CDCO_TERLALU_PANJANG', 'CDCO inbox langsung')", seq, ts, k)
    res, err = pg(f"SELECT cdc_result, cdc_error FROM wajar_sync.in_{T['pg']} WHERE cdc_seq = %s", seq)[0]
    assert res == "error" and err.startswith("22001"), f"expected 22001 (value too long), got {res}: {err}"
    assert pg_row(k) is None, "the failed change reached the business table"
    assert pg("SELECT count(*) FROM wajar_sync.inbox_errors WHERE cdc_seq = %s", seq)[0][0] == 1
    pg(f"UPDATE wajar_sync.in_{T['pg']} SET npp = 'CDCO7777', cdc_result = NULL WHERE cdc_seq = %s", seq)
    res, err = pg(f"SELECT cdc_result, cdc_error FROM wajar_sync.in_{T['pg']} WHERE cdc_seq = %s", seq)[0]
    assert res == "applied" and err is None, f"retry: {res}: {err}"
    assert pg_row(k)["npp"] == "CDCO7777"
    assert outbox("pg", k) == out_before, "a retried change wrote an outbox row (loop)"


def o15():
    # Retention keeps inbox rows in error.
    seq, k = -900002, RANGE - 1001
    pg(f"DELETE FROM wajar_sync.in_{T['pg']} WHERE cdc_seq = %s", seq)
    pg(f"INSERT INTO wajar_sync.in_{T['pg']} (cdc_seq, cdc_op, cdc_ts, {PK}, npp) VALUES (%s, 'I', 0, %s, 'CDCO_TERLALU_PANJANG')", seq, k)
    pg(f"UPDATE wajar_sync.in_{T['pg']} SET cdc_received = now() - interval '10 days' WHERE cdc_seq = %s", seq)
    pg("SELECT wajar_sync.cleanup()")
    left = pg(f"SELECT cdc_result FROM wajar_sync.in_{T['pg']} WHERE cdc_seq = %s", seq)
    assert left == [("error",)], f"cleanup removed an inbox row in error: {left}"


# ----------------------------------------------------------------------------- every table
TB = {t["short"]: t for t in M["tables"]}
CREATED = []  # (short, key) of rows made by the per-table tests, deleted at the end


def tcols(t):
    return [c for c in t["columns"] if c[0] not in t["add_mssql"] and c[1] not in t["add_pg"]]


def sample(c, side, n):
    ty = c[2]
    if ty == "int":
        return 7 + n
    if ty == "tinyint":
        return 2
    if ty == "bool":
        return True
    if ty == "float":
        return 1.25 + n
    if ty == "date":
        return dt.date(2026, 12, 1 + n)
    if ty == "datetime":
        return dt.datetime(2026, 12, 18, 10, n) if side == "ms" else dt.datetime(2026, 12, 18, 3, n, tzinfo=dt.timezone.utc)
    size = int(re.search(r"\d+", ty).group())
    if len(c) > 3:  # PostgreSQL type differs (e.g. npp nvarchar(50) / varchar(8))
        size = min(size, int(re.search(r"\d+", c[3]).group()))
    return ("CDCO" + c[1])[:size]


def t_row(side, t, k):
    cs = tcols(t)
    if side == "ms":
        r = ms(f"SELECT {', '.join('[' + c[0] + ']' for c in cs)} FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k)
    else:
        r = pg(f"SELECT {', '.join(c[1] for c in cs)} FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k)
    return dict(zip([c[1] for c in cs], r[0])) if r else None


def t_diff(t, k):
    a, b = t_row("ms", t, k), t_row("pg", t, k)
    if a is None or b is None:
        return f"{t['short']} {k}: on SQL Server {a is not None}, on PostgreSQL {b is not None}"
    bad = []
    for n in a:
        x, y = norm(a[n], "ms"), norm(b[n], "pg")
        ok = abs((x - y).total_seconds()) <= 0.004 if isinstance(x, dt.datetime) and isinstance(y, dt.datetime) else x == y
        if not ok:
            bad.append(f"{n}: ms={a[n]!r} pg={b[n]!r}")
    return f"{t['short']} {k}: " + "; ".join(bad) if bad else None


def t_insert(side, t, overrides=None):
    """Inserts a row with a value in every synced column; returns its sync key."""
    i = 0 if side == "ms" else 1
    key = t["key"][i]
    ident = t["mssql_key_identity"] if side == "ms" else t["pg_key_identity"]
    vals = {}
    for n, c in enumerate(tcols(t)):
        if c[i] == key:
            if not ident:
                vals[key] = ("CDCO" + "".join(random.choices("0123456789", k=4))) if "char" in c[2] \
                    else (random.randint(900000, 990000) if side == "ms" else RANGE + random.randint(900000, 990000))
            continue
        vals[c[i]] = sample(c, side, n % 20)
    vals.update(overrides or {})
    if side == "ms":
        sql = f"INSERT INTO dbo.[{t['mssql']}] ({', '.join('[' + n + ']' for n in vals)}) VALUES ({', '.join(['%s'] * len(vals))})"
        if ident:
            k = ms(sql + "; SELECT CAST(SCOPE_IDENTITY() AS INT)", *vals.values())[0][0]
        else:
            ms(sql, *vals.values())
            k = vals[key]
    else:
        k = pg(f"INSERT INTO public.{t['pg']} ({', '.join(vals)}) VALUES ({', '.join(['%s'] * len(vals))}) RETURNING {key}", *vals.values())[0][0]
    CREATED.append((t["short"], k))
    return k


def t_inbox(side, t, k):
    if side == "ms":
        return ms(f"SELECT cdc_result, cdc_error, cdc_attempts FROM wajar_sync.[in_{t['mssql']}] WHERE [{t['key'][0]}] = %s ORDER BY cdc_seq", k)
    return pg(f"SELECT cdc_result, cdc_error, cdc_attempts FROM wajar_sync.in_{t['pg']} WHERE {t['key'][1]} = %s ORDER BY cdc_seq", k)


def t_outbox(side, t, k):
    if side == "ms":
        return ms(f"SELECT COUNT(*) FROM wajar_sync.[out_{t['mssql']}] WHERE [{t['key'][0]}] = %s", k)[0][0]
    return pg(f"SELECT count(*) FROM wajar_sync.out_{t['pg']} WHERE {t['key'][1]} = %s", k)[0][0]


def wait_inbox(side, t, k, want):
    def check():
        r = t_inbox(side, t, k)
        return None if r and r[-1][0] == want else f"inbox: {r}"
    wait(check, f"{t['short']} {k}: inbox result {want!r} on {side}")
    return t_inbox(side, t, k)[-1]


def o16():
    """every table: insert both ways"""
    ms_parent, pg_parent = t_insert("ms", TB["pemb"]), t_insert("pg", TB["pemb"])
    wait(lambda: t_diff(TB["pemb"], ms_parent) or t_diff(TB["pemb"], pg_parent), "parents")
    fk = {"pemb_tgl", "pemb_eviden", "pemb_migrasi", "kursus_enroll"}
    bad = []
    for t in M["tables"]:
        par = lambda p: ({"IDPembelajaran": p} if t["short"] != "kursus_enroll" else {"idpembelajaran": p}) if t["short"] in fk else {}
        par_pg = lambda p: {"id_pembelajaran": p} if t["short"] in fk else {}
        keys = [t_insert("ms", t, par(ms_parent))]
        if t.get("to_mssql_inserts", True):
            keys.append(t_insert("pg", t, par_pg(pg_parent)))
        for k in keys:
            try:
                wait(lambda: t_diff(t, k), f"{t['short']} {k} not equal", timeout=45)
            except AssertionError as e:
                bad.append(str(e))
    assert not bad, bad


def o17():
    """users <-> ref_pegawai"""
    t = TB["pegawai"]
    k = t_insert("ms", t)
    wait(lambda: t_diff(t, k), "users row not on PostgreSQL")
    n = t_outbox("ms", t, k)
    ms("UPDATE dbo.users SET email = 'cdco@example.test' WHERE npp = %s", k)
    assert t_outbox("ms", t, k) == n, "an email-only update of users wrote an outbox row"
    before = ms("SELECT COUNT(*) FROM wajar_sync.out_users")[0][0]
    ms("INSERT INTO dbo.users (npp, nama) VALUES (NULL, 'CDCO tanpa npp')")
    assert ms("SELECT COUNT(*) FROM wajar_sync.out_users")[0][0] == before, "a users row without npp wrote an outbox row"
    pg("UPDATE public.ref_pegawai SET nama = 'CDCO nama dari PostgreSQL' WHERE npp = %s", k)
    wait(lambda: t_diff(t, k), "PostgreSQL nama change not on users")
    # New pegawai on PostgreSQL: users rows are not created (to_mssql_inserts = false).
    k2 = t_insert("pg", t)
    res = wait_inbox("ms", t, k2, "error")
    assert "50011" in res[1] and "not enabled" in res[1], res
    assert t_row("ms", t, k2) is None, "a users row was created from PostgreSQL"
    # Deletes on PostgreSQL are not copied to users (to_mssql_deletes = false).
    n = t_outbox("pg", t, k)
    pg("DELETE FROM public.ref_pegawai WHERE npp = %s", k)
    assert t_outbox("pg", t, k) == n, "a ref_pegawai delete wrote an outbox row"
    time.sleep(5)
    assert t_row("ms", t, k) is not None, "the users row was deleted"


def o18():
    """foreign key: a child before its parent is retried"""
    par, child = TB["pemb"], TB["pemb_tgl"]
    connect("PUT", "/connectors/wajar-ob-to-pg-pemb/pause")
    try:
        time.sleep(3)
        p = t_insert("ms", par)
        c = t_insert("ms", child, {"IDPembelajaran": p})
        res = wait_inbox("pg", child, c, "error")
        assert res[1].startswith("23503"), f"expected a foreign-key error, got {res}"
        pg("SELECT wajar_sync.retry_errors()")  # the parent is still missing: stays in error
        assert t_inbox("pg", child, c)[-1][0] == "error"
    finally:
        connect("PUT", "/connectors/wajar-ob-to-pg-pemb/resume")
    wait(lambda: t_diff(par, p), "parent not applied")
    pg("SELECT wajar_sync.retry_errors()")  # what the every-minute schedule does
    r = t_inbox("pg", child, c)[-1]
    assert r[0] == "applied" and r[2] >= 2, f"child after retry: {r}"
    assert t_diff(child, c) is None, t_diff(child, c)


def o19():
    """to_pg_checks become inbox errors"""
    t = TB["pemb_tgl"]
    k = t_insert("ms", t, {"IDPembelajaran": None})
    res = wait_inbox("pg", t, k, "error")
    assert res[1].startswith("23502"), f"expected NOT NULL violation, got {res}"
    u = TB["pegawai"]
    k2 = t_insert("ms", u, {"npp": "CDCO123456789"})
    res = wait_inbox("pg", u, k2, "error")
    assert res[1].startswith("22001"), f"expected value too long, got {res}"
    pg("SELECT wajar_sync.retry_errors()")  # not foreign-key errors: left alone
    assert t_inbox("pg", t, k)[-1][2] == 1, "a non-FK error was retried automatically"


def o20():
    """SQL Server update without a change sends nothing"""
    k = S.get("scope") or t_insert("ms", TB["pemb"])
    n = t_outbox("ms", TB["pemb"], k)
    ms(f"UPDATE dbo.[{T['mssql']}] SET Lokasi = Lokasi, NPP = NPP WHERE [{MK}] = %s", k)
    assert t_outbox("ms", TB["pemb"], k) == n, "an update that changes nothing wrote an outbox row"


def ts_list(side, k):
    if side == "ms":
        return [r[0] for r in ms(f"SELECT cdc_ts FROM wajar_sync.[out_{T['mssql']}] WHERE [{MK}] = %s ORDER BY cdc_seq", k)]
    return [r[0] for r in pg(f"SELECT cdc_ts FROM wajar_sync.out_{T['pg']} WHERE {PK} = %s ORDER BY cdc_seq", k)]


def o21():
    """changes within the same millisecond"""
    n, bad = 30, []
    # One batch per side: insert, then n updates with nothing in between.
    k1 = ms(f"SET NOCOUNT ON; DECLARE @k INT, @i INT = 1; INSERT INTO dbo.[{T['mssql']}] (NPP, NamaPembelajaran) VALUES (%s, 'CDCO ms sama'); "
            f"SET @k = SCOPE_IDENTITY(); BEGIN TRAN; WHILE @i <= {n} BEGIN UPDATE dbo.[{T['mssql']}] SET Catatan = CONCAT('v', @i) "
            f"WHERE [{MK}] = @k; SET @i += 1; END; COMMIT; SELECT @k", npp())[0][0]
    k2 = pg_insert(npp=npp(), nama_pembelajaran="CDCO ms sama")
    pg(f"DO $$ BEGIN FOR i IN 1..{n} LOOP UPDATE public.{T['pg']} SET catatan = 'v' || i WHERE {PK} = {k2}; END LOOP; END $$")
    for src, dst, k in (("ms", "pg", k1), ("pg", "ms", k2)):
        ts = ts_list(src, k)
        if len(ts) != n + 1 or any(b <= a for a, b in zip(ts, ts[1:])):
            bad.append(f"{src} -> {dst}: {len(ts)} outbox rows, {len(ts) - len(set(ts))} repeated cdc_ts")
        try:
            wait(lambda: None if len(inbox(dst, k)) == n + 1 and all(r[0] for r in inbox(dst, k)) else len(inbox(dst, k)), "inbox rows")
        except AssertionError as e:
            bad.append(f"{src} -> {dst}: {e}")
        skipped = sum(r[0] != "applied" for r in inbox(dst, k))
        if skipped or diff(k):
            bad.append(f"{src} -> {dst}: {skipped} changes not applied; {diff(k)}")
    assert not bad, bad


def o22():
    """redelivery"""
    ob = {"ms": f"wajar_sync.[in_{T['mssql']}]", "pg": f"wajar_sync.in_{T['pg']}"}
    run = {"ms": ms, "pg": pg}
    k1, k2 = ms_insert(NPP=npp(), NamaPembelajaran="CDCO kirim ulang"), pg_insert(npp=npp(), nama_pembelajaran="CDCO kirim ulang")
    for dst, k, key, note in (("pg", k1, PK, "catatan"), ("ms", k2, MK, "Catatan")):
        wait(lambda: diff(k), "row not replicated")
        q, tb = run[dst], ob[dst]
        src = "ms" if dst == "pg" else "pg"
        seq, ts = q(f"SELECT cdc_seq, cdc_ts FROM {tb} WHERE {key} = %s", k)[0]
        biz = f"public.{T['pg']}" if dst == "pg" else f"dbo.[{T['mssql']}]"
        # A newer local change on the receiving side: an old change applied again would undo it.
        q(f"UPDATE {biz} SET {note} = 'lebih baru' WHERE {key} = %s", k)
        # 1. Inbox row still there: the sink's upsert updates it, without touching cdc_result.
        q(f"UPDATE {tb} SET cdc_ts = %s, {note} = NULL WHERE cdc_seq = %s", ts, seq)
        # 2. Inbox row already cleaned up: the change arrives as a new inbox row.
        q(f"DELETE FROM {tb} WHERE cdc_seq = %s", seq)
        q(f"INSERT INTO {tb} (cdc_seq, cdc_op, cdc_ts, cdc_login, {key}) VALUES (%s, 'I', %s, 'test', %s)", seq, ts, k)
        assert q(f"SELECT cdc_result FROM {tb} WHERE cdc_seq = %s", seq)[0][0] == "skipped", f"{dst}: redelivered change applied again"
        wait(lambda: diff(k), f"{dst}: sides differ after a redelivery")
        row = (pg_row if dst == "pg" else ms_row)(k)
        assert row["catatan"] == "lebih baru", f"{dst}: newer value lost: {row['catatan']}"
        assert outbox(dst, k) == 1 and outbox(src, k) == 1, f"{dst}: the redelivery wrote an outbox row"


def o23():
    # Two rounds: after an outbox change the slot moves once more by itself, so one round proves nothing.
    for n in (1, 2):
        # WAL that no outbox change follows, like the writes of other databases on the same server.
        pg("SELECT pg_logical_emit_message(true, 'cdc-test', repeat('x', 100000))")
        target = pg("SELECT pg_current_wal_lsn()")[0][0]
        end = time.time() + 150              # heartbeat every 60 s + the worker's offset flush every 60 s
        while not pg("SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = 'wajar_ob_slot'", target)[0][0]:
            assert time.time() < end, f"round {n}: the slot did not move, heartbeat not working"
            time.sleep(3)


def guard(mode):
    ms("UPDATE wajar_sync.settings SET value = %s WHERE name = 'ddl_guard'", mode)
    pg("UPDATE wajar_sync.settings SET value = %s WHERE name = 'ddl_guard'", mode)


def drift(side, table):
    q = ms if side == "ms" else pg
    return q("SELECT column_name, status FROM wajar_sync.schema_drift WHERE table_name = %s", table)


def o24():
    """drift guard"""
    t = TB["prog"]
    ms_id = ms("SELECT MAX(id) FROM wajar_sync.ddl_log")[0][0] or 0
    pg_id = pg("SELECT MAX(id) FROM wajar_sync.ddl_log")[0][0] or 0
    ms(f"ALTER TABLE dbo.[{t['mssql']}] ADD CdcoDrift INT NULL")
    pg(f"ALTER TABLE public.{t['pg']} ADD COLUMN cdco_drift int")
    try:
        r = ms("SELECT table_name, blocked FROM wajar_sync.ddl_log WHERE id > %s", ms_id)
        assert r == [(t["mssql"], False)], f"SQL Server ddl_log: {r}"
        r = pg("SELECT table_name, blocked FROM wajar_sync.ddl_log WHERE id > %s", pg_id)
        assert r == [(f"public.{t['pg']}", False)], f"PostgreSQL ddl_log: {r}"
        assert ("CdcoDrift", "UNMAPPED: not synced") in drift("ms", t["mssql"]), drift("ms", t["mssql"])
        assert ("cdco_drift", "UNMAPPED: not synced") in drift("pg", t["pg"]), drift("pg", t["pg"])
        guard("block")
        for q, sql in ((ms, f"ALTER TABLE dbo.[{t['mssql']}] DROP COLUMN CdcoDrift"),
                       (pg, f"ALTER TABLE public.{t['pg']} DROP COLUMN cdco_drift")):
            try:
                q(sql)
                raise AssertionError(f"not refused in block mode: {sql}")
            except (pymssql.Error, psycopg2.Error) as e:
                assert "ddl_guard" in str(e), f"refused for another reason: {e}"
        r = ms("SELECT blocked FROM wajar_sync.ddl_log WHERE id > %s ORDER BY id", ms_id)
        assert r == [(False,), (True,)], f"SQL Server should log the refused ALTER: {r}"
        assert ms(f"SELECT COL_LENGTH('dbo.{t['mssql']}', 'CdcoDrift')")[0][0], "SQL Server column dropped in block mode"
        assert pg(f"SELECT count(*) FROM information_schema.columns WHERE table_name = '{t['pg']}' AND column_name = 'cdco_drift'")[0][0], \
            "PostgreSQL column dropped in block mode"
    finally:
        guard("log")
        ms(f"IF COL_LENGTH('dbo.{t['mssql']}', 'CdcoDrift') IS NOT NULL ALTER TABLE dbo.[{t['mssql']}] DROP COLUMN CdcoDrift")
        pg(f"ALTER TABLE public.{t['pg']} DROP COLUMN IF EXISTS cdco_drift")
    assert not drift("ms", t["mssql"]) and not drift("pg", t["pg"]), "drift left after the columns were dropped"


def sh(*args, **env):
    r = subprocess.run(args, cwd=ROOT, env={**os.environ, **env}, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, f"{' '.join(args)} failed:\n{r.stdout[-3000:]}\n{r.stderr[-3000:]}"
    return r.stdout


def capture_instances(t):
    return ms("""SELECT ct.capture_instance FROM cdc.change_tables ct
                 WHERE ct.source_object_id = OBJECT_ID(%s) ORDER BY ct.create_date, ct.capture_instance""",
              f"wajar_sync.out_{t['mssql']}")


def ct_has(instance, col):
    return bool(ms("""SELECT 1 FROM cdc.captured_columns cc JOIN cdc.change_tables ct ON ct.object_id = cc.object_id
                      WHERE ct.capture_instance = %s AND cc.column_name = %s""", instance, col))


def o25():
    """migration: a column added to the mapping, both ways, then removed again"""
    t = TB["prog"]
    tmp = tempfile.mkdtemp(prefix="wajar-migrate-")
    mapping = json.loads(json.dumps(M))
    next(x for x in mapping["tables"] if x["short"] == "prog")["columns"].append(["Keterangan", "keterangan", "varchar(50)"])
    with open(os.path.join(tmp, "tables.json"), "w") as f:
        json.dump(mapping, f)
    out = os.path.join(tmp, "outbox")
    ms(f"IF COL_LENGTH('dbo.{t['mssql']}', 'Keterangan') IS NULL ALTER TABLE dbo.[{t['mssql']}] ADD Keterangan VARCHAR(50) NULL")
    pg(f"ALTER TABLE public.{t['pg']} ADD COLUMN IF NOT EXISTS keterangan varchar(50)")
    try:
        assert drift("ms", t["mssql"]) == [("Keterangan", "UNMAPPED: not synced")], drift("ms", t["mssql"])
        before = capture_instances(t)
        sh(sys.executable, "scripts/gen-outbox.py", WAJAR_TABLES=os.path.join(tmp, "tables.json"), WAJAR_OUT=out)
        sh("bash", "scripts/migrate.sh", WAJAR_OUT=out)
        after = capture_instances(t)
        assert len(after) == len(before) + 1 and ct_has(after[-1][0], "Keterangan"), f"capture instances {before} -> {after}"
        assert not drift("ms", t["mssql"]) and not drift("pg", t["pg"]), (drift("ms", t["mssql"]), drift("pg", t["pg"]))
        k = t_insert("ms", t, {"Keterangan": "dari SQL Server"})
        wait(lambda: None if pg(f"SELECT keterangan FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k) == [("dari SQL Server",)]
             else pg(f"SELECT keterangan FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k), "new column SQL Server -> PostgreSQL")
        pg(f"UPDATE public.{t['pg']} SET keterangan = 'dari PostgreSQL' WHERE {t['key'][1]} = %s", k)
        wait(lambda: None if ms(f"SELECT Keterangan FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k) == [("dari PostgreSQL",)]
             else ms(f"SELECT Keterangan FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k), "new column PostgreSQL -> SQL Server")
        wait(lambda: t_diff(t, k), "other columns")
        sh("bash", "scripts/migrate.sh", "--drop-old-capture")
        assert capture_instances(t) == after[-1:], f"old capture instance not dropped: {capture_instances(t)}"
    finally:
        # Back to the real mapping: the business columns and the outbox / inbox columns go, then a second
        # migration (a new capture instance without the column), checked with a change after it.
        ms(f"IF COL_LENGTH('dbo.{t['mssql']}', 'Keterangan') IS NOT NULL ALTER TABLE dbo.[{t['mssql']}] DROP COLUMN Keterangan")
        pg(f"ALTER TABLE public.{t['pg']} DROP COLUMN IF EXISTS keterangan")
        for side in ("out", "in"):
            ms(f"IF COL_LENGTH('wajar_sync.{side}_{t['mssql']}', 'Keterangan') IS NOT NULL "
               f"ALTER TABLE wajar_sync.[{side}_{t['mssql']}] DROP COLUMN Keterangan")
            pg(f"ALTER TABLE wajar_sync.{side}_{t['pg']} DROP COLUMN IF EXISTS keterangan")
        if len(capture_instances(t)) > 1:  # the test stopped before its own --drop-old-capture
            sh("bash", "scripts/migrate.sh", "--drop-old-capture")
        sh("bash", "scripts/migrate.sh")
        shutil.rmtree(tmp, ignore_errors=True)
    k = t_insert("pg", t)
    wait(lambda: t_diff(t, k), "after the restore, PostgreSQL -> SQL Server")
    ms(f"UPDATE dbo.[{t['mssql']}] SET ProgPembelajaran = 'CDCO setelah restore' WHERE [{t['key'][0]}] = %s", k)
    wait(lambda: t_diff(t, k), "after the restore, SQL Server -> PostgreSQL")
    sh("bash", "scripts/migrate.sh", "--drop-old-capture")
    assert len(capture_instances(t)) == 1 and not ct_has(capture_instances(t)[0][0], "Keterangan"), capture_instances(t)
    assert not drift("ms", t["mssql"]) and not drift("pg", t["pg"]), (drift("ms", t["mssql"]), drift("pg", t["pg"]))


TESTS = [("O-01", o01), ("O-02", o02), ("O-03", o03), ("O-04", o04), ("O-05", o05), ("O-06", o06),
         ("O-07", o07), ("O-08", o08), ("O-09", o09), ("O-10", o10), ("O-11", o11),
         ("O-12", o12), ("O-13", o13), ("O-14", o14), ("O-15", o15),
         ("O-16", o16), ("O-17", o17), ("O-18", o18), ("O-19", o19), ("O-20", o20),
         ("O-21", o21), ("O-22", o22), ("O-23", o23), ("O-24", o24), ("O-25", o25)]


def cleanup():
    # Children first (PostgreSQL has foreign keys to trans_wajar_pembelajaran), then parents,
    # then the test errors left in the inboxes.
    for t in (TB["pemb_tgl"], TB["pemb_eviden"]):
        pg(f"DELETE FROM public.{t['pg']} WHERE id_pembelajaran IN (SELECT id_pembelajaran FROM public.{T['pg']} WHERE npp LIKE 'CDCO%')")
    order = {s: i for i, s in enumerate(["pemb_tgl", "pemb_eviden", "pemb_migrasi", "kursus_enroll"])}
    for short, k in sorted(set(CREATED), key=lambda x: order.get(x[0], 9)):
        t = TB[short]
        ms(f"DELETE FROM dbo.[{t['mssql']}] WHERE [{t['key'][0]}] = %s", k)
        pg(f"DELETE FROM public.{t['pg']} WHERE {t['key'][1]} = %s", k)
    ms("DELETE FROM dbo.users WHERE nama LIKE 'CDCO%'")
    ms(f"DELETE FROM dbo.[{T['mssql']}] WHERE NPP LIKE 'CDCO%'")
    pg(f"DELETE FROM public.{T['pg']} WHERE npp LIKE 'CDCO%'")
    pg(f"DELETE FROM wajar_sync.in_{T['pg']} WHERE cdc_seq < 0")
    time.sleep(5)
    for t in M["tables"]:
        ms(f"DELETE FROM wajar_sync.[in_{t['mssql']}] WHERE cdc_result = 'error'")
        pg(f"DELETE FROM wajar_sync.in_{t['pg']} WHERE cdc_result = 'error'")


def main():
    pick = [a for a in sys.argv[1:] if a.startswith("O-")]
    failed = 0
    for name, fn in TESTS:
        if pick and name not in pick:
            continue
        t0 = time.time()
        try:
            fn()
            print(f"PASS {name} {fn.__doc__ or ''}({time.time() - t0:.1f}s)")
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"FAIL {name}: {e}")
    if "--keep" not in sys.argv:
        cleanup()
    print(f"{'FAILED' if failed else 'OK'}: {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

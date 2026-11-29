
import json
import os
import shutil
import sys
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import psycopg2

sys.path.insert(0, str(Path(__file__).parent))
from cdc_reader import event_time_utc, read_changes                   
from scd2_sql import dim_ddl, late_sql, rebuild_sql                     
from scenario import PG_DDL, TABLES, Oracle, bulk, handwritten          

ROOT = Path(__file__).resolve().parent.parent
LAKE = Path(os.environ.get("LAKE_DIR", ROOT / "demo" / "lake"))
OUT = ROOT / "output"
DSN = os.environ.get("PG_DSN", "host=localhost port=5433 dbname=postgres user=postgres")
SLOT = "scd2_demo_slot"
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def table_str(cols, rows):
    rows = [[("" if v is None else str(v)) for v in r] for r in rows]
    w = [max(len(c), *(len(r[i]) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    line = " | ".join(c.ljust(w[i]) for i, c in enumerate(cols))
    return "\n".join([line, "-+-".join("-" * x for x in w)] +
                     [" | ".join(r[i].ljust(w[i]) for i in range(len(cols))) for r in rows])



def run_step(cur, s):
    cfg = TABLES[s["table"]]
    t, k = s["table"], cfg["key"]
    if s["op"] == "insert":
        cols = [k] + list(s["vals"]) + ["updated_at"]
        cur.execute(f"INSERT INTO {t} ({','.join(cols)}) VALUES ({','.join(['%s'] * len(cols))})",
                    [s["key"], *s["vals"].values(), s["ts"]])
    elif s["op"] == "update":
        sets = [f"{c}=%s" for c in s["vals"]] + ["updated_at=%s"]
        cur.execute(f"UPDATE {t} SET {','.join(sets)} WHERE {k}=%s", [*s["vals"].values(), s["ts"], s["key"]])
    else:
        cur.execute("SELECT (clock_timestamp() AT TIME ZONE 'UTC')")
        s["ts"] = cur.fetchone()[0]           
        cur.execute(f"DELETE FROM {t} WHERE {k}=%s", [s["key"]])


def run_wave(conn, steps, oracle, stats):
    cur, i = conn.cursor(), 0
    while i < len(steps):
        grp = [steps[i]]
        if steps[i]["txn"]:
            while i + len(grp) < len(steps) and steps[i + len(grp)]["txn"] == steps[i]["txn"]:
                grp.append(steps[i + len(grp)])
        for s in grp:
            run_step(cur, s)
            stats[oracle.apply(s)] += 1
        conn.commit()                           
        i += len(grp)



def write_bronze(wave, envelopes):
    d = LAKE / "bronze" / "cdc_events"
    d.mkdir(parents=True, exist_ok=True)
    f = d / f"batch_{wave}.jsonl"
    f.write_text("\n".join(json.dumps(e, ensure_ascii=False) for e in envelopes) + "\n", encoding="utf-8")
    return f


def normalize(envelopes, tbl):
    cfg, rows, seen = TABLES[tbl], [], set()
    for e in envelopes:
        p = e["payload"]
        if p["source"]["table"] != tbl or p["source"]["lsn"] in seen:  
            continue
        seen.add(p["source"]["lsn"])
        if p["op"] in ("c", "u", "r"):
            img, deleted = p["after"], False
            t = datetime.fromisoformat(img["updated_at"])               
        else:
            img, deleted = p["before"], True
            t = event_time_utc(p["ts_ms"])                               
        rows.append([img[cfg["key"]]] + [img.get(c) for c in cfg["tracked"]] +
                    [t.isoformat(sep=" "), deleted, p["source"]["lsn"]])
    return rows



def dim_path(tbl):
    return LAKE / "silver" / TABLES[tbl]["dim"] / "data.parquet"


def quarantine_path(tbl):
    return LAKE / "silver" / f"quarantine_{tbl}" / "data.parquet"


def state_file():
    return LAKE / "_state" / "watermark.json"


def get_wm():
    f = state_file()
    return json.loads(f.read_text()) if f.exists() else {}


def apply_batch(envelopes):
   
    wm, res = get_wm(), {}
    for tbl, cfg in TABLES.items():
        t0 = time.perf_counter()
        con = duckdb.connect()
        k, tr = cfg["key"], cfg["tracked"]
        cols = [k] + tr
        rows = [r for r in normalize(envelopes, tbl) if r[-1] > wm.get(tbl, 0)]
        ev_types = ", ".join(f"{c} {cfg['types'][c]}" for c in cols)
        con.execute(f"CREATE TABLE ev ({ev_types}, event_time TIMESTAMP, is_deleted BOOLEAN, lsn BIGINT)")
        if rows:
            con.executemany(f"INSERT INTO ev VALUES ({','.join(['?'] * (len(cols) + 3))})", rows)
        con.execute(dim_ddl(cfg, "dim", cfg["types"]))
        if dim_path(tbl).exists():
            con.execute(f"INSERT INTO dim SELECT * FROM read_parquet('{dim_path(tbl)}')")
        before_rows = con.execute("SELECT count(*) FROM dim").fetchone()[0]
        if rows:
            con.execute(f"CREATE TABLE rebuilt AS {rebuild_sql(cfg, 'ev', 'dim')}")
            con.execute(f"CREATE TABLE late AS {late_sql(cfg, 'ev', 'dim')}")
            con.execute(f"DELETE FROM dim WHERE is_current AND {k} IN (SELECT {k} FROM ev)")
            con.execute("INSERT INTO dim SELECT * FROM rebuilt")
            n_late = con.execute("SELECT count(*) FROM late").fetchone()[0]
            if n_late:
                qp = quarantine_path(tbl)
                qp.parent.mkdir(parents=True, exist_ok=True)
                if qp.exists():
                    con.execute(f"INSERT INTO late SELECT * FROM read_parquet('{qp}')")
                con.execute(f"COPY late TO '{qp}' (FORMAT parquet, COMPRESSION zstd)")
            dp = dim_path(tbl)
            dp.parent.mkdir(parents=True, exist_ok=True)
            con.execute(f"COPY (SELECT * FROM dim ORDER BY {k}, valid_from) TO '{dp}' (FORMAT parquet, COMPRESSION zstd)")
            wm[tbl] = max(r[-1] for r in rows)
        else:
            n_late = 0
        after_rows = con.execute("SELECT count(*) FROM dim").fetchone()[0]
        res[tbl] = dict(events=len(rows), late=n_late, dim_rows_before=before_rows, dim_rows_after=after_rows,
                        seconds=round(time.perf_counter() - t0, 3))
        con.close()
    state_file().parent.mkdir(parents=True, exist_ok=True)
    state_file().write_text(json.dumps(wm))
    return res


def dump_dims():
    con, out = duckdb.connect(), {}
    for tbl, cfg in TABLES.items():
        out[tbl] = con.execute(f"SELECT * FROM read_parquet('{dim_path(tbl)}') ORDER BY {cfg['key']}, valid_from").fetchall()
    return out



def invariants(con, tbl):
    cfg = TABLES[tbl]
    k, tr = cfg["key"], cfg["tracked"]
    d = f"read_parquet('{dim_path(tbl)}')"
    same = " AND ".join(f"{c} IS NOT DISTINCT FROM p_{c}" for c in tr)
    lagc = ", ".join(f"lag({c}) OVER w AS p_{c}" for c in tr)
    q = {
        "ровно одна текущая версия на ключ":
            f"SELECT count(*) FROM (SELECT {k} FROM {d} GROUP BY {k} HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1)",
        "is_current <=> valid_to IS NULL":
            f"SELECT count(*) FROM {d} WHERE is_current <> (valid_to IS NULL)",
        "valid_from < valid_to":
            f"SELECT count(*) FROM {d} WHERE valid_to IS NOT NULL AND valid_to <= valid_from",
        "нет дыр и пересечений (valid_to = valid_from следующей)":
            f"SELECT count(*) FROM (SELECT valid_from, lag(valid_to) OVER w AS pto FROM {d} WINDOW w AS (PARTITION BY {k} ORDER BY valid_from)) WHERE pto IS NOT NULL AND pto <> valid_from",
        "соседние версии различаются":
            f"SELECT count(*) FROM (SELECT *, {lagc}, lag(is_deleted) OVER w AS p_del FROM {d} WINDOW w AS (PARTITION BY {k} ORDER BY valid_from)) WHERE p_del IS NOT NULL AND {same} AND is_deleted = p_del",
        "version_id уникален":
            f"SELECT count(*) - count(DISTINCT version_id) FROM {d}",
    }
    return {name: con.execute(sql).fetchone()[0] for name, sql in q.items()}


def oracle_compare(con, oracle, delete_ts):
    grid = [datetime(2026, 1, 1) + timedelta(days=7 * i) for i in range(27)]
    grid += [datetime(2026, 3, 1), datetime(2026, 2, 6), datetime(2026, 2, 8), datetime(2026, 6, 30),
             delete_ts - timedelta(days=1), delete_ts + timedelta(days=1), datetime(2026, 12, 31)]
    total = bad = 0
    examples = []
    for tbl, cfg in TABLES.items():
        keys = sorted(k for (t, k) in oracle.versions if t == tbl)
        con.execute("CREATE OR REPLACE TABLE g AS SELECT * FROM (VALUES " +
                    ",".join(f"({k},TIMESTAMP '{d.isoformat(sep=' ')}')" for k in keys for d in grid) + f") t({cfg['key']}, d)")
        cols = ", ".join(f"m.{c}" for c in cfg["tracked"])
        rows = con.execute(f"""
            SELECT g.{cfg['key']}, g.d, count(m.version_id) AS n, {', '.join(f'any_value(m.{c})' for c in cfg['tracked'])}
            FROM g LEFT JOIN read_parquet('{dim_path(tbl)}') m
              ON m.{cfg['key']} = g.{cfg['key']} AND m.valid_from <= g.d
             AND (m.valid_to IS NULL OR g.d < m.valid_to) AND NOT m.is_deleted
            GROUP BY g.{cfg['key']}, g.d""").fetchall()
        for r in rows:
            k, d, n = r[0], r[1], r[2]
            got = None if n == 0 else tuple(str(x) for x in r[3:])
            exp = oracle.as_of(tbl, k, d)
            exp = None if exp is None else tuple(str(x) for x in exp)
            total += 1
            if n > 1 or got != exp:
                bad += 1
                if len(examples) < 5:
                    examples.append((tbl, k, str(d), exp, got, n))
    return total, bad, examples



def mutation_test(con, oracle, delete_ts):
    
    p = dim_path("accounts")
    backup = p.with_suffix(".bak")
    shutil.copy(p, backup)
    res = {}
    try:
        m = duckdb.connect()
        m.execute(f"CREATE TABLE t AS SELECT * FROM read_parquet('{backup}')")
        m.execute("UPDATE t SET owner = 'ПОДМЕНА' WHERE account_id = 101 AND valid_from = TIMESTAMP '2026-03-05 14:00:00'")
        m.execute(f"COPY t TO '{p}' (FORMAT parquet)")
        _, bad, _ = oracle_compare(con, oracle, delete_ts)
        res["подмена владельца в одной версии -> расхождений с оракулом"] = bad
        shutil.copy(backup, p)
        m.execute(f"CREATE OR REPLACE TABLE t AS SELECT * FROM read_parquet('{backup}')")
        m.execute("UPDATE t SET valid_to = valid_to + INTERVAL 1 DAY WHERE account_id = 101 AND valid_from = TIMESTAMP '2026-01-10 09:00:00'")
        m.execute(f"COPY t TO '{p}' (FORMAT parquet)")
        res["сдвиг valid_to (пересечение интервалов) -> нарушений инвариантов"] = sum(invariants(con, "accounts").values())
        shutil.copy(backup, p)
        m.execute(f"CREATE OR REPLACE TABLE t AS SELECT * FROM read_parquet('{backup}') WHERE NOT (account_id = 101 AND valid_from = TIMESTAMP '2026-03-05 14:00:00')")
        m.execute(f"COPY t TO '{p}' (FORMAT parquet)")
        _, bad2, _ = oracle_compare(con, oracle, delete_ts)
        res["потеря одной версии -> расхождений с оракулом"] = bad2
    finally:
        shutil.copy(backup, p)
        backup.unlink()
    return res

def main(n_updates=3000):
    shutil.rmtree(LAKE, ignore_errors=True)
    OUT.mkdir(exist_ok=True)
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT version()")
    log("PostgreSQL:", cur.fetchone()[0][:60])
    cur.execute("SHOW wal_level")
    log("wal_level =", cur.fetchone()[0])
    cur.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s", (SLOT,))
    cur.execute(PG_DDL)
    cur.execute("SELECT pg_create_logical_replication_slot(%s, 'test_decoding')", (SLOT,))
    log("слот логической репликации создан:", SLOT)
    conn.autocommit = False

    oracle, scratch = Oracle(), Oracle()
    steps = handwritten()
    bulk_steps = bulk(scratch, n_updates=n_updates)
    waves = {}
    for s in steps + bulk_steps:
        waves.setdefault(s["wave"], []).append(s)

    stats, all_env, batch_info = Counter(), {}, {}
    log("\n=== Микробатчи: источник -> WAL -> bronze -> SCD2 ===")
    for w in sorted(waves):
        run_wave(conn, waves[w], oracle, stats)
        conn.autocommit = True
        env = read_changes(conn.cursor(), SLOT)
        conn.autocommit = False
        all_env[w] = env
        f = write_bronze(w, env)
        ops = Counter(e["payload"]["op"] for e in env)
        res = apply_batch(env)
        batch_info[w] = dict(source_steps=len(waves[w]), cdc_events=len(env), ops=dict(ops), apply=res)
        log(f"батч {w}: изменений в источнике {len(waves[w])}, событий CDC {len(env)} {dict(ops)} -> {f.name}")
        for tbl, r in res.items():
            log(f"    {tbl:<9} принято {r['events']:>5}, поздних {r['late']:>3}, строк в dim {r['dim_rows_before']:>5} -> {r['dim_rows_after']:>5}, {r['seconds']} c")
    delete_ts = next(s["ts"] for s in steps if s["op"] == "delete")

    con = duckdb.connect()
    log("\n=== Проверка 1. Инварианты SCD2 (должно быть 0) ===")
    inv_bad = 0
    for tbl in TABLES:
        for name, v in invariants(con, tbl).items():
            inv_bad += v
            log(f"  [{'OK' if v == 0 else 'FAIL'}] {tbl}: {name}: {v}")

    log("\n=== Проверка 2. Сравнение с независимым оракулом (состояние «на дату») ===")
    total, bad, examples = oracle_compare(con, oracle, delete_ts)
    log(f"  сравнено (таблица, ключ, дата): {total}, расхождений: {bad}")
    for e in examples:
        log("   ", e)

    log("\n=== Проверка 3. Текущее состояние dim = таблицы источника (кроме ключей с поздними событиями) ===")
    conn.autocommit = True
    cur = conn.cursor()
    mism = checked = 0
    quarantined = {(t, k) for (t, k, _) in oracle.quarantine}
    for tbl, cfg in TABLES.items():
        cur.execute(f"SELECT {cfg['key']}, {', '.join(cfg['tracked'])} FROM {tbl}")
        src = {r[0]: tuple(str(x) for x in r[1:]) for r in cur.fetchall()}
        dm = {r[0]: tuple(str(x) for x in r[1:]) for r in con.execute(
            f"SELECT {cfg['key']}, {', '.join(cfg['tracked'])} FROM read_parquet('{dim_path(tbl)}') WHERE is_current AND NOT is_deleted").fetchall()}
        for k in set(src) | set(dm):
            if (tbl, k) in quarantined:
                continue
            checked += 1
            mism += src.get(k) != dm.get(k)
    log(f"  сравнено ключей: {checked}, расхождений: {mism}  (ключей с поздними событиями исключено: {len(quarantined)})")

    log("\n=== Проверка 4. Идемпотентность и дубли доставки ===")
    before = dump_dims()
    r = apply_batch(all_env[2])                   
    same_after_replay = dump_dims() == before
    log(f"  повтор батча 2 (watermark по LSN): принято событий {sum(x['events'] for x in r.values())}, dim не изменился: {same_after_replay}")
    snap = LAKE.parent / "lake_snapshot"
    shutil.rmtree(snap, ignore_errors=True)
    shutil.copytree(LAKE, snap)
    
    shutil.rmtree(LAKE)
    apply_batch(all_env[1])
    single = dump_dims()
    shutil.rmtree(LAKE)
    apply_batch(all_env[1] + all_env[1])
    dup_same = dump_dims() == single
    log(f"  батч 1 доставлен дважды в одной пачке: результат совпадает с однократной доставкой: {dup_same}")
    shutil.rmtree(LAKE)
    shutil.copytree(snap, LAKE)
    shutil.rmtree(snap)

    log("\n=== Проверка 5. Мутационный тест: проверки обязаны ловить намеренно испорченные данные ===")
    mt = mutation_test(con, oracle, delete_ts)
    for name, v in mt.items():
        log(f"  [{'OK' if v > 0 else 'FAIL: ошибка НЕ поймана'}] {name}: {v}")
    mut_ok = all(v > 0 for v in mt.values())
    assert oracle_compare(con, oracle, delete_ts)[1] == 0, "dim не восстановлен после мутаций"

    log("\n=== Запросы «на дату» из задания ===")
    q1 = con.execute(f"""SELECT account_id, owner, valid_from, valid_to FROM read_parquet('{dim_path('accounts')}')
        WHERE account_id = 101 AND valid_from <= TIMESTAMP '2026-03-01' AND (valid_to IS NULL OR TIMESTAMP '2026-03-01' < valid_to)""").fetchall()
    log("Кто был владельцем счёта 101 на 1 марта 2026?")
    log(table_str(["account_id", "owner", "valid_from", "valid_to"], q1))
    q2 = con.execute(f"""SELECT order_id, status AS status_before_cancel, valid_from, valid_to FROM (
        SELECT *, lead(status) OVER (PARTITION BY order_id ORDER BY valid_from) AS next_status
        FROM read_parquet('{dim_path('orders')}') WHERE order_id = 5001) WHERE next_status = 'CANCELLED'""").fetchall()
    log("\nКакой статус был у заказа 5001 до отмены?")
    log(table_str(["order_id", "status_before_cancel", "valid_from", "valid_to"], q2))
    h = con.execute(f"SELECT account_id, owner, address, status, valid_from, valid_to, is_current FROM read_parquet('{dim_path('accounts')}') WHERE account_id IN (101) ORDER BY valid_from").fetchall()
    log("\nПолная история счёта 101 (SCD Type 2):")
    log(table_str(["account_id", "owner", "address", "status", "valid_from", "valid_to", "cur"], h))
    h = con.execute(f"SELECT order_id, status, amount, valid_from, valid_to, is_current FROM read_parquet('{dim_path('orders')}') WHERE order_id IN (5001) ORDER BY valid_from").fetchall()
    log("\nПолная история заказа 5001:")
    log(table_str(["order_id", "status", "amount", "valid_from", "valid_to", "cur"], h))
    h = con.execute(f"SELECT order_id, status, valid_from, valid_to, is_current, is_deleted FROM read_parquet('{dim_path('orders')}') WHERE order_id = 5003 ORDER BY valid_from").fetchall()
    log("\nЗаказ 5003 (физически удалён в источнике — надгробие с is_deleted):")
    log(table_str(["order_id", "status", "valid_from", "valid_to", "cur", "deleted"], h))
    h = con.execute(f"SELECT account_id, owner, event_time, current_valid_from FROM read_parquet('{quarantine_path('accounts')}') ORDER BY event_time LIMIT 5").fetchall()
    log("\nКарантин (события старше текущей версии), первые 5:")
    log(table_str(["account_id", "owner", "event_time", "current_valid_from"], h))

    summary = {
        "events_total": sum(b["cdc_events"] for b in batch_info.values()),
        "oracle_checks": total, "oracle_mismatches": bad,
        "invariant_violations": inv_bad, "source_vs_dim_checked": checked, "source_vs_dim_mismatches": mism,
        "mutation_tests_detected": mt, "replay_idempotent": same_after_replay, "duplicates_in_batch_ok": dup_same,
        "late_events_quarantined": len(oracle.quarantine), "batches": batch_info,
        "dim_versions": {t: con.execute(f"SELECT count(*) FROM read_parquet('{dim_path(t)}')").fetchone()[0] for t in TABLES},
        "source_rows": {},
    }
    for t in TABLES:
        cur.execute(f"SELECT count(*) FROM {t}")
        summary["source_rows"][t] = cur.fetchone()[0]
    ok = (bad == 0 and inv_bad == 0 and mism == 0 and same_after_replay and dup_same and mut_ok)
    summary["ALL_CHECKS_PASSED"] = ok
    log("\n=== ИТОГ ===")
    log(json.dumps({k: v for k, v in summary.items() if k != "batches"}, ensure_ascii=False, indent=2))
    log("ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ" if ok else "ЕСТЬ ОШИБКИ")
    (OUT / "demo_run.txt").write_text("\n".join(LOG) + "\n", encoding="utf-8")
    (OUT / "demo_metrics.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    cur.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]) if len(sys.argv) > 1 else 3000))


import json
import os
import sys
import time
from datetime import datetime, timedelta

from confluent_kafka import Consumer
import trino

sys.path.insert(0, "/app/demo")
from scd2_sql import dim_ddl, late_sql, rebuild_sql   
from scenario import TABLES                            

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
MAX_EV = int(os.environ.get("BATCH_MAX_EVENTS", "500"))
SECS = float(os.environ.get("BATCH_SECONDS", "5"))
TS = os.environ.get("TS_TYPE", "TIMESTAMP(6)")   


def conn():
    return trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=8080, user="consumer",
                               catalog="iceberg", schema="silver")


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def lit(v, typ):
    """SQL-литерал для VALUES."""
    if v is None:
        return "NULL"
    if typ == "TIMESTAMP":
        return f"TIMESTAMP '{v}'"
    if typ == "BOOLEAN":
        return "TRUE" if v else "FALSE"
    if typ.startswith("DECIMAL"):
        return f"CAST('{v}' AS {typ})"
    if typ in ("INTEGER", "BIGINT"):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def to_dt(v):
    """Debezium (adaptive_time_microseconds): TIMESTAMP -> микросекунды от эпохи."""
    if isinstance(v, (int, float)):
        return datetime(1970, 1, 1) + timedelta(microseconds=int(v) if abs(v) > 1e14 else int(v) * 1000)
    return datetime.fromisoformat(v)


def init_schema(cur):
    for s in ("bronze", "silver", "stage"):
        run(cur, f"CREATE SCHEMA IF NOT EXISTS iceberg.{s}")
    run(cur, "CREATE TABLE IF NOT EXISTS iceberg.bronze.cdc_events "
             "(source_table VARCHAR, lsn BIGINT, op VARCHAR, ts_ms BIGINT, payload VARCHAR)")
    for tbl, cfg in TABLES.items():
        run(cur, dim_ddl(cfg, f"iceberg.silver.{cfg['dim']}", cfg["types"], TS))
        run(cur, dim_ddl(cfg, f"iceberg.stage.rebuilt_{tbl}", cfg["types"], TS))
        cols = ", ".join(f"{c} {cfg['types'][c]}" for c in [cfg["key"]] + cfg["tracked"])
        run(cur, f"CREATE TABLE IF NOT EXISTS iceberg.stage.ev_{tbl} ({cols}, event_time {TS}, "
                 f"is_deleted BOOLEAN, lsn BIGINT)")
        run(cur, f"CREATE TABLE IF NOT EXISTS iceberg.silver.quarantine_{tbl} ({cols}, event_time {TS}, "
                 f"is_deleted BOOLEAN, lsn BIGINT, current_valid_from {TS})")


def normalize(msgs, tbl):
    cfg, rows, seen = TABLES[tbl], [], set()
    for topic, val in msgs:
        if topic != f"cdc.public.{tbl}" or val is None:
            continue
        p = val.get("payload", val)
        lsn = p["source"]["lsn"]
        if lsn in seen:
            continue
        seen.add(lsn)
        if p["op"] in ("c", "u", "r"):
            img, deleted, t = p["after"], False, to_dt(p["after"]["updated_at"])
        else:
            img, deleted = p["before"], True
            t = datetime(1970, 1, 1) + timedelta(milliseconds=p["ts_ms"])
        rows.append([img[cfg["key"]]] + [img.get(c) for c in cfg["tracked"]] + [str(t), deleted, lsn])
    return rows


def apply_batch(cur, msgs):
    for tbl, cfg in TABLES.items():
        rows = normalize(msgs, tbl)
        if not rows:
            continue
        k, tr = cfg["key"], cfg["tracked"]
        cols = [k] + tr
        
        keys = ",".join(str(r[0]) for r in rows)
        done = dict(run(cur, f"SELECT {k}, max(src_lsn) FROM iceberg.silver.{cfg['dim']} WHERE {k} IN ({keys}) GROUP BY {k}"))
        rows = [r for r in rows if r[-1] > (done.get(r[0]) or 0)]
        if not rows:
            continue
        types = [cfg["types"][c] for c in cols] + ["TIMESTAMP", "BOOLEAN", "BIGINT"]
        values = ",".join("(" + ",".join(lit(v, t) for v, t in zip(r, types)) + ")" for r in rows)
        ev, dim = f"iceberg.stage.ev_{tbl}", f"iceberg.silver.{cfg['dim']}"
        reb, quar = f"iceberg.stage.rebuilt_{tbl}", f"iceberg.silver.quarantine_{tbl}"
        run(cur, f"DELETE FROM {ev}")
        run(cur, f"INSERT INTO {ev} VALUES {values}")
        run(cur, f"DELETE FROM {reb}")
        run(cur, f"INSERT INTO {reb} {rebuild_sql(cfg, ev, dim)}")         
        run(cur, f"INSERT INTO {quar} SELECT * FROM ({late_sql(cfg, ev, dim)}) l "
                 f"WHERE NOT EXISTS (SELECT 1 FROM {quar} q WHERE q.{k} = l.{k} AND q.lsn = l.lsn)")
        run(cur, f"DELETE FROM {dim} WHERE is_current AND {k} IN (SELECT {k} FROM {ev})")
        run(cur, f"INSERT INTO {dim} SELECT * FROM {reb}")
    raw = []
    for topic, val in msgs:
        if val is None:
            continue
        p = val.get("payload", val)
        raw.append("('%s', %d, '%s', %d, '%s')" % (p["source"]["table"], p["source"]["lsn"], p["op"], p["ts_ms"],
                                                   json.dumps(val, ensure_ascii=False).replace("'", "''")))
    if raw:
        run(cur, "INSERT INTO iceberg.bronze.cdc_events VALUES " + ",".join(raw))  


def main():
    t = conn()
    cur = t.cursor()
    init_schema(cur)
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "scd2-consumer", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    c.subscribe(["cdc.public.accounts", "cdc.public.orders"])
    print("consumer started; micro-batch: %s events or %ss" % (MAX_EV, SECS), flush=True)
    while True:
        msgs, t0 = [], time.time()
        while len(msgs) < MAX_EV and time.time() - t0 < SECS:
            m = c.poll(0.5)
            if m is None or m.error():
                continue
            msgs.append((m.topic(), json.loads(m.value()) if m.value() else None))
        if not msgs:
            continue
        apply_batch(cur, msgs)
        c.commit(asynchronous=False)
        print(f"batch applied: {len(msgs)} events", flush=True)


if __name__ == "__main__":
    main()


import json
import os
import sys
from datetime import datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
os.environ["TS_TYPE"] = "TIMESTAMP"
sys.path.insert(0, str(ROOT / "consumer"))
sys.path.insert(0, str(ROOT / "demo"))
sys.modules.setdefault("confluent_kafka", type(sys)("confluent_kafka")).Consumer = object
sys.modules.setdefault("trino", type(sys)("trino"))
import consumer  
from scenario import TABLES  


class DuckCursor:
    def __init__(self):
        self.con = duckdb.connect()
        self.con.execute("ATTACH ':memory:' AS iceberg")
        self.log = []

    def execute(self, sql):
        self.log.append(sql)
        self.res = self.con.execute(sql)

    def fetchall(self):
        try:
            return self.res.fetchall()
        except Exception:
            return []


def to_micros(s):
    return int((datetime.fromisoformat(s) - datetime(1970, 1, 1)).total_seconds() * 1_000_000)


def debezium_style(env):
    p = json.loads(json.dumps(env["payload"]))
    for img in (p["before"], p["after"]):
        if img and img.get("updated_at"):
            img["updated_at"] = to_micros(img["updated_at"])
    return (f"cdc.public.{p['source']['table']}", p)              


cur = DuckCursor()
consumer.init_schema(cur)
files = sorted((ROOT / "demo/lake/bronze/cdc_events").glob("batch_*.jsonl"))
assert files, "сначала запустите demo/run_demo.py"
total = 0
for f in files:
    msgs = [debezium_style(json.loads(l)) for l in f.read_text(encoding="utf-8").splitlines() if l.strip()]
    consumer.apply_batch(cur, msgs)
    total += len(msgs)
    if f.name == "batch_2.jsonl":                                 
        consumer.apply_batch(cur, msgs)
print(f"обработано событий: {total} (батч 2 доставлен дважды)")

ref = duckdb.connect()
bad = 0
for tbl, cfg in TABLES.items():
    k = cfg["key"]
    got = cur.con.execute(f"SELECT * FROM iceberg.silver.{cfg['dim']} ORDER BY {k}, valid_from").fetchall()
    exp = ref.execute(f"SELECT * FROM read_parquet('{ROOT}/demo/lake/silver/{cfg['dim']}/data.parquet') ORDER BY {k}, valid_from").fetchall()
    gq = cur.con.execute(f"SELECT count(*) FROM iceberg.silver.quarantine_{tbl}").fetchone()[0]
    qp = ROOT / f"demo/lake/silver/quarantine_{tbl}/data.parquet"
    eq = ref.execute(f"SELECT count(*) FROM read_parquet('{qp}')").fetchone()[0] if qp.exists() else 0
    same = got == exp
    bad += (not same) + (gq != eq)
    print(f"{tbl:<9} версий: consumer={len(got)}, demo={len(exp)}, идентичны: {same}; карантин: {gq} / {eq}")
bronze = cur.con.execute("SELECT count(*) FROM iceberg.bronze.cdc_events").fetchone()[0]
print("строк в bronze.cdc_events:", bronze)
print("РЕЗУЛЬТАТ:", "потребитель даёт тот же результат, что демонстрация" if bad == 0 else "РАСХОЖДЕНИЯ")
sys.exit(1 if bad else 0)

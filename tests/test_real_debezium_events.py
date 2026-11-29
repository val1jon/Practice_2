
import json
import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
os.environ["TS_TYPE"] = "TIMESTAMP"
sys.path.insert(0, str(ROOT / "consumer"))
sys.path.insert(0, str(ROOT / "demo"))
sys.modules.setdefault("confluent_kafka", type(sys)("confluent_kafka")).Consumer = object
sys.modules.setdefault("trino", type(sys)("trino"))
import consumer  


class DuckCursor:
    def __init__(self):
        self.con = duckdb.connect()
        self.con.execute("ATTACH ':memory:' AS iceberg")

    def execute(self, sql):
        self.res = self.con.execute(sql)

    def fetchall(self):
        try:
            return self.res.fetchall()
        except Exception:
            return []


events = [json.loads(l) for l in (ROOT / "output" / "debezium_events.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
cur = DuckCursor()
consumer.init_schema(cur)
msgs = [("cdc.public.accounts", e) for e in events]
consumer.apply_batch(cur, msgs)
consumer.apply_batch(cur, msgs)         

rows = cur.con.execute("SELECT account_id, owner, address, status, valid_from, valid_to, is_current "
                       "FROM iceberg.silver.dim_account_scd2 ORDER BY valid_from").fetchall()
print("Версии счёта 101 (SCD2), построенные из РЕАЛЬНЫХ событий Debezium:")
for r in rows:
    print("  ", r)
owner = cur.con.execute("SELECT owner FROM iceberg.silver.dim_account_scd2 WHERE account_id=101 AND "
                        "valid_from <= TIMESTAMP '2026-03-01' AND (valid_to IS NULL OR TIMESTAMP '2026-03-01' < valid_to)").fetchone()[0]
print("Владелец счёта 101 на 1 марта 2026:", owner)
ok = (len(rows) == 2 and owner == "Иванов Иван" and rows[1][6] is True and str(rows[0][4]) == "2026-01-10 09:00:00"
      and str(rows[1][4]) == "2026-03-05 14:00:00")
print("РЕЗУЛЬТАТ:", "верно" if ok else "ОШИБКА")
sys.exit(0 if ok else 1)

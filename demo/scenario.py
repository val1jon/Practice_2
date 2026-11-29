
import random
from datetime import datetime, timedelta

TABLES = {
    "accounts": dict(key="account_id", tracked=["owner", "address", "status"], dim="dim_account_scd2",
                     types={"account_id": "INTEGER", "owner": "VARCHAR", "address": "VARCHAR",
                            "status": "VARCHAR"}),
    "orders": dict(key="order_id", tracked=["account_id", "status", "amount"], dim="dim_order_scd2",
                   types={"order_id": "INTEGER", "account_id": "INTEGER", "status": "VARCHAR",
                          "amount": "DECIMAL(12,2)"}),
}

PG_DDL = """
DROP TABLE IF EXISTS accounts, orders CASCADE;
CREATE TABLE accounts (
  account_id INT PRIMARY KEY, owner TEXT NOT NULL, address TEXT NOT NULL,
  status TEXT NOT NULL, updated_at TIMESTAMP NOT NULL);
CREATE TABLE orders (
  order_id INT PRIMARY KEY, account_id INT NOT NULL, status TEXT NOT NULL,
  amount NUMERIC(12,2) NOT NULL, updated_at TIMESTAMP NOT NULL);
ALTER TABLE accounts REPLICA IDENTITY FULL;   -- в WAL попадает ПОЛНЫЙ before-образ строки
ALTER TABLE orders   REPLICA IDENTITY FULL;
"""


def D(s):
    return datetime.fromisoformat(s)


def S(wave, table, op, key, ts=None, txn=None, **vals):
    return dict(wave=wave, table=table, op=op, key=key, ts=ts, txn=txn, vals=vals)


def handwritten():
    """Небольшой читаемый сценарий: ровно те вопросы, что в задании."""
    A, O = "accounts", "orders"
    return [
       
        S(1, A, "insert", 101, D("2026-01-10 09:00"), owner="Иванов Иван", address="Москва, Тверская 1", status="ACTIVE"),
        S(1, A, "insert", 102, D("2026-01-12 10:00"), owner="Смирнова Анна", address="Казань, Баумана 5", status="ACTIVE"),
        S(1, A, "insert", 103, D("2026-01-15 11:00"), owner="ООО Ромашка", address="Самара, Ленина 10", status="ACTIVE"),
        S(1, A, "update", 101, D("2026-02-20 12:00"), address="Санкт-Петербург, Невский 20"),      
        S(1, O, "insert", 5001, D("2026-02-01 10:00"), account_id=101, status="NEW", amount="1500.00"),
        S(1, O, "update", 5001, D("2026-02-02 10:00"), status="PAID"),
        S(1, O, "update", 5001, D("2026-02-05 10:00"), status="SHIPPED"),
        S(1, O, "update", 5001, D("2026-02-07 10:00"), status="CANCELLED"),                        
        S(1, O, "insert", 5002, D("2026-02-10 10:00"), account_id=102, status="NEW", amount="700.00"),
        S(1, O, "update", 5002, D("2026-02-11 10:00")),     
        S(1, A, "update", 103, D("2026-02-25 09:30"), status="SUSPENDED"),
        
        S(2, A, "update", 101, D("2026-03-05 14:00"), owner="Петров Пётр"),                         
        S(2, A, "update", 101, D("2026-04-15 10:00"), txn="t1", status="FROZEN"),                   
        S(2, A, "update", 101, D("2026-04-15 10:00"), txn="t1", address="Москва, Арбат 7"),         
        S(2, A, "update", 103, D("2026-02-01 08:00"), owner="ООО Ромашка-2"),                        
        S(2, O, "update", 5002, D("2026-03-02 10:00"), status="SHIPPED"),
        S(2, O, "insert", 5003, D("2026-03-10 10:00"), account_id=103, status="NEW", amount="99.90"),
        S(2, O, "delete", 5003, None),                                                              
    ]


def bulk(oracle, n_accounts=500, n_updates=3000, n_late=150, seed=42):
    """Массовая нагрузка. Волна 3: вставки + монотонные по времени обновления; волна 4: поздние события."""
    rnd = random.Random(seed)
    owners = [f"Владелец {i:03d}" for i in range(80)]
    addrs = [f"Город {i % 40}, ул. {i % 17} д. {i % 90 + 1}" for i in range(150)]
    sts = ["ACTIVE", "SUSPENDED", "FROZEN", "CLOSED"]
    steps, last = [], {}
    base, end = D("2026-01-05 00:00"), D("2026-06-30 00:00")
    for i in range(n_accounts):
        k, ts = 1000 + i, base + timedelta(days=rnd.randint(0, 40), minutes=rnd.randint(0, 1439))
        steps.append(S(3, "accounts", "insert", k, ts, owner=rnd.choice(owners),
                       address=rnd.choice(addrs), status="ACTIVE"))
        last[k] = ts
    for _ in range(n_updates):
        k = 1000 + rnd.randrange(n_accounts)
        ts = last[k] + timedelta(days=rnd.randint(1, 25), minutes=rnd.randint(0, 1439))
        if ts > end:
            continue
        r, vals = rnd.random(), {}
        if r < 0.10:
            pass                                         
        elif r < 0.45:
            vals["owner"] = rnd.choice(owners)
        elif r < 0.80:
            vals["address"] = rnd.choice(addrs)
        else:
            vals["status"] = rnd.choice(sts)
        steps.append(S(3, "accounts", "update", k, ts, **vals))
        last[k] = ts
    for s in steps:                                       
        oracle.apply(s)
    for k in rnd.sample(sorted(last), n_late):        
        cur_from = oracle.versions[("accounts", k)][-1]["t"]
        ts = max(base, cur_from - timedelta(days=rnd.randint(1, 20), minutes=rnd.randint(1, 600)))
        s = S(4, "accounts", "update", k, ts, owner=rnd.choice(owners))
        steps.append(s)
        oracle.apply(s)
    return steps


class Oracle:
    """Простая последовательная модель SCD2 (независимая от SQL-реализации)."""

    def __init__(self):
        self.rows, self.versions, self.quarantine = {}, {}, []

    def apply(self, s):
        tbl, k = s["table"], s["key"]
        cfg = TABLES[tbl]
        row = self.rows.setdefault((tbl, k), {})
        deleted = s["op"] == "delete"
        if not deleted:
            row.update(s["vals"])
            if tbl == "orders" and "amount" in row:
                row["amount"] = f"{float(row['amount']):.2f}"
        vals = tuple(row.get(c) for c in cfg["tracked"])
        t = s["ts"]
        vers = self.versions.setdefault((tbl, k), [])
        if vers:
            last = vers[-1]
            if t < last["t"]:
                self.quarantine.append((tbl, k, t))
                return "late"
            if t == last["t"]:
                last["vals"], last["deleted"] = vals, deleted
                if len(vers) > 1 and vers[-2]["vals"] == vals and vers[-2]["deleted"] == deleted:
                    vers.pop()
                return "same_ts"
            if last["vals"] == vals and last["deleted"] == deleted:
                return "noop"
        vers.append(dict(t=t, vals=vals, deleted=deleted))
        return "new_version"

    def as_of(self, tbl, k, d):
        cur = None
        for v in self.versions.get((tbl, k), []):
            if v["t"] <= d:
                cur = v
            else:
                break
        return None if cur is None or cur["deleted"] else cur["vals"]

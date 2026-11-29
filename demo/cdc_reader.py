
import re
from datetime import datetime, timezone
from decimal import Decimal

TUPLE_RE = re.compile(r"(\w+)\[([^\]]+)\]:('(?:[^']|'')*'|\S+)")
LINE_RE = re.compile(r"table (\w+)\.(\w+): (INSERT|UPDATE|DELETE):\s*(.*)$", re.S)
COMMIT_RE = re.compile(r"COMMIT (\d+) \(at (.+)\)")


def lsn_to_int(lsn: str) -> int:
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def _value(typ: str, raw: str):
    if raw == "null":
        return None
    if raw.startswith("'"):
        raw = raw[1:-1].replace("''", "'")
    if typ.startswith(("integer", "bigint", "smallint")):
        return int(raw)
    if typ.startswith("numeric"):
        return str(Decimal(raw))
    if typ.startswith("boolean"):
        return raw in ("t", "true")
    return raw 


def parse_tuple(s: str) -> dict:
    return {name: _value(typ, raw) for name, typ, raw in TUPLE_RE.findall(s)}


def read_changes(cur, slot: str):
    """Забирает (и подтверждает) накопленные в слоте изменения -> список конвертов Debezium."""
    cur.execute(
        "SELECT lsn::text, xid::text, data FROM pg_logical_slot_get_changes(%s, NULL, NULL, "
        "'include-xids', '1', 'include-timestamp', '1')", (slot,))
    rows = cur.fetchall()
    commit_ms = {}
    for _, xid, data in rows:
        m = COMMIT_RE.match(data)
        if m:
            ts = datetime.fromisoformat(m.group(2).replace("+00", "+00:00"))
            commit_ms[m.group(1)] = int(ts.timestamp() * 1000)
    out = []
    for lsn, xid, data in rows:
        m = LINE_RE.match(data)
        if not m:
            continue                                  
        schema, table, kind, body = m.groups()
        before = after = None
        if kind == "INSERT":
            after, op = parse_tuple(body), "c"
        elif kind == "UPDATE":
            old, new = body.split(" new-tuple: ")
            before, after, op = parse_tuple(old.replace("old-key: ", "", 1)), parse_tuple(new), "u"
        else:
            before, op = parse_tuple(body), "d"
        ts = commit_ms[xid]
        out.append({"payload": {
            "before": before, "after": after, "op": op, "ts_ms": ts,
            "source": {"db": "cdc_demo", "schema": schema, "table": table,
                       "lsn": lsn_to_int(lsn), "txId": int(xid), "ts_ms": ts}}})
    return out


def event_time_utc(ts_ms: int) -> datetime:
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).replace(tzinfo=None)

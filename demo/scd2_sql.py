


def _cols(cfg):
    return [cfg["key"]] + cfg["tracked"]


def _ev_cols(cfg):
    return _cols(cfg) + ["event_time", "is_deleted", "lsn"]


def _sel(cols, alias=None):
    p = f"{alias}." if alias else ""
    return ", ".join(f"{p}{c}" for c in cols)


def _cte_prefix(cfg, events, dim):
    k = cfg["key"]
    ev_cols = _ev_cols(cfg)
    return f"""affected AS (SELECT DISTINCT {k} FROM {events}),
cur AS (
  SELECT {_sel(_cols(cfg), 'd')}, d.valid_from AS event_time, d.is_deleted, d.src_lsn AS lsn
  FROM {dim} d JOIN affected a ON d.{k} = a.{k}
  WHERE d.is_current
),
ev_ok AS (
  SELECT {_sel(ev_cols, 'e')}
  FROM {events} e LEFT JOIN cur c ON e.{k} = c.{k}
  WHERE c.{k} IS NULL OR e.event_time >= c.event_time
)"""


def rebuild_sql(cfg, events, dim):
    """SELECT, возвращающий новые строки dim для затронутых ключей (в схеме dim)."""
    k, tr = cfg["key"], cfg["tracked"]
    ev_cols = _ev_cols(cfg)
    part = f"PARTITION BY {k} ORDER BY event_time"
    lag_cols = ",\n    ".join(f"lag({c}) OVER ({part}) AS p_{c}" for c in tr)
    same = " AND ".join(f"{c} IS NOT DISTINCT FROM p_{c}" for c in tr)
    return f"""
WITH {_cte_prefix(cfg, events, dim)},
u AS (
  SELECT {_sel(ev_cols)} FROM cur
  UNION ALL
  SELECT {_sel(ev_cols)} FROM ev_ok
),
dd AS (
  SELECT u.*, row_number() OVER (PARTITION BY {k}, event_time ORDER BY lsn DESC) AS rn FROM u
),
d1 AS (SELECT {_sel(ev_cols)} FROM dd WHERE rn = 1),
lg AS (
  SELECT d1.*,
    lag(event_time) OVER ({part}) AS p_time,
    {lag_cols},
    lag(is_deleted) OVER ({part}) AS p_del
  FROM d1
),
kept AS (
  SELECT {_sel(ev_cols)} FROM lg
  WHERE p_time IS NULL OR NOT ({same} AND is_deleted = p_del)
)
SELECT
  CAST({k} AS VARCHAR) || '|' || CAST(event_time AS VARCHAR) AS version_id,
  {_sel(_cols(cfg))},
  event_time AS valid_from,
  lead(event_time) OVER ({part}) AS valid_to,
  (lead(event_time) OVER ({part}) IS NULL) AS is_current,
  is_deleted,
  lsn AS src_lsn
FROM kept
"""


def late_sql(cfg, events, dim):
    k = cfg["key"]
    ev_cols = _ev_cols(cfg)
    return f"""
WITH {_cte_prefix(cfg, events, dim)}
SELECT {_sel(ev_cols, 'e')}, c.event_time AS current_valid_from
FROM {events} e JOIN cur c ON e.{k} = c.{k}
WHERE e.event_time < c.event_time
"""


def dim_ddl(cfg, name, types, ts="TIMESTAMP"):
    k = cfg["key"]
    cols = [f"{k} {types[k]}"] + [f"{c} {types[c]}" for c in cfg["tracked"]]
    return (f"CREATE TABLE IF NOT EXISTS {name} (\n  version_id VARCHAR,\n  " + ",\n  ".join(cols)
            + f",\n  valid_from {ts},\n  valid_to {ts},\n  is_current BOOLEAN,\n"
              "  is_deleted BOOLEAN,\n  src_lsn BIGINT\n)")

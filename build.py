#!/usr/bin/env python3
"""Build and test the storage and Predictive Optimization (PO) dashboard.

Usage
  python3 build.py                                     write dashboards/storage_po.lvdash.json
  python3 build.py --test --profile P --warehouse W    also run every dataset query and print timings
  python3 build.py --test-params --profile P --warehouse W
                                                       run each query with its dashboard parameters bound
  Add --only ds_a,ds_b to test only some datasets.

Every query reads only the system.storage tables. Nothing here writes to a workspace.
`databricks bundle deploy` does that.
"""
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).parent

# Source tables. --profile and --warehouse fill in where test queries run.
TARGETS = {
    "system": {
        "TM": "system.storage.table_metrics_history",
        "PO": "system.storage.predictive_optimization_operations_history",
        "profile": None,
        "warehouse": None,
    },
}

# Thresholds used by the action rules and lists. Agree the defaults with the team that uses the dashboard.
# Thresholds marked True become dashboard parameters with a text box in the filter panel, so viewers
# can change them without editing a query, and the value here is the default. The rest are fixed
# assumptions written into the queries.
# key: (value, parameter type, filter label, shown as a filter)
THRESHOLDS = {
    "REVIEW_MIN_TB": ("1", "DECIMAL", "Minimum overhead (TB)", True),
    "VAC_MIN_TB": ("1", "DECIMAL", "Vacuum backlog (TB)", True),
    "VAC_PO_DAYS": ("7", "INTEGER", "Days without a PO VACUUM", False),
    "OTHER_MIN_TB": ("20", "DECIMAL", "Steady other storage (TB)", False),
    "OTHER_MIN_PCT": ("25", "DECIMAL", "Steady other storage vs live (%)", False),
    "OTHER_DAYS": ("30", "INTEGER", "Steady other storage window (days)", False),
    "OTHER_MIN_READINGS": ("3", "INTEGER", "Steady other storage readings", False),
    "CLONE_DROPPED_DAYS": ("30", "INTEGER", "Recently dropped clones (days)", False),
    "TT_MULT": ("3", "DECIMAL", "Time travel vs live (x)", False),
    "PO_SHARE_PCT": ("50", "DECIMAL", "PO clustering share of time travel (%)", False),
    "UNLABELED_MIN_TB": ("1", "DECIMAL", "Other storage to list (TB)", False),
    "FAIL_DAYS": ("7", "INTEGER", "Days since a PO failure with no success", False),
    "ANALYZE_MIN_TB": ("1", "DECIMAL", "Large table for ANALYZE (TB)", True),
    "BURST_MIN_TB": ("5", "DECIMAL", "Large one-day PO clustering rewrite (TB)", False),
    "BURST_MULT": ("5", "DECIMAL", "One-day rewrite vs the largest earlier day (x)", False),
    "CLUSTER_MULT": ("10", "DECIMAL", "Rewrites per TB growth (x)", True),
    "CLUSTER_MIN_TB": ("1", "DECIMAL", "Minimum rewrites (TB)", True),
}

FULL = "concat_ws('.', {a}catalog_name, {a}schema_name, {a}table_name)"


def full(alias=""):
    return FULL.format(a=(alias + ".") if alias else "")


LATEST = """latest AS (
  SELECT max(snapshot_date) AS d FROM {{TM}}
  WHERE snapshot_date >= date_sub(current_date(), 8) AND snapshot_date < current_date()
)"""

# Shallow clones of each table, including clones dropped in the last CLONE_DROPPED_DAYS days.
# Dropped clones only stay in the snapshots for about a week and often lose clone_details,
# so the parent comes from any snapshot in a slightly longer window.
CLONES = """clone_ids AS (
  SELECT t.table_id,
    max(CASE WHEN t.clone_details.type = 'SHALLOW_CLONE' THEN t.clone_details.parent_id END) AS parent_id,
    max_by(concat_ws('.', t.catalog_name, t.schema_name, t.table_name), t.snapshot_date) AS clone_full_name,
    max_by(t.table_owner, t.snapshot_date) AS clone_owner,
    CAST(max(t.table_creation_time) AS DATE) AS clone_created,
    max(t.table_dropped_time) AS dropped_time,
    max(CASE WHEN t.snapshot_date = l.d AND t.table_dropped_time IS NULL THEN 1 ELSE 0 END) AS live_now
  FROM {{TM}} t CROSS JOIN latest l
  WHERE t.snapshot_date > date_sub(l.d, {{CLONE_DROPPED_DAYS}} + 14) AND t.snapshot_date <= l.d
    AND (t.clone_details.type = 'SHALLOW_CLONE' OR t.table_dropped_time IS NOT NULL)
  GROUP BY t.table_id
),
clone_list AS (
  SELECT * FROM clone_ids
  WHERE parent_id IS NOT NULL
    AND (live_now = 1 OR dropped_time >= date_sub(current_date(), {{CLONE_DROPPED_DAYS}}))
),
clones AS (
  SELECT parent_id,
    count_if(live_now = 1) AS shallow_clones,
    count_if(live_now = 0) AS dropped_clones,
    max(CASE WHEN live_now = 0 THEN dropped_time END) AS last_clone_dropped
  FROM clone_list
  GROUP BY parent_id
)"""

def baseline(name, days, lookback=14):
    """Each table's live data on the latest snapshot on or before `days` days before the latest snapshot,
    looking back up to `lookback` more days, so one missing daily snapshot doesn't count a table's whole size
    as growth. `days` can be a threshold placeholder."""
    return f"""{name} AS (
  SELECT t.table_id, max_by(t.active_bytes, t.snapshot_date) AS active_bytes
  FROM {{{{TM}}}} t CROSS JOIN latest l
  WHERE t.snapshot_date <= date_sub(l.d, {days}) AND t.snapshot_date > date_sub(l.d, {days} + {lookback})
  GROUP BY t.table_id
)"""


def growth(n_alias, b_alias, days):
    """Growth since `days` ago. Tables created since then grew from 0. Blank when there's no earlier snapshot."""
    return (f"CASE WHEN CAST({n_alias}.table_creation_time AS DATE) > date_sub(l.d, {days}) THEN {n_alias}.active_bytes "
            f"ELSE {n_alias}.active_bytes - {b_alias}.active_bytes END")


def not_clone(alias="t"):
    """Shallow clones report the source table's files as their own live data, so storage totals and lists leave them
    out. clone_details only started filling in during November, so any table marked as a clone in the last 120 days
    is left out on every date."""
    a = f"{alias}." if alias else ""
    return (f"{a}table_id NOT IN (SELECT table_id FROM {{{{TM}}}} WHERE clone_details.type = 'SHALLOW_CLONE' "
            f"AND snapshot_date >= date_sub(current_date(), 120))")


def cluster_flag(clustered, growth_expr, active):
    """PO clustering rewrote far more than the table grew in 30 days. Shared by rule 6 and the PO health table."""
    return (f"({clustered} >= {{{{CLUSTER_MIN_TB}}}} * 1e12 AND (({growth_expr} > 0 AND {clustered} >= "
            f"{{{{CLUSTER_MULT}}}} * {growth_expr}) OR ({growth_expr} <= 0 AND {clustered} >= {active})))")


CLUSTERED_BYTES = ("coalesce(CAST(operation_metrics['amount_of_clustered_data_bytes'] AS DOUBLE), "
                   "CAST(operation_metrics['amount_of_data_removed_bytes'] AS DOUBLE))")

REVIEW_BASE = f"""WITH {LATEST},
snap AS (
  SELECT t.table_id, t.catalog_name, t.schema_name, t.table_name,
    {full('t')} AS table_full_name,
    t.table_owner, t.table_type, t.metric_type, t.table_creation_time,
    coalesce(t.predictive_optimization_enabled, false) AS po_enabled,
    t.active_bytes, t.total_bytes, t.time_travel_bytes, t.vacuumable_bytes,
    CASE WHEN t.total_bytes - t.active_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes END AS overhead_bytes,
    CASE WHEN t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes END AS other_bytes
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL AND t.total_bytes IS NOT NULL
    AND CASE WHEN t.total_bytes - t.active_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes END >= {{{{REVIEW_MIN_TB}}}} * 1e12
),
steady AS (
  SELECT table_id,
    count(*) AS calc_readings,
    min(CASE WHEN total_bytes - active_bytes - time_travel_bytes - vacuumable_bytes < 0 THEN 0 ELSE total_bytes - active_bytes - time_travel_bytes - vacuumable_bytes END) AS min_other,
    min(try_divide(total_bytes - active_bytes - time_travel_bytes - vacuumable_bytes, active_bytes)) AS min_other_share
  FROM {{{{TM}}}}
  WHERE snapshot_date >= date_sub(current_date(), {{{{OTHER_DAYS}}}}) AND snapshot_date < current_date()
    AND metric_type = 'CALCULATED' AND table_dropped_time IS NULL AND total_bytes IS NOT NULL
  GROUP BY table_id
),
{CLONES},
po AS (
  SELECT table_id,
    sum(CASE WHEN operation_type = 'CLUSTERING' AND start_time >= date_sub(current_date(), 7)
             THEN CAST(operation_metrics['amount_of_data_removed_bytes'] AS DOUBLE) END) AS po_cluster_removed_7d,
    max(CASE WHEN operation_type = 'VACUUM' THEN 1 ELSE 0 END) AS po_vacuumed_30d,
    max(CASE WHEN operation_type = 'VACUUM' THEN start_time END) AS last_po_vacuum
  FROM {{{{PO}}}}
  WHERE start_time >= date_sub(current_date(), 30) AND operation_status = 'SUCCESSFUL'
  GROUP BY table_id
),
cl30 AS (
  SELECT table_id, sum({CLUSTERED_BYTES}) AS clustered_30d
  FROM {{{{PO}}}}
  WHERE operation_type = 'CLUSTERING' AND operation_status = 'SUCCESSFUL'
    AND start_time >= date_sub(current_date(), 30)
  GROUP BY table_id
),
{baseline('b30', 30)},
j AS (
  SELECT s.*, coalesce(p.po_vacuumed_30d, 0) AS po_vac, p.last_po_vacuum,
    {cluster_flag('coalesce(c30.clustered_30d, 0)', growth('s', 'b30', 30), 's.active_bytes')} AS cluster_heavy,
    least(coalesce(try_divide(p.po_cluster_removed_7d, s.time_travel_bytes), 0), 1) AS po_share,
    coalesce(st.calc_readings, 0) >= {{{{OTHER_MIN_READINGS}}}} AND coalesce(st.min_other, 0) >= {{{{OTHER_MIN_TB}}}} * 1e12
      AND coalesce(st.min_other_share, 0) >= {{{{OTHER_MIN_PCT}}}} / 100.0 AS steady_other,
    coalesce(c.shallow_clones, 0) AS shallow_clones,
    coalesce(c.dropped_clones, 0) AS dropped_clones, c.last_clone_dropped
  FROM snap s CROSS JOIN latest l
  LEFT JOIN po p ON s.table_id = p.table_id
  LEFT JOIN cl30 c30 ON s.table_id = c30.table_id
  LEFT JOIN b30 ON s.table_id = b30.table_id
  LEFT JOIN steady st ON s.table_id = st.table_id
  LEFT JOIN clones c ON s.table_id = c.parent_id
),
r AS (
  SELECT j.*,
    CASE
      WHEN vacuumable_bytes >= {{{{VAC_MIN_TB}}}} * 1e12 AND (NOT po_enabled OR last_po_vacuum IS NULL
        OR last_po_vacuum < date_sub(current_date(), {{{{VAC_PO_DAYS}}}})) THEN 1
      WHEN steady_other AND shallow_clones > 0 THEN 2
      WHEN steady_other AND dropped_clones > 0 THEN 3
      WHEN steady_other THEN 4
      WHEN time_travel_bytes < {{{{REVIEW_MIN_TB}}}} * 1e12 THEN 8
      WHEN time_travel_bytes >= {{{{TT_MULT}}}} * active_bytes AND po_share < {{{{PO_SHARE_PCT}}}} / 100.0 THEN 5
      WHEN po_share >= {{{{PO_SHARE_PCT}}}} / 100.0 AND cluster_heavy THEN 6
      WHEN time_travel_bytes >= active_bytes THEN 7
      ELSE 8
    END AS rule
  FROM j
)"""

REVIEW_SELECT = """SELECT table_full_name, catalog_name, schema_name, table_owner,
  CASE rule
    WHEN 1 THEN CASE WHEN po_enabled THEN 'Run VACUUM. PO hasn\\'t vacuumed this table in {{VAC_PO_DAYS}} days'
                     ELSE 'Turn PO on, or run VACUUM' END
    WHEN 2 THEN 'Drop shallow clones you don\\'t need, then run VACUUM FULL'
    WHEN 3 THEN concat('Run VACUUM FULL after ', CAST(date_add(CAST(last_clone_dropped AS DATE), 7) AS STRING),
                       ', when the dropped shallow clone can no longer be undropped (7 days by default)')
    WHEN 4 THEN 'Run VACUUM FULL, then check whether other storage drops'
    WHEN 5 THEN 'Check how the job writes this table. Write only the changed data, for example MERGE with deletion vectors or replaceWhere, instead of replacing the whole table'
    WHEN 6 THEN 'Check how the job writes this table, and that queries filter on the clustering keys'
    WHEN 7 THEN 'Check the table\\'s retention. If it\\'s over 7 days, lowering it to 7 frees time travel once VACUUM runs. If it\\'s 7 days, reduce how often the job rewrites the table'
    ELSE 'Monitor'
  END AS recommended_action,
  round(CASE WHEN rule = 1 THEN vacuumable_bytes WHEN rule IN (2, 3, 4) THEN other_bytes WHEN rule = 8 THEN overhead_bytes
             ELSE time_travel_bytes END / 1e12, 2) AS impact_tb,
  round(active_bytes / 1e12, 2) AS live_tb,
  round(time_travel_bytes / 1e12, 2) AS time_travel_tb,
  round(other_bytes / 1e12, 2) AS other_tb,
  round(vacuumable_bytes / 1e12, 2) AS vacuumable_tb,
  round(try_divide(time_travel_bytes, active_bytes), 1) AS time_travel_x_live,
  round(po_share, 2) AS po_share,
  CASE WHEN po_enabled THEN 'On' ELSE 'Off' END AS po_status,
  metric_type,
  shallow_clones
FROM r"""

DATASETS = {}

# ---------- Page 1, summary ----------
DATASETS["ds_storage_cat"] = {
    "displayName": "Storage by catalog, latest snapshot",
    "sql": f"""WITH {LATEST}
SELECT t.catalog_name,
  max(l.d) AS snapshot_date,
  count(*) AS tables,
  count(t.total_bytes) AS tables_measured,
  round(sum(t.active_bytes) / 1e12, 3) AS live_tb,
  CASE WHEN sum(count(t.total_bytes)) OVER () > 0
       THEN round(sum(coalesce(t.total_bytes, t.active_bytes)) / 1e12, 3) END AS total_tb,
  round(sum(CASE WHEN t.total_bytes IS NOT NULL THEN t.active_bytes END) / 1e12, 3) AS live_measured_tb,
  round(sum(CASE WHEN t.total_bytes - t.active_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes END) / 1e12, 3) AS overhead_tb,
  round(try_divide(sum(CASE WHEN t.total_bytes - t.active_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes END),
                   sum(CASE WHEN t.total_bytes IS NOT NULL THEN t.active_bytes END)), 3) AS overhead_vs_live,
  round(sum(t.time_travel_bytes) / 1e12, 3) AS time_travel_tb,
  round(sum(t.vacuumable_bytes) / 1e12, 3) AS vacuumable_tb,
  round(sum(CASE WHEN t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes END) / 1e12, 3) AS other_tb,
  CASE WHEN sum(count(t.total_bytes)) OVER () > 0 THEN sum(coalesce(t.total_bytes, t.active_bytes)) / 1e15 END AS total_pb,
  sum(t.active_bytes) / 1e15 AS live_pb,
  sum(t.time_travel_bytes) / 1e15 AS time_travel_pb,
  sum(t.vacuumable_bytes) / 1e15 AS vacuumable_pb,
  sum(CASE WHEN t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes END) / 1e15 AS other_pb
FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
WHERE t.table_dropped_time IS NULL AND {not_clone()}
GROUP BY t.catalog_name
ORDER BY live_tb DESC""",
    "columns": [{"displayName": "Overhead vs live",
                 "description": "Overhead divided by live data, for tables with full storage metrics",
                 "expression": "SUM(`overhead_tb`) / SUM(`live_measured_tb`)"},
                {"displayName": "Tables with full storage metrics",
                 "description": "Share of tables with total, time travel and waiting on vacuum bytes",
                 "expression": "SUM(`tables_measured`) / SUM(`tables`)"}],
}

DATASETS["ds_dropped"] = {
    "displayName": "Dropped tables still holding storage",
    "sql": f"""WITH {LATEST}
SELECT t.catalog_name, count(*) AS dropped_tables,
  round(sum(coalesce(t.total_bytes, t.active_bytes)) / 1e12, 3) AS dropped_tb,
  sum(coalesce(t.total_bytes, t.active_bytes)) / 1e15 AS dropped_pb
FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
WHERE t.table_dropped_time IS NOT NULL AND {not_clone()}
GROUP BY t.catalog_name""",
}

DATASETS["ds_weekly"] = {
    "displayName": "Storage by type, weekly",
    "sql": f"""WITH daily AS (
  SELECT snapshot_date,
    sum(active_bytes) AS a, sum(time_travel_bytes) AS tt, sum(vacuumable_bytes) AS v,
    sum(CASE WHEN total_bytes - active_bytes - time_travel_bytes - vacuumable_bytes < 0 THEN 0 ELSE total_bytes - active_bytes - time_travel_bytes - vacuumable_bytes END) AS o,
    count(total_bytes) / count(*) AS full_share,
    count(*) AS n, count(total_bytes) AS m
  FROM {{{{TM}}}}
  WHERE snapshot_date >= date_sub(current_date(), 91) AND snapshot_date < current_date()
    AND table_dropped_time IS NULL AND {not_clone("")}
  GROUP BY snapshot_date
),
kept AS (SELECT * FROM daily WHERE full_share >= 0.5 OR (SELECT max(full_share) FROM daily) < 0.5),
week_end AS (SELECT max(snapshot_date) AS d FROM kept GROUP BY date_trunc('WEEK', snapshot_date))
SELECT d.snapshot_date AS week_ending, s.storage_type, round(s.tb, 3) AS tb,
  CASE WHEN s.storage_type = 'Live' THEN d.n END AS tables,
  CASE WHEN s.storage_type = 'Live' THEN d.m END AS tables_full
FROM kept d JOIN week_end w ON d.snapshot_date = w.d
LATERAL VIEW stack(4, 'Live', d.a / 1e12, 'Time travel', d.tt / 1e12,
                      'Other', d.o / 1e12, 'Waiting on vacuum', d.v / 1e12) s AS storage_type, tb
ORDER BY week_ending""",
}

DATASETS["ds_po_summary"] = {
    "displayName": "PO activity, last 7 days",
    "sql": """SELECT count(DISTINCT CASE WHEN operation_status = 'SUCCESSFUL' THEN table_id END) AS tables_maintained,
  count_if(operation_status = 'SUCCESSFUL') / count(*) AS success_share,
  sum(CASE WHEN operation_type = 'VACUUM' AND operation_status = 'SUCCESSFUL'
           THEN CAST(operation_metrics['amount_of_data_deleted_bytes'] AS DOUBLE) END) / 1e12 AS vacuum_deleted_tb
FROM {{PO}}
WHERE start_time >= date_sub(current_date(), 7) AND start_time < current_date()""",
}

DATASETS["ds_vacuum_weekly"] = {
    "displayName": "Data removed by PO VACUUM, weekly",
    "sql": """SELECT CAST(date_trunc('WEEK', start_time) AS DATE) AS week_start,
  round(sum(CAST(operation_metrics['amount_of_data_deleted_bytes'] AS DOUBLE)) / 1e12, 3) AS deleted_tb
FROM {{PO}}
WHERE operation_type = 'VACUUM' AND operation_status = 'SUCCESSFUL'
  AND start_time >= date_sub(date_trunc('WEEK', current_date()), 91)
  AND start_time < date_trunc('WEEK', current_date())
GROUP BY ALL
ORDER BY week_start""",
}

# ---------- Page 2, storage by table ----------
DATASETS["ds_review"] = {
    "displayName": "Tables to review",
    "sql": REVIEW_BASE + "\n" + REVIEW_SELECT + "\nORDER BY CASE WHEN rule = 8 THEN 1 ELSE 0 END, impact_tb DESC",
}

DATASETS["ds_growth"] = {
    "displayName": "Fastest growing tables",
    "sql": f"""WITH {LATEST},
now_ AS (
  SELECT t.table_id, t.catalog_name, t.schema_name, {full('t')} AS table_full_name, t.table_owner, t.active_bytes,
    t.table_creation_time
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL AND {not_clone()}
),
{baseline('d30', 30)},
{baseline('d90', 90)},
g AS (
  SELECT n.*, {growth('n', 'a', 30)} AS growth_30d, {growth('n', 'b', 90)} AS growth_90d,
    CAST(n.table_creation_time AS DATE) > date_sub(l.d, 90) AS new_90d
  FROM now_ n CROSS JOIN latest l
  LEFT JOIN d30 a ON n.table_id = a.table_id
  LEFT JOIN d90 b ON n.table_id = b.table_id
)
SELECT table_full_name, catalog_name, schema_name, table_owner,
  round(active_bytes / 1e12, 2) AS live_tb,
  round(growth_30d / 1e12, 2) AS growth_30d_tb,
  round(growth_90d / 1e12, 2) AS growth_90d_tb,
  CASE WHEN new_90d THEN 'Yes' ELSE 'No' END AS new_in_90d
FROM g
WHERE growth_30d > 0 OR growth_90d > 0
ORDER BY growth_30d DESC NULLS LAST
LIMIT 500""",
}

DATASETS["ds_unlabeled"] = {
    "displayName": "Other storage by table",
    "sql": f"""WITH {LATEST},
{CLONES}
SELECT {full('t')} AS table_full_name, t.catalog_name, t.schema_name, t.table_owner,
  round(t.active_bytes / 1e12, 2) AS live_tb,
  round((t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes) / 1e12, 2) AS other_tb,
  t.total_files - t.active_files - t.time_travel_files - t.vacuumable_files AS other_files,
  round(try_divide(t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes,
                   t.total_files - t.active_files - t.time_travel_files - t.vacuumable_files) / 1e6, 0) AS avg_other_file_mb,
  t.metric_type,
  coalesce(c.shallow_clones, 0) AS shallow_clones,
  coalesce(c.dropped_clones, 0) AS dropped_clones
FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
LEFT JOIN clones c ON t.table_id = c.parent_id
WHERE t.table_dropped_time IS NULL
  AND t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes >= {{{{UNLABELED_MIN_TB}}}} * 1e12
ORDER BY other_tb DESC
LIMIT 200""",
}

DATASETS["ds_clones"] = {
    "displayName": "Shallow clones of tables with other storage",
    "sql": f"""WITH {LATEST},
{CLONES},
p AS (
  SELECT t.table_id, {full('t')} AS source_full_name, t.catalog_name, t.schema_name, t.table_owner AS source_owner,
    CASE WHEN t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes < 0 THEN 0 ELSE t.total_bytes - t.active_bytes - t.time_travel_bytes - t.vacuumable_bytes END AS other_bytes, t.active_bytes
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL
)
SELECT p.source_full_name, p.catalog_name, p.schema_name, p.source_owner,
  coalesce(nullif(c.clone_full_name, ''), c.table_id) AS clone_full_name, c.clone_owner, c.clone_created,
  CASE WHEN c.live_now = 1 THEN 'Exists'
       ELSE concat('Dropped ', CAST(CAST(c.dropped_time AS DATE) AS STRING)) END AS clone_status,
  CASE WHEN c.live_now = 1 THEN 'Ask the clone owner if the clone is still needed'
       WHEN cc.shallow_clones > 0 THEN 'Drop the other shallow clones of the source table first'
       ELSE concat('Run VACUUM FULL on the source table after ',
                   CAST(date_add(CAST(cc.last_clone_dropped AS DATE), 7) AS STRING)) END AS next_step,
  round(p.other_bytes / 1e12, 2) AS source_other_tb, round(p.active_bytes / 1e12, 2) AS source_live_tb
FROM clone_list c JOIN p ON c.parent_id = p.table_id
JOIN clones cc ON c.parent_id = cc.parent_id
WHERE coalesce(p.other_bytes, 0) >= {{{{UNLABELED_MIN_TB}}}} * 1e12
ORDER BY p.other_bytes DESC, c.live_now DESC, c.clone_created""",
}

# ---------- Page 3, PO health ----------
DATASETS["ds_cluster_effort"] = {
    "displayName": "Tables where PO clustering rewrites far more than the table grows",
    "sql": f"""WITH {LATEST},
now_ AS (
  SELECT t.table_id, {full('t')} AS table_full_name, t.catalog_name, t.schema_name, t.table_owner, t.active_bytes,
    t.table_creation_time
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL
),
{baseline('then_', 30)},
cl AS (
  SELECT table_id, count(*) AS runs_30d, sum({CLUSTERED_BYTES}) AS clustered_bytes
  FROM {{{{PO}}}}
  WHERE operation_type = 'CLUSTERING' AND operation_status = 'SUCCESSFUL'
    AND start_time >= date_sub(current_date(), 30)
  GROUP BY table_id
),
g AS (
  SELECT n.*, {growth('n', 'th', 30)} AS growth
  FROM now_ n CROSS JOIN latest l
  LEFT JOIN then_ th ON n.table_id = th.table_id
)
SELECT n.table_full_name, n.catalog_name, n.schema_name, n.table_owner,
  round(n.active_bytes / 1e12, 2) AS live_tb,
  round(n.growth / 1e12, 2) AS growth_tb_30d,
  round(c.clustered_bytes / 1e12, 2) AS clustered_tb_30d,
  round(CASE WHEN n.growth > 0 THEN c.clustered_bytes / n.growth END, 1) AS clustered_per_tb_growth
FROM cl c JOIN g n ON c.table_id = n.table_id
WHERE {cluster_flag('c.clustered_bytes', 'n.growth', 'n.active_bytes')}
ORDER BY c.clustered_bytes DESC""",
}

DATASETS["ds_po_failures"] = {
    "displayName": "PO operations with no success since a failure",
    "sql": f"""WITH {LATEST},
live AS (
  SELECT t.table_id, {full('t')} AS table_full_name, t.catalog_name, t.schema_name, t.table_owner, t.active_bytes
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL AND coalesce(t.predictive_optimization_enabled, false)
),
ops AS (
  SELECT table_id, operation_type, operation_status, start_time
  FROM {{{{PO}}}}
  WHERE start_time >= date_sub(current_date(), 90)
),
last_ok AS (
  SELECT table_id, operation_type, max(CASE WHEN operation_status = 'SUCCESSFUL' THEN start_time END) AS last_success
  FROM ops
  GROUP BY ALL
),
f AS (
  SELECT o.table_id, o.operation_type, count(*) AS failures,
    min(o.start_time) AS first_failure, max(o.start_time) AS last_failure,
    max_by(regexp_replace(o.operation_status, '^FAILED: ', ''), o.start_time) AS reason
  FROM ops o JOIN last_ok k ON o.table_id = k.table_id AND o.operation_type = k.operation_type
  WHERE o.operation_status LIKE 'FAILED%' AND (k.last_success IS NULL OR o.start_time > k.last_success)
  GROUP BY ALL
)
SELECT v.table_full_name, v.catalog_name, v.schema_name, v.table_owner, f.operation_type, f.reason,
  f.failures, CAST(f.first_failure AS DATE) AS first_failure, CAST(f.last_failure AS DATE) AS last_failure,
  CASE WHEN k.last_success IS NULL THEN 'None in 90 days'
       ELSE CAST(CAST(k.last_success AS DATE) AS STRING) END AS last_success
FROM f JOIN live v ON f.table_id = v.table_id
JOIN last_ok k ON f.table_id = k.table_id AND f.operation_type = k.operation_type
WHERE f.first_failure < date_sub(current_date(), {{{{FAIL_DAYS}}}})
ORDER BY v.active_bytes DESC""",
}

# PO records staleness_percentage_reduced as 100 when it collects statistics on a table that had none,
# and 10 when it refreshes statistics the table already had, so the value labels the run type.
ANALYZE_RUN_TYPE = """CASE WHEN operation_status <> 'SUCCESSFUL' THEN 'Failed'
       WHEN operation_metrics['staleness_percentage_reduced'] = '100' THEN 'First collection'
       ELSE 'Refresh' END"""

DATASETS["ds_analyze_weekly"] = {
    "displayName": "Tables where PO refreshed statistics by week",
    "sql": f"""SELECT CAST(date_trunc('WEEK', start_time) AS DATE) AS week_start, catalog_name,
  count(DISTINCT table_id) AS refresh_tables
FROM {{{{PO}}}}
WHERE operation_type = 'ANALYZE' AND ({ANALYZE_RUN_TYPE}) = 'Refresh'
  AND start_time >= date_sub(date_trunc('WEEK', current_date()), 91)
  AND start_time < date_trunc('WEEK', current_date())
GROUP BY ALL
ORDER BY week_start""",
}

DATASETS["ds_analyze_tables"] = {
    "displayName": "PO ANALYZE on large tables",
    "sql": f"""WITH {LATEST},
live AS (
  SELECT t.table_id, {full('t')} AS table_full_name, t.catalog_name, t.schema_name, t.table_owner, t.active_bytes
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL AND coalesce(t.predictive_optimization_enabled, false)
    AND t.active_bytes >= {{{{ANALYZE_MIN_TB}}}} * 1e12
),
a AS (
  SELECT table_id,
    count_if(({ANALYZE_RUN_TYPE}) = 'Refresh') AS refreshes,
    max(CASE WHEN operation_status = 'SUCCESSFUL' THEN start_time END) AS last_success
  FROM {{{{PO}}}}
  WHERE operation_type = 'ANALYZE' AND start_time >= date_sub(current_date(), 90)
  GROUP BY table_id
)
SELECT v.table_full_name, v.catalog_name, v.schema_name, v.table_owner,
  round(v.active_bytes / 1e12, 2) AS live_tb,
  CASE WHEN a.last_success IS NULL THEN 'None in 90 days'
       ELSE CAST(CAST(a.last_success AS DATE) AS STRING) END AS analyze_last_success,
  coalesce(a.refreshes, 0) AS analyze_refreshes_90d
FROM live v LEFT JOIN a ON a.table_id = v.table_id
ORDER BY v.active_bytes DESC""",
}

DATASETS["ds_po_daily"] = {
    "displayName": "Tables PO maintained by day and operation",
    "sql": f"""SELECT CAST(start_time AS DATE) AS day, catalog_name,
  CASE operation_type WHEN 'CLUSTERING' THEN 'Clustering' WHEN 'COMPACTION' THEN 'Compaction'
       WHEN 'VACUUM' THEN 'Vacuum' WHEN 'ANALYZE' THEN 'Analyze' ELSE 'Other' END AS operation,
  count(DISTINCT table_id) AS tables
FROM {{{{PO}}}}
WHERE operation_status = 'SUCCESSFUL'
  AND start_time >= date_sub(current_date(), 60) AND start_time < current_date()
GROUP BY ALL
ORDER BY day""",
}

DATASETS["ds_cluster_bursts"] = {
    "displayName": "Large one-day PO clustering rewrites",
    "sql": f"""WITH {LATEST},
live AS (
  SELECT t.table_id, {full('t')} AS table_full_name, t.catalog_name, t.schema_name, t.table_owner, t.active_bytes
  FROM {{{{TM}}}} t JOIN latest l ON t.snapshot_date = l.d
  WHERE t.table_dropped_time IS NULL
),
c AS (
  SELECT table_id, CAST(start_time AS DATE) AS day, sum({CLUSTERED_BYTES}) AS rewritten
  FROM {{{{PO}}}}
  WHERE operation_type = 'CLUSTERING' AND operation_status = 'SUCCESSFUL'
    AND start_time >= date_sub(current_date(), 60) AND start_time < current_date()
  GROUP BY ALL
),
big AS (
  SELECT * FROM c
  WHERE day >= date_sub(current_date(), 30) AND rewritten >= {{{{BURST_MIN_TB}}}} * 1e12
),
earlier AS (
  SELECT b.table_id, b.day, max(p.rewritten) AS largest_earlier_day
  FROM big b JOIN c p ON p.table_id = b.table_id AND p.day < b.day AND p.day >= date_sub(b.day, 30)
  GROUP BY ALL
)
SELECT v.table_full_name, v.catalog_name, v.schema_name, v.table_owner,
  round(v.active_bytes / 1e12, 2) AS live_tb,
  b.day AS rewrite_date,
  round(b.rewritten / 1e12, 2) AS rewritten_tb,
  round(e.largest_earlier_day / 1e12, 2) AS largest_earlier_day_tb,
  round(b.rewritten / e.largest_earlier_day, 0) AS times_largest_earlier_day
FROM big b JOIN earlier e ON b.table_id = e.table_id AND b.day = e.day
JOIN live v ON b.table_id = v.table_id
WHERE e.largest_earlier_day > 0 AND b.rewritten >= {{{{BURST_MULT}}}} * e.largest_earlier_day
ORDER BY b.day DESC, b.rewritten DESC""",
}

# ---------- rendering ----------

def render(sql, target, params=False):
    """Fill in source tables and thresholds. With params, thresholds become dashboard parameters."""
    cfg = TARGETS[target]
    out = sql
    for k in ("TM", "PO"):
        if cfg[k] is not None:
            out = out.replace("{{" + k + "}}", cfg[k])
    for k, (default, kind, _label, is_filter) in THRESHOLDS.items():
        if params and is_filter:
            out = out.replace("{{" + k + "}}", f"CAST(:{k.lower()} AS {'INT' if kind == 'INTEGER' else 'DOUBLE'})")
        else:
            out = out.replace("{{" + k + "}}", default)
    return out


def used_thresholds(sql):
    """Filter thresholds the query uses. Fixed thresholds are written in as values."""
    return [k for k, v in THRESHOLDS.items() if v[3] and "{{" + k + "}}" in sql]


def param_def(k):
    default, kind, label, _ = THRESHOLDS[k]
    return {"displayName": label, "keyword": k.lower(), "dataType": kind,
            "defaultSelection": {"values": {"dataType": kind, "values": [{"value": default}]}}}


# Subtitles for the threshold filters in the filter panel. The panel shows one title line and one
# subtitle line without scrolling, so titles and subtitles stay at 28 characters or less.
FILTER_DESC = {
    "REVIEW_MIN_TB": "Overhead to get an action.",
    "VAC_MIN_TB": "Flags tables not vacuumed.",
    "ANALYZE_MIN_TB": "Tables tracked for ANALYZE.",
    "CLUSTER_MULT": "Ratio to list a table.",
    "CLUSTER_MIN_TB": "PO clustering, last 30 days.",
}
FILTER_MAX_CHARS = 28


def threshold_filter(k, datasets, y):
    kw, label = k.lower(), THRESHOLDS[k][2]
    queries = [{"name": f"p_{ds}_{kw}", "query": {"datasetName": ds, "parameters": [{"name": kw, "keyword": kw}],
                                                  "disaggregated": False}} for ds in datasets]
    fields = [{"parameterName": kw, "queryName": f"p_{ds}_{kw}"} for ds in datasets]
    return {"widget": {"name": f"t_{kw}", "queries": queries,
                       "spec": {"version": 2, "widgetType": "filter-text-entry", "encodings": {"fields": fields},
                                "frame": frame(label, FILTER_DESC.get(k))}},
            "position": {"x": 0, "y": y, "width": 1, "height": 3}}


def query_lines(sql):
    return [line + "\n" for line in sql.split("\n")]


TB = {"type": "number", "decimalPlaces": {"type": "max", "places": 2}}
PB = {"type": "number", "decimalPlaces": {"type": "exact", "places": 2}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 0}}
PCT1 = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
INT = {"type": "number", "decimalPlaces": {"type": "max", "places": 0}}


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, md, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [md]}}, "position": p}


def frame(title, desc):
    f = {"showTitle": True, "title": title}
    if desc:
        f.update({"description": desc, "showDescription": True})
    return f


COUNTER_MAX_CHARS = 40  # a width-4 counter fits about this many characters per header line before it scrolls


def counter(name, ds, expr_name, expr, title, p, fmt=None, desc=None, disaggregated=False):
    assert p["width"] >= 4 and len(title) <= COUNTER_MAX_CHARS and len(desc or "") <= COUNTER_MAX_CHARS, \
        f"Counter {name} header would scroll: {title!r} / {desc!r}"
    enc = {"fieldName": expr_name, "displayName": title}
    if fmt:
        enc["format"] = fmt
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds, "fields": [{"name": expr_name, "expression": expr}],
                           "disaggregated": disaggregated}}],
                       "spec": {"version": 2, "widgetType": "counter",
                                "encodings": {"value": enc}, "frame": frame(title, desc)}},
            "position": p}


def table(name, ds, cols, title, p, desc=None):
    """cols are field names from COLS, or (field, {overrides}) for a header or tooltip that differs."""
    fields, encs = [], []
    for c in cols:
        field, over = (c, {}) if isinstance(c, str) else c
        spec = {**COLS[field], **over}
        fields.append({"name": field, "expression": f"`{field}`"})
        e = {"fieldName": field, "displayName": spec["header"], "headerTooltip": spec["tip"]}
        if spec.get("fmt"):
            e["format"] = spec["fmt"]
        encs.append(e)
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds, "fields": fields, "disaggregated": True}}],
                       "spec": {"version": 2, "widgetType": "table",
                                "encodings": {"columns": encs}, "frame": frame(title, desc)}},
            "position": p}


def chart(name, kind, ds, x, ys, title, p, x_type="temporal", color=None, stacked=True, y_title=None,
          x_title="", desc=None):
    """x is a field name. ys is a list of (field, display). Values are summed per x."""
    fields = [{"name": x, "expression": f"`{x}`"}]
    yfields = []
    for f, disp in ys:
        fields.append({"name": f"sum({f})", "expression": f"SUM(`{f}`)"})
        yfields.append({"fieldName": f"sum({f})", "displayName": disp})
    enc = {"x": {"fieldName": x, "scale": {"type": x_type}, "displayName": x_title}}
    if len(yfields) == 1:
        enc["y"] = {**yfields[0], "scale": {"type": "quantitative"}}
    else:
        enc["y"] = {"scale": {"type": "quantitative"}, "fields": yfields}
    if y_title:
        enc["y"]["axis"] = {"title": y_title}
    if color:
        fields.append({"name": color["field"], "expression": f"`{color['field']}`"})
        enc["color"] = {"fieldName": color["field"], "scale": {"type": "categorical"},
                        "displayName": color.get("display", "")}
        if color.get("mappings"):
            enc["color"]["scale"]["mappings"] = color["mappings"]
    spec = {"version": 3, "widgetType": kind, "encodings": enc, "frame": frame(title, desc)}
    if kind == "bar":
        spec["mark"] = {"layout": "stack" if stacked else "group"}
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds, "fields": fields, "disaggregated": False}}],
                       "spec": spec},
            "position": p}


def catalog_filter(name, datasets, p):
    queries, fields = [], []
    for ds in datasets:
        q = f"q_{ds}"
        queries.append({"name": q, "query": {"datasetName": ds,
                                             "fields": [{"name": "catalog_name", "expression": "`catalog_name`"}],
                                             "disaggregated": False}})
        fields.append({"fieldName": "catalog_name", "displayName": "Catalog", "queryName": q})
    return {"widget": {"name": name, "queries": queries,
                       "spec": {"version": 2, "widgetType": "filter-multi-select",
                                "encodings": {"fields": fields},
                                "frame": frame("Catalog", "Show only tables in the selected catalogs.")}},
            "position": p}



# Databricks brand colors.
THEME = {
    "canvasBackgroundColor": {"light": "#F9F7F4", "dark": "#0B2026"},
    "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#1B3139"},
    "widgetBorderColor": {"light": "#EEEDE9", "dark": "#2A4550"},
    "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
    "selectionColor": {"light": "#FF3621", "dark": "#FF5F46"},
    "visualizationColors": ["#FF3621", "#1D566B", "#00A972", "#FFAB00", "#2272B4", "#98102A", "#618794", "#BD89FF"],
    "widgetHeaderAlignment": "LEFT",
    "widgetCornerRadius": 8,
    "continuousGradient": {
        "lightMode": {"customSequential": {"start": "#FFE4DF", "end": "#FF3621"}},
        "darkMode": {"customSequential": {"start": "#3A2A28", "end": "#FF3621"}},
    },
    "fontSettings": {
        "base": {"fontFamily": "DM Sans"},
        "widgetTitle": {"fontColor": {"light": "#1B3139", "dark": "#F9F7F4"}, "fontWeight": 600},
    },
}

OPERATION_COLORS = [
    {"value": "Clustering", "color": "#1D566B"},
    {"value": "Compaction", "color": "#2272B4"},
    {"value": "Vacuum", "color": "#00A972"},
    {"value": "Analyze", "color": "#FFAB00"},
    {"value": "Other", "color": "#618794"},
]

STORAGE_COLORS = [
    {"value": "Live", "color": "#1D566B"},
    {"value": "Time travel", "color": "#FF3621"},
    {"value": "Other", "color": "#FFAB00"},
    {"value": "Waiting on vacuum", "color": "#2272B4"},
]


# Every table column, with its header, format and the tooltip shown on the header.
COLS = {
    # shared
    "table_full_name": {"header": "Table", "tip": "Full table name, as catalog.schema.table."},
    "table_owner": {"header": "Owner", "tip": "Owner of the table in Unity Catalog."},
    "catalog_name": {"header": "Catalog", "tip": "Unity Catalog catalog."},
    "live_tb": {"header": "Live (TB)", "fmt": TB, "tip": "Data in the current version of the table."},
    "time_travel_tb": {"header": "Time travel (TB)", "fmt": TB,
                       "tip": "Files from older table versions, kept for time travel until the retention period ends."},
    "other_tb": {"header": "Other (TB)", "fmt": TB,
                 "tip": "Total stored minus live data, time travel and waiting on vacuum. Includes the transaction log."},
    "vacuumable_tb": {"header": "Waiting on vacuum (TB)", "fmt": TB,
                      "tip": "Files past the retention period that the next VACUUM can delete."},
    "metric_type": {"header": "Metric type",
                    "tip": "CALCULATED readings are measured from the table files. ESTIMATED readings are estimates "
                           "and can be off."},
    "shallow_clones": {"header": "Shallow clones", "tip": "Shallow clones of the table that still exist."},
    # tables to review
    "recommended_action": {"header": "Recommended action",
                           "tip": "The first rule that fits the table. The rules are listed below the table."},
    "impact_tb": {"header": "Impact (TB)", "fmt": TB,
                  "tip": "Storage the action could free, from waiting on vacuum, other storage or time travel "
                         "depending on the action."},
    "time_travel_x_live": {"header": "Time travel vs live (x)",
                           "tip": "Time travel divided by live data, or how many full copies of the table time "
                                  "travel holds."},
    "po_share": {"header": "PO clustering share of time travel", "fmt": PCT,
                 "tip": "Data PO clustering replaced in the last 7 days divided by time travel. Assumes 7-day "
                        "file retention, so the share reads low on tables that keep files longer."},
    "po_status": {"header": "PO", "tip": "Whether predictive optimization is on for the table."},
    # storage by catalog
    "tables": {"header": "Tables", "tip": "Tables in the catalog in the latest snapshot."},
    "total_tb": {"header": "Total stored (TB)", "fmt": TB,
                 "tip": "Live data plus overhead. Tables without full storage metrics count live data only."},
    "overhead_tb": {"header": "Overhead (TB)", "fmt": TB, "tip": "Total stored minus live data."},
    "overhead_vs_live": {"header": "Overhead vs live", "fmt": PCT, "tip": "Overhead as a share of live data."},
    # growth and lost data
    "growth_30d_tb": {"header": "Growth, 30 days (TB)", "fmt": TB,
                      "tip": "Change in live data since the snapshot 30 days ago."},
    "growth_90d_tb": {"header": "Growth, 90 days (TB)", "fmt": TB,
                      "tip": "Change in live data since the snapshot 90 days ago."},
    "new_in_90d": {"header": "New in 90 days", "tip": "Yes when the table didn't exist 90 days ago."},
    "peak_live_tb": {"header": "Peak live (TB)", "fmt": TB, "tip": "Largest daily live data size in recent snapshots."},
    "peak_date": {"header": "Peak date", "tip": "Snapshot date of the peak."},
    "live_now_tb": {"header": "Live now (TB)", "fmt": TB,
                    "tip": "Live data in the latest snapshot. Blank when the table is dropped or no longer reported."},
    "lost_tb": {"header": "Lost (TB)", "fmt": TB, "tip": "Peak live data minus live data now."},
    "status": {"header": "Status",
               "tip": "Dropped, still registered with little or no live data, or no longer reported in the "
                      "latest snapshot."},
    # other storage and clones
    "other_files": {"header": "Other files", "tip": "Number of files counted in other storage."},
    "avg_other_file_mb": {"header": "Average file (MB)", "tip": "Other storage divided by other files."},
    "dropped_clones": {"header": "Recently dropped clones",
                       "tip": "Shallow clones of the table dropped recently. VACUUM FULL can clear the clone files "
                              "after the 7-day undrop window."},
    "source_full_name": {"header": "Source table", "tip": "Table the shallow clone was made from."},
    "source_owner": {"header": "Source owner", "tip": "Owner of the source table."},
    "clone_full_name": {"header": "Shallow clone",
                        "tip": "Name of the shallow clone, or the clone table ID when the name isn't available."},
    "clone_owner": {"header": "Clone owner", "tip": "Owner of the shallow clone. Ask the clone owner if the clone is still needed."},
    "clone_created": {"header": "Clone created", "tip": "Date the shallow clone was created."},
    "clone_status": {"header": "Clone status", "tip": "Exists, or the date the shallow clone was dropped."},
    "next_step": {"header": "Next step", "tip": "What to do next for the shallow clone."},
    "source_other_tb": {"header": "Source other (TB)", "fmt": TB, "tip": "Other storage on the source table."},
    "source_live_tb": {"header": "Source live (TB)", "fmt": TB, "tip": "Live data on the source table."},
    # ANALYZE
    "analyze_refreshes_90d": {"header": "PO ANALYZE refreshes, 90 days",
                              "tip": "Successful PO ANALYZE runs that refreshed statistics the table already had. "
                                     "PO refreshes statistics when they go out of date."},
    "analyze_last_success": {"header": "Last successful PO ANALYZE",
                             "tip": "Date of the last successful PO ANALYZE on the table, or none in 90 days."},
    # one-day clustering rewrites
    "rewrite_date": {"header": "Date", "tip": "Day of the rewrite, in UTC."},
    "rewritten_tb": {"header": "Rewritten that day (TB)", "fmt": TB,
                     "tip": "Data PO clustering rewrote on the table that day."},
    "largest_earlier_day_tb": {"header": "Largest day in the 30 days before (TB)", "fmt": TB,
                               "tip": "Most data PO clustering rewrote on the table in one day in the 30 days before."},
    "times_largest_earlier_day": {"header": "Times the largest earlier day",
                                  "tip": "Rewritten that day divided by the largest day in the 30 days before."},
    # clustering
    "growth_tb_30d": {"header": "Growth, 30 days (TB)", "fmt": TB,
                      "tip": "Change in live data since the snapshot 30 days ago."},
    "clustered_tb_30d": {"header": "Rewritten by PO clustering, 30 days (TB)", "fmt": TB,
                         "tip": "Data PO clustering rewrote on the table in the last 30 days."},
    "clustered_per_tb_growth": {"header": "TB rewritten per TB of growth",
                                "tip": "Data rewritten by PO clustering divided by growth. Blank when the table "
                                       "didn't grow."},
    # failures
    "operation_type": {"header": "Operation", "tip": "PO operation type, such as VACUUM, ANALYZE or CLUSTERING."},
    "reason": {"header": "Last failure reason", "tip": "Reason recorded for the most recent failed run."},
    "failures": {"header": "Failures since last success",
                 "tip": "Failed runs of the operation since the last successful run, in the last 90 days."},
    "first_failure": {"header": "First failure", "tip": "Date of the first failure since the last success."},
    "last_failure": {"header": "Last failure", "tip": "Date of the most recent failure."},
    "last_success": {"header": "Last success",
                     "tip": "Date of the last successful run of the operation, or none in 90 days."},
}


def po_notes_text():
    """Assumptions behind the PO page lists. Filters are named in quotes, fixed values are written in."""
    v = {k: x[0] for k, x in THRESHOLDS.items()}
    f = {k: f'"{x[2]}"' for k, x in THRESHOLDS.items()}
    return (
        "### Notes\n\n"
        "- PO runs operations only on tables it expects to benefit, so a table can go days without one.\n"
        f"- PO operations with no success since a failure lists each table and operation where the operation failed "
        f"at least {v['FAIL_DAYS']} days ago and hasn't run successfully on that table since. Other PO operations on "
        "the table can still run. Most failures clear on the next run, so they don't show here.\n"
        f"- Large one-day PO clustering rewrites lists days in the last 30 days when PO clustering rewrote at least "
        f"{v['BURST_MIN_TB']} TB on a table and at least {v['BURST_MULT']} times the most it rewrote on any day in the "
        "30 days before. Regular weekly rewrites, for example after a weekly MERGE, don't show. Use it to line up "
        "changes in query times with clustering activity.\n"
        "- A refresh collects statistics again after the table's data changes. A table's first PO ANALYZE isn't "
        "counted as a refresh.\n"
        f"- PO ANALYZE on large tables lists tables with PO on and at least {f['ANALYZE_MIN_TB']} of live data. PO "
        "also collects statistics when data is written to a managed table, so a table with few PO ANALYZE runs can "
        "still have current statistics."
    )


def rules_text():
    """Filters are named in quotes so the text stays right when a filter changes. Fixed values are written in."""
    f = {k: f'"{v[2]}"' for k, v in THRESHOLDS.items()}
    v = {k: x[0] for k, x in THRESHOLDS.items()}
    return (
        "### How actions are picked\n\n"
        f"Each table with at least {f['REVIEW_MIN_TB']} of overhead gets the first action that fits. "
        "Change the thresholds in quotes in the filter panel.\n\n"
        f"1. Run VACUUM, or turn PO on. Waiting on vacuum is at least {f['VAC_MIN_TB']}, and PO is off or hasn't "
        f"vacuumed the table in {v['VAC_PO_DAYS']} days.\n"
        "2. Drop shallow clones you don't need, then run VACUUM FULL. The table has shallow clones and steady other "
        "storage. VACUUM keeps files that a shallow clone still uses.\n"
        "3. Run VACUUM FULL after the dropped clone can no longer be undropped. The table has steady other storage and "
        f"the table's shallow clones were dropped in the last {v['CLONE_DROPPED_DAYS']} days. Dropped tables can be "
        "undropped for 7 days by default, or up to 30 days if the catalog or schema is set longer.\n"
        "4. Run VACUUM FULL, then check whether other storage drops. The table has steady other storage and no "
        "shallow clones. VACUUM FULL also removes files in the table directory that the table doesn't reference.\n"
        f"5. Check how the job writes this table. Time travel is at least {v['TT_MULT']} times live data, and less "
        f"than {v['PO_SHARE_PCT']}% of it comes from PO clustering.\n"
        f"6. Check how the job writes this table and the clustering keys. At least {v['PO_SHARE_PCT']}% of time "
        "travel comes from PO clustering, and PO clustering rewrote far more than the table grew, using the same "
        "test as the PO health page.\n"
        "7. Check the table's retention. Time travel is at least as large as live data. Databricks recommends keeping "
        "retention at 7 days or more.\n\n"
        f"Rules 5 to 7 also need at least {f['REVIEW_MIN_TB']} of time travel. The PO clustering share compares 7 "
        "days of PO clustering with time travel, so it assumes 7-day file retention and reads low on tables that "
        "keep files longer.\n\n"
        f"Everything else is Monitor. Steady other storage means at least {v['OTHER_MIN_TB']} TB and "
        f"{v['OTHER_MIN_PCT']}% of live data on every CALCULATED reading in the last {v['OTHER_DAYS']} days, with at "
        f"least {v['OTHER_MIN_READINGS']} readings."
    )


def build_dashboard(target):
    cfg = TARGETS[target]
    datasets = []
    param_use = {}
    for name, d in DATASETS.items():
        ds = {"name": name, "displayName": d["displayName"],
              "queryLines": query_lines(render(d["sql"], target, params=True))}
        used = used_thresholds(d["sql"])
        if used:
            ds["parameters"] = [param_def(k) for k in used]
        for k in used:
            param_use.setdefault(k, []).append(name)
        if d.get("columns"):
            ds["columns"] = d["columns"]
        datasets.append(ds)
    shown = [k for k in THRESHOLDS if k in param_use]
    too_long = [t for k in shown for t in (THRESHOLDS[k][2], FILTER_DESC[k]) if len(t) > FILTER_MAX_CHARS]
    assert not too_long, f"Filter text over {FILTER_MAX_CHARS} characters scrolls in the filter panel: {too_long}"
    filters = [threshold_filter(k, param_use[k], 3 * i) for i, k in enumerate(shown)]

    review_cols = ["table_full_name", "table_owner", "recommended_action", "impact_tb", "live_tb", "time_travel_tb",
                   "other_tb", "vacuumable_tb", "time_travel_x_live", "po_share", "po_status", "metric_type",
                   "shallow_clones"]

    summary = [
        text("p1_title", "## Storage and Predictive Optimization", pos(0, 0, 12, 1)),
        text("p1_sub", "Storage and Predictive Optimization (PO) activity for Unity Catalog managed tables, materialized "
                       "views and streaming tables. Storage is from the latest daily snapshot and leaves out external "
                       "tables, old S3 object versions and shallow clones, which point to the source table's files.",
             pos(0, 1, 12, 1)),
        counter("p1_total", "ds_storage_cat", "sum(total_pb)", "SUM(`total_pb`)", "Total stored (PB)", pos(0, 2, 4, 3),
                PB, desc="Live data plus overhead."),
        counter("p1_live", "ds_storage_cat", "sum(live_pb)", "SUM(`live_pb`)", "Live data (PB)", pos(4, 2, 4, 3), PB,
                desc="Data in the current table versions."),
        counter("p1_ratio", "ds_storage_cat", "measure(Overhead vs live)", "MEASURE(`Overhead vs live`)",
                "Overhead vs live data", pos(8, 2, 4, 3), PCT, desc="Non-live storage as a share of live."),
        counter("p1_po_tables", "ds_po_summary", "sum(tables_maintained)", "SUM(`tables_maintained`)",
                "Tables PO maintained, last 7 days", pos(0, 5, 4, 3), INT,
                desc="Tables with a successful PO operation."),
        counter("p1_po_success", "ds_po_summary", "sum(success_share)", "SUM(`success_share`)",
                "PO operations that succeeded", pos(4, 5, 4, 3), PCT1, desc="Last 7 days, all operation types."),
        counter("p1_po_vacuum", "ds_po_summary", "sum(vacuum_deleted_tb)", "SUM(`vacuum_deleted_tb`)",
                "Data removed by PO VACUUM (TB)", pos(8, 5, 4, 3), INT, desc="Old files deleted in the last 7 days."),
        chart("p1_weekly", "area", "ds_weekly", "week_ending", [("tb", "TB")], "Storage by type, weekly (TB)",
              pos(0, 8, 6, 6), color={"field": "storage_type", "display": "Storage type", "mappings": STORAGE_COLORS},
              x_title="Last snapshot of the week", y_title="TB",
              desc="Storage on the last snapshot of each week."),
        chart("p1_vacuum_weekly", "bar", "ds_vacuum_weekly", "week_start", [("deleted_tb", "TB")],
              "Data removed by PO VACUUM, weekly (TB)", pos(6, 8, 6, 6), x_title="Week starting", y_title="TB",
              desc="Old files PO VACUUM deleted in each complete week, while new writes keep adding files."),
    ]

    storage_ds = ["ds_storage_cat", "ds_dropped", "ds_review", "ds_growth", "ds_unlabeled", "ds_clones"]
    storage = [
        text("p2_title", "## Storage by table", pos(0, 0, 12, 1)),
        text("p2_sub", "Storage by type, then the tables with the most overhead, each with a recommended action.",
             pos(0, 1, 8, 2)),
        catalog_filter("p2_catalog", storage_ds, pos(8, 1, 4, 2)),
        counter("p2_vac", "ds_storage_cat", "sum(vacuumable_pb)", "SUM(`vacuumable_pb`)", "Waiting on vacuum (PB)",
                pos(0, 3, 4, 3), PB, desc="Files the next VACUUM can delete."),
        counter("p2_tt", "ds_storage_cat", "sum(time_travel_pb)", "SUM(`time_travel_pb`)", "Time travel (PB)",
                pos(4, 3, 4, 3), PB, desc="Older files kept for time travel."),
        counter("p2_other_pb", "ds_storage_cat", "sum(other_pb)", "SUM(`other_pb`)", "Other (PB)", pos(8, 3, 4, 3), PB,
                desc="Includes the transaction log."),
        counter("p2_dropped", "ds_dropped", "sum(dropped_pb)", "SUM(`dropped_pb`)", "Dropped, not cleaned up (PB)",
                pos(0, 6, 4, 3), PB, desc="Purged after the recovery period."),
        counter("p2_cover", "ds_storage_cat", "measure(Tables with full storage metrics)",
                "MEASURE(`Tables with full storage metrics`)", "Tables with full storage metrics", pos(4, 6, 4, 3), PCT,
                desc="Overhead covers only these tables."),
        counter("p2_asof", "ds_storage_cat", "max(snapshot_date)", "MAX(`snapshot_date`)", "Snapshot date",
                pos(8, 6, 4, 3), desc="Date of the snapshot every page uses."),
        table("p2_review", "ds_review", review_cols, "Tables to review", pos(0, 9, 12, 8),
              desc="Tables with the most storage an action could free come first, and Monitor rows come last."),
        text("p2_rules", rules_text(), pos(0, 17, 12, 8)),
        table("p2_growth", "ds_growth", ["table_full_name", "table_owner", "live_tb", "growth_30d_tb", "growth_90d_tb",
                                         "new_in_90d"],
              "Fastest growing tables", pos(0, 25, 8, 7), desc="Tables with the largest growth in live data."),
        chart("p2_weekly_tables", "line", "ds_weekly", "week_ending",
              [("tables", "All tables"), ("tables_full", "With full storage metrics")],
              "Tables measured, weekly", pos(8, 25, 4, 7), x_title="Last snapshot of the week", y_title="Tables",
              desc="Tells new tables from growth."),
        table("p2_other", "ds_unlabeled", ["table_full_name", "table_owner", "live_tb", "other_tb", "other_files",
                                           "avg_other_file_mb", "metric_type", "shallow_clones", "dropped_clones"],
              "Other storage by table", pos(0, 32, 12, 6),
              desc="Storage that isn't live data, time travel or waiting on vacuum. Check for shallow clones first."),
        table("p2_clones", "ds_clones", ["source_full_name", "source_owner", "clone_full_name", "clone_owner",
                                         "clone_created", "clone_status", "next_step", "source_other_tb",
                                         "source_live_tb"],
              "Shallow clones of tables with other storage", pos(0, 38, 12, 6),
              desc="A shallow clone keeps the source table's old files from being deleted, so drop the clones "
                   "that aren't needed."),
    ]

    po_ds = ["ds_po_daily", "ds_po_failures", "ds_cluster_bursts", "ds_cluster_effort", "ds_analyze_weekly",
             "ds_analyze_tables"]
    po = [
        text("p3_title", "## Predictive Optimization", pos(0, 0, 12, 1)),
        text("p3_sub", "Daily PO activity, PO clustering rewrites, statistics, and operations to follow up on.",
             pos(0, 1, 8, 2)),
        catalog_filter("p3_catalog", po_ds, pos(8, 1, 4, 2)),
        chart("p3_daily", "line", "ds_po_daily", "day", [("tables", "Tables")],
              "Tables PO maintained, daily", pos(0, 3, 12, 6),
              color={"field": "operation", "display": "Operation", "mappings": OPERATION_COLORS},
              x_title="Day", y_title="Tables",
              desc="Tables with a successful PO operation each day, by operation type."),
        table("p3_fail", "ds_po_failures", ["table_full_name", "table_owner", "operation_type", "reason", "failures",
                                            "first_failure", "last_failure", "last_success"],
              "PO operations with no success since a failure", pos(0, 9, 12, 6),
              desc="One row per table and operation, such as VACUUM, with no successful run of that operation since "
                   "it failed."),
        table("p3_bursts", "ds_cluster_bursts", ["table_full_name", "table_owner", "live_tb", "rewrite_date",
                                                 "rewritten_tb", "largest_earlier_day_tb",
                                                 "times_largest_earlier_day"],
              "Large one-day PO clustering rewrites", pos(0, 15, 12, 6),
              desc="Days PO clustering rewrote much more of a table than on any day in the 30 days before."),
        table("p3_cluster", "ds_cluster_effort", ["table_full_name", "table_owner", "live_tb", "growth_tb_30d",
                                                  "clustered_tb_30d", "clustered_per_tb_growth"],
              "Tables where PO clustering rewrites far more than the table grows", pos(0, 21, 12, 7),
              desc="Check how the job writes each table, and that queries filter on the clustering keys."),
        chart("p3_analyze_refresh", "line", "ds_analyze_weekly", "week_start", [("refresh_tables", "Tables")],
              "Tables where PO refreshed statistics, weekly", pos(0, 28, 12, 6),
              x_title="Week starting", y_title="Tables",
              desc="Tables where PO collected statistics again after the data changed, for each complete week."),
        table("p3_analyze", "ds_analyze_tables", ["table_full_name", "table_owner", "live_tb", "analyze_last_success",
                                                  "analyze_refreshes_90d"],
              "PO ANALYZE on large tables", pos(0, 34, 12, 7),
              desc="When PO last collected statistics on each large table, and how often PO refreshed them."),
        text("p3_notes", po_notes_text(), pos(0, 41, 12, 7)),
    ]

    # The Summary subtitle gets two rows.
    for w in summary:
        p = w["position"]
        if p["y"] >= 2:
            p["y"] += 1
        elif p["y"] == 1:
            p["height"] = 2

    # The catalog filter and page subtitle get one more row so the filter title, subtitle and box fit without scrolling.
    for layout in (storage, po):
        for w in layout:
            p = w["position"]
            if p["y"] >= 3:
                p["y"] += 1
            elif p["y"] == 1:
                p["height"] = 3

    def close_gaps(layout):
        used = {y for w in layout for y in range(w["position"]["y"], w["position"]["y"] + w["position"]["height"])}
        empty = [y for y in range(max(used) + 1) if y not in used] if used else []
        for w in layout:
            w["position"]["y"] -= sum(1 for e in empty if e < w["position"]["y"])

    for layout in (summary, storage, po):
        close_gaps(layout)

    pages = [
        {"name": "summary", "displayName": "Summary", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": summary},
        {"name": "storage", "displayName": "Storage by table", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": storage},
        {"name": "po_health", "displayName": "PO health", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": po},
        {"name": "thresholds", "displayName": "Thresholds", "pageType": "PAGE_TYPE_GLOBAL_FILTERS", "layoutVersion": "GRID_V1", "layout": filters},
    ]
    return {"datasets": datasets, "pages": pages, "uiSettings": {"theme": THEME, "applyModeEnabled": False}}


def run_tests(target, only=None):
    cfg = TARGETS[target]
    if not cfg["profile"]:
        sys.exit(f"Refusing to run queries for target '{target}'.")
    results = []
    for name, d in DATASETS.items():
        if only and name not in only:
            continue
        sql = render(d["sql"], target)
        t0 = time.time()
        p = subprocess.run(["databricks", "experimental", "aitools", "tools", "query", "--output", "json",
                            "--profile", cfg["profile"], "--warehouse", cfg["warehouse"], sql, "SELECT 1"],
                           capture_output=True, text=True, cwd="/tmp")
        wall = round(time.time() - t0, 1)
        try:
            r = json.loads(p.stdout)[0]
            rows = r.get("rows") or []
            results.append((name, r.get("state"), len(rows), r.get("elapsed_ms"),
                            (r.get("error") or "")[:300], r.get("statement_id"), rows[:3], r.get("columns")))
        except Exception:
            results.append((name, "FAILED", None, wall * 1000, (p.stderr or p.stdout)[:400], None, [], None))
    (ROOT / "tests").mkdir(exist_ok=True)
    out = ROOT / "tests" / f"results_{target}.json"
    out.write_text(json.dumps(results, indent=1, default=str))
    for r in results:
        print(f"{r[0]:<20} {r[1]:<10} rows={r[2]}  ms={r[3]}  {r[4]}")
        for sample in (r[6] if len(r) > 6 else [])[:2]:
            print("      ", str(sample)[:220])
    return results


def run_param_tests(target, only=None):
    """Run each dataset as the dashboard will, with :parameters bound to their defaults."""
    cfg = TARGETS[target]
    if not cfg["profile"]:
        sys.exit(f"Refusing to run queries for target '{target}'.")
    base = ["databricks", "api", "--profile", cfg["profile"]]
    for name, d in DATASETS.items():
        if only and name not in only:
            continue
        params = [{"name": k.lower(), "value": THRESHOLDS[k][0],
                   "type": "INT" if THRESHOLDS[k][1] == "INTEGER" else "DOUBLE"} for k in used_thresholds(d["sql"])]
        body = {"statement": render(d["sql"], target, params=True), "warehouse_id": cfg["warehouse"],
                "parameters": params, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE",
                "disposition": "INLINE", "format": "JSON_ARRAY"}
        p = subprocess.run(base[:2] + ["post", "/api/2.0/sql/statements", "--profile", cfg["profile"],
                                       "--json", json.dumps(body)], capture_output=True, text=True, cwd="/tmp")
        r = json.loads(p.stdout or "{}")
        while r.get("status", {}).get("state") in ("PENDING", "RUNNING"):
            time.sleep(5)
            p = subprocess.run(base[:2] + ["get", f"/api/2.0/sql/statements/{r['statement_id']}", "--profile",
                                           cfg["profile"]], capture_output=True, text=True, cwd="/tmp")
            r = json.loads(p.stdout or "{}")
        st = r.get("status", {})
        rows = r.get("manifest", {}).get("total_row_count")
        print(f"{name:<20} {st.get('state', 'FAILED'):<10} rows={rows}  params={len(params)}  "
              f"{(st.get('error') or {}).get('message', '')[:300] or (p.stderr or '')[:200]}")


def arg(flag):
    return sys.argv[sys.argv.index(flag) + 1] if flag in sys.argv else None


if __name__ == "__main__":
    target = "system"
    only = arg("--only").split(",") if arg("--only") else None
    if "--test" in sys.argv or "--test-params" in sys.argv:
        if not (arg("--profile") and arg("--warehouse")):
            sys.exit("--test and --test-params need --profile <cli profile> and --warehouse <warehouse id>.")
        TARGETS[target]["profile"], TARGETS[target]["warehouse"] = arg("--profile"), arg("--warehouse")
    if "--test" in sys.argv:
        run_tests(target, only)
    if "--test-params" in sys.argv:
        run_param_tests(target, only)
    dash = build_dashboard(target)
    out = ROOT / "dashboards" / "storage_po.lvdash.json"
    out.write_text(json.dumps(dash, indent=1))
    print(f"wrote {out} with {len(dash['datasets'])} datasets and "
          f"{sum(len(p['layout']) for p in dash['pages'])} widgets")

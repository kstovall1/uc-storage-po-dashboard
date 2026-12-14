# Storage and PO health dashboard

An AI/BI dashboard that shows where Unity Catalog storage goes and what Predictive Optimization (PO) does on each table, with a recommended action for the tables where one would help.

It reads only two system tables, so it creates no tables, schemas or jobs.
- `system.storage.table_metrics_history` gives daily live, time travel, vacuumable and total bytes per managed table.
- `system.storage.predictive_optimization_operations_history` gives every PO operation with its status and metrics.

## Pages

| Page | What it answers |
|---|---|
| Summary | How much is stored and how it's trending, plus what PO did in the last 7 days: tables maintained, the share of operations that succeeded and data removed by PO VACUUM |
| Storage by table | Storage by type, tables with the most overhead and a recommended action for each, how actions are picked, fastest growing tables, tables measured each week, other storage by table, and shallow clones of those tables |
| PO health | Tables PO maintained each day by operation, PO operations with no success since a failure, large one-day PO clustering rewrites, PO clustering rewrites compared with growth, tables where PO refreshed statistics each week, and PO ANALYZE on large tables |

Five thresholds are dashboard parameters with a text box in the filter panel, so viewers can change them without editing a query. They are minimum overhead, vacuum backlog, the two clustering settings and the large table size for ANALYZE. The rest are fixed assumptions. `THRESHOLDS` at the top of `build.py` sets every value and label, and marks which ones are filters. The rules box on the Storage by table page names each filter in quotes and writes in the fixed values.

## Requirements

- SELECT on both system tables for whoever the queries run as. With `embed_credentials: true` that's the identity that deploys the bundle, and viewers can see the table names, owners and storage metrics that identity can access. With `false` every viewer needs the grants.
- Total, time travel and vacuumable bytes need the account to have full storage metrics. Without them, only live data shows and the overhead widgets stay empty. This query shows how many tables have them:

  ```sql
  SELECT count(*) AS live_tables, count(total_bytes) AS with_total_bytes
  FROM system.storage.table_metrics_history
  WHERE snapshot_date = (SELECT max(snapshot_date) FROM system.storage.table_metrics_history)
    AND table_dropped_time IS NULL
  ```
- A small serverless SQL warehouse with a short auto-stop.

## Build

```bash
python3 build.py                                           # writes dashboards/storage_po.lvdash.json
python3 build.py --test-params --profile <profile> --warehouse <id>  # runs each query with its parameters bound and prints timings
```

`--test` remains an alias for `--test-params`.

Edit `build.py`, not the JSON. The JSON is generated, and the bundle deploys it.

Offline regression checks use only the Python standard library and do not access a workspace.

```bash
python3 -I -m unittest discover -s tests -v
```

These checks cover the generated dashboard, query guardrails, parameters, widgets and layout. They do not execute SQL. Run `--test-params` on your selected warehouse before deploying SQL changes.

## Deploy

1. Copy `targets/example.yml.template` to `targets/<name>.yml` and fill in the workspace host, warehouse ID, folder and viewer group. Git ignores `targets/*.yml`, so workspace details stay out of the repo.
2. Validate and deploy:

   ```bash
   databricks bundle validate -t <target> --profile <profile>
   databricks bundle deploy -t <target> --profile <profile>
   ```
3. With `embed_credentials: true`, the dashboard runs every viewer's queries as the identity that deployed it. Deploy as a service principal, so the dashboard doesn't depend on one person's access.

The `dev` target in `databricks.yml` uses development mode, so the dashboard name gets a `[dev <user>]` prefix.

## Update an existing deployment

Merge the template changes into your checkout without replacing your local `targets/*.yml` files. Keep the existing bundle name, target, deploying identity and target settings to update the same deployment. Regenerate the dashboard, test its queries, then validate and deploy with the commands above.

Existing workspace dashboards are unchanged until the bundle is redeployed. See [changes.md](changes.md) for a short summary of the corrections.

## Scheduled refresh

Create the schedule once after the first deploy, in the dashboard UI (Schedule) or with the CLI. Later deploys update the dashboard and keep the schedule. This one runs at 7 AM ET on weekdays.

```bash
databricks lakeview create-schedule <dashboard_id> --profile <profile> --json '{
  "cron_schedule": {"quartz_cron_expression": "0 0 7 ? * MON-FRI", "timezone_id": "America/New_York"},
  "display_name": "Weekday refresh, 7 AM ET", "warehouse_id": "<warehouse_id>", "pause_status": "UNPAUSED"}'
```

The refresh fills the dashboard's 24-hour result cache. With `embed_credentials: true` every viewer reads that cache, so pages open without running queries. With `false` each viewer has their own cache. Changing a threshold filter reruns the affected queries either way.

## Cost

The source tables update once a day, so refreshing more than daily adds cost without new data. A refresh runs 15 queries. Most filter to the latest snapshot, and none reads more than 120 days. Runtime depends on the number of tables in the metastore, so measure it on your warehouse with `python3 build.py --test-params --profile <profile> --warehouse <id>`. If the warehouse isn't already running, a refresh also keeps it up until auto-stop.

## What it doesn't cover

- External and Hive metastore tables
- Old S3 object versions and the AWS bill
- Table settings like retention and clustering keys
- How each table is written (overwrite, append or merge), which needs `DESCRIBE HISTORY`

Storage values are estimates where `metric_type` is ESTIMATED, and the dashboard uses the latest complete daily snapshot.

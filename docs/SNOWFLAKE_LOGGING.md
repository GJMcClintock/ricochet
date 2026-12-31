# Snowflake audit logging

Ricochet always writes its control-plane logs to Postgres (`sync_runs`, `record_logs`). When a sync has `logging_enabled=true`, the engine mirrors the audit trail into a warehouse audit target. By default that is the sync's source connection when it is a supported warehouse; a sync can instead set `logging_connection_id` (plus optional `logging_database`/`logging_schema` overrides) to write to a dedicated warehouse connection in the same workspace. Supported audit targets: Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and DuckDB.

Table layouts follow the target warehouse: Snowflake uses `VARIANT`/`TIMESTAMP_TZ`; Postgres uses `TEXT`/`TIMESTAMPTZ`/`BIGINT`/`JSONB`; Redshift uses `VARCHAR`/`TIMESTAMPTZ` (JSON strings); BigQuery and Databricks use `STRING`/`TIMESTAMP` (JSON strings); ClickHouse uses `MergeTree` with `String` JSON/timestamp columns; DuckDB uses `VARCHAR`/`TIMESTAMPTZ`. Query Postgres/Redshift with Postgres syntax (`CHANGED_FIELDS`), BigQuery/Databricks with JSON string parsing, and Snowflake with `VARIANT`/`FLATTEN` examples below.

Mirroring is best effort. It runs after the sync's records are processed. Any warehouse failure (missing grants, suspended warehouse, network, read-only Postgres role) is caught, the run still finishes with its sync status intact, and the error text is stored in `sync_runs.logging_error`.

> **Verification status:** the writeback code is implemented and covered by unit/mock paths, but has not been verified against a live Snowflake account in this build. Exercise it in a non-production database first.

## Requirements

- The Snowflake role in the connection config has `USAGE` on the session database and schema, `CREATE TABLE` in that schema (for first-run `CREATE TABLE IF NOT EXISTS`), and `INSERT` on the three tables. A running warehouse is required to execute the statements.
- `RICOCHET_...` tables are created in the connection's configured `database` and `schema`. Qualified table names in `model_table` do not change where audit tables land.
- Without a logging target, audit tables are created in the source connection's configured database/schema when the source is a supported warehouse; demo sources keep Postgres-only control-plane logs.
- To mirror to a dedicated warehouse, set `logging_connection_id` (or `logging_connection` in `ricochet.yml`) to a warehouse connection in the same workspace. Optional `logging_database` and `logging_schema` identifiers override the target config's database/schema before writeback (BigQuery: project/dataset; Databricks: catalog/schema; ClickHouse: database; DuckDB: schema only, no database override).
- Failed writeback is non-fatal; `logging_error` identifies the configured target connection name (for example `audit target 'Audit Warehouse': ...`).

## Tables

All three tables are created idempotently (`CREATE TABLE IF NOT EXISTS`) after each logged run.

### `RICOCHET_SYNC_RUNS` — one row per run

| Column | Type | Notes |
|---|---|---|
| `RUN_ID` | VARCHAR | Run UUID |
| `WORKSPACE_ID` | VARCHAR | Workspace UUID |
| `SYNC_ID` | VARCHAR | Sync UUID |
| `SYNC_NAME` | VARCHAR | Sync name at run time |
| `STARTED_AT` | TIMESTAMP_TZ | Run start |
| `FINISHED_AT` | TIMESTAMP_TZ | Run finish |
| `STATUS` | VARCHAR | `success`, `partial`, `failed` |
| `ROWS_READ` | NUMBER | Rows fetched from the model |
| `ROWS_INSERTED` | NUMBER | |
| `ROWS_UPDATED` | NUMBER | |
| `ROWS_DELETED` | NUMBER | |
| `ROWS_CLEARED` | NUMBER | |
| `ROWS_SKIPPED` | NUMBER | Unchanged rows under `hash_diff` |
| `ROWS_FAILED` | NUMBER | |
| `ERROR` | VARCHAR | Run-level error, if any |

### `RICOCHET_RECORD_LOGS` — one row per record action in a run

| Column | Type | Notes |
|---|---|---|
| `RUN_ID` | VARCHAR | Run UUID |
| `SYNC_ID` | VARCHAR | Sync UUID |
| `RECORD_KEY` | VARCHAR | Source key value |
| `ACTION` | VARCHAR | `insert`, `update`, `upsert`, `delete`, `clear`, `ignore` |
| `DESTINATION_OBJECT` | VARCHAR | e.g. `Account` |
| `DESTINATION_RECORD_ID` | VARCHAR | Salesforce id when known |
| `CHANGED_FIELDS` | VARIANT | Object of `{field: {from, to}}` for changed fields only |
| `FIELDS` | VARIANT | Destination field snapshot for the action (for `delete`, the last known fields; for `clear`, the nulled mapped fields) |
| `MAPPING` | VARIANT | Lineage array: `[{raw_column, model_column, destination_field}]` |
| `ROW_HASH` | VARCHAR | Hash of the mapped destination fields |
| `ERROR` | VARCHAR | Per-record failure message, null on success |
| `OCCURRED_AT` | TIMESTAMP_TZ | Action timestamp |

Skipped unchanged rows produce no log rows. Failed records produce a log row with `ERROR` set and are retried on the next run.

### `RICOCHET_RECORD_HISTORY` — one row per successful record action

| Column | Type | Notes |
|---|---|---|
| `SYNC_ID` | VARCHAR | |
| `RECORD_KEY` | VARCHAR | |
| `DESTINATION_OBJECT` | VARCHAR | |
| `CAPTURED_AT` | TIMESTAMP_TZ | Action timestamp |
| `RUN_ID` | VARCHAR | |
| `ACTION` | VARCHAR | |
| `FIELDS` | VARIANT | Field snapshot after the action |
| `CHANGED_FIELDS` | VARIANT | Same diff object as the log row |
| `MAPPING` | VARIANT | Lineage array |
| `ROW_HASH` | VARCHAR | |

History rows are only inserted when `ERROR` is null. Use `RICOCHET_RECORD_HISTORY` for record timelines and `RICOCHET_RECORD_LOGS` for full per-run audit including failures.

## Example queries

Recent runs for a sync:

```sql
SELECT SYNC_NAME, STATUS, STARTED_AT, FINISHED_AT,
       ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR
FROM RICOCHET_SYNC_RUNS
WHERE SYNC_ID = '<sync-uuid>'
ORDER BY STARTED_AT DESC
LIMIT 20;
```

Records pushed in a given run (excluding skips and failures):

```sql
SELECT RECORD_KEY, ACTION, DESTINATION_RECORD_ID, ROW_HASH, OCCURRED_AT
FROM RICOCHET_RECORD_LOGS
WHERE RUN_ID = '<run-uuid>'
  AND ACTION IN ('insert', 'update', 'upsert', 'delete', 'clear')
  AND ERROR IS NULL
ORDER BY OCCURRED_AT, RECORD_KEY;
```

Record-level failures in a run:

```sql
SELECT RECORD_KEY, ACTION, ERROR, OCCURRED_AT
FROM RICOCHET_RECORD_LOGS
WHERE RUN_ID = '<run-uuid>'
  AND ERROR IS NOT NULL
ORDER BY OCCURRED_AT;
```

Change over time for a record when `AnnualRevenue` changed (history where `CHANGED_FIELDS` contains a field):

```sql
SELECT h.CAPTURED_AT, h.RUN_ID, h.ACTION, h.ROW_HASH,
       h.CHANGED_FIELDS:AnnualRevenue AS annual_revenue_change,
       h.FIELDS:AnnualRevenue AS annual_revenue_after
FROM RICOCHET_RECORD_HISTORY h
WHERE h.DESTINATION_OBJECT = 'Account'
  AND h.RECORD_KEY = 'ACC-002'
  AND OBJECT_HAS_KEYS(h.CHANGED_FIELDS, 'AnnualRevenue')
ORDER BY h.CAPTURED_AT DESC;
```

Any record's full change timeline (explode changed fields):

```sql
SELECT h.CAPTURED_AT, h.ACTION, f.key AS field_name,
       f.value:from AS old_value, f.value:to AS new_value
FROM RICOCHET_RECORD_HISTORY h,
     LATERAL FLATTEN(input => h.CHANGED_FIELDS) f
WHERE h.DESTINATION_OBJECT = 'Account'
  AND h.RECORD_KEY = 'ACC-002'
ORDER BY h.CAPTURED_AT, f.key;
```

Lineage for a record's latest history rows:

```sql
SELECT h.CAPTURED_AT, h.ACTION, m.value:raw_column::STRING AS raw_column,
       m.value:model_column::STRING AS model_column,
       m.value:destination_field::STRING AS destination_field
FROM RICOCHET_RECORD_HISTORY h,
     LATERAL FLATTEN(input => h.MAPPING) m
WHERE h.RECORD_KEY = 'ACC-002'
ORDER BY h.CAPTURED_AT DESC, m.index
LIMIT 50;
```

Lineage used in a specific run and where a destination field came from:

```sql
SELECT l.RECORD_KEY,
       m.value:raw_column::STRING AS raw_column,
       m.value:model_column::STRING AS model_column,
       m.value:destination_field::STRING AS destination_field
FROM RICOCHET_RECORD_LOGS l,
     LATERAL FLATTEN(input => l.MAPPING) m
WHERE l.RUN_ID = '<run-uuid>'
  AND m.value:destination_field::STRING = 'AnnualRevenue'
ORDER BY l.RECORD_KEY;
```

## dbt run stats and logs

`ricochet_core::connectors::write_dbt_stats` (payload: `DbtStatsPayload`) writes dbt run/node stats and stdout/stderr into the same warehouse connection kinds: Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and feature-gated DuckDB. Cloud callers implement their `StatsSink` on top of this helper; open-source sync runs do not call it. The connection config is decrypted per kind and database/schema/catalog/dataset overrides already present in the config are honored. It writes only to the `RICOCHET_DBT_*` tables and never mutates source tables or returns secrets in errors.

Three tables are created idempotently (`CREATE TABLE IF NOT EXISTS`) and inserted into:

- `RICOCHET_DBT_RUNS`: `JOB_ID`, `WORKSPACE_ID`, `PROJECT_NAME`, `STATUS`, `EXIT_CODE`, `DURATION_MS`, `RUN_DURATION_MS`, `NODE_COUNT`, `FAILED_NODES`, `CREATED_AT`.
- `RICOCHET_DBT_NODE_RUNS`: `JOB_ID`, `WORKSPACE_ID`, `NODE_ID`, `STATUS`, `RUNTIME_SECONDS`, `THREAD`, `ROWS_AFFECTED`, `ERROR`, `CREATED_AT`.
- `RICOCHET_DBT_LOGS`: `JOB_ID`, `WORKSPACE_ID`, `STREAM` (`stdout` or `stderr`), `CONTENT`, `CREATED_AT`.

Missing JSON fields default to null or 0 (`status` defaults to `unknown`, `node_count` to the node array length, `failed_nodes` to the count of failed/error nodes when not provided). Node errors are truncated to 4000 characters. Each stdout/stderr stream is capped at 2 MiB and split into chunks of at most 60,000 bytes on UTF-8 boundaries (one row per chunk, same `STREAM`), skipping empty streams. `CREATED_AT` is the write time in UTC.

Dialect layouts mirror the audit tables: Snowflake uses `VARCHAR`/`NUMBER`/`FLOAT`/`TIMESTAMP_TZ` with qualified `DATABASE.SCHEMA` names and SQL API bindings; Postgres uses `TEXT`/`BIGINT`/`DOUBLE PRECISION`/`TIMESTAMPTZ` with schema-qualified tables; Redshift uses `VARCHAR`/`TIMESTAMPTZ` without JSONB; BigQuery uses `STRING`/`INT64`/`FLOAT64`/`TIMESTAMP` in `project.dataset`; Databricks uses `STRING`/`BIGINT`/`DOUBLE`/`TIMESTAMP` Delta tables in `catalog.schema`; ClickHouse uses `MergeTree` tables with `JSONEachRow` inserts in the configured database; DuckDB uses `VARCHAR`/`BIGINT`/`DOUBLE`/`TIMESTAMPTZ` in the configured schema (returns the disabled error when built without the `duckdb` feature).

Example query (Snowflake):

```sql
SELECT n.NODE_ID, n.STATUS, n.RUNTIME_SECONDS, n.ROWS_AFFECTED, n.ERROR
FROM RICOCHET_DBT_NODE_RUNS n
WHERE n.JOB_ID = '<job-uuid>'
ORDER BY n.RUNTIME_SECONDS DESC;
```

## Troubleshooting

- `sync_runs.logging_error` in Postgres has the target warehouse error for the failed mirror. The run's status and row counts are unaffected.
- Mirroring requires the configured logging/source connection to still decrypt with the current `RICOCHET_ENCRYPTION_KEY`.
- If the role cannot `CREATE TABLE`, pre-create the three tables (DDL above) or grant the privilege; inserts still require `INSERT`. For a dedicated logging target, verify the target database/schema overrides exist and are writable by the target connection.

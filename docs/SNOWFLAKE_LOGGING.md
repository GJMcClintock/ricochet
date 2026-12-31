# Snowflake audit logging

Ricochet always writes its control-plane logs to Postgres (`sync_runs`, `record_logs`). When a sync has `logging_enabled=true` **and its source connection is Snowflake or Postgres**, the engine also mirrors the audit trail into that source warehouse, using the same source connection credentials and session database/schema. Postgres audit tables use native `TEXT`, `TIMESTAMPTZ`, `BIGINT`, and `JSONB` columns with the same names below; query them with Postgres syntax (`CHANGED_FIELDS -> 'AnnualRevenue'` etc.) instead of Snowflake `VARIANT`/`FLATTEN` examples.

Mirroring is best effort. It runs after the sync's records are processed. Any warehouse failure (missing grants, suspended warehouse, network, read-only Postgres role) is caught, the run still finishes with its sync status intact, and the error text is stored in `sync_runs.logging_error`.

> **Verification status:** the writeback code is implemented and covered by unit/mock paths, but has not been verified against a live Snowflake account in this build. Exercise it in a non-production database first.

## Requirements

- The Snowflake role in the connection config has `USAGE` on the session database and schema, `CREATE TABLE` in that schema (for first-run `CREATE TABLE IF NOT EXISTS`), and `INSERT` on the three tables. A running warehouse is required to execute the statements.
- `RICOCHET_...` tables are created in the connection's configured `database` and `schema`. Qualified table names in `model_table` do not change where audit tables land.
- Logging is only mirrored when the sync's **source** connection is Snowflake or Postgres. Syncs using the demo source keep Postgres-only control-plane logs.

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

## Troubleshooting

- `sync_runs.logging_error` in Postgres has the Snowflake error for the failed mirror. The run's status and row counts are unaffected.
- Mirroring requires the sync's Snowflake source connection to still decrypt with the current `RICOCHET_ENCRYPTION_KEY`.
- If the role cannot `CREATE TABLE`, pre-create the three tables (DDL above) or grant the privilege; inserts still require `INSERT`.

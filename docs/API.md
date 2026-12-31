# Ricochet API

Base URL: `http://<host>:8080`. All routes below are under `/api` and require:

```
Authorization: Bearer <workspace API token>
```

Exceptions: `GET /healthz` and `GET /api/health` need no auth. The UI at `/` stores the token in `localStorage` and sends the same header. Errors return JSON `{"error": "message"}` with 400/401/404/409/502/500 status codes. All IDs are UUIDs. API responses carry `Cache-Control: no-store`; all responses include a self-only Content-Security-Policy, `frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, and a no-referrer policy.

## Workspace and health

| Method | Path | Notes |
|---|---|---|
| GET | `/healthz`, `/api/health` | No auth. Returns `{"status":"ok","service":"ricochet","version":"..."}`. |
| GET | `/api/me` | Current workspace `{id, name}`. |
| GET | `/api/overview` | Counts for connections, syncs, enabled syncs, runs, failed runs, the 8 most recent runs, and `latest_runs` (one latest run per sync, not limited by the recent window). |

## Connections

| Method | Path | Notes |
|---|---|---|
| GET | `/api/connections` | Summaries: `id`, `kind`, `name`, `created_at`, non-secret `detail`, `demo_role` (`source`, `destination`, or `null`). Secrets are never returned. |
| POST | `/api/connections` | Body `{kind, name, config}`. Returns 201 with the summary. |
| DELETE | `/api/connections/{id}` | 204. Returns 409 if any sync uses the connection. |
| GET | `/api/connections/{id}/columns?table=` | Source schema: `{"columns":[{name, data_type}]}`. Demo returns columns from stored rows; warehouse connections introspect the table via `information_schema`/`system.columns`. |
| GET | `/api/connections/{id}/fields?object=` | Destination fields: `{"fields":[{name,label,data_type,external_id,createable,updateable,nillable}]}`. |

`kind` is `snowflake`, `postgres`, `bigquery`, `databricks`, `redshift`, `clickhouse`, `duckdb`, `salesforce`, or `demo`. The config is encrypted at rest with ChaCha20-Poly1305 using `RICOCHET_ENCRYPTION_KEY`, with the workspace id as AAD. API-created demo connections ignore config and store `{}` (usable on either side); seeded demo connections store their `source`/`destination` role.

Snowflake config (`source` only):

```json
{
  "kind": "snowflake",
  "name": "Warehouse",
  "config": {
    "account": "org-account",
    "user": "RICOCHET_SVC",
    "private_key_pem": "-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----",
    "warehouse": "COMPUTE_WH",
    "database": "ANALYTICS",
    "schema": "MART",
    "role": "RICOCHET_ROLE"
  }
}
```

`role` is optional. `private_key_pem` accepts PKCS#8 or PKCS#1 RSA PEM. The connector signs a key-pair JWT for Snowflake SQL API v2 (`/api/v2/statements`). `account` must be an account identifier such as `org-account`. A loopback URL (`http://127.0.0.1:<port>` or `http://localhost:<port>`) is accepted only when the test-only `RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true` switch is set; it is disabled by default so hosted tenants cannot target same-host services. `database` must be a simple identifier. Seeded demo connections carry a `demo_role` (`source` or `destination`); the API rejects using one on the wrong side.

Postgres config (`source` only):

```json
{
  "kind": "postgres",
  "name": "Analytics Postgres",
  "config": {
    "host": "db.internal.example.com",
    "port": 5432,
    "database": "analytics",
    "schema": "mart",
    "user": "ricochet_reader",
    "password": "...",
    "ssl_mode": "prefer"
  }
}
```

`port` defaults to `5432` and `ssl_mode` defaults to `prefer` (`disable` | `prefer` | `require`; use `require` for hosted Postgres). `host` must be a hostname or IPv4 address with no scheme, path, port, or userinfo. `database`, `schema`, and `user` must be simple identifiers. Loopback hosts (`localhost`, `127.0.0.0/8`) require the test-only `RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true` switch. Table names may be `table`, `schema.table`, or `database.schema.table` (database must match config). The connection summary only exposes `database/schema · host:port`, never the password.

Redshift config (`source` only):

```json
{
  "kind": "redshift",
  "name": "Redshift",
  "config": {
    "host": "cluster.example.us-east-1.redshift.amazonaws.com",
    "port": 5439,
    "database": "analytics",
    "schema": "mart",
    "user": "ricochet_reader",
    "password": "...",
    "ssl_mode": "require"
  }
}
```

`port` defaults to `5439` and `ssl_mode` defaults to `require` (override with `prefer`/`disable` only for trusted networks). Redshift uses the Postgres wire protocol and shares Postgres host/identifier validation; customer Redshift Serverless hosts on private VPC addresses are allowed, while unspecified/link-local/metadata targets are rejected. Loopback hosts require the test-only `RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true` switch. Audit tables use `VARCHAR`/`TIMESTAMPTZ` (JSON stored as VARCHAR strings) because Redshift has no JSONB.

BigQuery config (`source` only):

```json
{
  "kind": "bigquery",
  "name": "BigQuery",
  "config": {
    "project_id": "my-project",
    "dataset": "analytics",
    "client_email": "ricochet@my-project.iam.gserviceaccount.com",
    "private_key_pem": "-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----"
  }
}
```

Signs a service-account RS256 JWT, exchanges it at `https://oauth2.googleapis.com/token`, calls `jobs.query`/`queries` with `useLegacySql=false`, polls incomplete jobs, and reads `INFORMATION_SCHEMA.COLUMNS`. Audit tables land in the configured dataset (or `logging_database`/`logging_schema` overrides, mapped to project/dataset) with JSON stored as `STRING` and `TIMESTAMP` columns. Optional `base_url`/`token_url` config fields exist only for loopback mock tests and are rejected unless loopback connectors are enabled.

Databricks config (`source` only):

```json
{
  "kind": "databricks",
  "name": "Databricks",
  "config": {
    "host": "dbc-xxxx.cloud.databricks.com",
    "warehouse_id": "abc123",
    "catalog": "main",
    "schema": "mart",
    "auth": { "token": "dapi..." }
  }
}
```

`auth` is either `{"token":"..."}` (PAT) or OAuth M2M `{"client_id":"...","client_secret":"..."}` (exchanged at `/oidc/v1/token`). `host` must be an `https://<workspace>.databricks.com` URL; loopback test URLs require the loopback switch. Queries use the Statement Execution API (`POST /api/2.0/sql/statements`, poll `/api/2.0/sql/statements/{id}`, `format=JSON_ARRAY`), columns come from `information_schema.columns`, and audit tables are Delta tables with JSON `STRING` columns.

ClickHouse config (`source` only):

```json
{
  "kind": "clickhouse",
  "name": "ClickHouse",
  "config": {
    "host": "clickhouse.internal.example.com",
    "port": 8123,
    "database": "analytics",
    "user": "ricochet",
    "password": "...",
    "secure": true
  }
}
```

`port` defaults to `8123`, `secure` defaults to `true` (HTTPS; set `false` only for local/test HTTP). Queries use the HTTP interface with `X-ClickHouse-User`/`X-ClickHouse-Key`, `FORMAT JSON` for reads and `FORMAT JSONEachRow` for audit inserts. Audit tables use `MergeTree` with JSON `String` columns; timestamps are stored as RFC3339 strings. Loopback hosts require the loopback switch.

DuckDB config (`source` only):

```json
{
  "kind": "duckdb",
  "name": "Local DuckDB",
  "config": {
    "path": "/data/warehouse.duckdb",
    "schema": "main"
  }
}
```

`path` must be a persistent file path (control-free, `:memory:` rejected); `schema` defaults to `main`. This connector reads and writes local files and is intended for single-tenant/self-hosted installs where the operator controls filesystem access; it is enabled by the default `duckdb` Cargo feature, and builds with `default-features = false` reject DuckDB connections, queries, and audit writeback with `DuckDB connector is not enabled in this build`. Audit tables use `TIMESTAMPTZ`/`VARCHAR`.

Salesforce config (`destination` only):

```json
{
  "kind": "salesforce",
  "name": "CRM",
  "config": {
    "login_url": "https://login.salesforce.com",
    "client_id": "CONNECTED_APP_CLIENT_ID",
    "client_secret": "CONNECTED_APP_CLIENT_SECRET",
    "api_version": "63.0"
  }
}
```

`login_url` defaults to `https://login.salesforce.com` and `api_version` to `63.0`. It must be an `https://*.salesforce.com` URL. A loopback `http://localhost:<port>` / `http://127.0.0.1:<port>` URL is accepted only when the test-only `RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true` switch is set; it is disabled by default. Other hosts, credentials in the URL, queries, and fragments are rejected to prevent SSRF. Auth is OAuth 2.0 client credentials; the access token is cached for a conservative lifetime (at most 30 minutes) and refreshed for long runs. Writes use Bulk API 2.0 ingest jobs: insert/upsert match results by the echoed CSV fields (key, case-insensitive key, or a unique field signature), while update/clear/delete match by Salesforce `Id`.

### Core query helper (`ricochet-core`)

Trusted Rust callers (for example a hosted dlt/reader service) can execute a read-only SQL query against a warehouse connection and get rows as JSON objects:

```rust
use ricochet_core::connectors::query_warehouse_json;

let rows = query_warehouse_json(&connection_row, &cipher, &http_client, "SELECT ...").await?;
```

It decrypts the connection config by kind (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, DuckDB) and does not parse or enforce read-only SQL; SQL must be caller-controlled by trusted code, never raw user input. Demo/Salesforce connections are rejected.

### Core dbt stats writer (`ricochet-core`)

Hosted callers can write dbt run/node stats and stdout/stderr to a warehouse connection with `ricochet_core::connectors::write_dbt_stats` (`DbtStatsPayload`):

```rust
use ricochet_core::connectors::write_dbt_stats;
```

It writes idempotent `RICOCHET_DBT_RUNS`, `RICOCHET_DBT_NODE_RUNS`, and `RICOCHET_DBT_LOGS` tables to Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, or feature-enabled DuckDB using the connection's configured namespace/overrides. Streams are capped at 2 MiB and node errors at 4000 chars; failures are returned to the caller as best-effort errors. See [`SNOWFLAKE_LOGGING.md`](SNOWFLAKE_LOGGING.md) for table layouts.

## Smart mapping

| Method | Path | Body | Returns |
|---|---|---|---|
| POST | `/api/mapping/suggest` | `{"source_columns":[...],"destination_fields":[...]}` | `[{source_column,destination_field,score,confidence,reason}]` |
| POST | `/api/mapping/suggest-triple` | `{"raw_columns":[...],"model_columns":[...],"destination_fields":[...]}` | `[{raw_column?,model_column,destination_field?,raw_score?,destination_score?}]` |

Normalization covers camelCase/snake_case, the Salesforce `__c` suffix, and aliases such as acct, zip, rev, phone, employee, and desc. Candidates are scored by token overlap/subset and edit distance (0..1), matched greedily one-to-one, threshold 0.72. Confidence is `high` at >= 0.999, `medium` at >= 0.8, `low` otherwise. Suggestions are proposals only; the UI requires review before saving a sync.

## Syncs

| Method | Path | Notes |
|---|---|---|
| GET | `/api/syncs` | List syncs in the workspace. |
| POST | `/api/syncs` | Validate and create. 201 with the sync; 409 on duplicate name. |
| GET | `/api/syncs/{id}` | One sync. |
| PUT | `/api/syncs/{id}` | **Full replacement** of the sync definition with the same body shape as POST (omitted optional fields reset to defaults). Changing destination connection, destination object, key column, or key field clears that sync's membership so later runs cannot delete the wrong records. |
| DELETE | `/api/syncs/{id}` | 204. Cascades runs and logs. |
| POST | `/api/syncs/{id}/run` | Start a manual run. Returns 202 `{"run_id":"...","status":"running"}`. 409 if a run is already running for this sync. |
| GET | `/api/syncs/{id}/runs?limit=` | Runs for the sync, newest first. `limit` defaults to 25, max 200. |

### SyncInput

```json
{
  "name": "Accounts to Salesforce",
  "source_connection_id": "<snowflake uuid>",
  "destination_connection_id": "<salesforce uuid>",
  "raw_table": "RAW.ACCOUNTS",
  "model_table": "MART.ACCOUNTS_MODEL",
  "destination_object": "Account",
  "key_column": "account_key",
  "key_field": "External_Id__c",
  "mappings": [
    {"raw_column": "acct_name", "model_column": "account_name", "destination_field": "Name"},
    {"raw_column": "zip", "model_column": "billing_postal_code", "destination_field": "BillingPostalCode"}
  ],
  "sync_mode": "upsert",
  "delete_behavior": "delete",
  "initial_sync_mode": "hash_diff",
  "schedule_cron": null,
  "batch_size": 200,
  "parallelism": 4,
  "logging_enabled": true,
  "logging_connection_id": null,
  "logging_database": null,
  "logging_schema": null,
  "enabled": true
}
```

- `source_connection_id` must be a Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, DuckDB, or demo connection; `destination_connection_id` must be Salesforce or demo.
- `raw_table`, `model_table`: simple identifiers or up to three dot-separated parts (`DB.SCHEMA.TABLE`). Table names use letters, digits, `_`, `$`. `raw_table` is lineage origin only and is never queried; the engine queries `model_table`.
- The engine runs `SELECT key_column AS "__key", <each model_column> AS cN FROM model_table`. `key_column` is excluded from `mappings`, as is `key_field`.
- `mappings`: 1..500 entries. Each `model_column` and `destination_field` may appear once. Names must be valid identifiers. `destination_field` cannot equal `key_field`.
- `sync_mode`: `insert` (only keys with no saved destination state; never updates; ignores `initial_sync_mode`), `update` (only keys with saved state and a destination record id), `upsert` (create or update by external ID).
- `delete_behavior`: `ignore` (keep destination record; log an `ignore` action once per leave transition), `delete` (delete by saved destination id), `clear` (set mapped fields to null, keep key). Applies when a previously synced key leaves the model for that sync. Rows skipped because shared state already contains them are adopted into that sync's membership (upsert/update only) so later removals still work; insert mode never adopts foreign records, because it must not delete or clear keys it did not insert. `ignore` forgets membership but keeps saved state so a returning key is not re-inserted as a duplicate (insert mode) or re-pushed wholesale; it is adopted again and logged only if it leaves again. A successful delete/clear resets shared state and memberships for that record across syncs so another sync that still contains the key repairs the destination next run.
- `initial_sync_mode`: `hash_diff` (default) or `full_reload` (push every current row each run; update/upsert). Insert ignores it.
- `schedule_cron`: nullable standard 5-field cron, evaluated in UTC.
- `batch_size`: 1..10000 (default 200). `parallelism`: 1..32 (default 4).
- `logging_enabled` default true; `enabled` default true.
- `logging_connection_id` (nullable) selects a dedicated audit/log warehouse in the same workspace. It must be a warehouse kind; omitting it mirrors audit tables to the source connection. `logging_database` and `logging_schema` are optional simple identifiers that override the target config's database/schema before writeback (mapped to project/dataset for BigQuery, catalog/schema for Databricks, database for ClickHouse, schema for DuckDB; DuckDB rejects a database override). Setting either override requires `logging_connection_id`. Audit writeback supports Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and DuckDB; failures are non-fatal and recorded in `logging_error` with the target connection name.

## Runs

| Method | Path | Notes |
|---|---|---|
| GET | `/api/runs?limit=` | Workspace runs, newest first. `limit` defaults to 50, max 200. |
| GET | `/api/runs/{id}` | Run row: status `running|success|partial|failed`, trigger `manual|schedule`, started/finished times, `rows_read/inserted/updated/deleted/cleared/skipped/failed`, `error`, `logging_error`. |
| GET | `/api/runs/{id}/logs?action=&record_key=&limit=&offset=` | Record logs for the run. `action` exact match; `record_key` case-insensitive substring; `limit` defaults to 200 (max 1000); `offset` defaults to 0. |

A record log contains `record_key`, `action`, `destination_object`, `destination_record_id`, `fields` (destination snapshot), `changed_fields` (`{field: {from, to}}`), `lineage` (`[{raw_column, model_column, destination_field}]`), `row_hash`, `error`, `created`, and `occurred_at`. Unchanged rows under `hash_diff` produce no log. Failed records are logged and retried on the next run. A run is `success` when no records fail, `partial` when some fail and at least one record is inserted, updated, deleted, or cleared, and `failed` when records fail and none of those actions succeed. A fatal error before processing sets `failed` plus `error`.

## Demo endpoints

| Method | Path | Notes |
|---|---|---|
| POST | `/api/demo/setup` | Idempotent create of demo source, destination, sync, and baseline rows. |
| POST | `/api/demo/reset` | Deletes demo connections (cascading demo syncs/runs/logs) and rebuilds fresh baseline. |
| POST | `/api/demo/advance` | Switches demo source data to the growth variant. Idempotent. |
| GET | `/api/demo/status` | Returns `{sync_id, source_connection_id, destination_connection_id, variant, source_rows, destination_rows}`; 404 if not set up. |

Demo destination rejects keys starting with `FAIL-` or any field value containing `fail.example`, so failure paths can be tested.

## Notifications

| Method | Path | Notes |
|---|---|---|
| GET | `/api/notifications` | Channel summaries: `id`, `name`, `kind`, `events`, `enabled`, non-secret `detail`, `config_fingerprint`. Secrets are never returned. |
| POST | `/api/notifications` | Body `{name, kind, config, events?, enabled?}`. `kind`: `slack`, `teams`, `email`. `events` subset of `failed`, `partial`, `success` (default `failed`, `partial`). 201 with summary; 409 duplicate name. |
| PUT | `/api/notifications/{id}` | Full replacement of the same body. |
| DELETE | `/api/notifications/{id}` | 204. |
| POST | `/api/notifications/{id}/test` | Sends a test message and records a delivery. Returns 200 `{"ok":true}` or `{"ok":false,"error":"..."}`. |
| GET | `/api/notifications/deliveries?limit=50` | Recent delivery rows (`channel_name`, `run_id`, `status` sent/failed, `error`, `attempted_at`). |

Config shapes:
- Slack: `{"webhook_url":"https://hooks.slack.com/services/..."}`
- Teams: `{"webhook_url":"https://<workflow-host>/..."}` (Microsoft Teams Workflows webhook; Office 365 connector webhooks were retired in May 2026)
- Email: `{"host":"smtp.example.com","port":587,"username":"...","password":"...","from":"alerts@example.com","to":["ops@example.com"],"tls":"starttls"}`; username/password are optional together; `tls` is `starttls` (default) or `implicit`.

Configs are encrypted at rest and never returned; `events` controls which run outcomes trigger a channel. Delivery is best effort with a 10-second timeout, is logged in `notification_deliveries`, and never changes a run's status. See [`NOTIFICATIONS.md`](NOTIFICATIONS.md).

## Curl walkthrough

Set `BASE` and `TOKEN` first. With the Compose/local bootstrap token, no extra workspace setup is needed.

```bash
export BASE=http://127.0.0.1:8080
export TOKEN="<your RICOCHET_API_TOKEN>"
export AUTH="Authorization: Bearer $TOKEN"
```

### Run the demo

```bash
# 1. Create the demo lab and capture the sync id
SYNC_ID=$(curl -sS -X POST "$BASE/api/demo/setup" -H "$AUTH" | jq -r .sync_id)

# 2. Baseline run: 10 inserted
RUN_ID=$(curl -sS -X POST "$BASE/api/syncs/$SYNC_ID/run" -H "$AUTH" | jq -r .run_id)
sleep 1
curl -sS "$BASE/api/runs/$RUN_ID" -H "$AUTH" | jq '{status, rows_read, rows_inserted, rows_skipped}'

# 3. Rerun: 0 inserted, 10 skipped
RUN_ID=$(curl -sS -X POST "$BASE/api/syncs/$SYNC_ID/run" -H "$AUTH" | jq -r .run_id)
sleep 1
curl -sS "$BASE/api/runs/$RUN_ID" -H "$AUTH" | jq '{status, rows_inserted, rows_skipped}'

# 4. Growth variant: 1 inserted, 2 updated, 1 deleted, 7 skipped
curl -sS -X POST "$BASE/api/demo/advance" -H "$AUTH" >/dev/null
RUN_ID=$(curl -sS -X POST "$BASE/api/syncs/$SYNC_ID/run" -H "$AUTH" | jq -r .run_id)
sleep 1
curl -sS "$BASE/api/runs/$RUN_ID" -H "$AUTH" | jq '{status, rows_inserted, rows_updated, rows_deleted, rows_skipped}'

# 5. Inspect ACC-002: 4 changed fields with diffs and lineage
curl -sS "$BASE/api/runs/$RUN_ID/logs?record_key=ACC-002" -H "$AUTH" \
  | jq '.[0] | {action, changed_fields, lineage}'
```

### Create a connection and a sync

```bash
# Snowflake source (PEM newlines must be JSON-escaped; jq can build the body)
SNOWFLAKE_ID=$(jq -n --rawfile pem ~/.ssh/snowflake_key.p8 \
  '{kind:"snowflake", name:"Warehouse", config:{
     account:"org-account", user:"RICOCHET_SVC", private_key_pem:$pem,
     warehouse:"COMPUTE_WH", database:"ANALYTICS", schema:"MART"}}' \
  | curl -sS -X POST "$BASE/api/connections" -H "$AUTH" -H 'Content-Type: application/json' -d @- \
  | jq -r .id)

SALESFORCE_ID=$(curl -sS -X POST "$BASE/api/connections" -H "$AUTH" -H 'Content-Type: application/json' -d '{
  "kind":"salesforce","name":"CRM","config":{
    "login_url":"https://login.salesforce.com",
    "client_id":"YOUR_CLIENT_ID","client_secret":"YOUR_CLIENT_SECRET","api_version":"63.0"}}' \
  | jq -r .id)

SYNC_ID=$(curl -sS -X POST "$BASE/api/syncs" -H "$AUTH" -H 'Content-Type: application/json' -d "{
  \"name\":\"Accounts to Salesforce\",
  \"source_connection_id\":\"$SNOWFLAKE_ID\",
  \"destination_connection_id\":\"$SALESFORCE_ID\",
  \"raw_table\":\"RAW.ACCOUNTS\",
  \"model_table\":\"MART.ACCOUNTS_MODEL\",
  \"destination_object\":\"Account\",
  \"key_column\":\"account_key\",
  \"key_field\":\"External_Id__c\",
  \"mappings\":[
    {\"raw_column\":\"acct_name\",\"model_column\":\"account_name\",\"destination_field\":\"Name\"},
    {\"raw_column\":\"zip\",\"model_column\":\"billing_postal_code\",\"destination_field\":\"BillingPostalCode\"}
  ],
  \"sync_mode\":\"upsert\",
  \"delete_behavior\":\"delete\",
  \"initial_sync_mode\":\"hash_diff\",
  \"schedule_cron\":\"0 6 * * *\",
  \"batch_size\":200,
  \"parallelism\":4,
  \"logging_enabled\":true,
  \"enabled\":true
}" | jq -r .id)

curl -sS -X POST "$BASE/api/syncs/$SYNC_ID/run" -H "$AUTH"
```

`schedule_cron` is UTC. Updating a sync requires the full body via `PUT`; omitted optional fields revert to defaults.

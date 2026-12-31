# Ricochet Core

Open-source reverse ETL for deterministic warehouse-to-app syncs. Snowflake to Salesforce first, plus Postgres, BigQuery, Databricks, Redshift, ClickHouse, and self-hosted DuckDB sources. This repository is `ricochet-core`: the reusable core crate plus the self-hosted Ricochet app.

Ricochet reads a modeled table from a supported warehouse and writes rows to Salesforce (or a demo destination), tracking what already landed so unchanged records are skipped. Every record action is logged with a before/after diff, a row hash, and the raw -> model -> destination mapping lineage. One Rust binary serves the API, UI, and scheduler.

This repository is the **open-source core and self-hosted app** (Apache-2.0). The hosted/paid companion (`ricochet-cloud`) lives in a separate private repository and depends on `ricochet-core`; it is not required for self-hosting. The public site explains the split in the UI: `#/open-source`, `#/runtime-lineage`, and `#/deploy-security`.

## Repository layout

- `crates/ricochet-core/` — reusable open-source crate: sync engine, Snowflake/Postgres/Salesforce/demo connectors, models, three-level mapping, hash-diff state, notifications, scheduling helpers, and the `ricochet.yml` apply planner.
- `src/` — self-hosted application: HTTP API, token/workspace auth, scheduler, demo lab, migrations, CLI, and embedded UI.
- `web/`, `brand/`, `docs/`, `migrations/`, `ricochet.example.yml`, `Dockerfile`, `docker-compose.yml` — self-hosted UI, brand kit, docs, schema, and deployment files.

The private cloud repo owns hosted-only concerns: multi-tenant workspaces/auth, billing and entitlements, GitHub App config pickup, encrypted multi-warehouse connections (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse; DuckDB is local-only and rejected), a hosted reverse-ETL sync API (`/api/syncs`, with manual runs through a worker using the core engine and `reverse_etl` observability target), per-runner/dbt-target credential injection, `reverse_etl` and `dbt` observability targets, dlt native load metadata in the destination schema (`_dlt_loads`, `_dlt_pipeline_state`, `_dlt_version`) with an `/api/dlt/loads` reader, a generic isolated HTTP sandbox runner (`SANDBOX_BACKEND=http` plus the `runner/` service; fail-closed `disabled` default; provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work), rendered hosted dbt docs and lineage (from sandbox-run `dbt compile`/`dbt docs generate` or optional manifest upload, with an optional `project_path` dbt root for monorepos and multiple dbt projects per repo), cross-system lineage, and hosted support. It must not be needed to build or run this repo.

## What is in this build

- **Sources:** Snowflake (key-pair JWT, SQL API v2), Postgres (password auth, native `sqlx`), BigQuery (service-account JWT, REST queries), Databricks (PAT or OAuth M2M, Statement Execution API), Redshift (Postgres wire), ClickHouse (HTTP interface), DuckDB (embedded file), and a demo source backed by Postgres.
- **Destinations:** Salesforce (OAuth 2.0 client credentials, Bulk API 2.0 ingest) and a demo destination backed by Postgres.
- **Sync modes:** `insert`, `update`, `upsert`.
- **Initial sync modes:** `hash_diff` (default) and `full_reload`.
- **Delete behaviors:** `ignore`, `delete`, `clear`.
- **Scheduling:** standard 5-field cron, evaluated in UTC, with multi-instance-safe claiming.
- **Audit:** metadata logs in Postgres; optional mirror of run and record audit tables into the source warehouse or a separately configured warehouse connection (Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, DuckDB) with optional database/schema overrides. Core also ships `write_dbt_stats` for hosted dbt stats/logs (`RICOCHET_DBT_RUNS`, `RICOCHET_DBT_NODE_RUNS`, `RICOCHET_DBT_LOGS`) and `query_warehouse_json` for trusted warehouse reads.
- **Notifications:** best-effort alerts on failed and partial runs (optional success) to Slack incoming webhooks, Microsoft Teams Workflows webhooks, or email via SMTP, with a delivery log. See [`docs/NOTIFICATIONS.md`](docs/NOTIFICATIONS.md).
- **UI:** vanilla JS single-page app at `/` with token login, overview, sync builder, runs, record diffs, connections, notifications, and a demo lab.

## Quickstart

### Local (Postgres + cargo)

Requirements: Rust toolchain, PostgreSQL 14+, and a database Ricochet can connect to.

```bash
createdb ricochet
cp .env.example .env
# Edit .env: set DATABASE_URL and generate/choose an encryption key and API token
cargo run -- generate-key            # prints a 32-byte base64 key for RICOCHET_ENCRYPTION_KEY
set -a; source .env; set +a
cargo run -- serve                   # default subcommand; listens on BIND_ADDR
```

Open <http://127.0.0.1:8080>, enter the token from `RICOCHET_API_TOKEN`, and use the Demo lab.

To provision a workspace without the shared bootstrap token:

```bash
DATABASE_URL=postgres://localhost/ricochet cargo run -- create-workspace --name "Acme"
```

This prints the workspace id and one `rc_...` API token. Only the token's SHA-256 hash is stored, so it cannot be shown again.

### Config as code

Keep sync definitions in git with `ricochet.yml`:

```bash
RICOCHET_API_URL=http://127.0.0.1:8080 RICOCHET_API_TOKEN=rc_... \
  cargo run -- apply --file ricochet.yml --dry-run
```

`apply` creates missing connections, creates/updates syncs by name, creates/updates notification channels by name, and skips unchanged resources. Existing connections are not modified and absent syncs or channels are not pruned. See [`docs/CONFIG_AS_CODE.md`](docs/CONFIG_AS_CODE.md), [`docs/NOTIFICATIONS.md`](docs/NOTIFICATIONS.md), and [`ricochet.example.yml`](ricochet.example.yml). Connection and notification secrets use `${ENV_VAR}` references expanded by the CLI/CI process, not committed values.

### Docker Compose

```bash
cp .env.example .env                 # set POSTGRES_PASSWORD, RICOCHET_ENCRYPTION_KEY, and RICOCHET_API_TOKEN
docker compose up --build
```

Compose starts `postgres:16-alpine` with a healthcheck, waits for it to be healthy, then starts the app. The app overrides `DATABASE_URL` to point at the `postgres` service. Migrations are embedded in the binary and run at startup. The app port is published on `127.0.0.1:8080` only; put a TLS reverse proxy or Cloudflare Tunnel in front for remote access. The app container runs read-only with all capabilities dropped and `no-new-privileges`.

### First run: demo loop

Set `TOKEN` to your `RICOCHET_API_TOKEN` in the commands below.

1. Set up the demo lab (`POST /api/demo/setup` or the Demo lab button in the UI). It creates a demo source, a demo destination, a 10-row modeled accounts table, and an upsert sync (`Accounts -> Demo CRM`) with `hash_diff`, `delete_behavior=delete`, and 13 three-level mappings.
2. Run the sync. Expected: **10 inserted, 0 skipped**.
3. Run it again. Expected: **0 inserted, 10 skipped**. Unchanged rows are not written and produce no record logs.
4. Advance the demo to the growth variant, then run again. Expected: **1 inserted (ACC-011), 2 updated (ACC-002, ACC-004), 1 deleted (ACC-010), 7 skipped**.
   - The ACC-002 record log shows **4 changed fields**: Name, Industry, NumberOfEmployees, AnnualRevenue. Its other mapped fields are unchanged and not re-sent.
   - ACC-004 changes only AnnualRevenue. Its website is set to the same value it already had, so Website is not reported as changed.
   - ACC-010 was removed from the model; with `delete_behavior=delete` its Salesforce-side record is deleted and logged with a nulled diff.
5. A fourth run skips all 10 rows.

## Configuration

All configuration is environment variables. See [`.env.example`](.env.example).

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `DATABASE_URL` | Yes | — | Postgres connection string for the control plane and demo tables. |
| `RICOCHET_ENCRYPTION_KEY` | Yes | — | 32-byte key as base64 or hex (`cargo run -- generate-key`). Encrypts connection and notification channel configs at rest with ChaCha20-Poly1305; the workspace id is bound as AAD. |
| `RICOCHET_API_TOKEN` | No | — | Local/demo bootstrap token (at least 16 chars). On startup Ricochet ensures a Default workspace and API key for this token. Do not set this on multi-tenant hosted deployments. |
| `BIND_ADDR` | No | `127.0.0.1:8080` | Listen address. Compose and the Docker image use `0.0.0.0:8080`. |
| `SCHEDULER_ENABLED` | No | `true` | Run the cron scheduler loop. |
| `SCHEDULER_INTERVAL_SECS` | No | `15` | How often the scheduler checks for due syncs. |
| `RICOCHET_PUBLIC_URL` | No | — | Public base URL used to build run links in notification messages. |
| `RICOCHET_ALLOW_LOOPBACK_CONNECTORS` | No | `false` | Test-only switch that allows loopback `http://127.0.0.1`/`localhost` connector URLs for the connector mock tests. Never enable in hosted/production deployments. |
| `RUST_LOG` | No | `ricochet=info,tower_http=info` | Log filter. |

Changing `RICOCHET_ENCRYPTION_KEY` makes existing connection and notification configs undecryptable. Back it up with the database.

## Auth

All `/api/*` routes except `/api/health` require `Authorization: Bearer <workspace API token>`. The UI at `/` asks for a token and stores it in `localStorage`. `/healthz` and `/api/health` are unauthenticated. Tokens are stored as SHA-256 hashes; create them with `ricochet create-workspace`.

Static assets (`/app.js`, `/styles.css`, brand tokens, logo) are embedded in the binary. `/tokens.css` comes from `brand/tokens.css`.

## Architecture

- **Workspace split:** reusable engine/connectors/mapping/notifications/config apply live in `crates/ricochet-core` (package `ricochet-core`); the self-hosted API, auth, scheduler, demo, and CLI live in the root `ricochet` package and re-export core modules. The private cloud companion depends on `ricochet-core` and does not fork the engine.
- **Control plane:** Postgres tables for `workspaces`, `api_keys`, `connections` (encrypted config), `syncs`, `sync_runs`, `record_state`, `sync_membership`, `record_logs`, notification channels (encrypted config) and delivery log, and `demo_*` tables. Migrations live in `migrations/` and are embedded.
- **Connectors:** Snowflake source signs a key-pair JWT and calls SQL API v2 `/api/v2/statements` (`account`, `user`, `private_key_pem` PKCS#8 or PKCS#1, `warehouse`, `database`, `schema`, optional `role`). `account` must be a Snowflake account identifier; loopback URLs are accepted only for connector tests. Postgres source uses native `sqlx` connections (`host`, `port` default `5432`, `database`, `schema`, `user`, `password`, `ssl_mode` `disable`/`prefer` default/`require`); `host` must be a hostname or IPv4 address (no URLs/userinfo), identifiers must be simple, and loopback hosts are accepted only with the test-only flag. Tables may be `table`, `schema.table`, or `database.schema.table` (the database must match the connection config). Redshift uses the same Postgres wire path with port default `5439` and `ssl_mode` default `require`. BigQuery uses a service-account JWT and REST `jobs.query`; Databricks uses PAT or OAuth M2M with the Statement Execution API; ClickHouse uses its HTTP interface; DuckDB opens a local persistent file path and is compiled in through the default `duckdb` Cargo feature for self-hosted builds; hosted/cloud builds can disable it (`ricochet-core = { ..., default-features = false }`) so the bundled DuckDB library is not linked. Salesforce destination uses OAuth 2.0 client credentials and Bulk API 2.0 ingest (`login_url` default `https://login.salesforce.com`, must be a `*.salesforce.com` HTTPS URL or loopback for tests, `client_id`, `client_secret`, `api_version` default `63.0`). See [`docs/API.md`](docs/API.md) for every connection config, the `query_warehouse_json` helper for trusted cloud query code, and the `write_dbt_stats` writer for hosted `RICOCHET_DBT_*` tables.
- **Engine:** reads `SELECT key_column AS "__key", model_column AS cN ... FROM model_table`, batches rows (`batch_size` 1..10000), and writes with `parallelism` 1..32 via `buffer_unordered`. `raw_table` is lineage origin and is not queried.
- **State and hash diff:** state is stored per `(workspace, destination connection, destination object, key field, record key)`. `hash_diff` compares only mapped destination fields against `record_state`; missing and null are treated equal. Unchanged rows are skipped; upsert/update syncs adopt their keys into membership so later removals still honor delete behavior. Insert mode never adopts existing keys — it must not delete or clear records it did not create. `ignore` removals drop this sync's membership for the key but keep `record_state` (the destination was untouched), so a key that returns is not re-inserted as a duplicate or re-pushed wholesale; each leave/return transition logs one `ignore` action. `full_reload` pushes every row on every run (update/upsert). A successful delete or clear resets shared state and memberships for that destination record across syncs, so another sync that still contains the key repairs the destination on its next run instead of trusting stale state. Failed records are logged, not checkpointed, and retried next run: delivery is at-least-once, so destination writes should be idempotent. One running run per sync is enforced by a partial unique index; interrupted runs are marked failed at startup.
- **Audit mirror:** when `logging_enabled` is true, run and record audit rows are mirrored to `RICOCHET_SYNC_RUNS`, `RICOCHET_RECORD_LOGS`, and `RICOCHET_RECORD_HISTORY` in the configured logging connection (or the source warehouse by default). `logging_connection_id` must be a warehouse connection in the same workspace; optional `logging_database`/`logging_schema` override the target database/schema. Supported warehouses: Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, DuckDB. Failures are recorded in `sync_runs.logging_error` with the target name and do not fail the sync. See [`docs/SNOWFLAKE_LOGGING.md`](docs/SNOWFLAKE_LOGGING.md).
- **Mapping:** each mapping is `{raw_column, model_column, destination_field}`. The smart mapping endpoints normalize camelCase/snake_case, strip Salesforce `__c`, expand aliases, and use token overlap plus edit distance with greedy one-to-one assignment. Scores are 0..1; confidence is high (>= 0.999), medium (>= 0.8), otherwise low; threshold is 0.72. Suggestions are always reviewable in the UI before saving.

More detail: [API reference](docs/API.md), [Config as code](docs/CONFIG_AS_CODE.md), [Notifications](docs/NOTIFICATIONS.md), [Snowflake logging](docs/SNOWFLAKE_LOGGING.md), [Hosted deployment](docs/HOSTED.md), [Research notes](docs/RESEARCH.md).

## Brand

The visual identity lives in [`brand/`](brand/): `brand/brand-guide.md` (positioning, voice, palette, typography), `brand/tokens.css` (light/dark CSS variables), `brand/logo.svg`, `brand/logo-mark.svg`, and `brand/social-card.svg`, created by Gemini Neon. Ricochet uses IBM Plex Sans and Mono, drafting-paper neutrals, carbon ink, Signal Vermilion, and Instrument Teal. Read the guide before adding UI; do not invent a parallel palette.

## Tests

```bash
cargo test --workspace
```

Unit tests need no services. Engine/apply/Postgres connector tests require a reachable Postgres admin connection to create and drop temporary databases; `TEST_DATABASE_URL` defaults to `postgres://localhost/postgres`. The suite includes unit, connector mock/local tests (Snowflake SQL API/JWT/audit writeback, Salesforce Bulk API 2.0, BigQuery JWT/REST/polling, Databricks OAuth/Statement Execution, ClickHouse HTTP, Redshift over local Postgres, DuckDB temp file, and local Postgres source/columns/audit/query helper), engine logging-target integration, API validation, apply (config-as-code), and notification delivery tests. Cloud connectors have not been verified against live accounts; see the caveats in the connector docs and [`docs/NOTIFICATIONS.md`](docs/NOTIFICATIONS.md).

## Status and known limits

- Real Snowflake writeback (audit tables) is implemented but not verified against a live Snowflake account in this build. The Snowflake SQL API/audit flow and Salesforce Bulk API flow pass local mock-server tests, but neither has been exercised against live production accounts here.
- Postgres/Redshift source support uses password authentication only; IAM/SSL client-cert auth is not implemented. BigQuery, Databricks, Redshift, ClickHouse, and DuckDB connectors are implemented and covered by local mock/DB tests, not live cloud accounts. Ensure the configured role has `SELECT` on the model table and, for audit writeback, `CREATE` in the target schema plus `INSERT` on the three `RICOCHET_*` tables. DuckDB reads/writes local files and is intended for single-tenant/self-hosted deployments; it is behind the default `duckdb` feature and can be disabled for hosted builds (the `DuckDb` kind then returns `DuckDB connector is not enabled in this build`).
- The source fetch currently loads all rows into memory. Streaming large tables (for example 900k rows) is a roadmap item.
- Snowflake identifiers use normal unquoted SQL semantics (folded to uppercase), so quoted mixed-case table/column names are not supported yet.
- Salesforce tokens refresh on a conservative TTL (at most 30 minutes) inside a long run; there is no forced refresh-and-retry on an unexpected early 401, which fails that batch and leaves its rows for the next run.
- Cron expressions are 5-field and evaluated in UTC only. If a scheduled firing arrives while the previous run is still active, that firing is skipped and the next cron time applies.
- Authentication is workspace API bearer tokens only. There are no OAuth sessions, roles, per-user accounts, token expiry/scopes, or rotation API yet.
- Connection and notification configs are encrypted at rest. Sync state, record logs (including synced field values), runs, and notification delivery metadata live in Postgres as plaintext JSONB; hosted deployments need an encrypted, network-restricted database and should add per-workspace envelope encryption before handling sensitive tenants.
- Notifications are best effort with a 10-second timeout: there is no retry queue or per-channel rate limiting yet, and SMTP/Teams/Slack delivery has not been verified against live external services in the test suite.
- Audit mirroring supports Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and DuckDB targets; demo/Salesforce connections keep Postgres-only control-plane logs.
- Ignored-removal keys keep their `record_state` rows so returning keys never duplicate; there is no state garbage-collection job for keys that never return yet.
- OSS sync runs do not execute dbt or dlt jobs; core ships the `write_dbt_stats` warehouse writer and `query_warehouse_json` helper that hosted callers use. Cloud's generic isolated HTTP sandbox runner (`SANDBOX_BACKEND=http` + `runner/` service, fail-closed `disabled` default) runs BYO dbt/dlt, writes `reverse_etl` and `dbt` observability targets, reads dlt load metadata (`_dlt_loads`, `_dlt_pipeline_state`, `_dlt_version`) via `/api/dlt/loads`, and renders hosted docs + lineage from dbt artifacts; provider-specific Cloudflare/Fly lifecycle wrappers remain optional deployment work. Generated docs HTML, lineage metadata, and capability URLs are kept in Cloud Postgres, while raw manifests and logs are not stored. No Salesforce field-type transforms, and no rate-limit tuning beyond batch/parallelism controls yet.
- The UI was smoke-tested in a real browser for login, overview, demo, sync builder schema/suggest/create, run navigation/polling, record-log filtering, connections, notifications (list and failed test delivery), and light/dark themes. Add-channel form submission, edit-save, delete confirmations, manual connection creation, and live connectors were not exhaustively exercised in the browser.
- License: this repository and `crates/ricochet-core` are Apache-2.0 (see `LICENSE`). The separate private `ricochet-cloud` companion is proprietary and not part of this distribution.

# Hosted deployment

This guide covers running Ricochet as a self-hosted or hosted multi-tenant service. It is a single stateless-ish Rust binary plus Postgres: all durable state lives in Postgres, and the scheduler is safe to run as multiple replicas.

## Topology

- **App:** the `ricochet` binary (`ricochet serve`), listening on `BIND_ADDR` (set `0.0.0.0:8080` in containers).
- **Postgres:** control plane tables plus demo tables. Migrations are embedded in the binary and run automatically at startup.
- **TLS / edge:** terminate TLS at a reverse proxy or load balancer. Ricochet speaks plain HTTP.
- **Config:** environment variables only. See the root `README.md` for the full list.

The included `Dockerfile` is a minimal multi-stage build (`rust:1-slim-bookworm` builder, `debian:bookworm-slim` runtime with `ca-certificates`, non-root user `ricochet`, port 8080). The `docker-compose.yml` is a single-node reference deployment with `postgres:16-alpine` and a persistent volume; the app port is published on loopback only and the container runs read-only with all capabilities dropped.

### Recommended topology for this codebase

- **Keep the Rust binary + Postgres.** The API, scheduler, and sync engine are long-running, stateful processes that open database connections, stream/batch through large result sets, and poll Salesforce Bulk jobs for minutes. This is not a good fit for a Workers rewrite.
- **Self-host default:** Docker Compose. For a one-click hosted trial, the same Dockerfile works as a Render Blueprint web service + Render Postgres; Railway templates are a similar alternative. Both provision the app and database together.
- **Hosted by you:** start on Render (simplest Blueprint/Postgres/HTTPS) or Fly.io Machines + Neon/Fly Managed Postgres (per-second compute, separate API/worker process groups, co-locate regions). Put Cloudflare in front for DNS, TLS, WAF, rate limiting, and Access.
- **Cloudflare Containers (GA since April 2026):** a viable later target for the same image (Worker → Durable Object/Container → external Postgres) and for disposable dlt/dbt script runners. It is not the first hosted step: Workers/Containers still need an external Postgres, a Worker wrapper and container lifecycle code, and the Deploy to Cloudflare button is Worker-centric (public repo + Workers Builds). Containers connect to Postgres/TLS directly; Hyperdrive is a Workers binding, not a container-side pool.
- **Scale-out path:** split the binary into API, scheduler, sync-worker, and script-runner roles backed by Postgres job leases (`FOR UPDATE SKIP LOCKED`). Run customer dlt/dbt scripts in disposable sandboxes (for example Cloudflare Sandboxes or per-job VMs), never in the control-plane container with `RICOCHET_ENCRYPTION_KEY` or the control-plane database URL. The hosted companion ships a generic isolated HTTP sandbox runner (`SANDBOX_BACKEND=http` plus the `runner/` service; `SANDBOX_BACKEND=disabled` is the fail-closed default) with per-runner/dbt-target credential injection; provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work. With repo access, the runner runs `dbt compile` and `dbt docs generate` from the connected repository (optional `project_path` dbt root for monorepos; multiple dbt projects per repo, one runner project per workspace/kind/name), then returns the manifest/catalog; Cloud builds/renders the hosted docs site and lineage graph from those artifacts. Manifest upload is an optional fallback for projects without repo access and does not use the sandbox. Raw manifests/logs are not stored in the control plane; generated docs HTML, lineage metadata, and capability URLs are kept in Cloud Postgres for the MVP.

## Hosted companion (`ricochet-cloud`)

The private companion builds on `ricochet-core` and includes:

- Encrypted multi-warehouse connections: Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, plus Salesforce/demo destinations; DuckDB is local-only and rejected.
- Hosted reverse-ETL sync API (`/api/syncs`) with manual runs executed by a worker using the core engine and the `reverse_etl` observability target.
- Per-runner and dbt-target credential injection; observability targets `reverse_etl` (audit tables) and `dbt` (`write_dbt_stats` -> `RICOCHET_DBT_RUNS`, `RICOCHET_DBT_NODE_RUNS`, `RICOCHET_DBT_LOGS`).
- dlt native load metadata in the destination schema (`_dlt_loads`, `_dlt_pipeline_state`, `_dlt_version`) with an `/api/dlt/loads` reader.
- Generic isolated HTTP sandbox runner (`SANDBOX_BACKEND=http` + `runner/` service; fail-closed `disabled` default). Provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work.
- Rendered hosted dbt docs and lineage from sandbox-generated artifacts.

These cloud features are not part of this repository's self-hosted build. Cloud warehouse connectors and sandbox/provider wrappers have not been verified against live accounts here; treat them as mock/local-tested until exercised in your environment.

### Cloudflare in front (recommended controls)

The repository does not ship Cloudflare configuration; these are deployment requirements the owner must verify in the Cloudflare dashboard/API.

- **TLS/edge:** proxy the hostname through Cloudflare, use Full (strict) TLS to the origin, enable HSTS, and keep `/api/*` out of any cache rule (API responses now send `Cache-Control: no-store`).
- **Origin lock-down:** if you rely on Cloudflare Access or WAF, the origin must not be reachable around Cloudflare. Use Cloudflare Tunnel (outbound-only `cloudflared`) or firewall the origin to Cloudflare IP ranges plus Authenticated Origin Pulls. A public origin URL bypasses Access entirely.
- **Cloudflare Access for people:** put the UI hostname behind Access with an Allow policy and a short application/policy session duration (hours, not weeks). Access sets `CF_Authorization` as HttpOnly; enable the Binding Cookie for browser apps. The app does not currently consume Access identity headers, so do not treat `Cf-Access-Authenticated-User-Email` as authentication inside Ricochet. If Access identity is added later, validate the `Cf-Access-Jwt-Assertion` signature, issuer, audience and expiry against the team’s Access certs, and only accept it from a locked-down origin.
- **API clients:** either send them through Access with service tokens, or scope an Access Bypass application to `/api/*` while keeping WAF managed rules, rate limiting and the app’s bearer-token auth. Never bypass the UI root or expose management routes anonymously.
- **Rate limits and WAF:** rate-limit `/api/me` and `/api/*` at the edge (the app has no built-in brute-force limiter), enable managed WAF rules and body-size limits, and block unexpected methods.
- **Security headers:** the binary now sets CSP (self-only scripts/styles, no third-party assets), `frame-ancestors 'none'`/`X-Frame-Options: DENY`, `nosniff`, no-referrer, COOP/CORP and permissions-policy on every response. The UI no longer loads Google Fonts; self-host IBM Plex files if you want the brand font instead of system fallbacks.
- **Loopback test switch:** `RICOCHET_ALLOW_LOOPBACK_CONNECTORS` defaults to false and must remain unset in hosted/production environments. It exists only for the connector mock-server tests.

## Provisioning workspaces

Each workspace is isolated by `workspace_id` on every control-plane row. API tokens are random `rc_...` values; only their SHA-256 hash is stored in `api_keys`.

Create a workspace from a trusted operator shell with database access:

```bash
DATABASE_URL=postgres://... ./ricochet create-workspace --name "Acme"
```

Output includes the workspace id and the API token **once**. Deliver it to the customer over a secure channel; it cannot be recovered later. Revoke by setting `api_keys.revoked_at` (or deleting the row); requests with a revoked token get 401.

Do **not** set `RICOCHET_API_TOKEN` on a hosted multi-tenant deployment. It is a local/demo convenience that bootstraps a shared Default workspace API key on every startup. If an operator needs a bootstrap key for a single-tenant install, use a long random value (minimum 16 chars) and rotate it by updating `api_keys`/environment.

## Encryption key management

`RICOCHET_ENCRYPTION_KEY` (32 bytes, base64 or hex) encrypts connection and notification channel configs (connector secrets, webhook URLs, SMTP passwords) at rest with ChaCha20-Poly1305. The workspace id is bound as associated data, so ciphertext cannot be moved between workspaces. Plaintext configs are never returned by the API.

- Generate with `ricochet generate-key` or a KMS/secret manager of your choice.
- Supply the key through your secret manager, not the image or `.env` committed to source control.
- Back the key up separately from the database. Losing or rotating it without re-entering all connection configs makes existing connections undecryptable. There is no automatic re-encryption tool.
- Key rotation currently requires recreating affected connections (delete and re-add with the same config after switching keys), which also cascades syncs that use them. Plan accordingly.

## Database and backups

- Use managed Postgres with TLS (`DATABASE_URL` accepts standard libpq parameters).
- Back up Postgres regularly; it holds workspaces, keys (hashed), sync definitions, state, run history, record logs, and demo data.
- Migrations run at app startup and are embedded in the binary (`migrations/`). Deploy migrations and app together; startup will fail if a migration cannot apply.
- Separate production and demo usage. Demo connections are Postgres tables in the same database and are scoped per workspace, but they are meant for testing.

## Running multiple replicas

- **Scheduler:** every replica runs the scheduler loop when `SCHEDULER_ENABLED=true`. Due syncs are claimed with a conditional `UPDATE ... WHERE next_run_at <= now`, so only one replica starts a given scheduled occurrence. You may disable the scheduler on some replicas if desired.
- **Overlapping runs:** a partial unique index (`sync_runs_one_running`) enforces one `running` run per sync. A replica that loses the race receives a conflict and skips. Runs left `running` by a crashed process are marked `failed` at the next startup that performs recovery.
- **API:** the HTTP layer is stateless apart from Postgres. Sticky sessions are not required.
- **Load:** tune `batch_size` (1..10000) and `parallelism` (1..32) per sync, and watch destination API limits (Salesforce Bulk API 2.0 and Snowflake warehouse concurrency).

## Health checks and observability

- `GET /healthz` and `GET /api/health` are unauthenticated and return `{"status":"ok","service":"ricochet","version":"..."}`. They do not check the database; use them for liveness and a Postgres check for readiness.
- Set `RUST_LOG` (default `ricochet=info,tower_http=info`) and ship stdout/stderr logs.
- Per-run history, per-record logs, and warehouse audit mirroring are available in-product. `sync_runs.logging_error` records non-fatal audit failures with the target connection name.
- Cloud observability targets are `reverse_etl` (core audit mirror) and `dbt` (stats/logs). Cloud can write hosted dbt run/node stats and stdout/stderr logs through the public `ricochet_core::connectors::write_dbt_stats` helper (Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and DuckDB when the feature is enabled). It creates idempotent `RICOCHET_DBT_RUNS`, `RICOCHET_DBT_NODE_RUNS`, and `RICOCHET_DBT_LOGS` tables in the connection's configured namespace, caps streams at 2 MiB and errors at 4000 chars, and is best-effort: callers decide how to report failures. See `docs/SNOWFLAKE_LOGGING.md` for table layouts.

## Security checklist

- Run the container as the non-root user (the Dockerfile does this).
- Put the service behind TLS; restrict Postgres network access.
- Use a unique `RICOCHET_ENCRYPTION_KEY` per deployment and store it in a secret manager.
- Use separate Snowflake roles and Salesforce connected apps per customer workspace; grant only the tables and objects each sync needs. Snowflake audit mirroring needs `CREATE TABLE` and `INSERT` in the configured schema.
- Connector URLs are constrained (Snowflake identifiers, Databricks `*.databricks.com`, Salesforce `*.salesforce.com`, Postgres/Redshift host rules, ClickHouse endpoints, DuckDB local file paths, or opt-in loopback test URLs) to limit SSRF. In a public multi-tenant deployment, also apply network egress policy so loopback test URLs cannot reach control-plane or metadata services.
- Keep `RICOCHET_API_TOKEN` unset for multi-tenant hosting; provision tenants with `create-workspace`.
- API key auth is bearer-token only in this build: no user accounts, sessions, RBAC, per-token scopes, expiry, or rotation/revoke API. Treat tokens as full, long-lived workspace credentials; rotate/revoke via `api_keys` SQL and put Cloudflare Access in front of the UI. A hosted product should add OIDC login with HttpOnly sessions and short-lived service tokens.
- The UI stores its workspace token in browser `localStorage`. The app now serves a self-only CSP and security headers and loads no third-party assets; XSS would still expose the token, so this is acceptable only with the strict CSP, tight dependency review, and Access in front. Never put a token in a URL.
- `RICOCHET_API_TOKEN` is a shared bootstrap credential. Leave it unset on hosted deployments; the app does not yet refuse to boot with it set in production.
- Only connection and notification channel configs are encrypted at rest (ChaCha20-Poly1305, one deployment-wide key, workspace id as AAD). `record_state`, `record_logs.fields`, `sync_runs`, `notification_deliveries` metadata, and demo tables contain customer data in plaintext, and one key compromise decrypts every workspace's connector credentials and webhook/SMTP secrets. Use an encrypted managed Postgres with restricted network/backup access; per-workspace envelope encryption with KMS is a hosted hardening step not yet implemented.
- The app does not enforce TLS on `DATABASE_URL`; use `sslmode=require` (or stronger) for hosted Postgres. `BIND_ADDR=0.0.0.0:8080` is plain HTTP and must sit behind a TLS terminator such as Cloudflare.
- Connector URLs are constrained (Snowflake account identifiers, Databricks `*.databricks.com`, Salesforce `*.salesforce.com`, or opt-in loopback test URLs; BigQuery/Databricks loopback base overrides are test-only). `RICOCHET_ALLOW_LOOPBACK_CONNECTORS` must stay false in production. DuckDB reads/writes local file paths and is bundled through the default `duckdb` Cargo feature; hosted builds should depend on `ricochet-core` with `default-features = false` to drop the embedded library, and avoid exposing DuckDB connections in multi-tenant workspaces unless filesystem access is sandboxed. Outbound HTTP follows redirects and has no response-byte cap yet; egress policy and response caps are recommended hardening.

## Current limits for hosted operation

- No built-in usage metering, billing, entitlements, SSO, or admin UI in this build; provision and revoke via CLI/SQL.
- Source fetches load all rows into memory; very large models need worker memory planning until streaming lands.
- Cron schedules are 5-field and UTC only.
- Live cloud connector behavior (Snowflake, Salesforce, BigQuery, Databricks, Redshift, ClickHouse, DuckDB) and warehouse audit writeback have not been verified against production accounts in this build; connectors are covered by local mock/DB tests.
- The hosted sandbox runner is generic (`SANDBOX_BACKEND=http` + `runner/` service) and fail-closed (`disabled` by default). Provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work; hosted dbt/dlt execution and rendered docs + lineage are in the private cloud companion and not part of this OSS build.

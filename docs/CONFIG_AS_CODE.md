# Config as code (`ricochet.yml`)

Ricochet sync definitions can live in the same repository as the dbt/dlt project they activate. One YAML file declares connections (by name), syncs (by name), and notification channels (by name); `ricochet apply` reconciles the file against a workspace through the public API.

See [`ricochet.example.yml`](../ricochet.example.yml) for a full Snowflake → Salesforce example, and [`docs/NOTIFICATIONS.md`](NOTIFICATIONS.md) for channel setup and the notification API.

## Usage

```bash
export RICOCHET_API_URL="https://ricochet.example.com"   # default http://127.0.0.1:8080
export RICOCHET_API_TOKEN="rc_..."                        # workspace API token
# Export the variables referenced by the file (or provide them as CI secrets).
ricochet apply --file ricochet.yml --dry-run              # print the plan only
ricochet apply --file ricochet.yml                        # create/update
```

`--api-url` is also accepted; `http://` is allowed only for localhost/127.0.0.1.

## Schema (`version: 1`)

Unknown fields are rejected so typos fail instead of being silently ignored.

```yaml
version: 1

connections:
  - name: warehouse
    kind: snowflake            # snowflake | postgres | bigquery | databricks | redshift | clickhouse | duckdb | salesforce | demo
    config:                    # same config shape as POST /api/connections
      account: ${SNOWFLAKE_ACCOUNT}
      user: ${SNOWFLAKE_USER}
      private_key_pem: "${SNOWFLAKE_PRIVATE_KEY}"
      warehouse: ${SNOWFLAKE_WAREHOUSE}
      database: ANALYTICS
      schema: MART

syncs:
  - name: accounts
    source: warehouse          # connection name declared above or already in the workspace
    destination: crm
    raw_table: RAW.ACCOUNTS
    model_table: MART.ACCOUNTS_MODEL
    destination_object: Account
    key_column: account_key
    key_field: External_Id__c
    sync_mode: upsert          # insert | update | upsert
    delete_behavior: delete    # ignore | delete | clear
    initial_sync_mode: hash_diff  # hash_diff | full_reload
    schedule_cron: "0 6 * * 1-5"  # UTC, 5-field; omit for manual/API runs
    batch_size: 200
    parallelism: 4
    logging_enabled: true
    # Optional dedicated audit target (by connection name, same workspace):
    # logging_connection: audit_warehouse
    # logging_database: ANALYTICS
    # logging_schema: AUDIT
    enabled: true
    mappings:
      - {raw_column: acct_name, model_column: account_name, destination_field: Name}
      - {raw_column: zip, model_column: billing_postal_code, destination_field: BillingPostalCode}

notifications:
  - name: ops-slack
    kind: slack                  # slack | teams | email
    config:
      webhook_url: ${SLACK_WEBHOOK_URL}
    events: [failed, partial]    # default if omitted
    enabled: true                # default if omitted
```

Defaults for omitted sync fields match the API: `delete_behavior: ignore`, `initial_sync_mode: hash_diff`, no schedule, `batch_size: 200`, `parallelism: 4`, logging and enabled true, and no logging target/overrides (mirror to source connection). `logging_connection` references a warehouse connection by name (declared in the file or already in the workspace); `logging_database`/`logging_schema` require it and must be simple identifiers. DuckDB connections are local-only for self-hosted installs and are rejected by hosted deployments. See [`SNOWFLAKE_LOGGING.md`](SNOWFLAKE_LOGGING.md).

Notification defaults: `events: [failed, partial]` (success is opt-in) and `enabled: true`. `config` uses the same shapes as the API: `{webhook_url}` for `slack` and `teams`; `{host, port, username?, password?, from, to, tls?}` for `email` (`tls` defaults to `starttls`; username/password are optional together). `apply` normalizes defaults (for example email `tls: starttls`) before sending. Config validation is enforced by the API.

## Secrets

- Write `${ENV_VAR}` in any string value (including notification webhook URLs and SMTP credentials); the CLI/CI process expands it before sending the request and fails clearly if a variable is missing.
- Never commit real secrets. Keep `ricochet.yml` in git and put values in CI secrets (GitHub Actions secrets, Vault, etc.) or a local `.env` that is never committed.
- Connection and notification configs are encrypted at rest by the API with `RICOCHET_ENCRYPTION_KEY`; the CLI never prints them (apply lines name the channel and kind only).

## Apply semantics

1. Fetches existing connections, syncs, and notification channels for the workspace.
2. Creates missing connections. **Existing connections are left untouched** (kind must match; rotating connector secrets is not done by `apply` yet).
3. Validates all sync definitions locally, then creates new syncs and updates existing syncs with the same name (full replacement).
4. Matches notification channels by name: creates missing channels and updates existing ones when kind, enabled, events (compared as a set), or the config change (full replacement via the API). Existing channel config is compared by the API's `config_fingerprint` (SHA-256 of the canonical config JSON), so **rotating a webhook URL or SMTP password in YAML updates the channel in place** without exposing secrets.
5. Syncs and notification channels that are not listed in the file are **never deleted or pruned**. Removing one from YAML does not remove it from the workspace yet.
6. Unchanged resources are skipped (reported as `unchanged notification <name> (<kind>)`); `--dry-run` performs no writes.

To verify a channel after apply, use the test endpoint: `curl -X POST "$RICOCHET_API_URL/api/notifications/<id>/test" -H "Authorization: Bearer $RICOCHET_API_TOKEN"` (it returns `{"ok": true}` or `{"ok": false, "error": "..."}`).

## CI example (GitHub Actions)

```yaml
name: Apply Ricochet config

on:
  push:
    branches: [main]
    paths: ["ricochet.yml"]
  workflow_dispatch:

jobs:
  apply:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - name: Apply ricochet.yml
        run: cargo run --quiet -- apply --file ricochet.yml
        env:
          RICOCHET_API_URL: ${{ vars.RICOCHET_API_URL }}
          RICOCHET_API_TOKEN: ${{ secrets.RICOCHET_API_TOKEN }}
          SNOWFLAKE_ACCOUNT: ${{ vars.SNOWFLAKE_ACCOUNT }}
          SNOWFLAKE_USER: ${{ vars.SNOWFLAKE_USER }}
          SNOWFLAKE_WAREHOUSE: ${{ vars.SNOWFLAKE_WAREHOUSE }}
          SNOWFLAKE_PRIVATE_KEY: ${{ secrets.SNOWFLAKE_PRIVATE_KEY }}
          SALESFORCE_CLIENT_ID: ${{ vars.SALESFORCE_CLIENT_ID }}
          SALESFORCE_CLIENT_SECRET: ${{ secrets.SALESFORCE_CLIENT_SECRET }}
          # Notification channels (omit any you do not declare in ricochet.yml):
          SLACK_WEBHOOK_URL: ${{ secrets.SLACK_WEBHOOK_URL }}
          TEAMS_WORKFLOW_URL: ${{ secrets.TEAMS_WORKFLOW_URL }}
          SMTP_HOST: ${{ vars.SMTP_HOST }}
          SMTP_USERNAME: ${{ secrets.SMTP_USERNAME }}
          SMTP_PASSWORD: ${{ secrets.SMTP_PASSWORD }}
          SMTP_FROM: ${{ vars.SMTP_FROM }}
          SMTP_TO: ${{ vars.SMTP_TO }}
```

Use `--dry-run` on pull requests and a protected environment with required reviewers for production applies. For a hosted product, the same file can later be picked up automatically by a GitHub App/webhook with PR previews and drift detection; the open-source CLI path stays the portable baseline.

## Current limits

- No delete/prune, no connection config updates, no drift reporting beyond the printed plan.
- Notification channels are never pruned; removing one from YAML leaves it in the workspace (delete it from the UI or API).
- No dbt/dlt job definitions yet; this version covers connections, syncs, and notifications. A dbt project root path (`project_path`) and multiple dbt projects per repo are Cloud runner options, not part of this YAML file yet. Hosted BYO dbt/dlt execution runs in the cloud companion's isolated HTTP runner (fail-closed `disabled` default).
- Apply needs a reachable API and a workspace API token; it does not connect directly to Postgres.

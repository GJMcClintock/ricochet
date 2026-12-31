# Reverse ETL landscape and Ricochet positioning

Research snapshot: December 2026. Sources are linked inline; behavior summaries reflect vendor documentation and public repository metadata at that time.

## Feature baseline

### Hightouch

- Syncs copy a modeled warehouse table/query to a destination object. Documented modes include insert, update, upsert, archive, plus source-set modes such as All/Mirror and Diff; CDC sends only rows added, changed, or removed since the previous run.
- Delete behaviors: keep records, delete removed records, or clear mapped fields. Hightouch compares against the previous run and does not act on records that left the source before the run.
- Scheduling supports intervals and cron-style schedules; runs can also be triggered via API/UI.
- Sources/docs: <https://docs.hightouch.com/syncs/overview> and <https://docs.hightouch.com/syncs/types-and-modes>.

### Census (now part of Fivetran Activations)

- Sync behaviors include Update or Create (upsert), Update Only, Create Only, Mirror (destination converges to the source set), Append Only, and Delete. Delete/removal handling is part of the behavior choice.
- Conditional mappings include "don't sync null values" and "set if empty"; schedules and API/orchestration triggers are supported.
- Sources/docs: <https://github.com/sutrolabs/census-docs/blob/main/syncs/overview.md> and <https://docs.getcensus.com/>.

### Fivetran Activations

- Fivetran Activations is the successor to Census (Census has been folded into Fivetran); its sync concepts follow the Census behaviors above rather than Hightouch's.
- Conditional field mappings, mirror/upsert-style modes, and scheduling are part of the Activations feature set.
- Source: <https://fivetran.com/docs/activations>.

### Grouparoo

- Open-source reverse ETL, MIT licensed, Node/TypeScript, source and destination plugins with "groups" (renamed models/properties across versions).
- Archived April 2022 after the Airbyte acquisition. Repo: <https://github.com/grouparoo/grouparoo> (archived).

### Multiwoven

- Open-source, AGPL-3.0 self-hosted reverse ETL with Ruby-based connector gems and Snowflake/Salesforce connectors. Historically published at `github.com/Multiwoven/multiwoven`.
- Website: <https://www.multiwoven.com/>; org: <https://github.com/Multiwoven>. The old `multiwoven/multiwoven` repository URL returned 404 during a link check in December 2026, so confirm current source availability before depending on it.

### Airbyte data activation

- Airbyte Core (self-hosted) supports reverse ETL/activating warehouse data to destinations, but some activation connectors — notably Salesforce in Airbyte's activation model / enterprise offerings — are gated to enterprise tiers. Open-source core covers a limited connector set.
- Sources: <https://airbyte.com/product/data-activation> and <https://docs.airbyte.com/>.

### drt and lht

- **drt**: open-source (Apache-2.0) YAML/CLI reverse ETL tool, active in 2026 with sources/destinations including Snowflake and Salesforce, preview/run commands, and CI/orchestrator integration. Source: <https://github.com/drt-hub/drt>.
- **lht**: lakehousetools/lht, a small open-source Snowflake/Salesforce sync utility using Bulk API 2.0. Source: <https://github.com/lakehousetools/lht>.

## Baseline summary

| Capability | Common baseline |
|---|---|
| Sync modes | Create/insert, update-only, upsert, mirror, append |
| Delete handling | keep/ignore, delete, clear fields |
| Scheduling | interval and/or cron, plus manual/API trigger |
| Mapping | column-to-field with transformations/conditions (vendor-dependent) |
| State | destination-aware dedupe; SaaS vendors hide state internals |
| Lineage | source table -> destination field, sometimes query-level only |
| Deployment | SaaS first; open source options are Node/Ruby/Python or CLI |

## How Ricochet differs

1. **Three-level lineage as a first-class mapping.** Every mapping is `raw_column -> model_column -> destination_field`. The raw table is recorded as origin and never queried; the model table is what the engine reads. Every record log row stores that lineage array, both in Postgres and in the Snowflake audit mirror.
2. **Shared destination state for hash-diff.** State is keyed by `(workspace, destination connection, destination object, key field, record key)` rather than only by sync. A second sync/model writing the same object with identical mapped fields skips rows that already match, adopts them into its membership, and can still delete them if they later leave its model. Adding a genuinely new mapped field pushes affected records once to populate it, because comparison covers only mapped fields; unchanged value sends are avoided. Delete/clear actions reset shared state so other syncs repair the destination rather than trusting stale data.
3. **Snowflake audit writeback.** Runs, record logs, and per-record change history are mirrored to Snowflake tables (`RICOCHET_SYNC_RUNS`, `RICOCHET_RECORD_LOGS`, `RICOCHET_RECORD_HISTORY`) so warehouse users can query change-over-time and lineage with SQL. Mirroring is best-effort and never fails a sync.
4. **Deterministic, inspectable engine.** Per-risk behaviors are explicit in a small Rust codebase: hash-diff compares only mapped fields; failed records are logged and retried (at-least-once, so upsert is recommended); one running run per sync is enforced in the database; the scheduler is multi-instance safe.
5. **Simple Rust single binary.** API, embedded UI, embedded migrations, connectors, engine, and scheduler ship as one binary on a Postgres dependency. No separate worker, Redis, or Node runtime.

## Trade-offs and open gaps

- Ricochet covers Snowflake source and Salesforce destination (plus a Postgres-backed demo pair); there is no connector plugin ecosystem yet.
- No wizard-grade transformation language (dbt integration, formulas, field-type casting) in this build.
- Source fetch loads rows into memory; streaming is planned.
- Hash-diff state sharing can be nuanced: a record whose currently mapped fields already match state is skipped even if a different sync first wrote it. That is intentional (destination configuration is shared) but differs from per-sync state models.
- Snowflake audit writeback is implemented but not live-verified against a production account.

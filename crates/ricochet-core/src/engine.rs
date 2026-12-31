use crate::config::Cipher;
#[cfg(feature = "duckdb")]
use crate::connectors::duckdb::DuckDbSource;
use crate::connectors::{
    self, bigquery::BigQuerySource, clickhouse::ClickHouseSource, databricks::DatabricksSource,
    postgres::PostgresConfig, postgres::PostgresSource, redshift::RedshiftSource,
    snowflake::SnowflakeConfig, snowflake::SnowflakeSource, AuditRecord, AuditRun, ConnectorError,
    Destination, RecordOutcome, WriteAction, WriteActionKind,
};
use crate::models::*;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, QueryBuilder};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid: {0}")]
    Invalid(String),
    #[error("connector error: {0}")]
    Connector(#[from] ConnectorError),
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
}

#[derive(Clone)]
pub struct Engine {
    pool: PgPool,
    cipher: Cipher,
    http: reqwest::Client,
}

#[derive(Debug, Clone)]
struct StateEntry {
    destination_record_id: Option<String>,
    fields: Map<String, Value>,
}

#[derive(Debug, Clone)]
struct PlannedAction {
    action: WriteAction,
    log_fields: Map<String, Value>,
    changed_fields: Value,
    merged_fields: Option<Map<String, Value>>,
    row_hash: String,
}

#[derive(Debug, Clone)]
struct IgnoredRemoval {
    key: String,
    destination_record_id: Option<String>,
    prior_fields: Map<String, Value>,
}

#[derive(Debug, Clone)]
struct LogDraft {
    record_key: String,
    action: String,
    destination_object: String,
    destination_record_id: Option<String>,
    fields: Value,
    changed_fields: Value,
    lineage: Value,
    row_hash: String,
    error: Option<String>,
    created: Option<bool>,
}

#[derive(Debug, Default)]
struct BatchEffects {
    logs: Vec<LogDraft>,
    inserted: i32,
    updated: i32,
    deleted: i32,
    cleared: i32,
    failed: i32,
}

struct RunSummary {
    sync: Sync,
    source_conn: ConnectionRow,
    run_id: Uuid,
    workspace_id: Uuid,
    started_at: DateTime<Utc>,
    rows_read: i32,
    rows_inserted: i32,
    rows_updated: i32,
    rows_deleted: i32,
    rows_cleared: i32,
    rows_skipped: i32,
    rows_failed: i32,
    logs: Vec<LogDraft>,
}

impl RunSummary {
    fn status(&self) -> RunStatus {
        if self.rows_failed == 0 {
            RunStatus::Success
        } else if self.rows_inserted + self.rows_updated + self.rows_deleted + self.rows_cleared > 0
        {
            RunStatus::Partial
        } else {
            RunStatus::Failed
        }
    }
}

impl Engine {
    pub fn new(pool: PgPool, cipher: Cipher, http: reqwest::Client) -> Self {
        Self { pool, cipher, http }
    }

    /// Reserve a run row. The partial unique index on `sync_runs(sync_id) WHERE status='running'`
    /// makes this safe even when multiple app instances are scheduled against the same database.
    pub async fn start_run(
        &self,
        workspace_id: Uuid,
        sync_id: Uuid,
        trigger: RunTrigger,
    ) -> Result<Uuid, EngineError> {
        let exists: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM syncs WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(sync_id)
                .fetch_optional(&self.pool)
                .await?;
        if exists.is_none() {
            return Err(EngineError::NotFound("sync not found".into()));
        }
        let run_id = Uuid::new_v4();
        let result = sqlx::query(
            "INSERT INTO sync_runs (id, workspace_id, sync_id, trigger, status) VALUES ($1, $2, $3, $4, 'running')",
        )
        .bind(run_id)
        .bind(workspace_id)
        .bind(sync_id)
        .bind(trigger.as_str())
        .execute(&self.pool)
        .await;
        match result {
            Ok(_) => Ok(run_id),
            Err(sqlx::Error::Database(db)) if db.is_unique_violation() => Err(
                EngineError::Conflict("this sync already has a run in progress".into()),
            ),
            Err(err) => Err(err.into()),
        }
    }

    /// Execute a reserved run. Always attempts to finalize the run row so a failure is visible
    /// instead of leaving it stuck in `running`.
    pub async fn execute_run(&self, workspace_id: Uuid, sync_id: Uuid, run_id: Uuid) {
        if let Err(err) = self.run_inner(workspace_id, sync_id, run_id).await {
            tracing::error!(%run_id, %sync_id, error = %err, "sync run failed");
            if let Err(mark_err) = self
                .fail_run(workspace_id, sync_id, run_id, &err.to_string())
                .await
            {
                tracing::error!(%run_id, error = %mark_err, "could not mark sync run as failed");
            }
        }
    }

    async fn run_inner(
        &self,
        workspace_id: Uuid,
        sync_id: Uuid,
        run_id: Uuid,
    ) -> Result<(), EngineError> {
        let sync = load_sync(&self.pool, workspace_id, sync_id).await?;
        let run = load_run(&self.pool, workspace_id, run_id).await?;
        let source_conn =
            load_connection(&self.pool, workspace_id, sync.source_connection_id).await?;
        let dest_conn =
            load_connection(&self.pool, workspace_id, sync.destination_connection_id).await?;
        let mappings = sync.parsed_mappings();
        if mappings.is_empty() {
            return Err(EngineError::Invalid("sync has no mappings".into()));
        }
        let lineage = serde_json::to_value(&mappings).unwrap_or_else(|_| Value::Array(vec![]));
        let source =
            connectors::build_source(&source_conn, &self.cipher, &self.pool, &self.http).await?;
        let dest =
            connectors::build_destination(&dest_conn, &self.cipher, &self.pool, &self.http).await?;

        let model_columns: Vec<String> = mappings.iter().map(|m| m.model_column.clone()).collect();
        let rows = source
            .fetch_rows(&sync.model_table, &sync.key_column, &model_columns)
            .await?;

        // State is scoped to the destination identity (connection + object + key field), not the
        // sync. A second sync/model writing the same object can therefore reuse what was pushed.
        let state = load_state(&self.pool, workspace_id, &sync).await?;
        let memberships = load_memberships(&self.pool, &sync).await?;

        let mut seen_keys: HashSet<String> = HashSet::with_capacity(rows.len());
        let mut pending: Vec<PlannedAction> = Vec::new();
        let mut adopt_rows: Vec<(String, Option<String>)> = Vec::new();
        let mut skipped: i32 = 0;
        let full_reload = sync.initial_sync_mode == InitialSyncMode::FullReload;

        for row in &rows {
            if !seen_keys.insert(row.key.clone()) {
                return Err(EngineError::Invalid(format!(
                    "model result contains duplicate key '{}' (key_column '{}' must be unique)",
                    row.key, sync.key_column
                )));
            }
            let mut fields = Map::new();
            for mapping in &mappings {
                let value = row.values.get(&mapping.model_column).ok_or_else(|| {
                    EngineError::Invalid(format!(
                        "model column '{}' was not returned by the source",
                        mapping.model_column
                    ))
                })?;
                fields.insert(mapping.destination_field.clone(), value.clone());
            }
            let existing = state.get(&row.key);
            let empty = Map::new();
            let prior = existing.map(|s| &s.fields).unwrap_or(&empty);
            let changed_fields = diff_fields(prior, &fields);
            let has_changes = changed_fields.as_object().is_some_and(|o| !o.is_empty());
            let decision: Option<WriteActionKind> = match sync.sync_mode {
                // Insert never updates an existing destination record, even in full_reload mode.
                SyncMode::Insert => existing.is_none().then_some(WriteActionKind::Insert),
                SyncMode::Update => (existing.is_some() && (full_reload || has_changes))
                    .then_some(WriteActionKind::Update),
                SyncMode::Upsert => (existing.is_none() || full_reload || has_changes)
                    .then_some(WriteActionKind::Upsert),
            };
            let Some(kind) = decision else {
                skipped += 1;
                // A row skipped because shared state already contains it still belongs to this
                // sync's model, so upsert/update adopt membership and later removals honor
                // delete_behavior. Insert mode never adopts: it must not delete or clear records
                // it did not insert. Its ignored keys keep record_state instead, which prevents
                // a returning key from being re-inserted as a duplicate.
                if sync.sync_mode != SyncMode::Insert {
                    if let Some(existing) = existing {
                        adopt_rows.push((row.key.clone(), existing.destination_record_id.clone()));
                    }
                }
                continue;
            };
            let mut merged = prior.clone();
            for (field, value) in &fields {
                merged.insert(field.clone(), value.clone());
            }
            pending.push(PlannedAction {
                action: WriteAction {
                    key: row.key.clone(),
                    destination_record_id: existing.and_then(|s| s.destination_record_id.clone()),
                    kind,
                    fields: fields.clone(),
                },
                row_hash: fields_hash(&fields),
                log_fields: fields,
                changed_fields,
                merged_fields: Some(merged),
            });
        }

        let mapped_fields: HashSet<&str> = mappings
            .iter()
            .map(|m| m.destination_field.as_str())
            .collect();
        let mut ignored: Vec<IgnoredRemoval> = Vec::new();
        for (key, membership_dest_id) in &memberships {
            if seen_keys.contains(key) {
                continue;
            }
            let state_entry = state.get(key);
            let prior = state_entry.map(|s| s.fields.clone()).unwrap_or_default();
            let dest_id = state_entry
                .and_then(|s| s.destination_record_id.clone())
                .or_else(|| membership_dest_id.clone());
            match sync.delete_behavior {
                DeleteBehavior::Ignore => ignored.push(IgnoredRemoval {
                    key: key.clone(),
                    destination_record_id: dest_id,
                    prior_fields: prior,
                }),
                DeleteBehavior::Delete => pending.push(PlannedAction {
                    action: WriteAction {
                        key: key.clone(),
                        destination_record_id: dest_id,
                        kind: WriteActionKind::Delete,
                        fields: Map::new(),
                    },
                    row_hash: fields_hash(&prior),
                    changed_fields: removed_fields(&prior, None),
                    log_fields: prior,
                    merged_fields: None,
                }),
                DeleteBehavior::Clear => {
                    let clear_fields: Map<String, Value> = mappings
                        .iter()
                        .map(|m| (m.destination_field.clone(), Value::Null))
                        .collect();
                    pending.push(PlannedAction {
                        action: WriteAction {
                            key: key.clone(),
                            destination_record_id: dest_id,
                            kind: WriteActionKind::Clear,
                            fields: clear_fields.clone(),
                        },
                        row_hash: fields_hash(&clear_fields),
                        changed_fields: removed_fields(&prior, Some(&mapped_fields)),
                        log_fields: clear_fields,
                        merged_fields: None,
                    });
                }
            }
        }

        let mut rows_inserted = 0;
        let mut rows_updated = 0;
        let mut rows_deleted = 0;
        let mut rows_cleared = 0;
        let mut rows_failed = 0;
        let mut logs: Vec<LogDraft> = Vec::new();
        let batch_size = sync.batch_size.max(1) as usize;
        let parallelism = sync.parallelism.max(1) as usize;

        if !pending.is_empty() {
            let batches: Vec<Vec<PlannedAction>> = pending
                .chunks(batch_size)
                .map(|chunk| chunk.to_vec())
                .collect();
            let mut stream = futures::stream::iter(batches.into_iter().map(|batch| {
                let dest: Arc<dyn Destination> = dest.clone();
                let object = sync.destination_object.clone();
                let key_field = sync.key_field.clone();
                let actions: Vec<WriteAction> = batch.iter().map(|p| p.action.clone()).collect();
                async move {
                    let result = dest.apply_batch(&object, &key_field, &actions).await;
                    (batch, result)
                }
            }))
            .buffer_unordered(parallelism);

            while let Some((batch, result)) = stream.next().await {
                let outcomes = match result {
                    Ok(outcomes) => align_outcomes(&batch, outcomes),
                    Err(err) => batch
                        .iter()
                        .map(|p| RecordOutcome::failed(&p.action.key, err.0.clone()))
                        .collect(),
                };
                // Persist each completed batch before moving on so a crash cannot lose the state
                // of records that already reached the destination.
                let effects = self
                    .persist_batch(workspace_id, &sync, run_id, &lineage, &batch, &outcomes)
                    .await?;
                rows_inserted += effects.inserted;
                rows_updated += effects.updated;
                rows_deleted += effects.deleted;
                rows_cleared += effects.cleared;
                rows_failed += effects.failed;
                logs.extend(effects.logs);
            }
        }

        if !ignored.is_empty() {
            let effects = self
                .persist_ignored(workspace_id, &sync, run_id, &lineage, &ignored)
                .await?;
            skipped += ignored.len() as i32;
            logs.extend(effects);
        }
        if !adopt_rows.is_empty() {
            self.persist_adopted(&sync, &adopt_rows).await?;
        }

        let summary = RunSummary {
            sync,
            source_conn,
            run_id,
            workspace_id,
            started_at: run.started_at,
            rows_read: rows.len() as i32,
            rows_inserted,
            rows_updated,
            rows_deleted,
            rows_cleared,
            rows_skipped: skipped,
            rows_failed,
            logs,
        };
        self.finish_success(summary).await
    }

    async fn finish_success(&self, summary: RunSummary) -> Result<(), EngineError> {
        let finished_at = Utc::now();
        let status = summary.status();
        sqlx::query(
            "UPDATE sync_runs SET status = $3, finished_at = $4, rows_read = $5, rows_inserted = $6, rows_updated = $7, \
             rows_deleted = $8, rows_cleared = $9, rows_skipped = $10, rows_failed = $11, error = NULL \
             WHERE id = $1 AND workspace_id = $2",
        )
        .bind(summary.run_id)
        .bind(summary.workspace_id)
        .bind(status.as_str())
        .bind(finished_at)
        .bind(summary.rows_read)
        .bind(summary.rows_inserted)
        .bind(summary.rows_updated)
        .bind(summary.rows_deleted)
        .bind(summary.rows_cleared)
        .bind(summary.rows_skipped)
        .bind(summary.rows_failed)
        .execute(&self.pool)
        .await?;

        let audit = AuditRun {
            run_id: summary.run_id,
            workspace_id: summary.workspace_id,
            sync_id: summary.sync.id,
            sync_name: summary.sync.name.clone(),
            started_at: summary.started_at,
            finished_at: Some(finished_at),
            status: status.as_str().to_string(),
            rows_read: summary.rows_read,
            rows_inserted: summary.rows_inserted,
            rows_updated: summary.rows_updated,
            rows_deleted: summary.rows_deleted,
            rows_cleared: summary.rows_cleared,
            rows_skipped: summary.rows_skipped,
            rows_failed: summary.rows_failed,
            error: None,
        };
        self.write_audit(&summary.sync, &summary.source_conn, &audit, &summary.logs)
            .await;
        crate::notifications::notify_run(
            &self.pool,
            &self.cipher,
            &self.http,
            &crate::notifications::RunNotification {
                workspace_id: summary.workspace_id,
                run_id: summary.run_id,
                sync_id: summary.sync.id,
                sync_name: summary.sync.name.clone(),
                status,
                rows_read: summary.rows_read,
                rows_inserted: summary.rows_inserted,
                rows_updated: summary.rows_updated,
                rows_deleted: summary.rows_deleted,
                rows_cleared: summary.rows_cleared,
                rows_skipped: summary.rows_skipped,
                rows_failed: summary.rows_failed,
                started_at: summary.started_at,
                finished_at,
                error: None,
            },
        )
        .await;
        tracing::info!(
            run_id = %summary.run_id,
            sync = %summary.sync.name,
            status = status.as_str(),
            inserted = summary.rows_inserted,
            updated = summary.rows_updated,
            deleted = summary.rows_deleted,
            cleared = summary.rows_cleared,
            skipped = summary.rows_skipped,
            failed = summary.rows_failed,
            "sync run finished"
        );
        Ok(())
    }

    async fn fail_run(
        &self,
        workspace_id: Uuid,
        sync_id: Uuid,
        run_id: Uuid,
        error: &str,
    ) -> Result<(), EngineError> {
        let message: String = error.chars().take(4000).collect();
        let finished_at = Utc::now();
        sqlx::query(
            "UPDATE sync_runs SET status = 'failed', finished_at = $3, error = $4 WHERE id = $1 AND workspace_id = $2 AND status = 'running'",
        )
        .bind(run_id)
        .bind(workspace_id)
        .bind(finished_at)
        .bind(&message)
        .execute(&self.pool)
        .await?;

        // Mirror failed runs to the configured logging target (or the source warehouse) when the
        // sync can still be loaded.
        let Ok(sync) = load_sync(&self.pool, workspace_id, sync_id).await else {
            return Ok(());
        };
        let Ok(run) = load_run(&self.pool, workspace_id, run_id).await else {
            return Ok(());
        };
        let source_conn =
            match load_connection(&self.pool, workspace_id, sync.source_connection_id).await {
                Ok(conn) => Some(conn),
                Err(_) => match sync.logging_connection_id {
                    Some(id) => load_connection(&self.pool, workspace_id, id).await.ok(),
                    None => None,
                },
            };
        if let Some(source_conn) = source_conn {
            let audit = AuditRun {
                run_id,
                workspace_id,
                sync_id,
                sync_name: sync.name.clone(),
                started_at: run.started_at,
                finished_at: Some(finished_at),
                status: "failed".into(),
                rows_read: run.rows_read,
                rows_inserted: run.rows_inserted,
                rows_updated: run.rows_updated,
                rows_deleted: run.rows_deleted,
                rows_cleared: run.rows_cleared,
                rows_skipped: run.rows_skipped,
                rows_failed: run.rows_failed,
                error: Some(message.clone()),
            };
            self.write_audit(&sync, &source_conn, &audit, &[]).await;
        }
        crate::notifications::notify_run(
            &self.pool,
            &self.cipher,
            &self.http,
            &crate::notifications::RunNotification {
                workspace_id,
                run_id,
                sync_id,
                sync_name: sync.name,
                status: RunStatus::Failed,
                rows_read: run.rows_read,
                rows_inserted: run.rows_inserted,
                rows_updated: run.rows_updated,
                rows_deleted: run.rows_deleted,
                rows_cleared: run.rows_cleared,
                rows_skipped: run.rows_skipped,
                rows_failed: run.rows_failed,
                started_at: run.started_at,
                finished_at,
                error: Some(message),
            },
        )
        .await;
        Ok(())
    }

    async fn write_audit(
        &self,
        sync: &Sync,
        source_conn: &ConnectionRow,
        audit: &AuditRun,
        logs: &[LogDraft],
    ) {
        if !sync.logging_enabled {
            return;
        }
        let target_conn = match sync.logging_connection_id {
            Some(id) => match load_connection(&self.pool, sync.workspace_id, id).await {
                Ok(conn) => conn,
                Err(err) => {
                    self.record_logging_error(
                        audit.run_id,
                        format!("audit target connection '{id}' could not be loaded: {err}"),
                    )
                    .await;
                    return;
                }
            },
            None => source_conn.clone(),
        };
        if !target_conn.kind.is_warehouse() {
            if sync.logging_connection_id.is_some() {
                self.record_logging_error(
                    audit.run_id,
                    format!(
                        "audit target connection '{}' is not a warehouse connection",
                        target_conn.name
                    ),
                )
                .await;
            }
            return;
        }
        let target_name = target_conn.name.clone();
        let result: Result<(), ConnectorError> = async {
            let records: Vec<AuditRecord> = logs
                .iter()
                .map(|l| AuditRecord {
                    run_id: audit.run_id,
                    sync_id: audit.sync_id,
                    record_key: l.record_key.clone(),
                    action: l.action.clone(),
                    destination_object: l.destination_object.clone(),
                    destination_record_id: l.destination_record_id.clone(),
                    fields: Some(l.fields.clone()),
                    changed_fields: l.changed_fields.clone(),
                    lineage: l.lineage.clone(),
                    row_hash: Some(l.row_hash.clone()),
                    error: l.error.clone(),
                    occurred_at: Utc::now(),
                })
                .collect();
            match target_conn.kind {
                ConnectionKind::Snowflake => {
                    let mut cfg: SnowflakeConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync.logging_database.as_deref() {
                        cfg.database = db.trim().to_string();
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.schema = schema.trim().to_string();
                    }
                    SnowflakeSource::new(cfg, self.http.clone())?
                        .write_audit(audit, &records)
                        .await
                }
                ConnectionKind::Postgres => {
                    let mut cfg: PostgresConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync.logging_database.as_deref() {
                        cfg.database = db.trim().to_string();
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.schema = schema.trim().to_string();
                    }
                    PostgresSource::new(cfg)?.write_audit(audit, &records).await
                }
                ConnectionKind::Redshift => {
                    let mut cfg: crate::connectors::redshift::RedshiftConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync.logging_database.as_deref() {
                        cfg.database = db.trim().to_string();
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.schema = schema.trim().to_string();
                    }
                    RedshiftSource::new(cfg)?.write_audit(audit, &records).await
                }
                ConnectionKind::BigQuery => {
                    let mut cfg: crate::connectors::bigquery::BigQueryConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync.logging_database.as_deref() {
                        cfg.project_id = db.trim().to_string();
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.dataset = schema.trim().to_string();
                    }
                    BigQuerySource::new(cfg, self.http.clone())?
                        .write_audit(audit, &records)
                        .await
                }
                ConnectionKind::Databricks => {
                    let mut cfg: crate::connectors::databricks::DatabricksConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync.logging_database.as_deref() {
                        cfg.catalog = db.trim().to_string();
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.schema = schema.trim().to_string();
                    }
                    DatabricksSource::new(cfg, self.http.clone())?
                        .write_audit(audit, &records)
                        .await
                }
                ConnectionKind::ClickHouse => {
                    let mut cfg: crate::connectors::clickhouse::ClickHouseConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if let Some(db) = sync
                        .logging_database
                        .as_deref()
                        .or(sync.logging_schema.as_deref())
                    {
                        cfg.database = db.trim().to_string();
                    }
                    ClickHouseSource::new(cfg, self.http.clone())?
                        .write_audit(audit, &records)
                        .await
                }
                #[cfg(feature = "duckdb")]
                ConnectionKind::DuckDb => {
                    let mut cfg: crate::connectors::duckdb::DuckDbConfig =
                        connectors::decrypt_config(&self.cipher, &target_conn)?;
                    if sync.logging_database.is_some() {
                        return Err(ConnectorError::new(
                            "logging_database override is not supported for DuckDB audit targets",
                        ));
                    }
                    if let Some(schema) = sync.logging_schema.as_deref() {
                        cfg.schema = Some(schema.trim().to_string());
                    }
                    DuckDbSource::new(cfg)?.write_audit(audit, &records).await
                }
                #[cfg(not(feature = "duckdb"))]
                ConnectionKind::DuckDb => Err(ConnectorError::new(connectors::DUCKDB_DISABLED)),
                _ => Ok(()),
            }
        }
        .await;
        if let Err(err) = result {
            self.record_logging_error(
                audit.run_id,
                format!("audit target '{target_name}': {}", err.0),
            )
            .await;
        }
    }

    async fn record_logging_error(&self, run_id: Uuid, message: String) {
        let message: String = message.chars().take(2000).collect();
        tracing::warn!(%run_id, error = %message, "warehouse audit logging failed");
        let _ = sqlx::query("UPDATE sync_runs SET logging_error = $1 WHERE id = $2")
            .bind(&message)
            .bind(run_id)
            .execute(&self.pool)
            .await;
    }

    async fn persist_batch(
        &self,
        workspace_id: Uuid,
        sync: &Sync,
        run_id: Uuid,
        lineage: &Value,
        batch: &[PlannedAction],
        outcomes: &[RecordOutcome],
    ) -> Result<BatchEffects, EngineError> {
        let mut effects = BatchEffects::default();
        let mut state_rows: Vec<(String, Option<String>, Map<String, Value>)> = Vec::new();
        let mut membership_rows: Vec<(String, Option<String>)> = Vec::new();
        let mut removals: Vec<String> = Vec::new();

        for (planned, outcome) in batch.iter().zip(outcomes.iter()) {
            let kind = planned.action.kind;
            let dest_record_id = outcome
                .destination_record_id
                .clone()
                .or_else(|| planned.action.destination_record_id.clone());
            if outcome.ok {
                match kind {
                    WriteActionKind::Insert => effects.inserted += 1,
                    WriteActionKind::Update => effects.updated += 1,
                    WriteActionKind::Upsert if outcome.created == Some(true) => {
                        effects.inserted += 1
                    }
                    WriteActionKind::Upsert => effects.updated += 1,
                    WriteActionKind::Delete => effects.deleted += 1,
                    WriteActionKind::Clear => effects.cleared += 1,
                }
                match kind {
                    WriteActionKind::Insert | WriteActionKind::Update | WriteActionKind::Upsert => {
                        let merged = planned
                            .merged_fields
                            .clone()
                            .unwrap_or_else(|| planned.log_fields.clone());
                        state_rows.push((
                            planned.action.key.clone(),
                            dest_record_id.clone(),
                            merged,
                        ));
                        membership_rows.push((planned.action.key.clone(), dest_record_id.clone()));
                    }
                    WriteActionKind::Delete | WriteActionKind::Clear => {
                        removals.push(planned.action.key.clone())
                    }
                }
            } else {
                effects.failed += 1;
            }
            let created = if outcome.ok {
                outcome.created.or(match kind {
                    WriteActionKind::Insert => Some(true),
                    WriteActionKind::Update | WriteActionKind::Delete | WriteActionKind::Clear => {
                        Some(false)
                    }
                    WriteActionKind::Upsert => None,
                })
            } else {
                None
            };
            effects.logs.push(LogDraft {
                record_key: planned.action.key.clone(),
                action: kind.as_str().to_string(),
                destination_object: sync.destination_object.clone(),
                destination_record_id: dest_record_id,
                fields: Value::Object(planned.log_fields.clone()),
                changed_fields: planned.changed_fields.clone(),
                lineage: lineage.clone(),
                row_hash: planned.row_hash.clone(),
                error: if outcome.ok {
                    None
                } else {
                    Some(
                        outcome
                            .error
                            .clone()
                            .unwrap_or_else(|| "destination rejected the record".into()),
                    )
                },
                created,
            });
        }

        let mut tx = self.pool.begin().await?;
        insert_logs(&mut tx, workspace_id, sync.id, run_id, &effects.logs).await?;

        for key in &removals {
            reset_destination_record_state(&mut tx, workspace_id, sync, key).await?;
        }

        for chunk in state_rows.chunks(500) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "INSERT INTO record_state (workspace_id, connection_id, destination_object, key_field, record_key, destination_record_id, fields) ",
            );
            qb.push_values(chunk, |mut b, (key, dest_id, fields)| {
                b.push_bind(workspace_id)
                    .push_bind(sync.destination_connection_id)
                    .push_bind(&sync.destination_object)
                    .push_bind(&sync.key_field)
                    .push_bind(key)
                    .push_bind(dest_id)
                    .push_bind(Value::Object(fields.clone()));
            });
            qb.push(
                " ON CONFLICT (workspace_id, connection_id, destination_object, key_field, record_key) DO UPDATE SET \
                 destination_record_id = COALESCE(EXCLUDED.destination_record_id, record_state.destination_record_id), \
                 fields = EXCLUDED.fields, updated_at = now()",
            );
            qb.build().execute(&mut *tx).await?;
        }
        for chunk in membership_rows.chunks(500) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "INSERT INTO sync_membership (sync_id, record_key, workspace_id, connection_id, destination_object, key_field, destination_record_id) ",
            );
            qb.push_values(chunk, |mut b, (key, dest_id)| {
                b.push_bind(sync.id)
                    .push_bind(key)
                    .push_bind(workspace_id)
                    .push_bind(sync.destination_connection_id)
                    .push_bind(&sync.destination_object)
                    .push_bind(&sync.key_field)
                    .push_bind(dest_id);
            });
            qb.push(
                " ON CONFLICT (sync_id, record_key) DO UPDATE SET workspace_id = EXCLUDED.workspace_id, \
                 connection_id = EXCLUDED.connection_id, destination_object = EXCLUDED.destination_object, \
                 key_field = EXCLUDED.key_field, \
                 destination_record_id = COALESCE(EXCLUDED.destination_record_id, sync_membership.destination_record_id), \
                 updated_at = now()",
            );
            qb.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(effects)
    }

    async fn persist_ignored(
        &self,
        workspace_id: Uuid,
        sync: &Sync,
        run_id: Uuid,
        lineage: &Value,
        ignored: &[IgnoredRemoval],
    ) -> Result<Vec<LogDraft>, EngineError> {
        let logs: Vec<LogDraft> = ignored
            .iter()
            .map(|r| LogDraft {
                record_key: r.key.clone(),
                action: "ignore".into(),
                destination_object: sync.destination_object.clone(),
                destination_record_id: r.destination_record_id.clone(),
                fields: Value::Object(r.prior_fields.clone()),
                changed_fields: Value::Object(Map::new()),
                lineage: lineage.clone(),
                row_hash: fields_hash(&r.prior_fields),
                error: None,
                created: None,
            })
            .collect();
        let mut tx = self.pool.begin().await?;
        insert_logs(&mut tx, workspace_id, sync.id, run_id, &logs).await?;
        for removal in ignored {
            // Forget only that this sync currently contains the key. The destination record was
            // not touched, so record_state must survive: if the key returns, insert mode must not
            // try to create a duplicate and upsert can diff against the real destination values.
            sqlx::query("DELETE FROM sync_membership WHERE sync_id = $1 AND record_key = $2")
                .bind(sync.id)
                .bind(&removal.key)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(logs)
    }

    async fn persist_adopted(
        &self,
        sync: &Sync,
        adopted: &[(String, Option<String>)],
    ) -> Result<(), EngineError> {
        let mut tx = self.pool.begin().await?;
        for chunk in adopted.chunks(500) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "INSERT INTO sync_membership (sync_id, record_key, workspace_id, connection_id, destination_object, key_field, destination_record_id) ",
            );
            qb.push_values(chunk, |mut b, (key, dest_id)| {
                b.push_bind(sync.id)
                    .push_bind(key)
                    .push_bind(sync.workspace_id)
                    .push_bind(sync.destination_connection_id)
                    .push_bind(&sync.destination_object)
                    .push_bind(&sync.key_field)
                    .push_bind(dest_id);
            });
            qb.push(
                " ON CONFLICT (sync_id, record_key) DO UPDATE SET connection_id = EXCLUDED.connection_id, \
                 destination_object = EXCLUDED.destination_object, key_field = EXCLUDED.key_field, \
                 destination_record_id = COALESCE(EXCLUDED.destination_record_id, sync_membership.destination_record_id), \
                 updated_at = now()",
            );
            qb.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

async fn load_sync(pool: &PgPool, workspace_id: Uuid, sync_id: Uuid) -> Result<Sync, EngineError> {
    sqlx::query_as::<_, Sync>("SELECT * FROM syncs WHERE workspace_id = $1 AND id = $2")
        .bind(workspace_id)
        .bind(sync_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| EngineError::NotFound("sync not found".into()))
}

async fn load_run(pool: &PgPool, workspace_id: Uuid, run_id: Uuid) -> Result<SyncRun, EngineError> {
    sqlx::query_as::<_, SyncRun>("SELECT * FROM sync_runs WHERE workspace_id = $1 AND id = $2")
        .bind(workspace_id)
        .bind(run_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| EngineError::NotFound("run not found".into()))
}

async fn load_connection(
    pool: &PgPool,
    workspace_id: Uuid,
    connection_id: Uuid,
) -> Result<ConnectionRow, EngineError> {
    sqlx::query_as::<_, ConnectionRow>(
        "SELECT * FROM connections WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(connection_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| EngineError::NotFound("connection not found".into()))
}

async fn load_state(
    pool: &PgPool,
    workspace_id: Uuid,
    sync: &Sync,
) -> Result<HashMap<String, StateEntry>, EngineError> {
    let rows = sqlx::query(
        "SELECT record_key, destination_record_id, fields FROM record_state \
         WHERE workspace_id = $1 AND connection_id = $2 AND destination_object = $3 AND key_field = $4",
    )
    .bind(workspace_id)
    .bind(sync.destination_connection_id)
    .bind(&sync.destination_object)
    .bind(&sync.key_field)
    .fetch_all(pool)
    .await?;
    let mut state = HashMap::with_capacity(rows.len());
    for row in rows {
        use sqlx::Row;
        let record_key: String = row.try_get("record_key")?;
        let destination_record_id: Option<String> = row.try_get("destination_record_id")?;
        let fields: Value = row.try_get("fields")?;
        state.insert(
            record_key,
            StateEntry {
                destination_record_id,
                fields: fields.as_object().cloned().unwrap_or_default(),
            },
        );
    }
    Ok(state)
}

async fn load_memberships(
    pool: &PgPool,
    sync: &Sync,
) -> Result<HashMap<String, Option<String>>, EngineError> {
    let rows = sqlx::query(
        "SELECT record_key, destination_record_id FROM sync_membership \
         WHERE sync_id = $1 AND connection_id = $2 AND destination_object = $3 AND key_field = $4",
    )
    .bind(sync.id)
    .bind(sync.destination_connection_id)
    .bind(&sync.destination_object)
    .bind(&sync.key_field)
    .fetch_all(pool)
    .await?;
    let mut out = HashMap::with_capacity(rows.len());
    for row in rows {
        use sqlx::Row;
        let key: String = row.try_get("record_key")?;
        let dest_id: Option<String> = row.try_get("destination_record_id")?;
        out.insert(key, dest_id);
    }
    Ok(out)
}

/// A delete/clear changed the destination record itself, so every sync's saved knowledge of that
/// record is stale. Drop state and memberships for the whole destination identity; the next run of
/// any sync that still contains the key will treat it as new and repair the destination.
async fn reset_destination_record_state(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    workspace_id: Uuid,
    sync: &Sync,
    key: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM sync_membership WHERE workspace_id = $1 AND connection_id = $2 AND destination_object = $3 \
         AND key_field = $4 AND record_key = $5",
    )
    .bind(workspace_id)
    .bind(sync.destination_connection_id)
    .bind(&sync.destination_object)
    .bind(&sync.key_field)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "DELETE FROM record_state WHERE workspace_id = $1 AND connection_id = $2 AND destination_object = $3 \
         AND key_field = $4 AND record_key = $5",
    )
    .bind(workspace_id)
    .bind(sync.destination_connection_id)
    .bind(&sync.destination_object)
    .bind(&sync.key_field)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn insert_logs(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    workspace_id: Uuid,
    sync_id: Uuid,
    run_id: Uuid,
    logs: &[LogDraft],
) -> Result<(), sqlx::Error> {
    for chunk in logs.chunks(500) {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "INSERT INTO record_logs (workspace_id, sync_id, run_id, record_key, action, destination_object, \
             destination_record_id, fields, changed_fields, lineage, row_hash, error, created) ",
        );
        qb.push_values(chunk, |mut b, log| {
            b.push_bind(workspace_id)
                .push_bind(sync_id)
                .push_bind(run_id)
                .push_bind(&log.record_key)
                .push_bind(&log.action)
                .push_bind(&log.destination_object)
                .push_bind(&log.destination_record_id)
                .push_bind(&log.fields)
                .push_bind(&log.changed_fields)
                .push_bind(&log.lineage)
                .push_bind(&log.row_hash)
                .push_bind(&log.error)
                .push_bind(log.created);
        });
        qb.build().execute(&mut **tx).await?;
    }
    Ok(())
}

fn align_outcomes(batch: &[PlannedAction], outcomes: Vec<RecordOutcome>) -> Vec<RecordOutcome> {
    let mut by_key: HashMap<String, RecordOutcome> =
        outcomes.into_iter().map(|o| (o.key.clone(), o)).collect();
    batch
        .iter()
        .map(|planned| {
            by_key.remove(&planned.action.key).unwrap_or_else(|| {
                RecordOutcome::failed(
                    &planned.action.key,
                    "destination returned no outcome for this record",
                )
            })
        })
        .collect()
}

fn diff_fields(prior: &Map<String, Value>, next: &Map<String, Value>) -> Value {
    let mut changed = Map::new();
    for (field, new_value) in next {
        let old_value = prior.get(field).unwrap_or(&Value::Null);
        if old_value != new_value {
            changed.insert(
                field.clone(),
                serde_json::json!({"from": old_value, "to": new_value}),
            );
        }
    }
    Value::Object(changed)
}

fn removed_fields(prior: &Map<String, Value>, only: Option<&HashSet<&str>>) -> Value {
    let mut changed = Map::new();
    for (field, old_value) in prior {
        if only.is_some_and(|allowed| !allowed.contains(field.as_str())) {
            continue;
        }
        if old_value != &Value::Null {
            changed.insert(
                field.clone(),
                serde_json::json!({"from": old_value, "to": null}),
            );
        }
    }
    Value::Object(changed)
}

/// Stable SHA-256 over the mapped destination fields (sorted by key). This is the fingerprint
/// shown in logs so identical source states are easy to spot across runs.
pub fn fields_hash(fields: &Map<String, Value>) -> String {
    let sorted: std::collections::BTreeMap<&String, &Value> = fields.iter().collect();
    let canonical = serde_json::to_string(&sorted).unwrap_or_default();
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn diff_treats_missing_and_null_as_equal() {
        let prior = Map::new();
        let next = json!({"Name": "Acme", "Phone": null})
            .as_object()
            .unwrap()
            .clone();
        let changed = diff_fields(&prior, &next);
        let changed = changed.as_object().unwrap();
        assert!(changed.contains_key("Name"));
        assert!(!changed.contains_key("Phone"));
    }

    #[test]
    fn diff_reports_from_and_to() {
        let prior = json!({"Name": "Old", "Phone": "1"})
            .as_object()
            .unwrap()
            .clone();
        let next = json!({"Name": "New", "Phone": "1"})
            .as_object()
            .unwrap()
            .clone();
        let changed = diff_fields(&prior, &next);
        assert_eq!(changed, json!({"Name": {"from": "Old", "to": "New"}}));
    }

    #[test]
    fn removed_fields_respects_mapping_subset() {
        let prior = json!({"Name": "Old", "Phone": "1"})
            .as_object()
            .unwrap()
            .clone();
        let only: HashSet<&str> = ["Name"].into_iter().collect();
        let changed = removed_fields(&prior, Some(&only));
        assert_eq!(changed, json!({"Name": {"from": "Old", "to": null}}));
    }

    #[test]
    fn hash_is_order_independent() {
        let a = json!({"Name": "Acme", "Phone": "1"})
            .as_object()
            .unwrap()
            .clone();
        let b = json!({"Phone": "1", "Name": "Acme"})
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(fields_hash(&a), fields_hash(&b));
        let c = json!({"Phone": "2", "Name": "Acme"})
            .as_object()
            .unwrap()
            .clone();
        assert_ne!(fields_hash(&a), fields_hash(&c));
    }
}

use super::{
    is_https_host_suffix_url, is_loopback_base_url, normalize_cell, sql_literal, AuditRecord,
    AuditRun, ColumnInfo, ConnectorError, Source, SourceRow,
};
use crate::models::{valid_identifier, valid_table_name};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Clone, Serialize, Deserialize, Default)]
pub struct DatabricksAuth {
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub client_secret: Option<String>,
}

impl std::fmt::Debug for DatabricksAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabricksAuth")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("client_id", &self.client_id)
            .field(
                "client_secret",
                &self.client_secret.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl DatabricksAuth {
    pub fn is_pat(&self) -> bool {
        self.token.as_deref().is_some_and(|t| !t.trim().is_empty())
    }
    pub fn is_oauth(&self) -> bool {
        self.client_id
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty())
            && self
                .client_secret
                .as_deref()
                .is_some_and(|t| !t.trim().is_empty())
    }
    fn validate(&self) -> Result<(), String> {
        if self.is_pat() && self.is_oauth() {
            return Err(
                "Databricks config: auth must be either {token} or {client_id, client_secret}, not both"
                    .into(),
            );
        }
        if self.is_pat() {
            return Ok(());
        }
        if self.is_oauth() {
            return Ok(());
        }
        Err("Databricks config: auth requires token or both client_id and client_secret".into())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct DatabricksConfig {
    pub host: String,
    pub warehouse_id: String,
    pub catalog: String,
    pub schema: String,
    pub auth: DatabricksAuth,
}

impl std::fmt::Debug for DatabricksConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabricksConfig")
            .field("host", &self.host)
            .field("warehouse_id", &self.warehouse_id)
            .field("catalog", &self.catalog)
            .field("schema", &self.schema)
            .field("auth", &self.auth)
            .finish()
    }
}

impl DatabricksConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(super::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        for (label, value) in [
            ("host", &self.host),
            ("warehouse_id", &self.warehouse_id),
            ("catalog", &self.catalog),
            ("schema", &self.schema),
        ] {
            if value.trim().is_empty() {
                return Err(format!("Databricks config: {label} is required"));
            }
        }
        if self
            .warehouse_id
            .trim()
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
            || self.warehouse_id.trim().len() > 128
        {
            return Err("Databricks config: warehouse_id contains invalid characters".into());
        }
        for (label, value) in [("catalog", &self.catalog), ("schema", &self.schema)] {
            if !valid_identifier(value.trim()) {
                return Err(format!(
                    "Databricks config: {label} must be a simple identifier (letters, digits, _, $)"
                ));
            }
        }
        self.auth.validate().map_err(|e| {
            format!(
                "Databricks config: {}",
                e.trim_start_matches("Databricks config: ")
            )
        })?;
        let host = self.host.trim();
        let base = if host.starts_with("http://") || host.starts_with("https://") {
            host.trim_end_matches('/').to_string()
        } else {
            format!("https://{}", host.trim_end_matches('/'))
        };
        let is_databricks = is_https_host_suffix_url(&base, "databricks.com");
        let is_test_loopback = is_loopback_base_url(&base);
        if !is_databricks {
            if is_test_loopback && allow_loopback {
                // allowed for mock-server tests
            } else if is_test_loopback {
                return Err(
                    "Databricks config: loopback host is disabled (set RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true only for local connector tests)"
                        .into(),
                );
            } else {
                return Err(
                    "Databricks config: host must be an https://<workspace>.databricks.com URL (or opt-in loopback test URL)"
                        .into(),
                );
            }
        }
        Ok(())
    }

    pub fn effective_base_url(&self) -> String {
        let host = self.host.trim().trim_end_matches('/');
        if host.starts_with("http://") || host.starts_with("https://") {
            host.to_string()
        } else {
            format!("https://{host}")
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqlResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

#[derive(Clone)]
pub struct DatabricksSource {
    base_url: String,
    warehouse_id: String,
    catalog: String,
    schema: String,
    auth: DatabricksAuth,
    token: std::sync::Arc<Mutex<Option<(String, i64)>>>,
    http: reqwest::Client,
}

impl DatabricksSource {
    pub fn new(cfg: DatabricksConfig, http: reqwest::Client) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        Ok(Self {
            base_url: cfg.effective_base_url(),
            warehouse_id: cfg.warehouse_id.trim().to_string(),
            catalog: cfg.catalog.trim().to_string(),
            schema: cfg.schema.trim().to_string(),
            auth: cfg.auth,
            token: std::sync::Arc::new(Mutex::new(None)),
            http,
        })
    }

    async fn access_token(&self) -> Result<String, ConnectorError> {
        if let Some(token) = self
            .auth
            .token
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            return Ok(token.to_string());
        }
        let now = chrono::Utc::now().timestamp();
        if let Some((token, expires_at)) = self.token.lock().unwrap().clone() {
            if now + 60 < expires_at {
                return Ok(token);
            }
        }
        let client_id = self.auth.client_id.as_deref().unwrap_or_default().trim();
        let client_secret = self.auth.client_secret.as_deref().unwrap_or_default();
        let credentials = STANDARD.encode(format!("{client_id}:{client_secret}"));
        let url = format!("{}/oidc/v1/token", self.base_url);
        let response = self
            .http
            .post(&url)
            .header("Authorization", format!("Basic {credentials}"))
            .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Databricks token request failed: {e}")))?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|e| {
            ConnectorError::new(format!(
                "Databricks token endpoint returned non-JSON ({status}): {e}"
            ))
        })?;
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Databricks token request failed ({status}): {}",
                payload_error(&payload)
            )));
        }
        let token = payload
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| ConnectorError::new("Databricks token response had no access_token"))?
            .to_string();
        let expires_in = payload
            .get("expires_in")
            .and_then(Value::as_i64)
            .unwrap_or(3600)
            .max(120);
        *self.token.lock().unwrap() = Some((token.clone(), now + expires_in));
        Ok(token)
    }

    async fn send_json(
        &self,
        method: reqwest::Method,
        url: &str,
        token: &str,
        body: Option<&Value>,
    ) -> Result<Value, ConnectorError> {
        let mut request = self
            .http
            .request(method, url)
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/json")
            .header("User-Agent", "ricochet/0.1");
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Databricks request failed: {e}")))?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|e| {
            ConnectorError::new(format!("Databricks returned non-JSON ({status}): {e}"))
        })?;
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Databricks SQL error ({status}): {}",
                payload_error(&payload)
            )));
        }
        Ok(payload)
    }

    async fn execute(&self, sql: &str) -> Result<SqlResult, ConnectorError> {
        let token = self.access_token().await?;
        let url = format!("{}/api/2.0/sql/statements", self.base_url);
        let body = json!({
            "statement": sql,
            "warehouse_id": self.warehouse_id,
            "catalog": self.catalog,
            "schema": self.schema,
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
            "wait_timeout": "30s",
        });
        let mut payload = self
            .send_json(reqwest::Method::POST, &url, &token, Some(&body))
            .await?;
        let statement_id = payload
            .get("statement_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ConnectorError::new("Databricks statement response had no statement_id")
            })?
            .to_string();
        let mut state = statement_state(&payload);
        let mut polls = 0;
        while !matches!(
            state.as_str(),
            "SUCCEEDED" | "FAILED" | "CANCELED" | "CLOSED" | "EXHAUSTED" | "CANCELLED"
        ) {
            if polls >= 360 {
                return Err(ConnectorError::new(
                    "Databricks statement timed out waiting for completion",
                ));
            }
            polls += 1;
            tokio::time::sleep(Duration::from_millis(500)).await;
            let poll_url = format!("{}/api/2.0/sql/statements/{}", self.base_url, statement_id);
            payload = self
                .send_json(reqwest::Method::GET, &poll_url, &token, None)
                .await?;
            state = statement_state(&payload);
        }
        if state != "SUCCEEDED" {
            return Err(ConnectorError::new(format!(
                "Databricks statement failed: {}",
                status_error(&payload)
            )));
        }
        let columns: Vec<String> = payload
            .pointer("/manifest/schema/columns")
            .and_then(Value::as_array)
            .map(|cols| {
                cols.iter()
                    .filter_map(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let mut rows: Vec<Vec<Value>> = payload
            .pointer("/result/data_array")
            .and_then(Value::as_array)
            .map(|data| {
                data.iter()
                    .map(|row| row.as_array().cloned().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default();
        let total_chunks = payload
            .pointer("/manifest/total_chunk_count")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        let inline_present = payload.pointer("/result/data_array").is_some();
        if total_chunks > 1 {
            let start = if inline_present { 1 } else { 0 };
            for chunk in start..total_chunks {
                let chunk_url = format!(
                    "{}/api/2.0/sql/statements/{}/result/chunks/{}",
                    self.base_url, statement_id, chunk
                );
                let chunk_payload = self
                    .send_json(reqwest::Method::GET, &chunk_url, &token, None)
                    .await?;
                if let Some(data) = chunk_payload
                    .pointer("/result/data_array")
                    .and_then(Value::as_array)
                {
                    rows.extend(
                        data.iter()
                            .map(|row| row.as_array().cloned().unwrap_or_default()),
                    );
                }
            }
        }
        Ok(SqlResult { columns, rows })
    }

    fn qualified(&self, schema: &str, table: &str) -> String {
        format!("`{}`.`{}`.`{}`", self.catalog, schema, table)
    }

    fn table_parts(&self, table: &str) -> Result<(String, String), ConnectorError> {
        if !valid_table_name(table) {
            return Err(ConnectorError::new(format!(
                "invalid Databricks table name '{table}'"
            )));
        }
        let parts: Vec<&str> = table.split('.').collect();
        Ok(match parts.as_slice() {
            [t] => (self.schema.clone(), (*t).to_string()),
            [s, t] => ((*s).to_string(), (*t).to_string()),
            [c, s, t] => {
                if *c != self.catalog {
                    return Err(ConnectorError::new(format!(
                        "Databricks table '{table}' references catalog '{c}', but this connection is configured for catalog '{}'",
                        self.catalog
                    )));
                }
                ((*s).to_string(), (*t).to_string())
            }
            _ => unreachable!(),
        })
    }

    /// Create and populate the three Databricks audit tables in the configured catalog/schema.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        for (table, ddl) in [
            ("RICOCHET_SYNC_RUNS", AUDIT_RUNS_DDL),
            ("RICOCHET_RECORD_LOGS", AUDIT_LOGS_DDL),
            ("RICOCHET_RECORD_HISTORY", AUDIT_HISTORY_DDL),
        ] {
            let sql = ddl.replace("{table}", &self.qualified(&self.schema, table));
            self.execute(&sql).await?;
        }
        let finished = run.finished_at.unwrap_or(run.started_at);
        let run_sql = format!(
            "INSERT INTO {} (RUN_ID, WORKSPACE_ID, SYNC_ID, SYNC_NAME, STARTED_AT, FINISHED_AT, STATUS, \
             ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR) \
             VALUES ({}, {}, {}, {}, TIMESTAMP {}, TIMESTAMP {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
            self.qualified(&self.schema, "RICOCHET_SYNC_RUNS"),
            sql_literal(&run.run_id.to_string()),
            sql_literal(&run.workspace_id.to_string()),
            sql_literal(&run.sync_id.to_string()),
            sql_literal(&run.sync_name),
            sql_literal(&run.started_at.to_rfc3339()),
            sql_literal(&finished.to_rfc3339()),
            sql_literal(&run.status),
            run.rows_read,
            run.rows_inserted,
            run.rows_updated,
            run.rows_deleted,
            run.rows_cleared,
            run.rows_skipped,
            run.rows_failed,
            opt_literal(run.error.as_deref()),
        );
        self.execute(&run_sql).await?;
        for chunk in records.chunks(50) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|record| {
                    format!(
                        "({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, TIMESTAMP {})",
                        sql_literal(&record.run_id.to_string()),
                        sql_literal(&record.sync_id.to_string()),
                        sql_literal(&record.record_key),
                        sql_literal(&record.action),
                        sql_literal(&record.destination_object),
                        opt_literal(record.destination_record_id.as_deref()),
                        sql_literal(&record.changed_fields.to_string()),
                        opt_literal(record.fields.as_ref().map(|f| f.to_string()).as_deref()),
                        sql_literal(&record.lineage.to_string()),
                        opt_literal(record.row_hash.as_deref()),
                        opt_literal(record.error.as_deref()),
                        sql_literal(&record.occurred_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (RUN_ID, SYNC_ID, RECORD_KEY, ACTION, DESTINATION_OBJECT, \
                 DESTINATION_RECORD_ID, CHANGED_FIELDS, FIELDS, MAPPING, ROW_HASH, ERROR, OCCURRED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_RECORD_LOGS"),
                rows.join(", ")
            );
            self.execute(&sql).await?;
            let history: Vec<String> = chunk
                .iter()
                .filter(|r| r.error.is_none())
                .map(|record| {
                    format!(
                        "({}, {}, {}, TIMESTAMP {}, {}, {}, {}, {}, {}, {})",
                        sql_literal(&record.sync_id.to_string()),
                        sql_literal(&record.record_key),
                        sql_literal(&record.destination_object),
                        sql_literal(&record.occurred_at.to_rfc3339()),
                        sql_literal(&record.run_id.to_string()),
                        sql_literal(&record.action),
                        sql_literal(
                            &record
                                .fields
                                .as_ref()
                                .map(Value::to_string)
                                .unwrap_or_else(|| "null".into())
                        ),
                        sql_literal(&record.changed_fields.to_string()),
                        sql_literal(&record.lineage.to_string()),
                        opt_literal(record.row_hash.as_deref()),
                    )
                })
                .collect();
            if !history.is_empty() {
                let sql = format!(
                    "INSERT INTO {} (SYNC_ID, RECORD_KEY, DESTINATION_OBJECT, CAPTURED_AT, RUN_ID, ACTION, \
                     FIELDS, CHANGED_FIELDS, MAPPING, ROW_HASH) VALUES {}",
                    self.qualified(&self.schema, "RICOCHET_RECORD_HISTORY"),
                    history.join(", ")
                );
                self.execute(&sql).await?;
            }
        }
        Ok(())
    }

    /// Create and populate the three Databricks dbt stats tables in the configured catalog/schema.
    pub async fn write_dbt_stats(
        &self,
        payload: &super::dbt_stats::DbtStatsPayload,
    ) -> Result<(), ConnectorError> {
        let stats = super::dbt_stats::normalize(payload);
        for (table, ddl) in [
            ("RICOCHET_DBT_RUNS", DBT_RUNS_DDL),
            ("RICOCHET_DBT_NODE_RUNS", DBT_NODE_RUNS_DDL),
            ("RICOCHET_DBT_LOGS", DBT_LOGS_DDL),
        ] {
            let sql = ddl.replace("{table}", &self.qualified(&self.schema, table));
            self.execute(&sql).await?;
        }
        let run = &stats.run;
        let run_sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, PROJECT_NAME, STATUS, EXIT_CODE, DURATION_MS, \
             RUN_DURATION_MS, NODE_COUNT, FAILED_NODES, CREATED_AT) \
             VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, TIMESTAMP {})",
            self.qualified(&self.schema, "RICOCHET_DBT_RUNS"),
            db_literal(&run.job_id),
            db_literal(&run.workspace_id),
            db_opt_literal(run.project_name.as_deref()),
            db_literal(&run.status),
            db_opt_i64(run.exit_code),
            run.duration_ms,
            run.run_duration_ms,
            run.node_count,
            run.failed_nodes,
            db_literal(&run.created_at.to_rfc3339()),
        );
        self.execute(&run_sql).await?;

        for chunk in stats.nodes.chunks(50) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|node| {
                    format!(
                        "({}, {}, {}, {}, {}, {}, {}, {}, TIMESTAMP {})",
                        db_literal(&node.job_id),
                        db_literal(&node.workspace_id),
                        db_literal(&node.node_id),
                        db_literal(&node.status),
                        node.runtime_seconds,
                        db_opt_literal(node.thread.as_deref()),
                        db_opt_i64(node.rows_affected),
                        db_opt_literal(node.error.as_deref()),
                        db_literal(&node.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, NODE_ID, STATUS, RUNTIME_SECONDS, THREAD, \
                 ROWS_AFFECTED, ERROR, CREATED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_DBT_NODE_RUNS"),
                rows.join(", ")
            );
            self.execute(&sql).await?;
        }

        for chunk in stats.logs.chunks(5) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|log| {
                    format!(
                        "({}, {}, {}, {}, TIMESTAMP {})",
                        db_literal(&log.job_id),
                        db_literal(&log.workspace_id),
                        db_literal(log.stream),
                        db_literal(&log.content),
                        db_literal(&log.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, STREAM, CONTENT, CREATED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_DBT_LOGS"),
                rows.join(", ")
            );
            self.execute(&sql).await?;
        }
        Ok(())
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let result = self.execute(sql).await?;
        Ok(rows_to_objects(&result.columns, &result.rows))
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID STRING NOT NULL, WORKSPACE_ID STRING, PROJECT_NAME STRING, STATUS STRING, \
    EXIT_CODE BIGINT, DURATION_MS BIGINT, RUN_DURATION_MS BIGINT, NODE_COUNT BIGINT, \
    FAILED_NODES BIGINT, CREATED_AT TIMESTAMP) USING DELTA";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID STRING NOT NULL, WORKSPACE_ID STRING, NODE_ID STRING, STATUS STRING, \
    RUNTIME_SECONDS DOUBLE, THREAD STRING, ROWS_AFFECTED BIGINT, ERROR STRING, \
    CREATED_AT TIMESTAMP) USING DELTA";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID STRING NOT NULL, WORKSPACE_ID STRING, STREAM STRING, CONTENT STRING, \
    CREATED_AT TIMESTAMP) USING DELTA";

fn db_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

fn db_opt_literal(value: Option<&str>) -> String {
    value.map(db_literal).unwrap_or_else(|| "NULL".into())
}

fn db_opt_i64(value: Option<i64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "NULL".into())
}

const AUDIT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID STRING NOT NULL, WORKSPACE_ID STRING, SYNC_ID STRING, SYNC_NAME STRING, \
    STARTED_AT TIMESTAMP, FINISHED_AT TIMESTAMP, STATUS STRING, \
    ROWS_READ BIGINT, ROWS_INSERTED BIGINT, ROWS_UPDATED BIGINT, ROWS_DELETED BIGINT, \
    ROWS_CLEARED BIGINT, ROWS_SKIPPED BIGINT, ROWS_FAILED BIGINT, ERROR STRING) USING DELTA";
const AUDIT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID STRING, SYNC_ID STRING, RECORD_KEY STRING, ACTION STRING, DESTINATION_OBJECT STRING, \
    DESTINATION_RECORD_ID STRING, CHANGED_FIELDS STRING, FIELDS STRING, MAPPING STRING, ROW_HASH STRING, \
    ERROR STRING, OCCURRED_AT TIMESTAMP) USING DELTA";
const AUDIT_HISTORY_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    SYNC_ID STRING, RECORD_KEY STRING, DESTINATION_OBJECT STRING, CAPTURED_AT TIMESTAMP, \
    RUN_ID STRING, ACTION STRING, FIELDS STRING, CHANGED_FIELDS STRING, MAPPING STRING, ROW_HASH STRING) USING DELTA";

fn opt_literal(value: Option<&str>) -> String {
    value.map(sql_literal).unwrap_or_else(|| "NULL".into())
}

fn payload_error(payload: &Value) -> String {
    payload
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| payload.pointer("/error/message").and_then(Value::as_str))
        .unwrap_or("unknown error")
        .to_string()
}

fn statement_state(payload: &Value) -> String {
    payload
        .pointer("/status/state")
        .and_then(Value::as_str)
        .unwrap_or("FAILED")
        .to_string()
}

fn status_error(payload: &Value) -> String {
    payload
        .pointer("/status/error/message")
        .and_then(Value::as_str)
        .or_else(|| payload.pointer("/error/message").and_then(Value::as_str))
        .unwrap_or("unknown error")
        .to_string()
}

fn rows_to_objects(columns: &[String], rows: &[Vec<Value>]) -> Vec<Map<String, Value>> {
    rows.iter()
        .map(|row| {
            let mut map = Map::new();
            for (i, column) in columns.iter().enumerate() {
                map.insert(column.clone(), row.get(i).cloned().unwrap_or(Value::Null));
            }
            map
        })
        .collect()
}

#[async_trait]
impl Source for DatabricksSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (schema, table_name) = self.table_parts(table)?;
        if !valid_identifier(key_column) {
            return Err(ConnectorError::new(format!(
                "invalid Databricks column name '{key_column}'"
            )));
        }
        let mut projections = vec![format!("`{key_column}` AS `__key`")];
        for (i, column) in model_columns.iter().enumerate() {
            if !valid_identifier(column) {
                return Err(ConnectorError::new(format!(
                    "invalid Databricks column name '{column}'"
                )));
            }
            projections.push(format!("`{column}` AS `c{i}`"));
        }
        let sql = format!(
            "SELECT {} FROM {}",
            projections.join(", "),
            self.qualified(&schema, &table_name)
        );
        let result = self.execute(&sql).await?;
        let mut rows = Vec::with_capacity(result.rows.len());
        for row in result.rows {
            let key_value = row.first().cloned().unwrap_or(Value::Null);
            let key = super::key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "Databricks row has a NULL or unsupported key in column '{key_column}'"
                ))
            })?;
            let mut values = Map::new();
            for (i, column) in model_columns.iter().enumerate() {
                let value = row.get(i + 1).cloned().unwrap_or(Value::Null);
                values.insert(column.clone(), normalize_cell(value));
            }
            rows.push(SourceRow { key, values });
        }
        Ok(rows)
    }

    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, ConnectorError> {
        let (schema, table_name) = self.table_parts(table)?;
        let sql = format!(
            "SELECT COLUMN_NAME AS name, DATA_TYPE AS type FROM `{}`.information_schema.columns \
             WHERE table_schema = {} AND table_name = {} ORDER BY ORDINAL_POSITION",
            self.catalog,
            sql_literal(&schema),
            sql_literal(&table_name)
        );
        let result = self.execute(&sql).await?;
        Ok(result
            .rows
            .iter()
            .map(|row| ColumnInfo {
                name: cell_string(row.first()).unwrap_or_default(),
                data_type: cell_string(row.get(1)).unwrap_or_else(|| "STRING".into()),
            })
            .collect())
    }
}

fn cell_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pat_config() -> DatabricksConfig {
        DatabricksConfig {
            host: "dbc-123.cloud.databricks.com".into(),
            warehouse_id: "wh-1".into(),
            catalog: "main".into(),
            schema: "mart".into(),
            auth: DatabricksAuth {
                token: Some("dapi-test".into()),
                ..Default::default()
            },
        }
    }

    #[test]
    fn config_validation_and_host_policy() {
        assert!(pat_config().validate_with(false).is_ok());
        let mut loopback = pat_config();
        loopback.host = "http://127.0.0.1:9999".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        let mut evil = pat_config();
        evil.host = "https://evil.example".into();
        assert!(evil.validate_with(true).is_err());
        let mut userinfo = pat_config();
        userinfo.host = "https://dbc.cloud.databricks.com@evil.example".into();
        assert!(userinfo.validate_with(true).is_err());
        let mut oauth = pat_config();
        oauth.auth = DatabricksAuth {
            client_id: Some("cid".into()),
            client_secret: Some("secret".into()),
            ..Default::default()
        };
        assert!(oauth.validate_with(false).is_ok());
        oauth.auth.token = Some("also-token".into());
        assert!(oauth.validate_with(false).is_err());
        let mut empty = pat_config();
        empty.auth = DatabricksAuth::default();
        assert!(empty.validate_with(false).is_err());
    }

    #[test]
    fn debug_redacts_auth_secrets() {
        let cfg = pat_config();
        let debug = format!("{cfg:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("dapi-test"));
    }

    #[test]
    fn table_parts_support_catalog_and_schema() {
        let source = DatabricksSource::new(pat_config(), reqwest::Client::new()).unwrap();
        assert_eq!(
            source.table_parts("accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("raw.accounts").unwrap(),
            ("raw".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("main.mart.accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert!(source.table_parts("other.mart.accounts").is_err());
        assert!(source.table_parts("accounts; DROP").is_err());
    }

    #[test]
    fn sql_literal_escapes_quotes() {
        assert_eq!(sql_literal("a'b\\c"), "'a\\'b\\\\c'");
    }
}

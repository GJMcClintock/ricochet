use super::{
    is_loopback_base_url, normalize_cell, sql_literal, AuditRecord, AuditRun, ColumnInfo,
    ConnectorError, Source, SourceRow,
};
use crate::models::{valid_identifier, valid_table_name};
use async_trait::async_trait;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::sync::Mutex;
use std::time::Duration;

const DEFAULT_BASE_URL: &str = "https://bigquery.googleapis.com";
const DEFAULT_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const SCOPE: &str =
    "https://www.googleapis.com/auth/bigquery https://www.googleapis.com/auth/cloud-platform";

#[derive(Clone, Serialize, Deserialize)]
pub struct BigQueryConfig {
    pub project_id: String,
    pub dataset: String,
    pub client_email: String,
    pub private_key_pem: String,
    /// Test-only loopback overrides; rejected unless RICOCHET_ALLOW_LOOPBACK_CONNECTORS is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url: Option<String>,
}

impl std::fmt::Debug for BigQueryConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQueryConfig")
            .field("project_id", &self.project_id)
            .field("dataset", &self.dataset)
            .field("client_email", &self.client_email)
            .field("private_key_pem", &"<redacted>")
            .field("base_url", &self.base_url)
            .field("token_url", &self.token_url)
            .finish()
    }
}

impl BigQueryConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(super::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        for (label, value) in [
            ("project_id", &self.project_id),
            ("dataset", &self.dataset),
            ("client_email", &self.client_email),
            ("private_key_pem", &self.private_key_pem),
        ] {
            if value.trim().is_empty() {
                return Err(format!("BigQuery config: {label} is required"));
            }
        }
        let project = self.project_id.trim();
        if project.len() > 128
            || !project
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic())
            || !project
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(
                "BigQuery config: project_id must contain only letters, digits, '-', '_', or '.' and start with a letter"
                    .into(),
            );
        }
        if !valid_identifier(self.dataset.trim()) {
            return Err(
                "BigQuery config: dataset must be a simple identifier (letters, digits, _, $)"
                    .into(),
            );
        }
        let email = self.client_email.trim();
        if email.len() > 320
            || !email.contains('@')
            || email.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(
                "BigQuery config: client_email must be a valid service-account email".into(),
            );
        }
        if !self.private_key_pem.contains("PRIVATE KEY") {
            return Err(
                "BigQuery config: private_key_pem must be a PEM-encoded RSA private key".into(),
            );
        }
        let base = self.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL).trim();
        let token = self
            .token_url
            .as_deref()
            .unwrap_or(DEFAULT_TOKEN_URL)
            .trim();
        for (label, url, default) in [
            ("base_url", base, DEFAULT_BASE_URL),
            ("token_url", token, DEFAULT_TOKEN_URL),
        ] {
            if url.is_empty() {
                return Err(format!("BigQuery config: {label} is required"));
            }
            if url != default {
                if !is_loopback_base_url(url) {
                    return Err(format!(
                        "BigQuery config: {label} must be {} (only opt-in loopback test URLs are allowed)",
                        default
                    ));
                }
                if !allow_loopback {
                    return Err(format!(
                        "BigQuery config: loopback {label} is disabled (set RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true only for local connector tests)"
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn effective_base_url(&self) -> String {
        self.base_url
            .as_deref()
            .unwrap_or(DEFAULT_BASE_URL)
            .trim()
            .trim_end_matches('/')
            .to_string()
    }

    pub fn effective_token_url(&self) -> String {
        self.token_url
            .as_deref()
            .unwrap_or(DEFAULT_TOKEN_URL)
            .trim()
            .to_string()
    }
}

#[derive(Debug, Clone)]
pub struct SqlResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

#[derive(Clone)]
pub struct BigQuerySource {
    project_id: String,
    dataset: String,
    client_email: String,
    base_url: String,
    token_url: String,
    encoding_key: EncodingKey,
    token: std::sync::Arc<Mutex<Option<(String, i64)>>>,
    http: reqwest::Client,
}

impl BigQuerySource {
    pub fn new(cfg: BigQueryConfig, http: reqwest::Client) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        let encoding_key =
            EncodingKey::from_rsa_pem(cfg.private_key_pem.as_bytes()).map_err(|e| {
                ConnectorError::new(format!("BigQuery private key is not usable for RS256: {e}"))
            })?;
        Ok(Self {
            project_id: cfg.project_id.trim().to_string(),
            dataset: cfg.dataset.trim().to_string(),
            client_email: cfg.client_email.trim().to_string(),
            base_url: cfg.effective_base_url(),
            token_url: cfg.effective_token_url(),
            encoding_key,
            token: std::sync::Arc::new(Mutex::new(None)),
            http,
        })
    }

    async fn access_token(&self) -> Result<String, ConnectorError> {
        let now = chrono::Utc::now().timestamp();
        if let Some((token, expires_at)) = self.token.lock().unwrap().clone() {
            if now + 60 < expires_at {
                return Ok(token);
            }
        }
        let iat = now;
        let claims = json!({
            "iss": self.client_email,
            "scope": SCOPE,
            "aud": self.token_url,
            "iat": iat,
            "exp": iat + 3600,
        });
        let assertion = encode(&Header::new(Algorithm::RS256), &claims, &self.encoding_key)
            .map_err(|e| ConnectorError::new(format!("failed to sign BigQuery JWT: {e}")))?;
        let response = self
            .http
            .post(&self.token_url)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("BigQuery token request failed: {e}")))?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|e| {
            ConnectorError::new(format!(
                "BigQuery token endpoint returned non-JSON ({status}): {e}"
            ))
        })?;
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "BigQuery token request failed ({status}): {}",
                payload_error(&payload)
            )));
        }
        let token = payload
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| ConnectorError::new("BigQuery token response had no access_token"))?
            .to_string();
        let expires_in = payload
            .get("expires_in")
            .and_then(Value::as_i64)
            .unwrap_or(3600)
            .max(120);
        *self.token.lock().unwrap() = Some((token.clone(), iat + expires_in));
        Ok(token)
    }

    async fn execute(&self, sql: &str) -> Result<SqlResult, ConnectorError> {
        let token = self.access_token().await?;
        let url = format!(
            "{}/bigquery/v2/projects/{}/queries",
            self.base_url, self.project_id
        );
        let body = json!({
            "query": sql,
            "useLegacySql": false,
            "formatOptions": {"useLegacySql": false},
            "maxResults": 10000,
        });
        let payload = self
            .send_json(reqwest::Method::POST, &url, &token, Some(&body))
            .await?;
        let mut result = SqlResult {
            columns: Vec::new(),
            rows: Vec::new(),
        };
        if let Some(error) = payload.get("error") {
            return Err(ConnectorError::new(format!(
                "BigQuery SQL error: {}",
                payload_error(error)
            )));
        }
        let job_id = payload
            .pointer("/jobReference/jobId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let location = payload
            .pointer("/jobReference/location")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut complete = payload
            .get("jobComplete")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let mut current = payload;
        loop {
            collect_page(&current, &mut result)?;
            if complete {
                break;
            }
            let job_id = job_id.as_deref().ok_or_else(|| {
                ConnectorError::new("BigQuery response was incomplete with no jobId")
            })?;
            let mut poll_url = format!(
                "{}/bigquery/v2/projects/{}/queries/{}",
                self.base_url, self.project_id, job_id
            );
            if let Some(location) = &location {
                poll_url.push_str(&format!("?location={location}"));
            }
            let mut response_payload = Value::Null;
            for _ in 0..360 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let next = self
                    .send_json(reqwest::Method::GET, &poll_url, &token, None)
                    .await?;
                if let Some(error) = next.get("error") {
                    return Err(ConnectorError::new(format!(
                        "BigQuery SQL error: {}",
                        payload_error(error)
                    )));
                }
                let done = next
                    .get("jobComplete")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                response_payload = next;
                if done {
                    complete = true;
                    break;
                }
            }
            if !complete {
                return Err(ConnectorError::new(
                    "BigQuery query timed out waiting for completion",
                ));
            }
            current = response_payload;
        }
        // Fetch remaining result pages when present.
        let mut page_token = current
            .get("pageToken")
            .and_then(Value::as_str)
            .map(str::to_string);
        while let Some(pt) = page_token {
            let mut page_url = format!(
                "{}/bigquery/v2/projects/{}/queries/{}?pageToken={}",
                self.base_url,
                self.project_id,
                job_id.as_deref().unwrap_or_default(),
                pt
            );
            if let Some(location) = &location {
                page_url.push_str(&format!("&location={location}"));
            }
            let page = self
                .send_json(reqwest::Method::GET, &page_url, &token, None)
                .await?;
            if let Some(error) = page.get("error") {
                return Err(ConnectorError::new(format!(
                    "BigQuery SQL error: {}",
                    payload_error(error)
                )));
            }
            collect_page(&page, &mut result)?;
            page_token = page
                .get("pageToken")
                .and_then(Value::as_str)
                .map(str::to_string);
        }
        Ok(result)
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
            .map_err(|e| ConnectorError::new(format!("BigQuery request failed: {e}")))?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|e| {
            ConnectorError::new(format!("BigQuery returned non-JSON ({status}): {e}"))
        })?;
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "BigQuery SQL error ({status}): {}",
                payload_error(&payload)
            )));
        }
        Ok(payload)
    }

    fn table_parts(&self, table: &str) -> Result<(String, String, String), ConnectorError> {
        if !valid_table_name(table) {
            return Err(ConnectorError::new(format!(
                "invalid BigQuery table name '{table}'"
            )));
        }
        let parts: Vec<&str> = table.split('.').collect();
        Ok(match parts.as_slice() {
            [t] => (
                self.project_id.clone(),
                self.dataset.clone(),
                (*t).to_string(),
            ),
            [s, t] => (self.project_id.clone(), (*s).to_string(), (*t).to_string()),
            [p, d, t] => {
                if *p != self.project_id {
                    return Err(ConnectorError::new(format!(
                        "BigQuery table '{table}' references project '{p}', but this connection is configured for project '{}'",
                        self.project_id
                    )));
                }
                (self.project_id.clone(), (*d).to_string(), (*t).to_string())
            }
            _ => unreachable!(),
        })
    }

    fn qualified(&self, dataset: &str, table: &str) -> String {
        format!("`{}.{}.{}`", self.project_id, dataset, table)
    }

    /// Create and populate the three BigQuery audit tables in the configured dataset.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        for (table, columns) in [
            ("RICOCHET_SYNC_RUNS", AUDIT_RUNS_DDL),
            ("RICOCHET_RECORD_LOGS", AUDIT_LOGS_DDL),
            ("RICOCHET_RECORD_HISTORY", AUDIT_HISTORY_DDL),
        ] {
            let sql = columns.replace("{table}", &self.qualified(&self.dataset, table));
            self.execute(&sql).await?;
        }

        let finished = run.finished_at.unwrap_or(run.started_at);
        let run_sql = format!(
            "INSERT INTO {} (RUN_ID, WORKSPACE_ID, SYNC_ID, SYNC_NAME, STARTED_AT, FINISHED_AT, STATUS, \
             ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR) \
             VALUES ({}, {}, {}, {}, TIMESTAMP {}, TIMESTAMP {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
            self.qualified(&self.dataset, "RICOCHET_SYNC_RUNS"),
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
                self.qualified(&self.dataset, "RICOCHET_RECORD_LOGS"),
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
                    self.qualified(&self.dataset, "RICOCHET_RECORD_HISTORY"),
                    history.join(", ")
                );
                self.execute(&sql).await?;
            }
        }
        Ok(())
    }

    /// Create and populate the three BigQuery dbt stats tables in the configured dataset.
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
            let sql = ddl.replace("{table}", &self.qualified(&self.dataset, table));
            self.execute(&sql).await?;
        }
        let run = &stats.run;
        let run_sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, PROJECT_NAME, STATUS, EXIT_CODE, DURATION_MS, \
             RUN_DURATION_MS, NODE_COUNT, FAILED_NODES, CREATED_AT) \
             VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, TIMESTAMP {})",
            self.qualified(&self.dataset, "RICOCHET_DBT_RUNS"),
            bq_literal(&run.job_id),
            bq_literal(&run.workspace_id),
            bq_opt(run.project_name.as_deref()),
            bq_literal(&run.status),
            bq_opt_i64(run.exit_code),
            run.duration_ms,
            run.run_duration_ms,
            run.node_count,
            run.failed_nodes,
            bq_literal(&run.created_at.to_rfc3339()),
        );
        self.execute(&run_sql).await?;

        for chunk in stats.nodes.chunks(50) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|node| {
                    format!(
                        "({}, {}, {}, {}, {}, {}, {}, {}, TIMESTAMP {})",
                        bq_literal(&node.job_id),
                        bq_literal(&node.workspace_id),
                        bq_literal(&node.node_id),
                        bq_literal(&node.status),
                        node.runtime_seconds,
                        bq_opt(node.thread.as_deref()),
                        bq_opt_i64(node.rows_affected),
                        bq_opt(node.error.as_deref()),
                        bq_literal(&node.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, NODE_ID, STATUS, RUNTIME_SECONDS, THREAD, \
                 ROWS_AFFECTED, ERROR, CREATED_AT) VALUES {}",
                self.qualified(&self.dataset, "RICOCHET_DBT_NODE_RUNS"),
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
                        bq_literal(&log.job_id),
                        bq_literal(&log.workspace_id),
                        bq_literal(log.stream),
                        bq_literal(&log.content),
                        bq_literal(&log.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, STREAM, CONTENT, CREATED_AT) VALUES {}",
                self.qualified(&self.dataset, "RICOCHET_DBT_LOGS"),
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
    EXIT_CODE INT64, DURATION_MS INT64, RUN_DURATION_MS INT64, NODE_COUNT INT64, \
    FAILED_NODES INT64, CREATED_AT TIMESTAMP)";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID STRING NOT NULL, WORKSPACE_ID STRING, NODE_ID STRING, STATUS STRING, \
    RUNTIME_SECONDS FLOAT64, THREAD STRING, ROWS_AFFECTED INT64, ERROR STRING, \
    CREATED_AT TIMESTAMP)";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID STRING NOT NULL, WORKSPACE_ID STRING, STREAM STRING, CONTENT STRING, \
    CREATED_AT TIMESTAMP)";

fn bq_literal(value: &str) -> String {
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

fn bq_opt(value: Option<&str>) -> String {
    value.map(bq_literal).unwrap_or_else(|| "NULL".into())
}

fn bq_opt_i64(value: Option<i64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "NULL".into())
}

const AUDIT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID STRING NOT NULL, WORKSPACE_ID STRING, SYNC_ID STRING, SYNC_NAME STRING, \
    STARTED_AT TIMESTAMP, FINISHED_AT TIMESTAMP, STATUS STRING, \
    ROWS_READ INT64, ROWS_INSERTED INT64, ROWS_UPDATED INT64, ROWS_DELETED INT64, \
    ROWS_CLEARED INT64, ROWS_SKIPPED INT64, ROWS_FAILED INT64, ERROR STRING)";
const AUDIT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID STRING, SYNC_ID STRING, RECORD_KEY STRING, ACTION STRING, DESTINATION_OBJECT STRING, \
    DESTINATION_RECORD_ID STRING, CHANGED_FIELDS STRING, FIELDS STRING, MAPPING STRING, ROW_HASH STRING, \
    ERROR STRING, OCCURRED_AT TIMESTAMP)";
const AUDIT_HISTORY_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    SYNC_ID STRING, RECORD_KEY STRING, DESTINATION_OBJECT STRING, CAPTURED_AT TIMESTAMP, \
    RUN_ID STRING, ACTION STRING, FIELDS STRING, CHANGED_FIELDS STRING, MAPPING STRING, ROW_HASH STRING)";

fn opt_literal(value: Option<&str>) -> String {
    value.map(sql_literal).unwrap_or_else(|| "NULL".into())
}

fn payload_error(payload: &Value) -> String {
    payload
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| payload.get("error").and_then(Value::as_str))
        .unwrap_or("unknown error")
        .to_string()
}

fn collect_page(payload: &Value, result: &mut SqlResult) -> Result<(), ConnectorError> {
    if result.columns.is_empty() {
        if let Some(fields) = payload.pointer("/schema/fields").and_then(Value::as_array) {
            result.columns = fields
                .iter()
                .filter_map(|f| f.get("name").and_then(Value::as_str).map(str::to_string))
                .collect();
        }
    }
    if let Some(rows) = payload.get("rows").and_then(Value::as_array) {
        for row in rows {
            let cells: Vec<Value> = row
                .get("f")
                .and_then(Value::as_array)
                .map(|fields| {
                    fields
                        .iter()
                        .map(|cell| cell.get("v").cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .unwrap_or_default();
            result.rows.push(cells);
        }
    }
    Ok(())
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
impl Source for BigQuerySource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (_, dataset, table_name) = self.table_parts(table)?;
        if !valid_identifier(key_column) {
            return Err(ConnectorError::new(format!(
                "invalid BigQuery column name '{key_column}'"
            )));
        }
        let mut projections = vec![format!("`{key_column}` AS `__key`")];
        for (i, column) in model_columns.iter().enumerate() {
            if !valid_identifier(column) {
                return Err(ConnectorError::new(format!(
                    "invalid BigQuery column name '{column}'"
                )));
            }
            projections.push(format!("`{column}` AS `c{i}`"));
        }
        let sql = format!(
            "SELECT {} FROM {}",
            projections.join(", "),
            self.qualified(&dataset, &table_name)
        );
        let result = self.execute(&sql).await?;
        let mut rows = Vec::with_capacity(result.rows.len());
        for row in result.rows {
            let key_value = row.first().cloned().unwrap_or(Value::Null);
            let key = super::key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "BigQuery row has a NULL or unsupported key in column '{key_column}'"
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
        let (_, dataset, table_name) = self.table_parts(table)?;
        let sql = format!(
            "SELECT column_name AS name, data_type AS type FROM {}.INFORMATION_SCHEMA.COLUMNS \
             WHERE table_name = {} ORDER BY ordinal_position",
            self.qualified(&dataset, "INFORMATION_SCHEMA.COLUMNS"),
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

    fn config() -> BigQueryConfig {
        BigQueryConfig {
            project_id: "my-project".into(),
            dataset: "analytics".into(),
            client_email: "svc@my-project.iam.gserviceaccount.com".into(),
            private_key_pem: "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----".into(),
            base_url: None,
            token_url: None,
        }
    }

    #[test]
    fn config_validation_and_loopback_policy() {
        let cfg = config();
        assert!(cfg.validate_with(false).is_ok());
        let mut loopback = config();
        loopback.base_url = Some("http://127.0.0.1:9999".into());
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        loopback.base_url = Some("https://evil.example".into());
        assert!(loopback.validate_with(true).is_err());
        loopback.base_url = Some("http://127.0.0.1:80@evil.example".into());
        assert!(loopback.validate_with(true).is_err());
        let mut bad = config();
        bad.project_id = "bad project".into();
        assert!(bad.validate_with(false).is_err());
        bad = config();
        bad.dataset = "data set; DROP".into();
        assert!(bad.validate_with(false).is_err());
        bad = config();
        bad.private_key_pem = "not a key".into();
        assert!(bad.validate_with(false).is_err());
    }

    #[test]
    fn debug_redacts_private_key() {
        let debug = format!("{:?}", config());
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("BEGIN PRIVATE KEY"));
    }

    #[test]
    fn table_parts_support_qualified_names() {
        let cfg = config();
        let source = BigQuerySource {
            project_id: cfg.project_id.clone(),
            dataset: cfg.dataset.clone(),
            client_email: cfg.client_email.clone(),
            base_url: cfg.effective_base_url(),
            token_url: cfg.effective_token_url(),
            encoding_key: EncodingKey::from_secret(b"test"),
            token: std::sync::Arc::new(Mutex::new(None)),
            http: reqwest::Client::new(),
        };
        assert_eq!(
            source.table_parts("accounts").unwrap(),
            ("my-project".into(), "analytics".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("mart.accounts").unwrap(),
            ("my-project".into(), "mart".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("my-project.analytics.accounts").unwrap(),
            ("my-project".into(), "analytics".into(), "accounts".into())
        );
        assert!(source
            .table_parts("other-project.analytics.accounts")
            .is_err());
        assert!(source.table_parts("accounts; DROP TABLE x").is_err());
    }
}

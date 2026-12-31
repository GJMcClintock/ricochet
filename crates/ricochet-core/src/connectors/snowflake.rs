use super::{AuditRecord, AuditRun, ColumnInfo, ConnectorError, Source, SourceRow};
use crate::models::valid_table_name;
use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
use rsa::RsaPrivateKey;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnowflakeConfig {
    /// Account identifier (org-account) or, for self-hosted tests, an http(s) base URL.
    pub account: String,
    pub user: String,
    pub private_key_pem: String,
    pub warehouse: String,
    pub database: String,
    pub schema: String,
    #[serde(default)]
    pub role: Option<String>,
}

impl SnowflakeConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(crate::connectors::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        for (label, value) in [
            ("account", &self.account),
            ("user", &self.user),
            ("private_key_pem", &self.private_key_pem),
            ("warehouse", &self.warehouse),
            ("database", &self.database),
            ("schema", &self.schema),
        ] {
            if value.trim().is_empty() {
                return Err(format!("Snowflake config: {label} is required"));
            }
        }
        if !self.private_key_pem.contains("PRIVATE KEY") {
            return Err(
                "Snowflake config: private_key_pem must be a PEM-encoded RSA private key".into(),
            );
        }
        // The account is interpolated into the SQL API hostname. Accept only an account
        // identifier (org-account) or a loopback URL for connector tests; never arbitrary hosts.
        let account = self.account.trim();
        // Parse the loopback URL instead of prefix-matching it: "http://127.0.0.1:80@evil.com"
        // starts with a loopback-looking string but its real host is evil.com.
        let loopback_url = allow_loopback
            && url::Url::parse(account).is_ok_and(|parsed| {
                let host = parsed.host_str().unwrap_or("");
                let loopback_host = host == "127.0.0.1" || host == "localhost";
                let scheme_ok = parsed.scheme() == "http" || parsed.scheme() == "https";
                let path_ok = parsed.path().is_empty() || parsed.path() == "/";
                loopback_host
                    && scheme_ok
                    && path_ok
                    && parsed.port().is_some()
                    && parsed.username().is_empty()
                    && parsed.password().is_none()
                    && parsed.query().is_none()
                    && parsed.fragment().is_none()
            });
        let account_ident = !account.is_empty()
            && account
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric())
            && account
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
        if !(loopback_url || account_ident) {
            return Err(
                "Snowflake config: account must be an account identifier like org-account".into(),
            );
        }
        for (label, value) in [("database", &self.database), ("schema", &self.schema)] {
            if !crate::models::valid_identifier(value.trim()) {
                return Err(format!(
                    "Snowflake config: {label} must be a simple identifier (letters, digits, _, $)"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
struct Binding {
    #[serde(rename = "type")]
    kind: &'static str,
    value: Value,
}

#[derive(Debug, Clone)]
pub struct SqlResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

#[derive(Clone)]
pub struct SnowflakeSource {
    base_url: String,
    account_ident: String,
    user: String,
    warehouse: String,
    database: String,
    schema: String,
    role: Option<String>,
    encoding_key: EncodingKey,
    fingerprint: String,
    http: reqwest::Client,
}

impl SnowflakeSource {
    pub fn new(cfg: SnowflakeConfig, http: reqwest::Client) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        let private = RsaPrivateKey::from_pkcs8_pem(&cfg.private_key_pem)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&cfg.private_key_pem))
            .map_err(|e| {
                ConnectorError::new(format!("Snowflake private key could not be parsed: {e}"))
            })?;
        let public_der = private.to_public_key().to_public_key_der().map_err(|e| {
            ConnectorError::new(format!("Snowflake public key could not be derived: {e}"))
        })?;
        let fingerprint = URL_SAFE_NO_PAD.encode(Sha256::digest(public_der.as_bytes()));
        let encoding_key =
            EncodingKey::from_rsa_pem(cfg.private_key_pem.as_bytes()).map_err(|e| {
                ConnectorError::new(format!(
                    "Snowflake private key is not usable for RS256: {e}"
                ))
            })?;
        let (base_url, account_ident) =
            if cfg.account.starts_with("http://") || cfg.account.starts_with("https://") {
                (
                    cfg.account.trim_end_matches('/').to_string(),
                    "TEST-ACCOUNT".to_string(),
                )
            } else {
                let ident = cfg.account.trim().to_ascii_uppercase().replace('.', "-");
                (
                    format!(
                        "https://{}.snowflakecomputing.com",
                        cfg.account.trim().to_ascii_lowercase()
                    ),
                    ident,
                )
            };
        Ok(Self {
            base_url,
            account_ident,
            user: cfg.user.trim().to_ascii_uppercase(),
            warehouse: cfg.warehouse,
            database: cfg.database,
            schema: cfg.schema,
            role: cfg.role.filter(|r| !r.trim().is_empty()),
            encoding_key,
            fingerprint,
            http,
        })
    }

    fn jwt(&self) -> Result<String, ConnectorError> {
        let now = chrono::Utc::now().timestamp();
        let iss = format!(
            "{}.{}.SHA256:{}",
            self.account_ident, self.user, self.fingerprint
        );
        let claims = json!({
            "iss": iss,
            "sub": format!("{}.{}", self.account_ident, self.user),
            "iat": now,
            "exp": now + 300,
        });
        encode(&Header::new(Algorithm::RS256), &claims, &self.encoding_key)
            .map_err(|e| ConnectorError::new(format!("failed to sign Snowflake JWT: {e}")))
    }

    async fn execute(
        &self,
        sql: &str,
        bindings: Vec<Binding>,
    ) -> Result<SqlResult, ConnectorError> {
        let jwt = self.jwt()?;
        let mut body = json!({
            "statement": sql,
            "timeout": 60,
            "database": self.database,
            "schema": self.schema,
            "warehouse": self.warehouse,
        });
        if let Some(role) = &self.role {
            body["role"] = json!(role);
        }
        if !bindings.is_empty() {
            body["bindings"] = json!(bindings);
        }
        let url = format!("{}/api/v2/statements?async=false", self.base_url);
        let response = self
            .http
            .post(&url)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
            .header("Accept", "application/json")
            .header("User-Agent", "ricochet/0.1")
            .json(&body)
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Snowflake request failed: {e}")))?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|e| {
            ConnectorError::new(format!("Snowflake returned non-JSON ({status}): {e}"))
        })?;
        if status.is_success() {
            if status.as_u16() == 202 {
                let handle = payload
                    .get("statementHandle")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        ConnectorError::new("Snowflake async response had no statementHandle")
                    })?
                    .to_string();
                return self.poll_statement(&jwt, &handle).await;
            }
            return self.collect_result(payload).await;
        }
        Err(ConnectorError::new(format!(
            "Snowflake SQL error ({status}): {}",
            snowflake_error(&payload)
        )))
    }

    async fn poll_statement(&self, jwt: &str, handle: &str) -> Result<SqlResult, ConnectorError> {
        let url = format!("{}/api/v2/statements/{handle}", self.base_url);
        for _ in 0..360 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let response = self
                .http
                .get(&url)
                .header("Authorization", format!("Bearer {jwt}"))
                .header("Accept", "application/json")
                .header("User-Agent", "ricochet/0.1")
                .send()
                .await
                .map_err(|e| ConnectorError::new(format!("Snowflake poll failed: {e}")))?;
            let status = response.status();
            let payload: Value = response.json().await.map_err(|e| {
                ConnectorError::new(format!("Snowflake poll returned non-JSON ({status}): {e}"))
            })?;
            if status.as_u16() == 202 {
                continue;
            }
            if status.is_success() {
                return self.collect_result(payload).await;
            }
            return Err(ConnectorError::new(format!(
                "Snowflake statement failed ({status}): {}",
                snowflake_error(&payload)
            )));
        }
        Err(ConnectorError::new(
            "Snowflake statement timed out waiting for completion",
        ))
    }

    /// SQL API returns at most one partition in the POST response; fetch the rest if present.
    async fn collect_result(&self, first: Value) -> Result<SqlResult, ConnectorError> {
        let columns: Vec<String> = first
            .pointer("/resultSetMetaData/rowType")
            .and_then(Value::as_array)
            .map(|cols| {
                cols.iter()
                    .filter_map(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let total = first
            .pointer("/resultSetMetaData/partitionInfo/total")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        let mut rows: Vec<Vec<Value>> = first
            .get("data")
            .and_then(Value::as_array)
            .map(|data| {
                data.iter()
                    .map(|row| row.as_array().cloned().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default();
        if total > 1 {
            let jwt = self.jwt()?;
            let handle = first
                .get("statementHandle")
                .and_then(Value::as_str)
                .unwrap_or_default();
            for partition in 1..total {
                let url = format!(
                    "{}/api/v2/statements/{handle}?partition={partition}",
                    self.base_url
                );
                let response = self
                    .http
                    .get(&url)
                    .header("Authorization", format!("Bearer {jwt}"))
                    .header("Accept", "application/json")
                    .header("User-Agent", "ricochet/0.1")
                    .send()
                    .await
                    .map_err(|e| {
                        ConnectorError::new(format!("Snowflake partition fetch failed: {e}"))
                    })?;
                let status = response.status();
                let payload: Value = response.json().await.map_err(|e| {
                    ConnectorError::new(format!(
                        "Snowflake partition returned non-JSON ({status}): {e}"
                    ))
                })?;
                if !status.is_success() {
                    return Err(ConnectorError::new(format!(
                        "Snowflake partition {partition} failed: {}",
                        snowflake_error(&payload)
                    )));
                }
                if let Some(data) = payload.get("data").and_then(Value::as_array) {
                    rows.extend(
                        data.iter()
                            .map(|row| row.as_array().cloned().unwrap_or_default()),
                    );
                }
            }
        }
        Ok(SqlResult { columns, rows })
    }

    fn table_parts(&self, table: &str) -> Result<(String, String, String), ConnectorError> {
        if !valid_table_name(table) {
            return Err(ConnectorError::new(format!(
                "invalid Snowflake table name '{table}'"
            )));
        }
        let parts: Vec<&str> = table.split('.').collect();
        Ok(match parts.as_slice() {
            [t] => (self.database.clone(), self.schema.clone(), (*t).to_string()),
            [s, t] => (self.database.clone(), (*s).to_string(), (*t).to_string()),
            [d, s, t] => ((*d).to_string(), (*s).to_string(), (*t).to_string()),
            _ => unreachable!(),
        })
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let result = self.execute(sql, Vec::new()).await?;
        Ok(result
            .rows
            .into_iter()
            .map(|row| {
                let mut map = Map::new();
                for (i, column) in result.columns.iter().enumerate() {
                    map.insert(column.clone(), row.get(i).cloned().unwrap_or(Value::Null));
                }
                map
            })
            .collect())
    }

    /// Create and populate the three Snowflake audit tables. Called after every logged run; DDL is
    /// idempotent. Failures are returned to the engine as a non-fatal logging warning.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        for ddl in AUDIT_DDL {
            self.execute(ddl, Vec::new()).await?;
        }

        let finished = run.finished_at.unwrap_or(run.started_at);
        let run_bindings = vec![
            Binding::text(run.run_id.to_string()),
            Binding::text(run.workspace_id.to_string()),
            Binding::text(run.sync_id.to_string()),
            Binding::text(run.sync_name.clone()),
            Binding::text(run.started_at.to_rfc3339()),
            Binding::text(finished.to_rfc3339()),
            Binding::text(run.status.clone()),
            Binding::fixed(run.rows_read),
            Binding::fixed(run.rows_inserted),
            Binding::fixed(run.rows_updated),
            Binding::fixed(run.rows_deleted),
            Binding::fixed(run.rows_cleared),
            Binding::fixed(run.rows_skipped),
            Binding::fixed(run.rows_failed),
            run.error
                .as_ref()
                .map(|e| Binding::text(e.clone()))
                .unwrap_or_else(Binding::null_text),
        ];
        let sql = "INSERT INTO RICOCHET_SYNC_RUNS (RUN_ID, WORKSPACE_ID, SYNC_ID, SYNC_NAME, STARTED_AT, FINISHED_AT, STATUS, \
                   ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR) \
                   SELECT ?, ?, ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?), ?, ?, ?, ?, ?, ?, ?, ?, ?";
        self.execute(sql, run_bindings).await?;

        for chunk in records.chunks(50) {
            let mut log_bindings = Vec::with_capacity(chunk.len() * 12);
            let mut history_bindings = Vec::with_capacity(chunk.len() * 10);
            let mut log_rows = Vec::with_capacity(chunk.len());
            let mut history_rows = Vec::with_capacity(chunk.len());
            for record in chunk {
                log_bindings.extend([
                    Binding::text(record.run_id.to_string()),
                    Binding::text(record.sync_id.to_string()),
                    Binding::text(record.record_key.clone()),
                    Binding::text(record.action.clone()),
                    Binding::text(record.destination_object.clone()),
                    record
                        .destination_record_id
                        .clone()
                        .map(Binding::text)
                        .unwrap_or_else(Binding::null_text),
                    Binding::text(record.changed_fields.to_string()),
                    record
                        .fields
                        .as_ref()
                        .map(|f| Binding::text(f.to_string()))
                        .unwrap_or_else(Binding::null_text),
                    Binding::text(record.lineage.to_string()),
                    record
                        .row_hash
                        .clone()
                        .map(Binding::text)
                        .unwrap_or_else(Binding::null_text),
                    record
                        .error
                        .clone()
                        .map(Binding::text)
                        .unwrap_or_else(Binding::null_text),
                    Binding::text(record.occurred_at.to_rfc3339()),
                ]);
                log_rows.push("(?, ?, ?, ?, ?, ?, PARSE_JSON(?), PARSE_JSON(?), PARSE_JSON(?), ?, ?, TO_TIMESTAMP_TZ(?))");

                if record.error.is_none() {
                    history_bindings.extend([
                        Binding::text(record.sync_id.to_string()),
                        Binding::text(record.record_key.clone()),
                        Binding::text(record.destination_object.clone()),
                        Binding::text(record.occurred_at.to_rfc3339()),
                        Binding::text(record.run_id.to_string()),
                        Binding::text(record.action.clone()),
                        Binding::text(
                            record
                                .fields
                                .as_ref()
                                .map(|f| f.to_string())
                                .unwrap_or_else(|| "null".into()),
                        ),
                        Binding::text(record.changed_fields.to_string()),
                        Binding::text(record.lineage.to_string()),
                        record
                            .row_hash
                            .clone()
                            .map(Binding::text)
                            .unwrap_or_else(Binding::null_text),
                    ]);
                    history_rows.push("(?, ?, ?, TO_TIMESTAMP_TZ(?), ?, ?, PARSE_JSON(?), PARSE_JSON(?), PARSE_JSON(?), ?)");
                }
            }
            let sql = format!(
                "INSERT INTO RICOCHET_RECORD_LOGS (RUN_ID, SYNC_ID, RECORD_KEY, ACTION, DESTINATION_OBJECT, DESTINATION_RECORD_ID, \
                 CHANGED_FIELDS, FIELDS, MAPPING, ROW_HASH, ERROR, OCCURRED_AT) SELECT * FROM VALUES {}",
                log_rows.join(", ")
            );
            self.execute(&sql, log_bindings).await?;
            if !history_rows.is_empty() {
                let sql = format!(
                    "INSERT INTO RICOCHET_RECORD_HISTORY (SYNC_ID, RECORD_KEY, DESTINATION_OBJECT, CAPTURED_AT, RUN_ID, ACTION, \
                     FIELDS, CHANGED_FIELDS, MAPPING, ROW_HASH) SELECT * FROM VALUES {}",
                    history_rows.join(", ")
                );
                self.execute(&sql, history_bindings).await?;
            }
        }
        Ok(())
    }

    fn qualified(&self, table: &str) -> String {
        format!("{}.{}.{}", self.database, self.schema, table)
    }

    /// Create and populate the three Snowflake dbt stats tables in the configured schema.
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
            self.execute(&ddl.replace("{table}", &self.qualified(table)), Vec::new())
                .await?;
        }
        let run = &stats.run;
        let sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, PROJECT_NAME, STATUS, EXIT_CODE, DURATION_MS, \
             RUN_DURATION_MS, NODE_COUNT, FAILED_NODES, CREATED_AT) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, TO_TIMESTAMP_TZ(?)",
            self.qualified("RICOCHET_DBT_RUNS")
        );
        self.execute(
            &sql,
            vec![
                Binding::text(run.job_id.clone()),
                Binding::text(run.workspace_id.clone()),
                run.project_name
                    .clone()
                    .map(Binding::text)
                    .unwrap_or_else(Binding::null_text),
                Binding::text(run.status.clone()),
                Binding::fixed_opt_i64(run.exit_code),
                Binding::fixed_i64(run.duration_ms),
                Binding::fixed_i64(run.run_duration_ms),
                Binding::fixed_i64(run.node_count),
                Binding::fixed_i64(run.failed_nodes),
                Binding::text(run.created_at.to_rfc3339()),
            ],
        )
        .await?;
        let node_sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, NODE_ID, STATUS, RUNTIME_SECONDS, THREAD, \
             ROWS_AFFECTED, ERROR, CREATED_AT) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, TO_TIMESTAMP_TZ(?)",
            self.qualified("RICOCHET_DBT_NODE_RUNS")
        );
        for node in &stats.nodes {
            self.execute(
                &node_sql,
                vec![
                    Binding::text(node.job_id.clone()),
                    Binding::text(node.workspace_id.clone()),
                    Binding::text(node.node_id.clone()),
                    Binding::text(node.status.clone()),
                    Binding::real(node.runtime_seconds),
                    node.thread
                        .clone()
                        .map(Binding::text)
                        .unwrap_or_else(Binding::null_text),
                    Binding::fixed_opt_i64(node.rows_affected),
                    node.error
                        .clone()
                        .map(Binding::text)
                        .unwrap_or_else(Binding::null_text),
                    Binding::text(node.created_at.to_rfc3339()),
                ],
            )
            .await?;
        }
        let log_sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, STREAM, CONTENT, CREATED_AT) \
             SELECT ?, ?, ?, ?, TO_TIMESTAMP_TZ(?)",
            self.qualified("RICOCHET_DBT_LOGS")
        );
        for log in &stats.logs {
            self.execute(
                &log_sql,
                vec![
                    Binding::text(log.job_id.clone()),
                    Binding::text(log.workspace_id.clone()),
                    Binding::text(log.stream),
                    Binding::text(log.content.clone()),
                    Binding::text(log.created_at.to_rfc3339()),
                ],
            )
            .await?;
        }
        Ok(())
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, PROJECT_NAME VARCHAR, STATUS VARCHAR, \
    EXIT_CODE NUMBER, DURATION_MS NUMBER, RUN_DURATION_MS NUMBER, NODE_COUNT NUMBER, \
    FAILED_NODES NUMBER, CREATED_AT TIMESTAMP_TZ)";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, NODE_ID VARCHAR, STATUS VARCHAR, \
    RUNTIME_SECONDS FLOAT, THREAD VARCHAR, ROWS_AFFECTED NUMBER, ERROR VARCHAR, \
    CREATED_AT TIMESTAMP_TZ)";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, STREAM VARCHAR, CONTENT VARCHAR, \
    CREATED_AT TIMESTAMP_TZ)";

const AUDIT_DDL: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS RICOCHET_SYNC_RUNS (\
        RUN_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, SYNC_ID VARCHAR, SYNC_NAME VARCHAR, \
        STARTED_AT TIMESTAMP_TZ, FINISHED_AT TIMESTAMP_TZ, STATUS VARCHAR, \
        ROWS_READ NUMBER, ROWS_INSERTED NUMBER, ROWS_UPDATED NUMBER, ROWS_DELETED NUMBER, \
        ROWS_CLEARED NUMBER, ROWS_SKIPPED NUMBER, ROWS_FAILED NUMBER, ERROR VARCHAR)",
    "CREATE TABLE IF NOT EXISTS RICOCHET_RECORD_LOGS (\
        RUN_ID VARCHAR, SYNC_ID VARCHAR, RECORD_KEY VARCHAR, ACTION VARCHAR, DESTINATION_OBJECT VARCHAR, \
        DESTINATION_RECORD_ID VARCHAR, CHANGED_FIELDS VARIANT, FIELDS VARIANT, MAPPING VARIANT, ROW_HASH VARCHAR, \
        ERROR VARCHAR, OCCURRED_AT TIMESTAMP_TZ)",
    "CREATE TABLE IF NOT EXISTS RICOCHET_RECORD_HISTORY (\
        SYNC_ID VARCHAR, RECORD_KEY VARCHAR, DESTINATION_OBJECT VARCHAR, CAPTURED_AT TIMESTAMP_TZ, \
        RUN_ID VARCHAR, ACTION VARCHAR, FIELDS VARIANT, CHANGED_FIELDS VARIANT, MAPPING VARIANT, ROW_HASH VARCHAR)",
];

impl Binding {
    fn text(value: impl Into<String>) -> Self {
        Self {
            kind: "TEXT",
            value: Value::String(value.into()),
        }
    }
    fn fixed(value: i32) -> Self {
        Self::fixed_i64(i64::from(value))
    }
    fn fixed_i64(value: i64) -> Self {
        // SQL API bindings represent all values as strings, even FIXED numbers.
        Self {
            kind: "FIXED",
            value: Value::String(value.to_string()),
        }
    }
    fn fixed_opt_i64(value: Option<i64>) -> Self {
        match value {
            Some(value) => Self::fixed_i64(value),
            None => Self {
                kind: "FIXED",
                value: Value::Null,
            },
        }
    }
    fn real(value: f64) -> Self {
        Self {
            kind: "REAL",
            value: Value::String(value.to_string()),
        }
    }
    fn null_text() -> Self {
        Self {
            kind: "TEXT",
            value: Value::Null,
        }
    }
}

fn snowflake_error(payload: &Value) -> String {
    let message = payload
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    let code = payload.get("code").and_then(Value::as_str).unwrap_or("");
    if code.is_empty() {
        message.to_string()
    } else {
        format!("{message} (code {code})")
    }
}

#[async_trait]
impl Source for SnowflakeSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (_, _, _) = self.table_parts(table)?;
        let mut projections = vec![format!("{key_column} AS \"__key\"")];
        for (i, column) in model_columns.iter().enumerate() {
            projections.push(format!("{column} AS \"c{i}\""));
        }
        let sql = format!("SELECT {} FROM {}", projections.join(", "), table);
        let result = self.execute(&sql, Vec::new()).await?;
        let mut rows = Vec::with_capacity(result.rows.len());
        for row in result.rows {
            let key_value = row.first().cloned().unwrap_or(Value::Null);
            let key = key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "Snowflake row has a NULL or unsupported key in column '{key_column}'"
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
        let (database, schema, table_name) = self.table_parts(table)?;
        let sql = format!(
            "SELECT COLUMN_NAME AS \"name\", DATA_TYPE AS \"type\" FROM {database}.INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = UPPER(?) AND TABLE_NAME = UPPER(?) ORDER BY ORDINAL_POSITION"
        );
        let result = self
            .execute(&sql, vec![Binding::text(schema), Binding::text(table_name)])
            .await?;
        Ok(result
            .rows
            .iter()
            .map(|row| ColumnInfo {
                name: cell_string(row.first()).unwrap_or_default(),
                data_type: cell_string(row.get(1)).unwrap_or_else(|| "TEXT".into()),
            })
            .collect())
    }
}

fn key_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        other => Some(other.to_string()),
    }
}

/// Non-key cells become strings (or stay null) so downstream destinations get predictable CSV/text
/// values regardless of Snowflake column types.
fn normalize_cell(value: Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(s) => Value::String(s),
        Value::Number(n) => Value::String(n.to_string()),
        Value::Bool(b) => Value::String(b.to_string()),
        other => Value::String(other.to_string()),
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

    #[test]
    fn config_requires_key_and_fields() {
        let cfg = SnowflakeConfig {
            account: "org-account".into(),
            user: "loader".into(),
            private_key_pem: "not a key".into(),
            warehouse: "wh".into(),
            database: "db".into(),
            schema: "raw".into(),
            role: None,
        };
        assert!(cfg.validate().is_err());

        let mut valid = SnowflakeConfig {
            account: "org-account".into(),
            user: "loader".into(),
            private_key_pem: "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----".into(),
            warehouse: "wh".into(),
            database: "db".into(),
            schema: "raw".into(),
            role: None,
        };
        assert!(valid.validate_with(false).is_ok());
        valid.account = "http://127.0.0.1:9999".into();
        assert!(
            valid.validate_with(false).is_err(),
            "loopback is off by default"
        );
        assert!(
            valid.validate_with(true).is_ok(),
            "loopback is opt-in for connector tests"
        );
        valid.account = "https://evil.example".into();
        assert!(
            valid.validate_with(true).is_err(),
            "non-loopback account URLs must be rejected even in test mode"
        );
        // Prefix-looking userinfo must not smuggle a non-loopback host through validation.
        for bypass in [
            "http://127.0.0.1:80@evil.example",
            "http://localhost:80@evil.example",
            "http://127.0.0.1:80/other",
            "http://127.0.0.1.evil.example:80",
        ] {
            valid.account = bypass.into();
            assert!(
                valid.validate_with(true).is_err(),
                "SSRF bypass must be rejected: {bypass}"
            );
        }
        valid.account = "org-account".into();
        valid.database = "db; DROP TABLE x".into();
        assert!(valid.validate().is_err());
    }

    #[test]
    fn cells_are_normalized_for_destinations() {
        assert_eq!(normalize_cell(json!("hello")), json!("hello"));
        assert_eq!(normalize_cell(json!(12.5)), json!("12.5"));
        assert_eq!(normalize_cell(Value::Null), Value::Null);
    }
}

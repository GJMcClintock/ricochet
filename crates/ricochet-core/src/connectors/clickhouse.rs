use super::{
    is_forbidden_host, is_loopback_host, normalize_cell, sql_literal, valid_host, AuditRecord,
    AuditRun, ColumnInfo, ConnectorError, Source, SourceRow,
};
use crate::models::{valid_identifier, valid_table_name};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Clone, Serialize, Deserialize)]
pub struct ClickHouseConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub database: String,
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_secure")]
    pub secure: bool,
}

fn default_port() -> u16 {
    8123
}

fn default_secure() -> bool {
    true
}

impl std::fmt::Debug for ClickHouseConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("secure", &self.secure)
            .finish()
    }
}

impl ClickHouseConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(super::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        for (label, value) in [
            ("host", &self.host),
            ("database", &self.database),
            ("user", &self.user),
        ] {
            if value.trim().is_empty() {
                return Err(format!("ClickHouse config: {label} is required"));
            }
        }
        let host = self.host.trim();
        if !valid_host(host) {
            return Err(
                "ClickHouse config: host must be a hostname or IP address without scheme, path, port, or userinfo"
                    .into(),
            );
        }
        if is_forbidden_host(host) {
            return Err(
                "ClickHouse config: host must not be an unspecified, link-local, or metadata address"
                    .into(),
            );
        }
        if is_loopback_host(host) && !allow_loopback {
            return Err(
                "ClickHouse config: loopback hosts are disabled (set RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true only for local connector tests)"
                    .into(),
            );
        }
        if self.port == 0 {
            return Err("ClickHouse config: port must be between 1 and 65535".into());
        }
        if !valid_identifier(self.database.trim()) {
            return Err(
                "ClickHouse config: database must be a simple identifier (letters, digits, _, $)"
                    .into(),
            );
        }
        if self.user.trim().len() > 255
            || self
                .user
                .trim()
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err("ClickHouse config: user contains invalid characters".into());
        }
        Ok(())
    }

    fn base_url(&self) -> String {
        let host = self.host.trim();
        let host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        let scheme = if self.secure { "https" } else { "http" };
        format!("{scheme}://{host}:{}", self.port)
    }
}

#[derive(Clone)]
pub struct ClickHouseSource {
    base_url: String,
    database: String,
    user: String,
    password: String,
    http: reqwest::Client,
}

impl ClickHouseSource {
    pub fn new(cfg: ClickHouseConfig, http: reqwest::Client) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        Ok(Self {
            base_url: cfg.base_url(),
            database: cfg.database.trim().to_string(),
            user: cfg.user.trim().to_string(),
            password: cfg.password,
            http,
        })
    }

    async fn send(
        &self,
        sql: &str,
        query_param: Option<&str>,
        body: Option<&str>,
    ) -> Result<String, ConnectorError> {
        let url = format!("{}/", self.base_url);
        let mut form: Vec<(&str, &str)> = vec![("database", self.database.as_str())];
        if let Some(query) = query_param {
            form.push(("query", query));
        }
        let response = self
            .http
            .post(&url)
            .query(&form)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .header("User-Agent", "ricochet/0.1")
            .body(body.unwrap_or(sql).to_string())
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("ClickHouse request failed: {e}")))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "ClickHouse SQL error ({status}): {}",
                text.chars().take(500).collect::<String>()
            )));
        }
        Ok(text)
    }

    async fn execute(&self, sql: &str) -> Result<String, ConnectorError> {
        self.send(sql, None, None).await
    }

    async fn insert_json_each_row(
        &self,
        table: &str,
        columns: &[&str],
        rows: &[Value],
    ) -> Result<(), ConnectorError> {
        if rows.is_empty() {
            return Ok(());
        }
        let query = format!(
            "INSERT INTO {} ({}) FORMAT JSONEachRow",
            self.qualified(&self.database, table),
            columns.join(", ")
        );
        let mut body = String::new();
        for row in rows {
            body.push_str(&row.to_string());
            body.push('\n');
        }
        self.send("", Some(&query), Some(&body)).await?;
        Ok(())
    }

    fn qualified(&self, database: &str, table: &str) -> String {
        format!("\"{}\".\"{}\"", database, table)
    }

    fn table_parts(&self, table: &str) -> Result<(String, String), ConnectorError> {
        if !valid_table_name(table) {
            return Err(ConnectorError::new(format!(
                "invalid ClickHouse table name '{table}'"
            )));
        }
        let parts: Vec<&str> = table.split('.').collect();
        Ok(match parts.as_slice() {
            [t] => (self.database.clone(), (*t).to_string()),
            [d, t] => ((*d).to_string(), (*t).to_string()),
            _ => {
                return Err(ConnectorError::new(format!(
                    "ClickHouse table '{table}' must be table or database.table"
                )))
            }
        })
    }

    async fn query_json_rows(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let trimmed = sql.trim().trim_end_matches(';');
        let has_format = trimmed.to_ascii_uppercase().contains(" FORMAT ");
        let full = if has_format {
            trimmed.to_string()
        } else {
            format!("{trimmed} FORMAT JSON")
        };
        let text = self.execute(&full).await?;
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let payload: Value = serde_json::from_str(&text).map_err(|e| {
            ConnectorError::new(format!("ClickHouse returned invalid JSON row data: {e}"))
        })?;
        let data = payload
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(data
            .into_iter()
            .filter_map(|row| row.as_object().cloned())
            .collect())
    }

    /// Create and populate the three ClickHouse audit tables in the configured database.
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
            let sql = ddl.replace("{table}", &self.qualified(&self.database, table));
            self.execute(&sql).await?;
        }
        let finished = run.finished_at.unwrap_or(run.started_at);
        let run_row = json!({
            "RUN_ID": run.run_id.to_string(),
            "WORKSPACE_ID": run.workspace_id.to_string(),
            "SYNC_ID": run.sync_id.to_string(),
            "SYNC_NAME": run.sync_name,
            "STARTED_AT": run.started_at.to_rfc3339(),
            "FINISHED_AT": finished.to_rfc3339(),
            "STATUS": run.status,
            "ROWS_READ": run.rows_read,
            "ROWS_INSERTED": run.rows_inserted,
            "ROWS_UPDATED": run.rows_updated,
            "ROWS_DELETED": run.rows_deleted,
            "ROWS_CLEARED": run.rows_cleared,
            "ROWS_SKIPPED": run.rows_skipped,
            "ROWS_FAILED": run.rows_failed,
            "ERROR": run.error,
        });
        self.insert_json_each_row(
            "RICOCHET_SYNC_RUNS",
            &[
                "RUN_ID",
                "WORKSPACE_ID",
                "SYNC_ID",
                "SYNC_NAME",
                "STARTED_AT",
                "FINISHED_AT",
                "STATUS",
                "ROWS_READ",
                "ROWS_INSERTED",
                "ROWS_UPDATED",
                "ROWS_DELETED",
                "ROWS_CLEARED",
                "ROWS_SKIPPED",
                "ROWS_FAILED",
                "ERROR",
            ],
            &[run_row],
        )
        .await?;

        let log_rows: Vec<Value> = records
            .iter()
            .map(|record| {
                json!({
                    "RUN_ID": record.run_id.to_string(),
                    "SYNC_ID": record.sync_id.to_string(),
                    "RECORD_KEY": record.record_key,
                    "ACTION": record.action,
                    "DESTINATION_OBJECT": record.destination_object,
                    "DESTINATION_RECORD_ID": record.destination_record_id,
                    "CHANGED_FIELDS": record.changed_fields.to_string(),
                    "FIELDS": record.fields.as_ref().map(Value::to_string),
                    "MAPPING": record.lineage.to_string(),
                    "ROW_HASH": record.row_hash,
                    "ERROR": record.error,
                    "OCCURRED_AT": record.occurred_at.to_rfc3339(),
                })
            })
            .collect();
        self.insert_json_each_row(
            "RICOCHET_RECORD_LOGS",
            &[
                "RUN_ID",
                "SYNC_ID",
                "RECORD_KEY",
                "ACTION",
                "DESTINATION_OBJECT",
                "DESTINATION_RECORD_ID",
                "CHANGED_FIELDS",
                "FIELDS",
                "MAPPING",
                "ROW_HASH",
                "ERROR",
                "OCCURRED_AT",
            ],
            &log_rows,
        )
        .await?;

        let history_rows: Vec<Value> = records
            .iter()
            .filter(|record| record.error.is_none())
            .map(|record| {
                json!({
                    "SYNC_ID": record.sync_id.to_string(),
                    "RECORD_KEY": record.record_key,
                    "DESTINATION_OBJECT": record.destination_object,
                    "CAPTURED_AT": record.occurred_at.to_rfc3339(),
                    "RUN_ID": record.run_id.to_string(),
                    "ACTION": record.action,
                    "FIELDS": record.fields.as_ref().map(Value::to_string),
                    "CHANGED_FIELDS": record.changed_fields.to_string(),
                    "MAPPING": record.lineage.to_string(),
                    "ROW_HASH": record.row_hash,
                })
            })
            .collect();
        self.insert_json_each_row(
            "RICOCHET_RECORD_HISTORY",
            &[
                "SYNC_ID",
                "RECORD_KEY",
                "DESTINATION_OBJECT",
                "CAPTURED_AT",
                "RUN_ID",
                "ACTION",
                "FIELDS",
                "CHANGED_FIELDS",
                "MAPPING",
                "ROW_HASH",
            ],
            &history_rows,
        )
        .await?;
        Ok(())
    }

    /// Create and populate the three ClickHouse dbt stats tables in the configured database.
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
            let sql = ddl.replace("{table}", &self.qualified(&self.database, table));
            self.execute(&sql).await?;
        }
        let run = &stats.run;
        let run_row = json!({
            "JOB_ID": run.job_id,
            "WORKSPACE_ID": run.workspace_id,
            "PROJECT_NAME": run.project_name,
            "STATUS": run.status,
            "EXIT_CODE": run.exit_code,
            "DURATION_MS": run.duration_ms,
            "RUN_DURATION_MS": run.run_duration_ms,
            "NODE_COUNT": run.node_count,
            "FAILED_NODES": run.failed_nodes,
            "CREATED_AT": run.created_at.to_rfc3339(),
        });
        self.insert_json_each_row(
            "RICOCHET_DBT_RUNS",
            &[
                "JOB_ID",
                "WORKSPACE_ID",
                "PROJECT_NAME",
                "STATUS",
                "EXIT_CODE",
                "DURATION_MS",
                "RUN_DURATION_MS",
                "NODE_COUNT",
                "FAILED_NODES",
                "CREATED_AT",
            ],
            &[run_row],
        )
        .await?;

        let node_rows: Vec<Value> = stats
            .nodes
            .iter()
            .map(|node| {
                json!({
                    "JOB_ID": node.job_id,
                    "WORKSPACE_ID": node.workspace_id,
                    "NODE_ID": node.node_id,
                    "STATUS": node.status,
                    "RUNTIME_SECONDS": node.runtime_seconds,
                    "THREAD": node.thread,
                    "ROWS_AFFECTED": node.rows_affected,
                    "ERROR": node.error,
                    "CREATED_AT": node.created_at.to_rfc3339(),
                })
            })
            .collect();
        self.insert_json_each_row(
            "RICOCHET_DBT_NODE_RUNS",
            &[
                "JOB_ID",
                "WORKSPACE_ID",
                "NODE_ID",
                "STATUS",
                "RUNTIME_SECONDS",
                "THREAD",
                "ROWS_AFFECTED",
                "ERROR",
                "CREATED_AT",
            ],
            &node_rows,
        )
        .await?;

        let log_rows: Vec<Value> = stats
            .logs
            .iter()
            .map(|log| {
                json!({
                    "JOB_ID": log.job_id,
                    "WORKSPACE_ID": log.workspace_id,
                    "STREAM": log.stream,
                    "CONTENT": log.content,
                    "CREATED_AT": log.created_at.to_rfc3339(),
                })
            })
            .collect();
        for chunk in log_rows.chunks(10) {
            self.insert_json_each_row(
                "RICOCHET_DBT_LOGS",
                &["JOB_ID", "WORKSPACE_ID", "STREAM", "CONTENT", "CREATED_AT"],
                chunk,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        self.query_json_rows(sql).await
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"JOB_ID\" String, \"WORKSPACE_ID\" String, \"PROJECT_NAME\" Nullable(String), \
    \"STATUS\" String, \"EXIT_CODE\" Nullable(Int64), \"DURATION_MS\" Int64, \
    \"RUN_DURATION_MS\" Int64, \"NODE_COUNT\" Int64, \"FAILED_NODES\" Int64, \
    \"CREATED_AT\" String) ENGINE=MergeTree ORDER BY tuple()";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"JOB_ID\" String, \"WORKSPACE_ID\" String, \"NODE_ID\" String, \"STATUS\" String, \
    \"RUNTIME_SECONDS\" Float64, \"THREAD\" Nullable(String), \"ROWS_AFFECTED\" Nullable(Int64), \
    \"ERROR\" Nullable(String), \"CREATED_AT\" String) ENGINE=MergeTree ORDER BY tuple()";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"JOB_ID\" String, \"WORKSPACE_ID\" String, \"STREAM\" String, \"CONTENT\" String, \
    \"CREATED_AT\" String) ENGINE=MergeTree ORDER BY tuple()";

const AUDIT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"RUN_ID\" String NOT NULL, \"WORKSPACE_ID\" String, \"SYNC_ID\" String, \"SYNC_NAME\" String, \
    \"STARTED_AT\" String, \"FINISHED_AT\" String, \"STATUS\" String, \
    \"ROWS_READ\" Int64, \"ROWS_INSERTED\" Int64, \"ROWS_UPDATED\" Int64, \"ROWS_DELETED\" Int64, \
    \"ROWS_CLEARED\" Int64, \"ROWS_SKIPPED\" Int64, \"ROWS_FAILED\" Int64, \"ERROR\" Nullable(String)\
    ) ENGINE=MergeTree ORDER BY tuple()";
const AUDIT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"RUN_ID\" String, \"SYNC_ID\" String, \"RECORD_KEY\" String, \"ACTION\" String, \"DESTINATION_OBJECT\" String, \
    \"DESTINATION_RECORD_ID\" Nullable(String), \"CHANGED_FIELDS\" String, \"FIELDS\" Nullable(String), \
    \"MAPPING\" String, \"ROW_HASH\" Nullable(String), \"ERROR\" Nullable(String), \"OCCURRED_AT\" String\
    ) ENGINE=MergeTree ORDER BY tuple()";
const AUDIT_HISTORY_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    \"SYNC_ID\" String, \"RECORD_KEY\" String, \"DESTINATION_OBJECT\" String, \"CAPTURED_AT\" String, \
    \"RUN_ID\" String, \"ACTION\" String, \"FIELDS\" Nullable(String), \"CHANGED_FIELDS\" String, \
    \"MAPPING\" String, \"ROW_HASH\" Nullable(String)\
    ) ENGINE=MergeTree ORDER BY tuple()";

#[async_trait]
impl Source for ClickHouseSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (database, table_name) = self.table_parts(table)?;
        if !valid_identifier(key_column) {
            return Err(ConnectorError::new(format!(
                "invalid ClickHouse column name '{key_column}'"
            )));
        }
        let mut projections = vec![format!("\"{key_column}\" AS \"__key\"")];
        for (i, column) in model_columns.iter().enumerate() {
            if !valid_identifier(column) {
                return Err(ConnectorError::new(format!(
                    "invalid ClickHouse column name '{column}'"
                )));
            }
            projections.push(format!("\"{column}\" AS \"c{i}\""));
        }
        let sql = format!(
            "SELECT {} FROM {}",
            projections.join(", "),
            self.qualified(&database, &table_name)
        );
        let raw_rows = self.query_json_rows(&sql).await?;
        let mut rows = Vec::with_capacity(raw_rows.len());
        for mut raw in raw_rows {
            let key_value = raw.remove("__key").unwrap_or(Value::Null);
            let key = super::key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "ClickHouse row has a NULL or unsupported key in column '{key_column}'"
                ))
            })?;
            let mut values = Map::new();
            for (i, column) in model_columns.iter().enumerate() {
                let value = raw.remove(&format!("c{i}")).unwrap_or(Value::Null);
                values.insert(column.clone(), normalize_cell(value));
            }
            rows.push(SourceRow { key, values });
        }
        Ok(rows)
    }

    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, ConnectorError> {
        let (database, table_name) = self.table_parts(table)?;
        let sql = format!(
            "SELECT name, type AS data_type FROM system.columns WHERE database = {} AND table = {} ORDER BY position",
            sql_literal(&database),
            sql_literal(&table_name)
        );
        let rows = self.query_json_rows(&sql).await?;
        Ok(rows
            .into_iter()
            .map(|row| ColumnInfo {
                name: row
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                data_type: row
                    .get("data_type")
                    .and_then(Value::as_str)
                    .unwrap_or("String")
                    .to_string(),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ClickHouseConfig {
        ClickHouseConfig {
            host: "clickhouse.example.com".into(),
            port: 8123,
            database: "analytics".into(),
            user: "loader".into(),
            password: "secret".into(),
            secure: true,
        }
    }

    #[test]
    fn config_validation_and_loopback_policy() {
        assert!(config().validate_with(false).is_ok());
        let mut loopback = config();
        loopback.host = "localhost".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        for bypass in [
            "http://127.0.0.1:8123",
            "host/path",
            "user@host",
            "host:8123",
            "0.0.0.0",
            "169.254.169.254",
            "metadata.google.internal",
        ] {
            let mut cfg = config();
            cfg.host = bypass.into();
            assert!(cfg.validate_with(true).is_err(), "unsafe host {bypass}");
        }
        let mut cfg = config();
        cfg.port = 0;
        assert!(cfg.validate_with(false).is_err());
        cfg = config();
        cfg.database = "db; DROP TABLE x".into();
        assert!(cfg.validate_with(false).is_err());
        cfg = config();
        cfg.user = "bad user".into();
        assert!(cfg.validate_with(false).is_err());
    }

    #[test]
    fn debug_redacts_password() {
        let debug = format!("{:?}", config());
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn table_parts_accept_database_and_table_only() {
        let source = ClickHouseSource::new(config(), reqwest::Client::new()).unwrap();
        assert_eq!(
            source.table_parts("accounts").unwrap(),
            ("analytics".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("mart.accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert!(source.table_parts("a.b.c").is_err());
        assert!(source.table_parts("accounts; DROP").is_err());
    }

    #[test]
    fn base_url_uses_secure_flag_and_port() {
        let cfg = config();
        assert_eq!(cfg.base_url(), "https://clickhouse.example.com:8123");
        let mut insecure = config();
        insecure.secure = false;
        insecure.host = "127.0.0.1".into();
        insecure.port = 9000;
        assert_eq!(insecure.base_url(), "http://127.0.0.1:9000");
    }
}

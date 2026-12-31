pub mod bigquery;
pub mod clickhouse;
pub mod databricks;
pub mod dbt_stats;
pub mod demo;
#[cfg(feature = "duckdb")]
pub mod duckdb;
pub mod postgres;
pub mod redshift;
pub mod salesforce;
pub mod snowflake;

pub use dbt_stats::{write_dbt_stats, DbtStatsPayload};

use crate::config::Cipher;
use crate::models::{ConnectionKind, ConnectionRow};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ConnectorError(pub String);

impl ConnectorError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConnectorError {}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FieldInfo {
    pub name: String,
    pub label: String,
    pub data_type: String,
    pub external_id: bool,
    pub createable: bool,
    pub updateable: bool,
    pub nillable: bool,
}

#[derive(Debug, Clone)]
pub struct SourceRow {
    pub key: String,
    pub values: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteActionKind {
    Insert,
    Update,
    Upsert,
    Delete,
    Clear,
}

impl WriteActionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Upsert => "upsert",
            Self::Delete => "delete",
            Self::Clear => "clear",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WriteAction {
    pub key: String,
    pub destination_record_id: Option<String>,
    pub kind: WriteActionKind,
    /// Mapped destination fields, excluding the key field.
    pub fields: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordOutcome {
    pub key: String,
    pub ok: bool,
    pub destination_record_id: Option<String>,
    pub created: Option<bool>,
    pub error: Option<String>,
}

impl RecordOutcome {
    pub fn failed(key: &str, error: impl Into<String>) -> Self {
        Self {
            key: key.to_string(),
            ok: false,
            destination_record_id: None,
            created: None,
            error: Some(error.into()),
        }
    }
}

#[async_trait]
pub trait Source: Send + Sync {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError>;
    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, ConnectorError>;
}

#[async_trait]
pub trait Destination: Send + Sync {
    async fn apply_batch(
        &self,
        object: &str,
        key_field: &str,
        actions: &[WriteAction],
    ) -> Result<Vec<RecordOutcome>, ConnectorError>;
    async fn describe_fields(&self, object: &str) -> Result<Vec<FieldInfo>, ConnectorError>;
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditRun {
    pub run_id: Uuid,
    pub workspace_id: Uuid,
    pub sync_id: Uuid,
    pub sync_name: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub status: String,
    pub rows_read: i32,
    pub rows_inserted: i32,
    pub rows_updated: i32,
    pub rows_deleted: i32,
    pub rows_cleared: i32,
    pub rows_skipped: i32,
    pub rows_failed: i32,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditRecord {
    pub run_id: Uuid,
    pub sync_id: Uuid,
    pub record_key: String,
    pub action: String,
    pub destination_object: String,
    pub destination_record_id: Option<String>,
    pub fields: Option<Value>,
    pub changed_fields: Value,
    pub lineage: Value,
    pub row_hash: Option<String>,
    pub error: Option<String>,
    pub occurred_at: DateTime<Utc>,
}

/// Loopback connector URLs exist only for the mock-server tests. They are disabled by default so
/// a hosted workspace cannot point Snowflake/Salesforce clients at same-host admin services.
/// Message returned by DuckDB entry points when the optional `duckdb` feature is disabled.
pub const DUCKDB_DISABLED: &str = "DuckDB connector is not enabled in this build";

pub fn loopback_connectors_allowed() -> bool {
    std::env::var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

pub(crate) fn valid_host(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    if host.chars().any(|c| {
        c.is_control()
            || c.is_whitespace()
            || matches!(c, '/' | '\\' | '@' | '?' | '#' | '[' | ']' | '%')
    }) {
        return false;
    }
    if host.parse::<Ipv4Addr>().is_ok() || host.parse::<Ipv6Addr>().is_ok() {
        return true;
    }
    if host.contains(':') {
        return false;
    }
    let labels: Vec<&str> = host.split('.').collect();
    // Reject abbreviated/numeric/hex/octal IPv4 forms that libc resolvers would interpret as an address.
    if labels.iter().all(|label| is_numeric_label(label)) {
        return false;
    }
    labels.iter().all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && label
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

fn is_numeric_label(label: &str) -> bool {
    !label.is_empty()
        && (label.bytes().all(|b| b.is_ascii_digit())
            || label
                .strip_prefix("0x")
                .or_else(|| label.strip_prefix("0X"))
                .is_some_and(|hex| !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit())))
}

pub(crate) fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return ip.is_loopback();
    }
    host.parse::<Ipv6Addr>()
        .is_ok_and(|ip| ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback()))
}

pub(crate) fn is_forbidden_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("metadata.google.internal") {
        return true;
    }
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        // Private VPC ranges (10/8, 172.16/12, 192.168/16) stay allowed: customer databases live there.
        return ip.is_unspecified() || ip.is_link_local();
    }
    host.parse::<Ipv6Addr>().is_ok_and(|ip| {
        ip.is_unspecified()
            || (ip.segments()[0] & 0xffc0) == 0xfe80
            || ip
                .to_ipv4_mapped()
                .is_some_and(|ip| ip.is_unspecified() || ip.is_link_local())
    })
}

/// True only for a bare `http(s)://127.0.0.1:<port>` / `localhost:<port>` URL with no
/// userinfo, path, query, or fragment. Used for opt-in connector test endpoints.
pub(crate) fn is_loopback_base_url(raw: &str) -> bool {
    url::Url::parse(raw).is_ok_and(|parsed| {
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
    })
}

/// True for an https URL with a host matching `suffix` (exact suffix with at least one label
/// before it), no userinfo/query/fragment and an optional trailing slash path.
pub(crate) fn is_https_host_suffix_url(raw: &str, suffix: &str) -> bool {
    url::Url::parse(raw).is_ok_and(|parsed| {
        let host = parsed.host_str().unwrap_or("");
        parsed.scheme() == "https"
            && host.len() > suffix.len()
            && host.ends_with(suffix)
            && host.as_bytes()[host.len() - suffix.len() - 1] == b'.'
            && valid_host(host)
            && (parsed.path().is_empty() || parsed.path() == "/")
            && parsed.port().is_none()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.query().is_none()
            && parsed.fragment().is_none()
    })
}

pub(crate) fn key_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        other => Some(other.to_string()),
    }
}

pub(crate) fn normalize_cell(value: Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(s) => Value::String(s),
        Value::Number(n) => Value::String(n.to_string()),
        Value::Bool(b) => Value::String(b.to_string()),
        other => Value::String(other.to_string()),
    }
}

/// SQL single-quoted literal with portable escaping. Only used for values we generate (audit
/// records, validated identifiers), never raw user SQL.
pub(crate) fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub fn decrypt_config<T: for<'de> Deserialize<'de>>(
    cipher: &Cipher,
    connection: &ConnectionRow,
) -> Result<T, ConnectorError> {
    let plain = cipher
        .decrypt(&connection.workspace_id, &connection.config)
        .map_err(ConnectorError::new)?;
    serde_json::from_slice(&plain).map_err(|e| {
        ConnectorError::new(format!(
            "connection '{}' has an invalid config: {e}",
            connection.name
        ))
    })
}

pub async fn build_source(
    connection: &ConnectionRow,
    cipher: &Cipher,
    pool: &PgPool,
    http: &reqwest::Client,
) -> Result<Arc<dyn Source>, ConnectorError> {
    match connection.kind {
        ConnectionKind::Snowflake => {
            let cfg: snowflake::SnowflakeConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(snowflake::SnowflakeSource::new(
                cfg,
                http.clone(),
            )?))
        }
        ConnectionKind::Postgres => {
            let cfg: postgres::PostgresConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(postgres::PostgresSource::new(cfg)?))
        }
        ConnectionKind::BigQuery => {
            let cfg: bigquery::BigQueryConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(bigquery::BigQuerySource::new(cfg, http.clone())?))
        }
        ConnectionKind::Databricks => {
            let cfg: databricks::DatabricksConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(databricks::DatabricksSource::new(
                cfg,
                http.clone(),
            )?))
        }
        ConnectionKind::Redshift => {
            let cfg: redshift::RedshiftConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(redshift::RedshiftSource::new(cfg)?))
        }
        ConnectionKind::ClickHouse => {
            let cfg: clickhouse::ClickHouseConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(clickhouse::ClickHouseSource::new(
                cfg,
                http.clone(),
            )?))
        }
        #[cfg(feature = "duckdb")]
        ConnectionKind::DuckDb => {
            let cfg: duckdb::DuckDbConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(duckdb::DuckDbSource::new(cfg)?))
        }
        #[cfg(not(feature = "duckdb"))]
        ConnectionKind::DuckDb => Err(ConnectorError::new(DUCKDB_DISABLED)),
        ConnectionKind::Demo => Ok(Arc::new(demo::DemoSource::new(
            pool.clone(),
            connection.workspace_id,
            connection.id,
        ))),
        ConnectionKind::Salesforce => Err(ConnectorError::new(
            "a Salesforce connection cannot be used as a source",
        )),
    }
}

pub async fn build_destination(
    connection: &ConnectionRow,
    cipher: &Cipher,
    pool: &PgPool,
    http: &reqwest::Client,
) -> Result<Arc<dyn Destination>, ConnectorError> {
    match connection.kind {
        ConnectionKind::Salesforce => {
            let cfg: salesforce::SalesforceConfig = decrypt_config(cipher, connection)?;
            Ok(Arc::new(salesforce::SalesforceDestination::new(
                cfg,
                http.clone(),
            )?))
        }
        ConnectionKind::Demo => Ok(Arc::new(demo::DemoDestination::new(
            pool.clone(),
            connection.workspace_id,
            connection.id,
        ))),
        ConnectionKind::Snowflake
        | ConnectionKind::Postgres
        | ConnectionKind::BigQuery
        | ConnectionKind::Databricks
        | ConnectionKind::Redshift
        | ConnectionKind::ClickHouse
        | ConnectionKind::DuckDb => Err(ConnectorError::new(format!(
            "a {} connection cannot be used as a destination",
            kind_label(connection.kind)
        ))),
    }
}

pub(crate) fn kind_label(kind: ConnectionKind) -> &'static str {
    match kind {
        ConnectionKind::Snowflake => "Snowflake",
        ConnectionKind::Postgres => "Postgres",
        ConnectionKind::BigQuery => "BigQuery",
        ConnectionKind::Databricks => "Databricks",
        ConnectionKind::Redshift => "Redshift",
        ConnectionKind::ClickHouse => "ClickHouse",
        ConnectionKind::DuckDb => "DuckDB",
        ConnectionKind::Salesforce => "Salesforce",
        ConnectionKind::Demo => "demo",
    }
}

/// Validate config JSON when a connection is created. Only known, non-empty fields are accepted.
pub fn validate_connection_config(kind: ConnectionKind, config: &Value) -> Result<(), String> {
    match kind {
        ConnectionKind::Snowflake => {
            let cfg: snowflake::SnowflakeConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Snowflake config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::Postgres => {
            let cfg: postgres::PostgresConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Postgres config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::BigQuery => {
            let cfg: bigquery::BigQueryConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid BigQuery config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::Databricks => {
            let cfg: databricks::DatabricksConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Databricks config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::Redshift => {
            let cfg: redshift::RedshiftConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Redshift config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::ClickHouse => {
            let cfg: clickhouse::ClickHouseConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid ClickHouse config: {e}"))?;
            cfg.validate()
        }
        #[cfg(feature = "duckdb")]
        ConnectionKind::DuckDb => {
            let cfg: duckdb::DuckDbConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid DuckDB config: {e}"))?;
            cfg.validate()
        }
        #[cfg(not(feature = "duckdb"))]
        ConnectionKind::DuckDb => {
            let _ = config;
            Err(DUCKDB_DISABLED.to_string())
        }
        ConnectionKind::Salesforce => {
            let cfg: salesforce::SalesforceConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Salesforce config: {e}"))?;
            cfg.validate()
        }
        ConnectionKind::Demo => Ok(()),
    }
}

/// Config summary that is safe to send to the browser (never contains secrets or private keys).
pub fn connection_detail(kind: ConnectionKind, config: &Value) -> String {
    match kind {
        ConnectionKind::Snowflake => {
            let cfg: Option<snowflake::SnowflakeConfig> =
                serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{}/{} · warehouse {}", c.database, c.schema, c.warehouse))
                .unwrap_or_default()
        }
        ConnectionKind::Postgres => {
            let cfg: Option<postgres::PostgresConfig> = serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{}/{} · {}:{}", c.database, c.schema, c.host, c.port))
                .unwrap_or_default()
        }
        ConnectionKind::BigQuery => {
            let cfg: Option<bigquery::BigQueryConfig> = serde_json::from_value(config.clone()).ok();
            cfg.map(|c| {
                format!(
                    "{}/{} · service account {}",
                    c.project_id, c.dataset, c.client_email
                )
            })
            .unwrap_or_default()
        }
        ConnectionKind::Databricks => {
            let cfg: Option<databricks::DatabricksConfig> =
                serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{}/{} · {}", c.catalog, c.schema, c.host))
                .unwrap_or_default()
        }
        ConnectionKind::Redshift => {
            let cfg: Option<redshift::RedshiftConfig> = serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{}/{} · {}:{}", c.database, c.schema, c.host, c.port))
                .unwrap_or_default()
        }
        ConnectionKind::ClickHouse => {
            let cfg: Option<clickhouse::ClickHouseConfig> =
                serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{} · {}:{}", c.database, c.host, c.port))
                .unwrap_or_default()
        }
        #[cfg(feature = "duckdb")]
        ConnectionKind::DuckDb => {
            let cfg: Option<duckdb::DuckDbConfig> = serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("{} · schema {}", c.path, c.effective_schema()))
                .unwrap_or_default()
        }
        #[cfg(not(feature = "duckdb"))]
        ConnectionKind::DuckDb => {
            let _ = config;
            DUCKDB_DISABLED.to_string()
        }
        ConnectionKind::Salesforce => {
            let cfg: Option<salesforce::SalesforceConfig> =
                serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("API v{} · OAuth client credentials", c.api_version))
                .unwrap_or_default()
        }
        ConnectionKind::Demo => "local demo connector".into(),
    }
}

/// Execute an arbitrary read-only SQL query against a warehouse connection and return rows as
/// JSON objects. Caller-controlled SQL must come only from trusted code (for example the hosted
/// dlt/reader service); this helper performs no SQL parsing or read-only enforcement.
pub async fn query_warehouse_json(
    connection: &ConnectionRow,
    cipher: &Cipher,
    http: &reqwest::Client,
    sql: &str,
) -> Result<Vec<Map<String, Value>>, ConnectorError> {
    if sql.trim().is_empty() {
        return Err(ConnectorError::new("query SQL is required"));
    }
    match connection.kind {
        ConnectionKind::Snowflake => {
            let cfg: snowflake::SnowflakeConfig = decrypt_config(cipher, connection)?;
            snowflake::SnowflakeSource::new(cfg, http.clone())?
                .query_json(sql)
                .await
        }
        ConnectionKind::Postgres => {
            let cfg: postgres::PostgresConfig = decrypt_config(cipher, connection)?;
            postgres::PostgresSource::new(cfg)?.query_json(sql).await
        }
        ConnectionKind::BigQuery => {
            let cfg: bigquery::BigQueryConfig = decrypt_config(cipher, connection)?;
            bigquery::BigQuerySource::new(cfg, http.clone())?
                .query_json(sql)
                .await
        }
        ConnectionKind::Databricks => {
            let cfg: databricks::DatabricksConfig = decrypt_config(cipher, connection)?;
            databricks::DatabricksSource::new(cfg, http.clone())?
                .query_json(sql)
                .await
        }
        ConnectionKind::Redshift => {
            let cfg: redshift::RedshiftConfig = decrypt_config(cipher, connection)?;
            redshift::RedshiftSource::new(cfg)?.query_json(sql).await
        }
        ConnectionKind::ClickHouse => {
            let cfg: clickhouse::ClickHouseConfig = decrypt_config(cipher, connection)?;
            clickhouse::ClickHouseSource::new(cfg, http.clone())?
                .query_json(sql)
                .await
        }
        #[cfg(feature = "duckdb")]
        ConnectionKind::DuckDb => {
            let cfg: duckdb::DuckDbConfig = decrypt_config(cipher, connection)?;
            duckdb::DuckDbSource::new(cfg)?.query_json(sql).await
        }
        #[cfg(not(feature = "duckdb"))]
        ConnectionKind::DuckDb => Err(ConnectorError::new(DUCKDB_DISABLED)),
        ConnectionKind::Demo | ConnectionKind::Salesforce => Err(ConnectorError::new(format!(
            "a {} connection cannot run warehouse SQL queries",
            kind_label(connection.kind)
        ))),
    }
}

/// Field value as Salesforce Bulk CSV expects it. Salesforce treats `#N/A` as explicit null.
pub fn csv_value(value: &Value) -> String {
    match value {
        Value::Null => "#N/A".into(),
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

/// Deterministic, de-duplicated column order for a mixed action batch.
pub fn field_columns(actions: &[WriteAction]) -> Vec<String> {
    let mut set = BTreeMap::new();
    for action in actions {
        for key in action.fields.keys() {
            set.insert(key.clone(), ());
        }
    }
    set.into_keys().collect()
}

#[cfg(all(test, not(feature = "duckdb")))]
mod duckdb_disabled_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validation_and_detail_report_disabled_feature() {
        assert_eq!(
            validate_connection_config(ConnectionKind::DuckDb, &json!({})),
            Err(DUCKDB_DISABLED.to_string())
        );
        assert_eq!(
            connection_detail(ConnectionKind::DuckDb, &json!({})),
            DUCKDB_DISABLED
        );
    }

    #[tokio::test]
    async fn source_and_query_report_disabled_feature() {
        let cipher = Cipher::new([3u8; 32]);
        let workspace_id = Uuid::new_v4();
        let config = cipher
            .encrypt(&workspace_id, br#"{"path":"/tmp/test.duckdb"}"#)
            .unwrap();
        let connection = ConnectionRow {
            id: Uuid::new_v4(),
            workspace_id,
            kind: ConnectionKind::DuckDb,
            name: "DuckDB".into(),
            config,
            created_at: chrono::Utc::now(),
        };
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/postgres").unwrap();
        let http = reqwest::Client::new();
        let err = build_source(&connection, &cipher, &pool, &http)
            .await
            .err()
            .expect("DuckDB source must be disabled");
        assert_eq!(err.0, DUCKDB_DISABLED);
        let err = query_warehouse_json(&connection, &cipher, &http, "SELECT 1")
            .await
            .unwrap_err();
        assert_eq!(err.0, DUCKDB_DISABLED);
    }
}

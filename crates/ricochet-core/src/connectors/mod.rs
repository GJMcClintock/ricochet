pub mod demo;
pub mod postgres;
pub mod salesforce;
pub mod snowflake;

use crate::config::Cipher;
use crate::models::{ConnectionKind, ConnectionRow};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::fmt;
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
pub fn loopback_connectors_allowed() -> bool {
    std::env::var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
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
        ConnectionKind::Snowflake => Err(ConnectorError::new(
            "a Snowflake connection cannot be used as a destination",
        )),
        ConnectionKind::Postgres => Err(ConnectorError::new(
            "a Postgres connection cannot be used as a destination",
        )),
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
        ConnectionKind::Salesforce => {
            let cfg: Option<salesforce::SalesforceConfig> =
                serde_json::from_value(config.clone()).ok();
            cfg.map(|c| format!("API v{} · OAuth client credentials", c.api_version))
                .unwrap_or_default()
        }
        ConnectionKind::Demo => "local demo connector".into(),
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

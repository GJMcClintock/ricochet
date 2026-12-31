use super::{decrypt_config, kind_label, ConnectorError};
use crate::config::Cipher;
use crate::models::{ConnectionKind, ConnectionRow};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Bounded dbt run output written to the warehouse tables below.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbtStatsPayload {
    pub job_id: uuid::Uuid,
    pub workspace_id: uuid::Uuid,
    pub project_name: Option<String>,
    pub run: Value,
    pub nodes: Vec<Value>,
    pub stdout: String,
    pub stderr: String,
}

const MAX_LOG_BYTES: usize = 2 * 1024 * 1024;
// Redshift VARCHAR(65535) and a single statement must hold each chunk.
const LOG_CHUNK_BYTES: usize = 60_000;
const MAX_ERROR_CHARS: usize = 4000;

pub(crate) struct DbtRunRow {
    pub job_id: String,
    pub workspace_id: String,
    pub project_name: Option<String>,
    pub status: String,
    pub exit_code: Option<i64>,
    pub duration_ms: i64,
    pub run_duration_ms: i64,
    pub node_count: i64,
    pub failed_nodes: i64,
    pub created_at: DateTime<Utc>,
}

pub(crate) struct DbtNodeRow {
    pub job_id: String,
    pub workspace_id: String,
    pub node_id: String,
    pub status: String,
    pub runtime_seconds: f64,
    pub thread: Option<String>,
    pub rows_affected: Option<i64>,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
}

pub(crate) struct DbtLogRow {
    pub job_id: String,
    pub workspace_id: String,
    pub stream: &'static str,
    pub content: String,
    pub created_at: DateTime<Utc>,
}

pub(crate) struct NormalizedStats {
    pub run: DbtRunRow,
    pub nodes: Vec<DbtNodeRow>,
    pub logs: Vec<DbtLogRow>,
}

fn text_field(value: &Value, key: &str) -> Option<String> {
    match value.get(key)? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        other => Some(other.to_string()),
    }
}

fn int_field(value: &Value, key: &str) -> i64 {
    match value.get(key) {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
    .unwrap_or(0)
}

fn opt_int_field(value: &Value, key: &str) -> Option<i64> {
    match value.get(key)? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn float_field(value: &Value, key: &str) -> f64 {
    match value.get(key) {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|value| value.is_finite())
    .unwrap_or(0.0)
}

pub(crate) fn truncate_chars(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

fn truncate_bytes(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = 0;
    for (idx, ch) in value.char_indices() {
        if idx + ch.len_utf8() > max_bytes {
            break;
        }
        end = idx + ch.len_utf8();
    }
    &value[..end]
}

fn log_chunks(
    stream: &'static str,
    content: &str,
    created_at: DateTime<Utc>,
    out: &mut Vec<DbtLogRow>,
) {
    let capped = truncate_bytes(content, MAX_LOG_BYTES);
    let mut rest = capped;
    while !rest.is_empty() {
        let chunk = truncate_bytes(rest, LOG_CHUNK_BYTES);
        // default: a chunk has at least one char; guard otherwise.
        if chunk.is_empty() {
            break;
        }
        out.push(DbtLogRow {
            job_id: String::new(),
            workspace_id: String::new(),
            stream,
            content: chunk.to_string(),
            created_at,
        });
        rest = &rest[chunk.len()..];
    }
}

pub(crate) fn normalize(stats: &DbtStatsPayload) -> NormalizedStats {
    let created_at = Utc::now();
    let job_id = stats.job_id.to_string();
    let workspace_id = stats.workspace_id.to_string();
    let failed_from_nodes = stats
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                text_field(node, "status")
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .as_str(),
                "error" | "failed" | "fail"
            )
        })
        .count() as i64;
    let failed_nodes = match stats.run.get("failed_nodes") {
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
        Some(Value::Array(items)) => items.len() as i64,
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(failed_from_nodes),
        _ => failed_from_nodes,
    };
    let node_count = match stats.run.get("node_count") {
        Some(Value::Number(_)) | Some(Value::String(_)) => int_field(&stats.run, "node_count"),
        _ => stats.nodes.len() as i64,
    };
    let run = DbtRunRow {
        job_id: job_id.clone(),
        workspace_id: workspace_id.clone(),
        project_name: stats
            .project_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| truncate_chars(name, 255)),
        status: text_field(&stats.run, "status").unwrap_or_else(|| "unknown".into()),
        exit_code: opt_int_field(&stats.run, "exit_code"),
        duration_ms: int_field(&stats.run, "duration_ms"),
        run_duration_ms: int_field(&stats.run, "run_duration_ms"),
        node_count,
        failed_nodes,
        created_at,
    };
    let nodes = stats
        .nodes
        .iter()
        .map(|node| DbtNodeRow {
            job_id: job_id.clone(),
            workspace_id: workspace_id.clone(),
            node_id: text_field(node, "node_id")
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| "unknown".into()),
            status: text_field(node, "status").unwrap_or_else(|| "unknown".into()),
            runtime_seconds: float_field(node, "runtime_seconds"),
            thread: text_field(node, "thread").filter(|t| !t.is_empty()),
            rows_affected: opt_int_field(node, "rows_affected"),
            error: text_field(node, "error")
                .filter(|e| !e.is_empty())
                .map(|e| truncate_chars(&e, MAX_ERROR_CHARS)),
            created_at,
        })
        .collect();
    let mut logs = Vec::new();
    log_chunks("stdout", &stats.stdout, created_at, &mut logs);
    log_chunks("stderr", &stats.stderr, created_at, &mut logs);
    for row in &mut logs {
        row.job_id = job_id.clone();
        row.workspace_id = workspace_id.clone();
    }
    NormalizedStats { run, nodes, logs }
}

/// Decrypt the connection config by kind and write dbt run/node stats and logs to that warehouse.
/// Tables are created idempotently; credentials never appear in error messages.
pub async fn write_dbt_stats(
    connection: &ConnectionRow,
    cipher: &Cipher,
    http: &reqwest::Client,
    stats: &DbtStatsPayload,
) -> Result<(), ConnectorError> {
    match connection.kind {
        ConnectionKind::Snowflake => {
            let cfg: super::snowflake::SnowflakeConfig = decrypt_config(cipher, connection)?;
            super::snowflake::SnowflakeSource::new(cfg, http.clone())?
                .write_dbt_stats(stats)
                .await
        }
        ConnectionKind::Postgres => {
            let cfg: super::postgres::PostgresConfig = decrypt_config(cipher, connection)?;
            super::postgres::PostgresSource::new(cfg)?
                .write_dbt_stats(stats)
                .await
        }
        ConnectionKind::Redshift => {
            let cfg: super::redshift::RedshiftConfig = decrypt_config(cipher, connection)?;
            super::redshift::RedshiftSource::new(cfg)?
                .write_dbt_stats(stats)
                .await
        }
        ConnectionKind::BigQuery => {
            let cfg: super::bigquery::BigQueryConfig = decrypt_config(cipher, connection)?;
            super::bigquery::BigQuerySource::new(cfg, http.clone())?
                .write_dbt_stats(stats)
                .await
        }
        ConnectionKind::Databricks => {
            let cfg: super::databricks::DatabricksConfig = decrypt_config(cipher, connection)?;
            super::databricks::DatabricksSource::new(cfg, http.clone())?
                .write_dbt_stats(stats)
                .await
        }
        ConnectionKind::ClickHouse => {
            let cfg: super::clickhouse::ClickHouseConfig = decrypt_config(cipher, connection)?;
            super::clickhouse::ClickHouseSource::new(cfg, http.clone())?
                .write_dbt_stats(stats)
                .await
        }
        #[cfg(feature = "duckdb")]
        ConnectionKind::DuckDb => {
            let cfg: super::duckdb::DuckDbConfig = decrypt_config(cipher, connection)?;
            super::duckdb::DuckDbSource::new(cfg)?
                .write_dbt_stats(stats)
                .await
        }
        #[cfg(not(feature = "duckdb"))]
        ConnectionKind::DuckDb => Err(ConnectorError::new(super::DUCKDB_DISABLED)),
        ConnectionKind::Salesforce | ConnectionKind::Demo => Err(ConnectorError::new(format!(
            "a {} connection cannot write dbt stats",
            kind_label(connection.kind)
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use uuid::Uuid;

    fn payload() -> DbtStatsPayload {
        DbtStatsPayload {
            job_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            project_name: Some("  analytics  ".into()),
            run: json!({
                "status": "error",
                "exit_code": 1,
                "duration_ms": 12000,
                "run_duration_ms": 9000,
                "node_count": 2,
                "failed_nodes": 1
            }),
            nodes: vec![
                json!({
                    "node_id": "model.a",
                    "status": "success",
                    "runtime_seconds": 1.5,
                    "thread": "Thread-1",
                    "rows_affected": 10
                }),
                json!({
                    "node_id": "model.b",
                    "status": "error",
                    "runtime_seconds": 2,
                    "thread": 2,
                    "error": "x".repeat(5000)
                }),
            ],
            stdout: "out\nline".into(),
            stderr: "  ".into(),
        }
    }

    #[test]
    fn normalizes_missing_fields_and_truncates_errors() {
        let stats = payload();
        let normalized = normalize(&stats);
        assert_eq!(normalized.run.project_name.as_deref(), Some("analytics"));
        assert_eq!(normalized.run.status, "error");
        assert_eq!(normalized.run.exit_code, Some(1));
        assert_eq!(normalized.run.node_count, 2);
        assert_eq!(normalized.run.failed_nodes, 1);
        let first = &normalized.nodes[0];
        assert_eq!(first.node_id, "model.a");
        assert_eq!(first.runtime_seconds, 1.5);
        assert_eq!(first.rows_affected, Some(10));
        assert_eq!(first.thread.as_deref(), Some("Thread-1"));
        assert!(first.error.is_none());
        let second = &normalized.nodes[1];
        assert_eq!(second.thread.as_deref(), Some("2"));
        assert_eq!(second.rows_affected, None);
        assert_eq!(second.error.as_ref().map(|e| e.chars().count()), Some(4000));
        assert_eq!(normalized.logs.len(), 2);
        assert_eq!(normalized.logs[0].stream, "stdout");
        assert_eq!(normalized.logs[1].content, "  ");

        let minimal = DbtStatsPayload {
            run: json!({}),
            nodes: vec![json!({"status": "ERROR"})],
            stdout: String::new(),
            stderr: String::new(),
            ..stats
        };
        let normalized = normalize(&minimal);
        assert_eq!(normalized.run.status, "unknown");
        assert_eq!(normalized.run.exit_code, None);
        assert_eq!(normalized.run.duration_ms, 0);
        assert_eq!(normalized.run.node_count, 1);
        assert_eq!(normalized.run.failed_nodes, 1);
        assert_eq!(normalized.nodes[0].node_id, "unknown");
        assert!(normalized.logs.is_empty());
    }

    #[test]
    fn caps_and_chunks_logs_on_utf8_boundaries() {
        let stats = DbtStatsPayload {
            job_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            project_name: None,
            run: json!({}),
            nodes: vec![],
            stdout: "é".repeat(MAX_LOG_BYTES), // 2x cap in bytes
            stderr: "z".repeat(LOG_CHUNK_BYTES + 1),
        };
        let normalized = normalize(&stats);
        let stdout: Vec<&DbtLogRow> = normalized
            .logs
            .iter()
            .filter(|l| l.stream == "stdout")
            .collect();
        assert!(stdout.len() > 1);
        let bytes: usize = stdout.iter().map(|l| l.content.len()).sum();
        assert!(bytes <= MAX_LOG_BYTES);
        assert!(stdout.iter().all(|l| l.content.len() <= LOG_CHUNK_BYTES));
        let stderr: Vec<&DbtLogRow> = normalized
            .logs
            .iter()
            .filter(|l| l.stream == "stderr")
            .collect();
        assert_eq!(stderr.len(), 2);
        assert_eq!(stderr[0].content.len(), LOG_CHUNK_BYTES);
        assert_eq!(stderr[1].content.len(), 1);
    }
}

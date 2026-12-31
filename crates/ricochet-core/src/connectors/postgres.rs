use super::{AuditRecord, AuditRun, ColumnInfo, ConnectorError, Source, SourceRow};
use crate::models::{valid_identifier, valid_table_name};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{PgPool, Postgres, QueryBuilder};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

#[derive(Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub database: String,
    pub schema: String,
    pub user: String,
    pub password: String,
    /// disable | prefer (default) | require. Use require (or a TLS-enforcing proxy) for hosted Postgres.
    #[serde(default = "default_ssl_mode")]
    pub ssl_mode: String,
}

impl std::fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("schema", &self.schema)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("ssl_mode", &self.ssl_mode)
            .finish()
    }
}

fn default_port() -> u16 {
    5432
}

fn default_ssl_mode() -> String {
    "prefer".into()
}

impl PostgresConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(super::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        for (label, value) in [
            ("host", &self.host),
            ("database", &self.database),
            ("schema", &self.schema),
            ("user", &self.user),
        ] {
            if value.trim().is_empty() {
                return Err(format!("Postgres config: {label} is required"));
            }
        }
        if self.password.is_empty() {
            return Err("Postgres config: password is required".into());
        }
        let host = self.host.trim();
        if !valid_host(host) {
            return Err(
                "Postgres config: host must be a hostname or IP address without scheme, path, port, or userinfo"
                    .into(),
            );
        }
        if is_forbidden_host(host) {
            return Err(
                "Postgres config: host must not be an unspecified, link-local, or metadata address"
                    .into(),
            );
        }
        if is_loopback_host(host) && !allow_loopback {
            return Err(
                "Postgres config: loopback hosts are disabled (set RICOCHET_ALLOW_LOOPBACK_CONNECTORS=true only for local connector tests)"
                    .into(),
            );
        }
        if self.port == 0 {
            return Err("Postgres config: port must be between 1 and 65535".into());
        }
        for (label, value) in [
            ("database", &self.database),
            ("schema", &self.schema),
            ("user", &self.user),
        ] {
            if !valid_identifier(value.trim()) {
                return Err(format!(
                    "Postgres config: {label} must be a simple identifier (letters, digits, _, $)"
                ));
            }
        }
        if !matches!(self.ssl_mode.trim(), "disable" | "prefer" | "require") {
            return Err("Postgres config: ssl_mode must be disable, prefer, or require".into());
        }
        Ok(())
    }
}

fn valid_host(host: &str) -> bool {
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
    // Reject abbreviated/numeric/hex/octal IPv4 forms (e.g. 127.1, 0177.0.0.1, 0x7f000001, 2130706433)
    // that libc resolvers would otherwise interpret as an address.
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

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return ip.is_loopback();
    }
    host.parse::<Ipv6Addr>()
        .is_ok_and(|ip| ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback()))
}

fn is_forbidden_host(host: &str) -> bool {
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

#[derive(Clone)]
pub struct PostgresSource {
    pub(crate) pool: PgPool,
    pub(crate) database: String,
    pub(crate) schema: String,
}

impl PostgresSource {
    pub fn new(cfg: PostgresConfig) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        let ssl_mode = match cfg.ssl_mode.trim() {
            "disable" => PgSslMode::Disable,
            "prefer" => PgSslMode::Prefer,
            "require" => PgSslMode::Require,
            _ => unreachable!("ssl_mode validated above"),
        };
        let options = PgConnectOptions::new()
            .host(cfg.host.trim())
            .port(cfg.port)
            .database(cfg.database.trim())
            .username(cfg.user.trim())
            .password(&cfg.password)
            .ssl_mode(ssl_mode);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(10))
            .connect_lazy_with(options);
        Ok(Self {
            pool,
            database: cfg.database.trim().to_string(),
            schema: cfg.schema.trim().to_string(),
        })
    }

    fn table_parts(&self, table: &str) -> Result<(String, String), ConnectorError> {
        table_parts(&self.database, &self.schema, table)
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let trimmed = sql.trim().trim_end_matches(';');
        let wrapped =
            format!("SELECT COALESCE(json_agg(to_jsonb(t)), '[]'::json)::text FROM ({trimmed}) t");
        let payload: String = sqlx::query_scalar(&wrapped)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| pg_error("query", e))?;
        serde_json::from_str(&payload).map_err(|e| {
            ConnectorError::new(format!("PostgreSQL returned invalid JSON row data: {e}"))
        })
    }

    /// Create and populate the three Postgres audit tables. Called after every logged run; DDL is
    /// idempotent. Failures are returned to the engine as a non-fatal logging warning.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        let schema = quote_identifier(&self.schema);
        for ddl in AUDIT_DDL {
            sqlx::query(&ddl.replace("{schema}", &schema))
                .execute(&self.pool)
                .await
                .map_err(|e| pg_error("audit DDL", e))?;
        }

        let finished = run.finished_at.unwrap_or(run.started_at);
        sqlx::query(&format!(
            "INSERT INTO {schema}.RICOCHET_SYNC_RUNS (RUN_ID, WORKSPACE_ID, SYNC_ID, SYNC_NAME, STARTED_AT, FINISHED_AT, STATUS, \
             ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)"
        ))
        .bind(run.run_id.to_string())
        .bind(run.workspace_id.to_string())
        .bind(run.sync_id.to_string())
        .bind(&run.sync_name)
        .bind(run.started_at)
        .bind(finished)
        .bind(&run.status)
        .bind(i64::from(run.rows_read))
        .bind(i64::from(run.rows_inserted))
        .bind(i64::from(run.rows_updated))
        .bind(i64::from(run.rows_deleted))
        .bind(i64::from(run.rows_cleared))
        .bind(i64::from(run.rows_skipped))
        .bind(i64::from(run.rows_failed))
        .bind(run.error.as_deref())
        .execute(&self.pool)
        .await
        .map_err(|e| pg_error("audit run insert", e))?;

        for chunk in records.chunks(100) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "INSERT INTO {schema}.RICOCHET_RECORD_LOGS (RUN_ID, SYNC_ID, RECORD_KEY, ACTION, DESTINATION_OBJECT, \
                 DESTINATION_RECORD_ID, CHANGED_FIELDS, FIELDS, MAPPING, ROW_HASH, ERROR, OCCURRED_AT) "
            ));
            qb.push_values(chunk, |mut b, record| {
                b.push_bind(record.run_id.to_string())
                    .push_bind(record.sync_id.to_string())
                    .push_bind(&record.record_key)
                    .push_bind(&record.action)
                    .push_bind(&record.destination_object)
                    .push_bind(record.destination_record_id.as_deref())
                    .push_bind(&record.changed_fields)
                    .push_bind(record.fields.as_ref())
                    .push_bind(&record.lineage)
                    .push_bind(record.row_hash.as_deref())
                    .push_bind(record.error.as_deref())
                    .push_bind(record.occurred_at);
            });
            qb.build()
                .execute(&self.pool)
                .await
                .map_err(|e| pg_error("audit record log insert", e))?;

            let successful: Vec<&AuditRecord> =
                chunk.iter().filter(|r| r.error.is_none()).collect();
            if !successful.is_empty() {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                    "INSERT INTO {schema}.RICOCHET_RECORD_HISTORY (SYNC_ID, RECORD_KEY, DESTINATION_OBJECT, CAPTURED_AT, \
                     RUN_ID, ACTION, FIELDS, CHANGED_FIELDS, MAPPING, ROW_HASH) "
                ));
                qb.push_values(successful, |mut b, record| {
                    b.push_bind(record.sync_id.to_string())
                        .push_bind(&record.record_key)
                        .push_bind(&record.destination_object)
                        .push_bind(record.occurred_at)
                        .push_bind(record.run_id.to_string())
                        .push_bind(&record.action)
                        .push_bind(record.fields.as_ref())
                        .push_bind(&record.changed_fields)
                        .push_bind(&record.lineage)
                        .push_bind(record.row_hash.as_deref());
                });
                qb.build()
                    .execute(&self.pool)
                    .await
                    .map_err(|e| pg_error("audit record history insert", e))?;
            }
        }
        Ok(())
    }

    /// Create and populate the three Postgres dbt stats tables in the configured schema.
    pub async fn write_dbt_stats(
        &self,
        payload: &super::dbt_stats::DbtStatsPayload,
    ) -> Result<(), ConnectorError> {
        let stats = super::dbt_stats::normalize(payload);
        let schema = quote_identifier(&self.schema);
        for (table, ddl) in [
            ("RICOCHET_DBT_RUNS", DBT_RUNS_DDL),
            ("RICOCHET_DBT_NODE_RUNS", DBT_NODE_RUNS_DDL),
            ("RICOCHET_DBT_LOGS", DBT_LOGS_DDL),
        ] {
            sqlx::query(&ddl.replace("{table}", &format!("{schema}.{table}")))
                .execute(&self.pool)
                .await
                .map_err(|e| pg_error("dbt stats DDL", e))?;
        }
        let run = &stats.run;
        sqlx::query(&format!(
            "INSERT INTO {schema}.RICOCHET_DBT_RUNS (JOB_ID, WORKSPACE_ID, PROJECT_NAME, STATUS, \
             EXIT_CODE, DURATION_MS, RUN_DURATION_MS, NODE_COUNT, FAILED_NODES, CREATED_AT) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
        ))
        .bind(&run.job_id)
        .bind(&run.workspace_id)
        .bind(run.project_name.as_deref())
        .bind(&run.status)
        .bind(run.exit_code)
        .bind(run.duration_ms)
        .bind(run.run_duration_ms)
        .bind(run.node_count)
        .bind(run.failed_nodes)
        .bind(run.created_at)
        .execute(&self.pool)
        .await
        .map_err(|e| pg_error("dbt run insert", e))?;

        for chunk in stats.nodes.chunks(100) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "INSERT INTO {schema}.RICOCHET_DBT_NODE_RUNS (JOB_ID, WORKSPACE_ID, NODE_ID, STATUS, \
                 RUNTIME_SECONDS, THREAD, ROWS_AFFECTED, ERROR, CREATED_AT) "
            ));
            qb.push_values(chunk, |mut b, node| {
                b.push_bind(&node.job_id)
                    .push_bind(&node.workspace_id)
                    .push_bind(&node.node_id)
                    .push_bind(&node.status)
                    .push_bind(node.runtime_seconds)
                    .push_bind(node.thread.as_deref())
                    .push_bind(node.rows_affected)
                    .push_bind(node.error.as_deref())
                    .push_bind(node.created_at);
            });
            qb.build()
                .execute(&self.pool)
                .await
                .map_err(|e| pg_error("dbt node insert", e))?;
        }

        for chunk in stats.logs.chunks(100) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "INSERT INTO {schema}.RICOCHET_DBT_LOGS (JOB_ID, WORKSPACE_ID, STREAM, CONTENT, CREATED_AT) "
            ));
            qb.push_values(chunk, |mut b, log| {
                b.push_bind(&log.job_id)
                    .push_bind(&log.workspace_id)
                    .push_bind(log.stream)
                    .push_bind(&log.content)
                    .push_bind(log.created_at);
            });
            qb.build()
                .execute(&self.pool)
                .await
                .map_err(|e| pg_error("dbt log insert", e))?;
        }
        Ok(())
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID TEXT NOT NULL, WORKSPACE_ID TEXT, PROJECT_NAME TEXT, STATUS TEXT, \
    EXIT_CODE BIGINT, DURATION_MS BIGINT, RUN_DURATION_MS BIGINT, NODE_COUNT BIGINT, \
    FAILED_NODES BIGINT, CREATED_AT TIMESTAMPTZ)";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID TEXT NOT NULL, WORKSPACE_ID TEXT, NODE_ID TEXT, STATUS TEXT, \
    RUNTIME_SECONDS DOUBLE PRECISION, THREAD TEXT, ROWS_AFFECTED BIGINT, ERROR TEXT, \
    CREATED_AT TIMESTAMPTZ)";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID TEXT NOT NULL, WORKSPACE_ID TEXT, STREAM TEXT, CONTENT TEXT, \
    CREATED_AT TIMESTAMPTZ)";

const AUDIT_DDL: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_SYNC_RUNS (\
        RUN_ID TEXT NOT NULL, WORKSPACE_ID TEXT, SYNC_ID TEXT, SYNC_NAME TEXT, \
        STARTED_AT TIMESTAMPTZ, FINISHED_AT TIMESTAMPTZ, STATUS TEXT, \
        ROWS_READ BIGINT, ROWS_INSERTED BIGINT, ROWS_UPDATED BIGINT, ROWS_DELETED BIGINT, \
        ROWS_CLEARED BIGINT, ROWS_SKIPPED BIGINT, ROWS_FAILED BIGINT, ERROR TEXT)",
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_RECORD_LOGS (\
        RUN_ID TEXT, SYNC_ID TEXT, RECORD_KEY TEXT, ACTION TEXT, DESTINATION_OBJECT TEXT, \
        DESTINATION_RECORD_ID TEXT, CHANGED_FIELDS JSONB, FIELDS JSONB, MAPPING JSONB, ROW_HASH TEXT, \
        ERROR TEXT, OCCURRED_AT TIMESTAMPTZ)",
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_RECORD_HISTORY (\
        SYNC_ID TEXT, RECORD_KEY TEXT, DESTINATION_OBJECT TEXT, CAPTURED_AT TIMESTAMPTZ, \
        RUN_ID TEXT, ACTION TEXT, FIELDS JSONB, CHANGED_FIELDS JSONB, MAPPING JSONB, ROW_HASH TEXT)",
];

fn quote_identifier(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn pg_error(context: &str, err: sqlx::Error) -> ConnectorError {
    ConnectorError::new(format!("PostgreSQL {context} failed: {err}"))
}

fn table_parts(
    database: &str,
    schema: &str,
    table: &str,
) -> Result<(String, String), ConnectorError> {
    if !valid_table_name(table) {
        return Err(ConnectorError::new(format!(
            "invalid PostgreSQL table name '{table}'"
        )));
    }
    let parts: Vec<&str> = table.split('.').collect();
    Ok(match parts.as_slice() {
        [t] => (schema.to_string(), (*t).to_string()),
        [s, t] => ((*s).to_string(), (*t).to_string()),
        [d, s, t] => {
            if *d != database {
                return Err(ConnectorError::new(format!(
                    "PostgreSQL table '{table}' references database '{d}', but this connection is configured for database '{database}'"
                )));
            }
            ((*s).to_string(), (*t).to_string())
        }
        _ => unreachable!(),
    })
}

#[async_trait]
impl Source for PostgresSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (schema, table_name) = self.table_parts(table)?;
        if !valid_identifier(key_column) {
            return Err(ConnectorError::new(format!(
                "invalid PostgreSQL column name '{key_column}'"
            )));
        }
        let mut projections = vec![format!("\"{key_column}\" AS \"__key\"")];
        for (i, column) in model_columns.iter().enumerate() {
            if !valid_identifier(column) {
                return Err(ConnectorError::new(format!(
                    "invalid PostgreSQL column name '{column}'"
                )));
            }
            projections.push(format!("\"{column}\" AS \"c{i}\""));
        }
        let sql = format!(
            "SELECT COALESCE(jsonb_agg(to_jsonb(t)), '[]'::jsonb)::text FROM (SELECT {} FROM \"{}\".\"{}\") t",
            projections.join(", "),
            schema,
            table_name
        );
        let payload: String = sqlx::query_scalar(&sql)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| pg_error("row query", e))?;
        let raw_rows: Vec<Map<String, Value>> = serde_json::from_str(&payload).map_err(|e| {
            ConnectorError::new(format!("PostgreSQL returned invalid JSON row data: {e}"))
        })?;
        let mut rows = Vec::with_capacity(raw_rows.len());
        for mut raw in raw_rows {
            let key_value = raw.remove("__key").unwrap_or(Value::Null);
            let key = key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "PostgreSQL row has a NULL or unsupported key in column '{key_column}'"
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
        let (schema, table_name) = self.table_parts(table)?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
        )
        .bind(&schema)
        .bind(&table_name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| pg_error("column lookup", e))?;
        Ok(rows
            .into_iter()
            .map(|(name, data_type)| ColumnInfo { name, data_type })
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
        _ => None,
    }
}

/// Non-key cells become strings (or stay null) so downstream destinations get predictable CSV/text
/// values regardless of Postgres column types.
fn normalize_cell(value: Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(s) => Value::String(s),
        Value::Number(n) => Value::String(n.to_string()),
        Value::Bool(b) => Value::String(b.to_string()),
        other => Value::String(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base_config() -> PostgresConfig {
        PostgresConfig {
            host: "db.example.com".into(),
            port: 5432,
            database: "analytics".into(),
            schema: "public".into(),
            user: "loader".into(),
            password: "secret".into(),
            ssl_mode: "prefer".into(),
        }
    }

    #[test]
    fn config_validation_and_loopback_policy() {
        let cfg = base_config();
        assert!(cfg.validate_with(false).is_ok());

        let mut loopback = base_config();
        loopback.host = "localhost".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        loopback.host = "127.0.0.1".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        loopback.host = "::1".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());
        loopback.host = "::ffff:127.0.0.1".into();
        assert!(loopback.validate_with(false).is_err());
        assert!(loopback.validate_with(true).is_ok());

        let mut cfg = base_config();
        cfg.password = String::new();
        assert!(cfg.validate_with(false).is_err());
        cfg = base_config();
        cfg.port = 0;
        assert!(cfg.validate_with(false).is_err());
        cfg = base_config();
        cfg.ssl_mode = "verify-full".into();
        assert!(cfg.validate_with(false).is_err());
        cfg = base_config();
        cfg.database = "db; DROP TABLE x".into();
        assert!(cfg.validate_with(false).is_err());
        cfg = base_config();
        cfg.user = "user name".into();
        assert!(cfg.validate_with(false).is_err());
    }

    #[test]
    fn host_rejects_url_smuggling() {
        let mut cfg = base_config();
        for bypass in [
            "http://127.0.0.1:5432",
            "postgres://user@host",
            "host/db",
            "host:5432",
            "user@host",
            "host name",
            "host?sslmode=disable",
            "host#fragment",
            "-bad.example.com",
            "bad-.example.com",
            "a..example.com",
            "bad\x00.example.com",
            "127.1",
            "0177.0.0.1",
            "0x7f000001",
            "0x7f.0.0.1",
            "2130706433",
            "0.0.0.0",
            "::",
            "169.254.169.254",
            "fe80::1",
            "::ffff:169.254.169.254",
            "metadata.google.internal",
        ] {
            cfg.host = bypass.into();
            assert!(
                cfg.validate_with(true).is_err(),
                "unsafe host must be rejected: {bypass}"
            );
        }
        // Private VPC addresses remain allowed intentionally: customer databases live there.
        for allowed in ["10.0.0.5", "172.16.0.5", "192.168.1.5", "db.example.com"] {
            cfg.host = allowed.into();
            assert!(
                cfg.validate_with(false).is_ok(),
                "expected valid host: {allowed}"
            );
        }
    }

    #[test]
    fn debug_output_redacts_password() {
        let cfg = base_config();
        let debug = format!("{cfg:?}");
        assert!(debug.contains("db.example.com"));
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn table_parts_require_matching_database_and_quoteable_parts() {
        assert_eq!(
            table_parts("analytics", "public", "accounts").unwrap(),
            ("public".into(), "accounts".into())
        );
        assert_eq!(
            table_parts("analytics", "public", "mart.accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert_eq!(
            table_parts("analytics", "public", "analytics.mart.accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert!(table_parts("analytics", "public", "other.mart.accounts").is_err());
        assert!(table_parts("analytics", "public", "accounts; DROP TABLE x").is_err());
        assert!(table_parts("analytics", "public", "a..b").is_err());
    }

    #[test]
    fn cells_and_keys_are_normalized_predictably() {
        assert_eq!(normalize_cell(json!("hello")), json!("hello"));
        assert_eq!(normalize_cell(json!(12.5)), json!("12.5"));
        assert_eq!(normalize_cell(json!(true)), json!("true"));
        assert_eq!(normalize_cell(json!({"a": 1})), json!("{\"a\":1}"));
        assert_eq!(normalize_cell(Value::Null), Value::Null);
        assert_eq!(key_to_string(&json!("A1")), Some("A1".into()));
        assert_eq!(key_to_string(&json!(7)), Some("7".into()));
        assert_eq!(key_to_string(&Value::Null), None);
        assert_eq!(key_to_string(&json!("")), None);
        assert_eq!(key_to_string(&json!({"a": 1})), None);
    }
}

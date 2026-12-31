use super::postgres::{PostgresConfig, PostgresSource};
use super::{AuditRecord, AuditRun, ColumnInfo, ConnectorError, Source, SourceRow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::{Postgres, QueryBuilder};

#[derive(Clone, Serialize, Deserialize)]
pub struct RedshiftConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub database: String,
    pub schema: String,
    pub user: String,
    pub password: String,
    /// disable | prefer | require. Redshift connections default to require.
    #[serde(default = "default_ssl_mode")]
    pub ssl_mode: String,
}

impl std::fmt::Debug for RedshiftConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedshiftConfig")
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
    5439
}

fn default_ssl_mode() -> String {
    "require".into()
}

impl RedshiftConfig {
    fn to_postgres(&self) -> PostgresConfig {
        PostgresConfig {
            host: self.host.trim().to_string(),
            port: self.port,
            database: self.database.trim().to_string(),
            schema: self.schema.trim().to_string(),
            user: self.user.trim().to_string(),
            password: self.password.clone(),
            ssl_mode: self.ssl_mode.trim().to_string(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        // Redshift speaks the Postgres wire protocol and shares its host/identifier rules. Customer
        // Redshift Serverless hosts can live on private VPC addresses, which Postgres validation
        // already allows; only metadata/link-local/unspecified targets are blocked.
        self.to_postgres()
            .validate()
            .map_err(|e| e.replace("Postgres config:", "Redshift config:"))
    }
}

#[derive(Clone)]
pub struct RedshiftSource {
    inner: PostgresSource,
}

impl RedshiftSource {
    pub fn new(cfg: RedshiftConfig) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        Ok(Self {
            inner: PostgresSource::new(cfg.to_postgres())?,
        })
    }

    fn schema(&self) -> String {
        quote_identifier(&self.inner.schema)
    }

    /// Create and populate the three Redshift audit tables. Redshift has no JSONB, so JSON
    /// documents are stored as VARCHAR strings. Failures are non-fatal logging warnings.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        let schema = self.schema();
        for ddl in AUDIT_DDL {
            sqlx::query(&ddl.replace("{schema}", &schema))
                .execute(&self.inner.pool)
                .await
                .map_err(|e| rs_error("audit DDL", e))?;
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
        .execute(&self.inner.pool)
        .await
        .map_err(|e| rs_error("audit run insert", e))?;

        for chunk in records.chunks(100) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "INSERT INTO {schema}.RICOCHET_RECORD_LOGS (RUN_ID, SYNC_ID, RECORD_KEY, ACTION, DESTINATION_OBJECT, \
                 DESTINATION_RECORD_ID, CHANGED_FIELDS, FIELDS, MAPPING, ROW_HASH, ERROR, OCCURRED_AT) "
            ));
            qb.push_values(chunk, |mut b, record| {
                b.push_bind(record.run_id.to_string())
                    .push_bind(record.sync_id.to_string())
                    .push_bind(record.record_key.clone())
                    .push_bind(record.action.clone())
                    .push_bind(record.destination_object.clone())
                    .push_bind(record.destination_record_id.clone())
                    .push_bind(record.changed_fields.to_string())
                    .push_bind(record.fields.as_ref().map(Value::to_string))
                    .push_bind(record.lineage.to_string())
                    .push_bind(record.row_hash.clone())
                    .push_bind(record.error.clone())
                    .push_bind(record.occurred_at);
            });
            qb.build()
                .execute(&self.inner.pool)
                .await
                .map_err(|e| rs_error("audit record log insert", e))?;

            let successful: Vec<&AuditRecord> =
                chunk.iter().filter(|r| r.error.is_none()).collect();
            if !successful.is_empty() {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                    "INSERT INTO {schema}.RICOCHET_RECORD_HISTORY (SYNC_ID, RECORD_KEY, DESTINATION_OBJECT, CAPTURED_AT, \
                     RUN_ID, ACTION, FIELDS, CHANGED_FIELDS, MAPPING, ROW_HASH) "
                ));
                qb.push_values(successful, |mut b, record| {
                    b.push_bind(record.sync_id.to_string())
                        .push_bind(record.record_key.clone())
                        .push_bind(record.destination_object.clone())
                        .push_bind(record.occurred_at)
                        .push_bind(record.run_id.to_string())
                        .push_bind(record.action.clone())
                        .push_bind(
                            record
                                .fields
                                .as_ref()
                                .map(Value::to_string)
                                .unwrap_or_else(|| "null".into()),
                        )
                        .push_bind(record.changed_fields.to_string())
                        .push_bind(record.lineage.to_string())
                        .push_bind(record.row_hash.clone());
                });
                qb.build()
                    .execute(&self.inner.pool)
                    .await
                    .map_err(|e| rs_error("audit record history insert", e))?;
            }
        }
        Ok(())
    }

    /// Create and populate the three Redshift dbt stats tables in the configured schema.
    pub async fn write_dbt_stats(
        &self,
        payload: &super::dbt_stats::DbtStatsPayload,
    ) -> Result<(), ConnectorError> {
        let stats = super::dbt_stats::normalize(payload);
        let schema = self.schema();
        for (table, ddl) in [
            ("RICOCHET_DBT_RUNS", DBT_RUNS_DDL),
            ("RICOCHET_DBT_NODE_RUNS", DBT_NODE_RUNS_DDL),
            ("RICOCHET_DBT_LOGS", DBT_LOGS_DDL),
        ] {
            sqlx::query(&ddl.replace("{table}", &format!("{schema}.{table}")))
                .execute(&self.inner.pool)
                .await
                .map_err(|e| rs_error("dbt stats DDL", e))?;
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
        .execute(&self.inner.pool)
        .await
        .map_err(|e| rs_error("dbt run insert", e))?;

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
                .execute(&self.inner.pool)
                .await
                .map_err(|e| rs_error("dbt node insert", e))?;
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
                .execute(&self.inner.pool)
                .await
                .map_err(|e| rs_error("dbt log insert", e))?;
        }
        Ok(())
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        self.inner.query_json(sql).await
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR(64) NOT NULL, WORKSPACE_ID VARCHAR(64), PROJECT_NAME VARCHAR(1024), STATUS VARCHAR(65535), \
    EXIT_CODE BIGINT, DURATION_MS BIGINT, RUN_DURATION_MS BIGINT, NODE_COUNT BIGINT, \
    FAILED_NODES BIGINT, CREATED_AT TIMESTAMPTZ)";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR(64) NOT NULL, WORKSPACE_ID VARCHAR(64), NODE_ID VARCHAR(65535), STATUS VARCHAR(65535), \
    RUNTIME_SECONDS DOUBLE PRECISION, THREAD VARCHAR(65535), ROWS_AFFECTED BIGINT, ERROR VARCHAR(16000), \
    CREATED_AT TIMESTAMPTZ)";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR(64) NOT NULL, WORKSPACE_ID VARCHAR(64), STREAM VARCHAR(16), CONTENT VARCHAR(65535), \
    CREATED_AT TIMESTAMPTZ)";

const AUDIT_DDL: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_SYNC_RUNS (\
        RUN_ID VARCHAR(64) NOT NULL, WORKSPACE_ID VARCHAR(64), SYNC_ID VARCHAR(64), SYNC_NAME VARCHAR(255), \
        STARTED_AT TIMESTAMPTZ, FINISHED_AT TIMESTAMPTZ, STATUS VARCHAR(32), \
        ROWS_READ BIGINT, ROWS_INSERTED BIGINT, ROWS_UPDATED BIGINT, ROWS_DELETED BIGINT, \
        ROWS_CLEARED BIGINT, ROWS_SKIPPED BIGINT, ROWS_FAILED BIGINT, ERROR VARCHAR(65535))",
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_RECORD_LOGS (\
        RUN_ID VARCHAR(64), SYNC_ID VARCHAR(64), RECORD_KEY VARCHAR(65535), ACTION VARCHAR(32), DESTINATION_OBJECT VARCHAR(255), \
        DESTINATION_RECORD_ID VARCHAR(255), CHANGED_FIELDS VARCHAR(65535), FIELDS VARCHAR(65535), MAPPING VARCHAR(65535), ROW_HASH VARCHAR(64), \
        ERROR VARCHAR(65535), OCCURRED_AT TIMESTAMPTZ)",
    "CREATE TABLE IF NOT EXISTS {schema}.RICOCHET_RECORD_HISTORY (\
        SYNC_ID VARCHAR(64), RECORD_KEY VARCHAR(65535), DESTINATION_OBJECT VARCHAR(255), CAPTURED_AT TIMESTAMPTZ, \
        RUN_ID VARCHAR(64), ACTION VARCHAR(32), FIELDS VARCHAR(65535), CHANGED_FIELDS VARCHAR(65535), MAPPING VARCHAR(65535), ROW_HASH VARCHAR(64))",
];

fn quote_identifier(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn rs_error(context: &str, err: sqlx::Error) -> ConnectorError {
    ConnectorError::new(format!("Redshift {context} failed: {err}"))
}

#[async_trait]
impl Source for RedshiftSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        self.inner
            .fetch_rows(table, key_column, model_columns)
            .await
    }

    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, ConnectorError> {
        self.inner.columns(table).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base_config() -> RedshiftConfig {
        RedshiftConfig {
            host: "cluster.example.us-east-1.redshift.amazonaws.com".into(),
            port: 5439,
            database: "analytics".into(),
            schema: "public".into(),
            user: "loader".into(),
            password: "secret".into(),
            ssl_mode: "require".into(),
        }
    }

    #[test]
    fn defaults_and_validation() {
        let parsed: RedshiftConfig = serde_json::from_value(json!({
            "host": "redshift.example.com",
            "database": "analytics",
            "schema": "public",
            "user": "loader",
            "password": "secret"
        }))
        .unwrap();
        assert_eq!(parsed.port, 5439);
        assert_eq!(parsed.ssl_mode, "require");
        assert!(parsed.validate().is_ok());
        let mut loopback = base_config();
        loopback.host = "localhost".into();
        if !super::super::loopback_connectors_allowed() {
            assert!(loopback.validate().is_err());
        }
        let mut bad = base_config();
        bad.host = "http://127.0.0.1:5439".into();
        assert!(bad.validate().is_err());
        bad = base_config();
        bad.password = String::new();
        assert!(bad.validate().is_err());
        bad = base_config();
        bad.database = "db; DROP TABLE x".into();
        assert!(bad.validate().is_err());
        bad = base_config();
        bad.ssl_mode = "verify-full".into();
        assert!(bad.validate().is_err());
    }

    #[test]
    fn debug_redacts_password() {
        let debug = format!("{:?}", base_config());
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn private_vpc_hosts_are_allowed() {
        let mut cfg = base_config();
        cfg.host = "10.0.0.5".into();
        assert!(cfg.validate().is_ok());
    }
}

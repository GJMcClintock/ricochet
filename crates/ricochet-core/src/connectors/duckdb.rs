use super::{normalize_cell, AuditRecord, AuditRun, ColumnInfo, ConnectorError, Source, SourceRow};
use crate::models::{valid_identifier, valid_table_name};
use async_trait::async_trait;
use duckdb::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Serialize, Deserialize)]
pub struct DuckDbConfig {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
}

impl std::fmt::Debug for DuckDbConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbConfig")
            .field("path", &self.path)
            .field("schema", &self.schema)
            .finish()
    }
}

impl DuckDbConfig {
    pub fn validate(&self) -> Result<(), String> {
        let path = self.path.trim();
        if path.is_empty() {
            return Err("DuckDB config: path is required".into());
        }
        if path.len() > 4096 {
            return Err("DuckDB config: path is too long".into());
        }
        if path.chars().any(|c| c.is_control()) {
            return Err("DuckDB config: path must not contain control characters".into());
        }
        if path == ":memory:" || path.is_empty() {
            return Err(
                "DuckDB config: persistent file path is required (in-memory databases cannot be a warehouse)"
                    .into(),
            );
        }
        if let Some(schema) = &self.schema {
            if !valid_identifier(schema.trim()) {
                return Err(
                    "DuckDB config: schema must be a simple identifier (letters, digits, _, $)"
                        .into(),
                );
            }
        }
        Ok(())
    }

    pub fn effective_schema(&self) -> String {
        self.schema
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("main")
            .to_string()
    }
}

#[derive(Clone)]
pub struct DuckDbSource {
    path: String,
    schema: String,
}

impl DuckDbSource {
    pub fn new(cfg: DuckDbConfig) -> Result<Self, ConnectorError> {
        cfg.validate().map_err(ConnectorError::new)?;
        Ok(Self {
            path: cfg.path.trim().to_string(),
            schema: cfg.effective_schema(),
        })
    }

    fn connect(&self) -> Result<Connection, ConnectorError> {
        Connection::open(&self.path).map_err(|e| {
            ConnectorError::new(format!(
                "could not open DuckDB database '{}': {e}",
                self.path
            ))
        })
    }

    fn table_parts(&self, table: &str) -> Result<(String, String), ConnectorError> {
        if !valid_table_name(table) {
            return Err(ConnectorError::new(format!(
                "invalid DuckDB table name '{table}'"
            )));
        }
        let parts: Vec<&str> = table.split('.').collect();
        Ok(match parts.as_slice() {
            [t] => (self.schema.clone(), (*t).to_string()),
            [s, t] => ((*s).to_string(), (*t).to_string()),
            _ => {
                return Err(ConnectorError::new(format!(
                    "DuckDB table '{table}' must be table or schema.table"
                )))
            }
        })
    }

    fn qualified(&self, schema: &str, table: &str) -> String {
        format!("\"{schema}\".\"{table}\"")
    }

    fn query_objects(
        conn: &Connection,
        sql: &str,
    ) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let trimmed = sql.trim().trim_end_matches(';');
        let wrapped = format!("SELECT to_json(t) AS __row FROM ({trimmed}) t");
        let mut stmt = conn
            .prepare(&wrapped)
            .map_err(|e| ConnectorError::new(format!("DuckDB query failed: {e}")))?;
        let mut rows = stmt
            .query([])
            .map_err(|e| ConnectorError::new(format!("DuckDB query failed: {e}")))?;
        let mut out = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| ConnectorError::new(format!("DuckDB row read failed: {e}")))?
        {
            let text: String = row
                .get(0)
                .map_err(|e| ConnectorError::new(format!("DuckDB row read failed: {e}")))?;
            let value: Value = serde_json::from_str(&text).map_err(|e| {
                ConnectorError::new(format!("DuckDB returned invalid JSON row data: {e}"))
            })?;
            if let Value::Object(map) = value {
                out.push(map);
            }
        }
        Ok(out)
    }

    /// Create and populate the three DuckDB audit tables in the configured schema.
    pub async fn write_audit(
        &self,
        run: &AuditRun,
        records: &[AuditRecord],
    ) -> Result<(), ConnectorError> {
        let conn = self.connect()?;
        for (table, ddl) in [
            ("RICOCHET_SYNC_RUNS", AUDIT_RUNS_DDL),
            ("RICOCHET_RECORD_LOGS", AUDIT_LOGS_DDL),
            ("RICOCHET_RECORD_HISTORY", AUDIT_HISTORY_DDL),
        ] {
            let sql = ddl.replace("{table}", &self.qualified(&self.schema, table));
            conn.execute_batch(&sql)
                .map_err(|e| ConnectorError::new(format!("DuckDB audit DDL failed: {e}")))?;
        }
        let finished = run.finished_at.unwrap_or(run.started_at);
        let run_sql = format!(
            "INSERT INTO {} (RUN_ID, WORKSPACE_ID, SYNC_ID, SYNC_NAME, STARTED_AT, FINISHED_AT, STATUS, \
             ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED, ROWS_CLEARED, ROWS_SKIPPED, ROWS_FAILED, ERROR) \
             VALUES ({}, {}, {}, {}, CAST({} AS TIMESTAMPTZ), CAST({} AS TIMESTAMPTZ), {}, {}, {}, {}, {}, {}, {}, {}, {})",
            self.qualified(&self.schema, "RICOCHET_SYNC_RUNS"),
            duck_literal(&run.run_id.to_string()),
            duck_literal(&run.workspace_id.to_string()),
            duck_literal(&run.sync_id.to_string()),
            duck_literal(&run.sync_name),
            duck_literal(&run.started_at.to_rfc3339()),
            duck_literal(&finished.to_rfc3339()),
            duck_literal(&run.status),
            run.rows_read,
            run.rows_inserted,
            run.rows_updated,
            run.rows_deleted,
            run.rows_cleared,
            run.rows_skipped,
            run.rows_failed,
            duck_opt_literal(run.error.as_deref()),
        );
        conn.execute_batch(&run_sql)
            .map_err(|e| ConnectorError::new(format!("DuckDB audit run insert failed: {e}")))?;

        for chunk in records.chunks(50) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|record| {
                    format!(
                        "({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, CAST({} AS TIMESTAMPTZ))",
                        duck_literal(&record.run_id.to_string()),
                        duck_literal(&record.sync_id.to_string()),
                        duck_literal(&record.record_key),
                        duck_literal(&record.action),
                        duck_literal(&record.destination_object),
                        duck_opt_literal(record.destination_record_id.as_deref()),
                        duck_literal(&record.changed_fields.to_string()),
                        duck_opt_literal(record.fields.as_ref().map(|f| f.to_string()).as_deref()),
                        duck_literal(&record.lineage.to_string()),
                        duck_opt_literal(record.row_hash.as_deref()),
                        duck_opt_literal(record.error.as_deref()),
                        duck_literal(&record.occurred_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (RUN_ID, SYNC_ID, RECORD_KEY, ACTION, DESTINATION_OBJECT, \
                 DESTINATION_RECORD_ID, CHANGED_FIELDS, FIELDS, MAPPING, ROW_HASH, ERROR, OCCURRED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_RECORD_LOGS"),
                rows.join(", ")
            );
            conn.execute_batch(&sql)
                .map_err(|e| ConnectorError::new(format!("DuckDB audit log insert failed: {e}")))?;

            let history: Vec<String> = chunk
                .iter()
                .filter(|r| r.error.is_none())
                .map(|record| {
                    format!(
                        "({}, {}, {}, CAST({} AS TIMESTAMPTZ), {}, {}, {}, {}, {}, {})",
                        duck_literal(&record.sync_id.to_string()),
                        duck_literal(&record.record_key),
                        duck_literal(&record.destination_object),
                        duck_literal(&record.occurred_at.to_rfc3339()),
                        duck_literal(&record.run_id.to_string()),
                        duck_literal(&record.action),
                        duck_literal(
                            &record
                                .fields
                                .as_ref()
                                .map(Value::to_string)
                                .unwrap_or_else(|| "null".into())
                        ),
                        duck_literal(&record.changed_fields.to_string()),
                        duck_literal(&record.lineage.to_string()),
                        duck_opt_literal(record.row_hash.as_deref()),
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
                conn.execute_batch(&sql).map_err(|e| {
                    ConnectorError::new(format!("DuckDB audit history insert failed: {e}"))
                })?;
            }
        }
        Ok(())
    }

    /// Create and populate the three DuckDB dbt stats tables in the configured schema.
    pub async fn write_dbt_stats(
        &self,
        payload: &super::dbt_stats::DbtStatsPayload,
    ) -> Result<(), ConnectorError> {
        let stats = super::dbt_stats::normalize(payload);
        let conn = self.connect()?;
        for (table, ddl) in [
            ("RICOCHET_DBT_RUNS", DBT_RUNS_DDL),
            ("RICOCHET_DBT_NODE_RUNS", DBT_NODE_RUNS_DDL),
            ("RICOCHET_DBT_LOGS", DBT_LOGS_DDL),
        ] {
            let sql = ddl.replace("{table}", &self.qualified(&self.schema, table));
            conn.execute_batch(&sql)
                .map_err(|e| ConnectorError::new(format!("DuckDB dbt stats DDL failed: {e}")))?;
        }
        let run = &stats.run;
        let run_sql = format!(
            "INSERT INTO {} (JOB_ID, WORKSPACE_ID, PROJECT_NAME, STATUS, EXIT_CODE, DURATION_MS, \
             RUN_DURATION_MS, NODE_COUNT, FAILED_NODES, CREATED_AT) \
             VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, CAST({} AS TIMESTAMPTZ))",
            self.qualified(&self.schema, "RICOCHET_DBT_RUNS"),
            duck_literal(&run.job_id),
            duck_literal(&run.workspace_id),
            duck_opt_literal(run.project_name.as_deref()),
            duck_literal(&run.status),
            duck_opt_i64(run.exit_code),
            run.duration_ms,
            run.run_duration_ms,
            run.node_count,
            run.failed_nodes,
            duck_literal(&run.created_at.to_rfc3339()),
        );
        conn.execute_batch(&run_sql)
            .map_err(|e| ConnectorError::new(format!("DuckDB dbt run insert failed: {e}")))?;

        for chunk in stats.nodes.chunks(50) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|node| {
                    format!(
                        "({}, {}, {}, {}, {}, {}, {}, {}, CAST({} AS TIMESTAMPTZ))",
                        duck_literal(&node.job_id),
                        duck_literal(&node.workspace_id),
                        duck_literal(&node.node_id),
                        duck_literal(&node.status),
                        node.runtime_seconds,
                        duck_opt_literal(node.thread.as_deref()),
                        duck_opt_i64(node.rows_affected),
                        duck_opt_literal(node.error.as_deref()),
                        duck_literal(&node.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, NODE_ID, STATUS, RUNTIME_SECONDS, THREAD, \
                 ROWS_AFFECTED, ERROR, CREATED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_DBT_NODE_RUNS"),
                rows.join(", ")
            );
            conn.execute_batch(&sql)
                .map_err(|e| ConnectorError::new(format!("DuckDB dbt node insert failed: {e}")))?;
        }

        for chunk in stats.logs.chunks(10) {
            let rows: Vec<String> = chunk
                .iter()
                .map(|log| {
                    format!(
                        "({}, {}, {}, {}, CAST({} AS TIMESTAMPTZ))",
                        duck_literal(&log.job_id),
                        duck_literal(&log.workspace_id),
                        duck_literal(log.stream),
                        duck_literal(&log.content),
                        duck_literal(&log.created_at.to_rfc3339()),
                    )
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (JOB_ID, WORKSPACE_ID, STREAM, CONTENT, CREATED_AT) VALUES {}",
                self.qualified(&self.schema, "RICOCHET_DBT_LOGS"),
                rows.join(", ")
            );
            conn.execute_batch(&sql)
                .map_err(|e| ConnectorError::new(format!("DuckDB dbt log insert failed: {e}")))?;
        }
        Ok(())
    }

    pub async fn query_json(&self, sql: &str) -> Result<Vec<Map<String, Value>>, ConnectorError> {
        let conn = self.connect()?;
        Self::query_objects(&conn, sql)
    }
}

const DBT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, PROJECT_NAME VARCHAR, STATUS VARCHAR, \
    EXIT_CODE BIGINT, DURATION_MS BIGINT, RUN_DURATION_MS BIGINT, NODE_COUNT BIGINT, \
    FAILED_NODES BIGINT, CREATED_AT TIMESTAMPTZ)";
const DBT_NODE_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, NODE_ID VARCHAR, STATUS VARCHAR, \
    RUNTIME_SECONDS DOUBLE, THREAD VARCHAR, ROWS_AFFECTED BIGINT, ERROR VARCHAR, \
    CREATED_AT TIMESTAMPTZ)";
const DBT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    JOB_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, STREAM VARCHAR, CONTENT VARCHAR, \
    CREATED_AT TIMESTAMPTZ)";

fn duck_opt_i64(value: Option<i64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "NULL".into())
}

const AUDIT_RUNS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID VARCHAR NOT NULL, WORKSPACE_ID VARCHAR, SYNC_ID VARCHAR, SYNC_NAME VARCHAR, \
    STARTED_AT TIMESTAMPTZ, FINISHED_AT TIMESTAMPTZ, STATUS VARCHAR, \
    ROWS_READ BIGINT, ROWS_INSERTED BIGINT, ROWS_UPDATED BIGINT, ROWS_DELETED BIGINT, \
    ROWS_CLEARED BIGINT, ROWS_SKIPPED BIGINT, ROWS_FAILED BIGINT, ERROR VARCHAR)";
const AUDIT_LOGS_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    RUN_ID VARCHAR, SYNC_ID VARCHAR, RECORD_KEY VARCHAR, ACTION VARCHAR, DESTINATION_OBJECT VARCHAR, \
    DESTINATION_RECORD_ID VARCHAR, CHANGED_FIELDS VARCHAR, FIELDS VARCHAR, MAPPING VARCHAR, ROW_HASH VARCHAR, \
    ERROR VARCHAR, OCCURRED_AT TIMESTAMPTZ)";
const AUDIT_HISTORY_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (\
    SYNC_ID VARCHAR, RECORD_KEY VARCHAR, DESTINATION_OBJECT VARCHAR, CAPTURED_AT TIMESTAMPTZ, \
    RUN_ID VARCHAR, ACTION VARCHAR, FIELDS VARCHAR, CHANGED_FIELDS VARCHAR, MAPPING VARCHAR, ROW_HASH VARCHAR)";

fn duck_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn duck_opt_literal(value: Option<&str>) -> String {
    value.map(duck_literal).unwrap_or_else(|| "NULL".into())
}

#[async_trait]
impl Source for DuckDbSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let (schema, table_name) = self.table_parts(table)?;
        if !valid_identifier(key_column) {
            return Err(ConnectorError::new(format!(
                "invalid DuckDB column name '{key_column}'"
            )));
        }
        let mut projections = vec![format!("\"{key_column}\" AS \"__key\"")];
        for (i, column) in model_columns.iter().enumerate() {
            if !valid_identifier(column) {
                return Err(ConnectorError::new(format!(
                    "invalid DuckDB column name '{column}'"
                )));
            }
            projections.push(format!("\"{column}\" AS \"c{i}\""));
        }
        let sql = format!(
            "SELECT {} FROM {}",
            projections.join(", "),
            self.qualified(&schema, &table_name)
        );
        let conn = self.connect()?;
        let raw_rows = Self::query_objects(&conn, &sql)?;
        let mut rows = Vec::with_capacity(raw_rows.len());
        for mut raw in raw_rows {
            let key_value = raw.remove("__key").unwrap_or(Value::Null);
            let key = super::key_to_string(&key_value).ok_or_else(|| {
                ConnectorError::new(format!(
                    "DuckDB row has a NULL or unsupported key in column '{key_column}'"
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
        let sql = format!(
            "SELECT column_name AS name, data_type AS data_type FROM information_schema.columns \
             WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
            duck_literal(&schema),
            duck_literal(&table_name)
        );
        let conn = self.connect()?;
        let rows = Self::query_objects(&conn, &sql)?;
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
                    .unwrap_or("VARCHAR")
                    .to_string(),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> DuckDbConfig {
        DuckDbConfig {
            path: "/tmp/ricochet-test.duckdb".into(),
            schema: None,
        }
    }

    #[test]
    fn config_validation_rejects_memory_and_control_chars() {
        assert!(config().validate().is_ok());
        let mut cfg = config();
        cfg.path = ":memory:".into();
        assert!(cfg.validate().is_err());
        cfg = config();
        cfg.path = "bad\npath".into();
        assert!(cfg.validate().is_err());
        cfg = config();
        cfg.path = "".into();
        assert!(cfg.validate().is_err());
        cfg = config();
        cfg.schema = Some("bad schema".into());
        assert!(cfg.validate().is_err());
        cfg = config();
        cfg.schema = Some("mart".into());
        assert_eq!(cfg.effective_schema(), "mart");
        assert_eq!(config().effective_schema(), "main");
    }

    #[test]
    fn table_parts_accept_schema_and_table() {
        let source = DuckDbSource::new(config()).unwrap();
        assert_eq!(
            source.table_parts("accounts").unwrap(),
            ("main".into(), "accounts".into())
        );
        assert_eq!(
            source.table_parts("mart.accounts").unwrap(),
            ("mart".into(), "accounts".into())
        );
        assert!(source.table_parts("a.b.c").is_err());
        assert!(source.table_parts("accounts; DROP").is_err());
    }

    #[tokio::test]
    async fn duckdb_source_columns_audit_and_query_json() {
        let path = std::env::temp_dir().join(format!(
            "ricochet_duckdb_test_{}.duckdb",
            uuid::Uuid::new_v4().simple()
        ));
        let path_str = path.to_string_lossy().to_string();
        {
            let conn = Connection::open(&path).expect("open duckdb test file");
            conn.execute_batch(
                "CREATE SCHEMA mart; \
                 CREATE TABLE mart.accounts (account_key VARCHAR, account_name VARCHAR, employees INTEGER, active BOOLEAN); \
                 INSERT INTO mart.accounts VALUES ('A1', 'Northwind', 85, true), ('A2', NULL, 42, false);",
            )
            .expect("seed duckdb table");
        }
        let source = DuckDbSource::new(DuckDbConfig {
            path: path_str.clone(),
            schema: Some("mart".into()),
        })
        .expect("construct DuckDB source");
        let columns = ["account_name", "employees", "active"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>();
        let rows = source
            .fetch_rows("accounts", "account_key", &columns)
            .await
            .expect("fetch duckdb rows");
        assert_eq!(rows.len(), 2);
        let a1 = rows.iter().find(|r| r.key == "A1").unwrap();
        assert_eq!(a1.values["account_name"], Value::String("Northwind".into()));
        assert_eq!(a1.values["employees"], Value::String("85".into()));
        assert_eq!(a1.values["active"], Value::String("true".into()));
        let a2 = rows.iter().find(|r| r.key == "A2").unwrap();
        assert_eq!(a2.values["account_name"], Value::Null);

        let cols = source
            .columns("mart.accounts")
            .await
            .expect("duckdb columns");
        assert_eq!(
            cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["account_key", "account_name", "employees", "active"]
        );

        let queried = source
            .query_json("SELECT account_name FROM mart.accounts WHERE account_key = 'A1'")
            .await
            .expect("duckdb query_json");
        assert_eq!(queried.len(), 1);
        assert_eq!(
            queried[0]["account_name"],
            Value::String("Northwind".into())
        );

        let run_id = uuid::Uuid::new_v4();
        let workspace_id = uuid::Uuid::new_v4();
        let sync_id = uuid::Uuid::new_v4();
        let started = chrono::Utc::now();
        let audit_run = AuditRun {
            run_id,
            workspace_id,
            sync_id,
            sync_name: "Accounts".into(),
            started_at: started,
            finished_at: Some(started),
            status: "success".into(),
            rows_read: 2,
            rows_inserted: 2,
            rows_updated: 0,
            rows_deleted: 0,
            rows_cleared: 0,
            rows_skipped: 0,
            rows_failed: 0,
            error: None,
        };
        let log = AuditRecord {
            run_id,
            sync_id,
            record_key: "A1".into(),
            action: "insert".into(),
            destination_object: "Account".into(),
            destination_record_id: Some("001A".into()),
            fields: Some(serde_json::json!({"Name": "Northwind"})),
            changed_fields: serde_json::json!({"Name": {"from": null, "to": "Northwind"}}),
            lineage: serde_json::json!([{"raw_column": "acct_name", "model_column": "account_name", "destination_field": "Name"}]),
            row_hash: Some("abc123".into()),
            error: None,
            occurred_at: started,
        };
        source
            .write_audit(&audit_run, &[log])
            .await
            .expect("write duckdb audit");
        let dbt_job = uuid::Uuid::new_v4();
        source
            .write_dbt_stats(&crate::connectors::dbt_stats::DbtStatsPayload {
                job_id: dbt_job,
                workspace_id,
                project_name: Some("analytics".into()),
                run: serde_json::json!({"status": "success", "exit_code": 0}),
                nodes: vec![serde_json::json!({
                    "node_id": "model.a",
                    "status": "success",
                    "runtime_seconds": 1.25,
                    "rows_affected": 3
                })],
                stdout: "line one\nline two".into(),
                stderr: "warn".into(),
            })
            .await
            .expect("write duckdb dbt stats");

        let conn = Connection::open(&path).unwrap();
        let dbt_logs: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT CONTENT FROM mart.RICOCHET_DBT_LOGS WHERE JOB_ID = ? ORDER BY STREAM DESC")
                .unwrap();
            let rows = stmt
                .query_map([dbt_job.to_string()], |row| row.get(0))
                .unwrap();
            rows.map(|r| r.unwrap()).collect()
        };
        assert_eq!(dbt_logs, vec!["line one\nline two", "warn"]);
        let dbt_nodes: i64 = conn
            .query_row(
                "SELECT count(*) FROM mart.RICOCHET_DBT_NODE_RUNS WHERE JOB_ID = ?",
                [dbt_job.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(dbt_nodes, 1);
        let runs: i64 = conn
            .query_row(
                "SELECT count(*) FROM mart.RICOCHET_SYNC_RUNS WHERE RUN_ID = ?",
                [run_id.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(runs, 1);
        let logs: i64 = conn
            .query_row(
                "SELECT count(*) FROM mart.RICOCHET_RECORD_LOGS",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(logs, 1);
        let history: i64 = conn
            .query_row(
                "SELECT count(*) FROM mart.RICOCHET_RECORD_HISTORY",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(history, 1);
        drop(conn);
        let _ = std::fs::remove_file(&path);
    }
}

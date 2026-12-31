use chrono::{TimeZone, Utc};
use ricochet::connectors::postgres::{PostgresConfig, PostgresSource};
use ricochet::connectors::{AuditRecord, AuditRun, Source};
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use std::str::FromStr;
use uuid::Uuid;

fn url_password(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split('/').next()?;
    let userinfo = authority.rsplit_once('@')?.0;
    userinfo.split_once(':').map(|(_, p)| p.to_string())
}

#[tokio::test]
async fn postgres_source_reads_rows_columns_and_writes_audit() {
    // Loopback Postgres is allowed only for connector tests (hosted production leaves this unset).
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let admin_url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://localhost/postgres".into());
    let (base, _) = admin_url
        .rsplit_once('/')
        .expect("TEST_DATABASE_URL must include a database path");
    let db_name = format!("ricochet_pg_test_{}", Uuid::new_v4().simple());
    let admin = PgPool::connect(&admin_url)
        .await
        .expect("connect to Postgres admin database");
    let opts = PgConnectOptions::from_str(&admin_url).expect("parse TEST_DATABASE_URL");
    let host = opts.get_host().to_string();
    let port = opts.get_port();
    let user: String = sqlx::query_scalar("SELECT current_user")
        .fetch_one(&admin)
        .await
        .expect("read current user");
    let password = url_password(&admin_url).unwrap_or_else(|| "unused".into());
    sqlx::query(&format!("CREATE DATABASE \"{db_name}\""))
        .execute(&admin)
        .await
        .expect("create test database");

    let test_url = format!("{base}/{db_name}");
    let pool = PgPool::connect(&test_url)
        .await
        .expect("connect test database");
    sqlx::query("CREATE SCHEMA test_schema")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE test_schema.accounts (\
            account_key TEXT PRIMARY KEY, account_name TEXT, employees INTEGER, \
            active BOOLEAN, meta JSONB, notes TEXT)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO test_schema.accounts (account_key, account_name, employees, active, meta, notes) VALUES \
         ('A1', 'Northwind', 85, true, '{\"tier\":\"gold\"}'::jsonb, NULL), \
         ('A2', NULL, 42, false, '[\"x\",\"y\"]'::jsonb, 'note')",
    )
    .execute(&pool)
    .await
    .unwrap();

    let config = PostgresConfig {
        host,
        port,
        database: db_name.clone(),
        schema: "test_schema".into(),
        user,
        password,
        ssl_mode: "disable".into(),
    };
    let source = PostgresSource::new(config).expect("construct Postgres source");

    let columns = ["account_name", "employees", "active", "meta", "notes"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let rows = source
        .fetch_rows("test_schema.accounts", "account_key", &columns)
        .await
        .expect("fetch rows");
    assert_eq!(rows.len(), 2);
    let a1 = rows.iter().find(|r| r.key == "A1").expect("A1 row");
    assert_eq!(a1.values["account_name"], json!("Northwind"));
    assert_eq!(a1.values["employees"], json!("85"));
    assert_eq!(a1.values["active"], json!("true"));
    assert_eq!(a1.values["meta"], json!("{\"tier\":\"gold\"}"));
    assert_eq!(a1.values["notes"], Value::Null);
    let a2 = rows.iter().find(|r| r.key == "A2").expect("A2 row");
    assert_eq!(a2.values["account_name"], Value::Null);
    assert_eq!(a2.values["employees"], json!("42"));
    assert_eq!(a2.values["active"], json!("false"));
    assert_eq!(a2.values["meta"], json!("[\"x\",\"y\"]"));
    assert_eq!(a2.values["notes"], json!("note"));

    // Unqualified table uses the configured schema; database.schema.table validates the database.
    let default_rows = source
        .fetch_rows("accounts", "account_key", &columns)
        .await
        .expect("fetch unqualified rows");
    assert_eq!(default_rows.len(), 2);
    let qualified = format!("{db_name}.test_schema.accounts");
    assert_eq!(
        source
            .fetch_rows(&qualified, "account_key", &columns)
            .await
            .expect("fetch qualified rows")
            .len(),
        2
    );
    assert!(source
        .fetch_rows("other_db.test_schema.accounts", "account_key", &columns)
        .await
        .is_err());

    let columns = source.columns("accounts").await.expect("columns");
    let pairs: Vec<(String, String)> = columns.into_iter().map(|c| (c.name, c.data_type)).collect();
    assert_eq!(
        pairs,
        vec![
            ("account_key".into(), "text".into()),
            ("account_name".into(), "text".into()),
            ("employees".into(), "integer".into()),
            ("active".into(), "boolean".into()),
            ("meta".into(), "jsonb".into()),
            ("notes".into(), "text".into()),
        ]
    );

    let run_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let sync_id = Uuid::new_v4();
    let started = Utc.with_ymd_and_hms(2026, 12, 30, 16, 0, 0).unwrap();
    let audit_run = AuditRun {
        run_id,
        workspace_id,
        sync_id,
        sync_name: "Accounts".into(),
        started_at: started,
        finished_at: Some(started + chrono::Duration::seconds(2)),
        status: "success".into(),
        rows_read: 12,
        rows_inserted: 4,
        rows_updated: 1,
        rows_deleted: 0,
        rows_cleared: 0,
        rows_skipped: 7,
        rows_failed: 0,
        error: None,
    };
    let log = |key: &str, error: Option<&str>| AuditRecord {
        run_id,
        sync_id,
        record_key: key.into(),
        action: "upsert".into(),
        destination_object: "Account".into(),
        destination_record_id: Some("001A".into()),
        fields: Some(json!({"Name": "Northwind"})),
        changed_fields: json!({"Name": {"from": null, "to": "Northwind"}}),
        lineage: json!([{"raw_column": "acct_name", "model_column": "account_name", "destination_field": "Name"}]),
        row_hash: Some("abc123".into()),
        error: error.map(str::to_string),
        occurred_at: started,
    };
    source
        .write_audit(
            &audit_run,
            &[log("A1", None), log("A2", Some("INVALID_FIELD"))],
        )
        .await
        .expect("write audit");

    for table in [
        "ricochet_sync_runs",
        "ricochet_record_logs",
        "ricochet_record_history",
    ] {
        let in_test_schema: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("test_schema.{table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            in_test_schema,
            "audit table missing from test_schema: {table}"
        );
        let in_public: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("public.{table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            !in_public,
            "audit table must not be created in public: {table}"
        );
    }

    let run_count: i64 = sqlx::query_scalar("SELECT count(*) FROM test_schema.RICOCHET_SYNC_RUNS")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(run_count, 1);
    let (status, rows_read, sync_name): (String, i64, String) = sqlx::query_as(
        "SELECT STATUS, ROWS_READ, SYNC_NAME FROM test_schema.RICOCHET_SYNC_RUNS WHERE RUN_ID = $1",
    )
    .bind(run_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "success");
    assert_eq!(rows_read, 12);
    assert_eq!(sync_name, "Accounts");

    let log_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM test_schema.RICOCHET_RECORD_LOGS WHERE RUN_ID = $1",
    )
    .bind(run_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(log_count, 2);
    let (changed, meta): (Value, Value) = sqlx::query_as(
        "SELECT CHANGED_FIELDS, MAPPING FROM test_schema.RICOCHET_RECORD_LOGS WHERE RECORD_KEY = 'A1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(changed["Name"]["to"], "Northwind");
    assert_eq!(meta[0]["destination_field"], "Name");
    let failed_error: Option<String> = sqlx::query_scalar(
        "SELECT ERROR FROM test_schema.RICOCHET_RECORD_LOGS WHERE RECORD_KEY = 'A2'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failed_error.as_deref(), Some("INVALID_FIELD"));

    let history_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM test_schema.RICOCHET_RECORD_HISTORY")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history_count, 1, "failed records are omitted from history");
    let history_key: String =
        sqlx::query_scalar("SELECT RECORD_KEY FROM test_schema.RICOCHET_RECORD_HISTORY")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history_key, "A1");

    // Re-running with existing audit tables exercises the idempotent DDL path.
    let mut second_run = audit_run.clone();
    second_run.run_id = Uuid::new_v4();
    source
        .write_audit(&second_run, &[])
        .await
        .expect("idempotent audit DDL");
    for table in [
        "ricochet_sync_runs",
        "ricochet_record_logs",
        "ricochet_record_history",
    ] {
        let in_test_schema: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("test_schema.{table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            in_test_schema,
            "audit table missing from test_schema: {table}"
        );
        let in_public: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("public.{table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            !in_public,
            "audit table must not be created in public: {table}"
        );
    }

    let run_count: i64 = sqlx::query_scalar("SELECT count(*) FROM test_schema.RICOCHET_SYNC_RUNS")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(run_count, 2);

    drop(source);
    pool.close().await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
    ))
    .execute(&admin)
    .await;
    admin.close().await;
}

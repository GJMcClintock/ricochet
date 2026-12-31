use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{TimeZone, Utc};
use ricochet::config::Cipher;
use ricochet::connectors::bigquery::{BigQueryConfig, BigQuerySource};
use ricochet::connectors::clickhouse::{ClickHouseConfig, ClickHouseSource};
use ricochet::connectors::databricks::{DatabricksAuth, DatabricksConfig, DatabricksSource};
use ricochet::connectors::redshift::{RedshiftConfig, RedshiftSource};
use ricochet::connectors::{query_warehouse_json, AuditRecord, AuditRun, Source};
use ricochet::models::{ConnectionKind, ConnectionRow};
use rsa::pkcs8::{EncodePrivateKey, LineEnding};
use rsa::RsaPrivateKey;
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

fn test_private_key_pem() -> String {
    let mut rng = rand::thread_rng();
    let key = RsaPrivateKey::new(&mut rng, 2048).expect("generate test RSA key");
    key.to_pkcs8_pem(LineEnding::LF)
        .expect("encode test key")
        .to_string()
}

fn form_decode(body: &str) -> HashMap<String, String> {
    body.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| {
            let decode = |s: &str| {
                s.replace('+', " ")
                    .replace("%2F", "/")
                    .replace("%3A", ":")
                    .replace("%40", "@")
                    .replace("%2D", "-")
            };
            (decode(k), decode(v))
        })
        .collect()
}

fn sample_audit() -> (AuditRun, Vec<AuditRecord>) {
    let run_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let sync_id = Uuid::new_v4();
    let started = Utc.with_ymd_and_hms(2026, 12, 30, 16, 0, 0).unwrap();
    let run = AuditRun {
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
    (run, vec![log("A1", None), log("A2", Some("INVALID_FIELD"))])
}

fn sample_dbt_stats() -> ricochet::connectors::DbtStatsPayload {
    ricochet::connectors::DbtStatsPayload {
        job_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        project_name: Some("analytics".into()),
        run: json!({
            "status": "success",
            "exit_code": 0,
            "duration_ms": 12000,
            "run_duration_ms": 9000,
            "node_count": 1,
            "failed_nodes": 0
        }),
        nodes: vec![json!({
            "node_id": "model.accounts",
            "status": "success",
            "runtime_seconds": 1.5,
            "thread": "Thread-1",
            "rows_affected": 10
        })],
        stdout: "hello 'world'\nline".into(),
        stderr: "warn".into(),
    }
}

// ---------- BigQuery mock ----------

#[derive(Clone, Default)]
struct BqState {
    token_calls: Arc<AtomicUsize>,
    queries: Arc<Mutex<Vec<Value>>>,
    polls: Arc<AtomicUsize>,
    token_body: Arc<Mutex<String>>,
}

async fn bq_token(State(state): State<BqState>, body: Bytes) -> Response {
    let text = String::from_utf8_lossy(&body).to_string();
    let form = form_decode(&text);
    if form.get("grant_type").map(String::as_str)
        != Some("urn:ietf:params:oauth:grant-type:jwt-bearer")
        || !form
            .get("assertion")
            .is_some_and(|a| a.matches('.').count() == 2)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response();
    }
    *state.token_body.lock().unwrap() = text;
    state.token_calls.fetch_add(1, Ordering::SeqCst);
    Json(json!({"access_token": "bq-token", "expires_in": 3600})).into_response()
}

async fn bq_queries(
    State(state): State<BqState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some("Bearer bq-token")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    state.queries.lock().unwrap().push(body.clone());
    let query = body.get("query").and_then(Value::as_str).unwrap_or("");
    assert_eq!(body["formatOptions"]["useLegacySql"], false);
    if query.contains("INFORMATION_SCHEMA.COLUMNS") {
        return Json(json!({
            "jobComplete": true,
            "schema": {"fields": [{"name": "name"}, {"name": "type"}]},
            "rows": [
                {"f": [{"v": "account_key"}, {"v": "STRING"}]},
                {"f": [{"v": "account_name"}, {"v": "STRING"}]}
            ]
        }))
        .into_response();
    }
    if query.starts_with("SELECT ") {
        return Json(json!({
            "jobComplete": false,
            "jobReference": {"projectId": "test-project", "jobId": "job-1", "location": "US"}
        }))
        .into_response();
    }
    Json(json!({"jobComplete": true})).into_response()
}

async fn bq_query_status(
    State(state): State<BqState>,
    Path(_job_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some("Bearer bq-token")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let poll = state.polls.fetch_add(1, Ordering::SeqCst) + 1;
    if poll == 1 {
        return Json(json!({"jobComplete": false, "jobReference": {"jobId": "job-1"}}))
            .into_response();
    }
    Json(json!({
        "jobComplete": true,
        "jobReference": {"projectId": "test-project", "jobId": "job-1", "location": "US"},
        "schema": {"fields": [{"name": "__key"}, {"name": "c0"}, {"name": "c1"}]},
        "rows": [
            {"f": [{"v": "A1"}, {"v": "Northwind"}, {"v": "85"}]},
            {"f": [{"v": "A2"}, {"v": null}, {"v": "42"}]}
        ]
    }))
    .into_response()
}

#[tokio::test]
async fn bigquery_jwt_query_columns_audit_and_polling() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let state = BqState::default();
    let app = Router::new()
        .route("/", post(bq_token))
        .route(
            "/bigquery/v2/projects/test-project/queries",
            post(bq_queries),
        )
        .route(
            "/bigquery/v2/projects/test-project/queries/{job_id}",
            get(bq_query_status),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let base = format!("http://{addr}");
    let cfg = BigQueryConfig {
        project_id: "test-project".into(),
        dataset: "analytics".into(),
        client_email: "svc@test-project.iam.gserviceaccount.com".into(),
        private_key_pem: test_private_key_pem(),
        base_url: Some(base.clone()),
        token_url: Some(base.clone()),
    };
    let source = BigQuerySource::new(cfg, reqwest::Client::new()).expect("BigQuery source");
    let columns = ["account_name", "employees"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let rows = source
        .fetch_rows("analytics.accounts", "account_key", &columns)
        .await
        .expect("BigQuery fetch rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "A1");
    assert_eq!(rows[0].values["account_name"], json!("Northwind"));
    assert_eq!(rows[0].values["employees"], json!("85"));
    assert_eq!(rows[1].values["account_name"], Value::Null);

    let cols = source.columns("accounts").await.expect("BigQuery columns");
    assert_eq!(
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["account_key", "account_name"]
    );

    let (run, records) = sample_audit();
    source
        .write_audit(&run, &records)
        .await
        .expect("BigQuery audit");

    let dbt_stats = sample_dbt_stats();
    source
        .write_dbt_stats(&dbt_stats)
        .await
        .expect("BigQuery dbt stats");

    assert_eq!(state.token_calls.load(Ordering::SeqCst), 1, "token cached");
    let token_body = state.token_body.lock().unwrap().clone();
    let assertion = form_decode(&token_body).remove("assertion").unwrap();
    let payload = assertion.split('.').nth(1).unwrap();
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
    assert_eq!(claims["iss"], "svc@test-project.iam.gserviceaccount.com");
    assert!(claims["scope"].as_str().unwrap().contains("bigquery"));
    assert_eq!(claims["aud"], base);
    assert_eq!(state.polls.load(Ordering::SeqCst), 2);

    let queries = state.queries.lock().unwrap().clone();
    let texts: Vec<String> = queries
        .iter()
        .map(|q| q["query"].as_str().unwrap_or("").to_string())
        .collect();
    for table in [
        "RICOCHET_SYNC_RUNS",
        "RICOCHET_RECORD_LOGS",
        "RICOCHET_RECORD_HISTORY",
    ] {
        assert!(texts
            .iter()
            .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(table)));
        assert!(texts
            .iter()
            .any(|t| t.starts_with("INSERT INTO") && t.contains(table)));
    }
    assert!(texts
        .iter()
        .any(|t| t.contains("`test-project.analytics.RICOCHET_SYNC_RUNS`")));
    assert!(texts.iter().any(|t| t.contains("STRING")));
    assert!(texts
        .iter()
        .any(|t| t.contains("TIMESTAMP '2026-12-30T16:00:00+00:00'")));
    // Failed records are omitted from history: only one history row.
    let history_insert = texts
        .iter()
        .find(|t| t.starts_with("INSERT INTO") && t.contains("RICOCHET_RECORD_HISTORY"))
        .unwrap();
    assert_eq!(history_insert.matches("TIMESTAMP '").count(), 1);

    for table in [
        "RICOCHET_DBT_RUNS",
        "RICOCHET_DBT_NODE_RUNS",
        "RICOCHET_DBT_LOGS",
    ] {
        let qualified = format!("`test-project.analytics.{table}`");
        assert!(texts
            .iter()
            .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(&qualified)));
        assert!(texts
            .iter()
            .any(|t| t.starts_with("INSERT INTO") && t.contains(&qualified)));
    }
    let dbt_log_insert = texts
        .iter()
        .find(|t| t.starts_with("INSERT INTO") && t.contains("RICOCHET_DBT_LOGS"))
        .unwrap();
    assert!(dbt_log_insert.contains("hello \\'world\\'\\nline"));
    assert!(dbt_log_insert.contains("'stdout'") && dbt_log_insert.contains("'stderr'"));
}

// ---------- Databricks mock ----------

#[derive(Clone, Default)]
struct DbState {
    token_calls: Arc<AtomicUsize>,
    statements: Arc<Mutex<Vec<Value>>>,
    polls: Arc<AtomicUsize>,
    saw_basic_auth: Arc<Mutex<bool>>,
}

async fn db_token(State(state): State<DbState>, headers: HeaderMap, body: Bytes) -> Response {
    let form = form_decode(&String::from_utf8_lossy(&body));
    let expected = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("cid:secret")
    );
    if form.get("grant_type").map(String::as_str) != Some("client_credentials")
        || headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            != Some(expected.as_str())
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    *state.saw_basic_auth.lock().unwrap() = true;
    state.token_calls.fetch_add(1, Ordering::SeqCst);
    Json(json!({"access_token": "db-token", "expires_in": 3600})).into_response()
}

async fn db_statements(
    State(state): State<DbState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some("Bearer db-token")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    assert_eq!(body["warehouse_id"], "wh-1");
    assert_eq!(body["catalog"], "main");
    assert_eq!(body["schema"], "mart");
    assert_eq!(body["format"], "JSON_ARRAY");
    state.statements.lock().unwrap().push(body.clone());
    let statement = body["statement"].as_str().unwrap_or("");
    if statement.contains("information_schema.columns") {
        return Json(json!({
            "statement_id": "stmt-cols",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "schema": {"columns": [{"name": "name"}, {"name": "type"}]},
                "total_chunk_count": 1
            },
            "result": {"data_array": [["account_key", "STRING"], ["account_name", "STRING"]]}
        }))
        .into_response();
    }
    if statement.starts_with("SELECT ") {
        return Json(json!({
            "statement_id": "stmt-1",
            "status": {"state": "PENDING"}
        }))
        .into_response();
    }
    Json(json!({
        "statement_id": "stmt-ddl",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"schema": {"columns": []}, "total_chunk_count": 1},
        "result": {"data_array": []}
    }))
    .into_response()
}

async fn db_statement_status(
    State(state): State<DbState>,
    Path(_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some("Bearer db-token")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let poll = state.polls.fetch_add(1, Ordering::SeqCst) + 1;
    if poll == 1 {
        return Json(json!({"statement_id": "stmt-1", "status": {"state": "RUNNING"}}))
            .into_response();
    }
    Json(json!({
        "statement_id": "stmt-1",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "schema": {"columns": [{"name": "__key"}, {"name": "c0"}, {"name": "c1"}]},
            "total_chunk_count": 1
        },
        "result": {"data_array": [["A1", "Northwind", "85"], ["A2", null, 42]]}
    }))
    .into_response()
}

#[tokio::test]
async fn databricks_oauth_statements_columns_and_audit() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let state = DbState::default();
    let app = Router::new()
        .route("/oidc/v1/token", post(db_token))
        .route("/api/2.0/sql/statements", post(db_statements))
        .route("/api/2.0/sql/statements/{id}", get(db_statement_status))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let cfg = DatabricksConfig {
        host: format!("http://{addr}"),
        warehouse_id: "wh-1".into(),
        catalog: "main".into(),
        schema: "mart".into(),
        auth: DatabricksAuth {
            token: None,
            client_id: Some("cid".into()),
            client_secret: Some("secret".into()),
        },
    };
    let source = DatabricksSource::new(cfg, reqwest::Client::new()).expect("Databricks source");
    let columns = ["account_name", "employees"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let rows = source
        .fetch_rows("mart.accounts", "account_key", &columns)
        .await
        .expect("Databricks rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "A1");
    assert_eq!(rows[0].values["account_name"], json!("Northwind"));
    assert_eq!(rows[1].key, "A2");
    assert_eq!(rows[1].values["employees"], json!("42"));

    let cols = source
        .columns("accounts")
        .await
        .expect("Databricks columns");
    assert_eq!(
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["account_key", "account_name"]
    );

    let (run, records) = sample_audit();
    source
        .write_audit(&run, &records)
        .await
        .expect("Databricks audit");
    source
        .write_dbt_stats(&sample_dbt_stats())
        .await
        .expect("Databricks dbt stats");

    assert!(*state.saw_basic_auth.lock().unwrap());
    assert_eq!(state.token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.polls.load(Ordering::SeqCst), 2);
    let statements = state.statements.lock().unwrap().clone();
    let texts: Vec<String> = statements
        .iter()
        .map(|s| s["statement"].as_str().unwrap_or("").to_string())
        .collect();
    for table in [
        "RICOCHET_SYNC_RUNS",
        "RICOCHET_RECORD_LOGS",
        "RICOCHET_RECORD_HISTORY",
    ] {
        assert!(texts
            .iter()
            .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(table)));
        assert!(texts
            .iter()
            .any(|t| t.starts_with("INSERT INTO") && t.contains(table)));
    }
    assert!(texts
        .iter()
        .any(|t| t.contains("`main`.`mart`.`RICOCHET_SYNC_RUNS`")));
    assert!(texts.iter().any(|t| t.contains("USING DELTA")));
    for table in [
        "RICOCHET_DBT_RUNS",
        "RICOCHET_DBT_NODE_RUNS",
        "RICOCHET_DBT_LOGS",
    ] {
        let qualified = format!("`main`.`mart`.`{table}`");
        assert!(texts
            .iter()
            .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(&qualified)));
        assert!(texts
            .iter()
            .any(|t| t.starts_with("INSERT INTO") && t.contains(&qualified)));
    }
    let dbt_log_insert = texts
        .iter()
        .find(|t| t.starts_with("INSERT INTO") && t.contains("RICOCHET_DBT_LOGS"))
        .unwrap();
    assert!(dbt_log_insert.contains("hello \\'world\\'\\nline"));
}

// ---------- ClickHouse mock ----------

#[derive(Clone)]
struct ChRequest {
    query_param: Option<String>,
    body: String,
}

#[derive(Clone, Default)]
struct ChState {
    requests: Arc<Mutex<Vec<ChRequest>>>,
}

async fn ch_post(
    State(state): State<ChState>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if headers
        .get("x-clickhouse-user")
        .and_then(|v| v.to_str().ok())
        != Some("loader")
        || headers
            .get("x-clickhouse-key")
            .and_then(|v| v.to_str().ok())
            != Some("secret")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    assert_eq!(query.get("database").map(String::as_str), Some("analytics"));
    let query_param = query.get("query").cloned();
    let body_text = String::from_utf8_lossy(&body).to_string();
    state.requests.lock().unwrap().push(ChRequest {
        query_param: query_param.clone(),
        body: body_text.clone(),
    });
    if query_param
        .as_deref()
        .is_some_and(|q| q.contains("INSERT INTO"))
    {
        return (StatusCode::OK, "".to_string()).into_response();
    }
    if body_text.contains("system.columns") {
        return (
            [(header::CONTENT_TYPE, "application/json")],
            json!({"data": [
                {"name": "account_key", "data_type": "String"},
                {"name": "account_name", "data_type": "String"}
            ]})
            .to_string(),
        )
            .into_response();
    }
    if body_text.starts_with("SELECT ") {
        return (
            [(header::CONTENT_TYPE, "application/json")],
            json!({"data": [
                {"__key": "A1", "c0": "Northwind", "c1": 85},
                {"__key": "A2", "c0": null, "c1": 42}
            ]})
            .to_string(),
        )
            .into_response();
    }
    (StatusCode::OK, "".to_string()).into_response()
}

#[tokio::test]
async fn clickhouse_http_query_columns_audit_and_json_each_row() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let state = ChState::default();
    let app = Router::new()
        .route("/", post(ch_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let cfg = ClickHouseConfig {
        host: "127.0.0.1".into(),
        port: addr.port(),
        database: "analytics".into(),
        user: "loader".into(),
        password: "secret".into(),
        secure: false,
    };
    let source = ClickHouseSource::new(cfg, reqwest::Client::new()).expect("ClickHouse source");
    let columns = ["account_name", "employees"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let rows = source
        .fetch_rows("accounts", "account_key", &columns)
        .await
        .expect("ClickHouse rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "A1");
    assert_eq!(rows[0].values["account_name"], json!("Northwind"));
    assert_eq!(rows[0].values["employees"], json!("85"));
    assert_eq!(rows[1].values["account_name"], Value::Null);

    let cols = source
        .columns("accounts")
        .await
        .expect("ClickHouse columns");
    assert_eq!(
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["account_key", "account_name"]
    );

    let (run, records) = sample_audit();
    source
        .write_audit(&run, &records)
        .await
        .expect("ClickHouse audit");

    let requests = state.requests.lock().unwrap().clone();
    let ddl: Vec<String> = requests
        .iter()
        .filter(|r| r.query_param.is_none())
        .map(|r| r.body.clone())
        .collect();
    for table in [
        "RICOCHET_SYNC_RUNS",
        "RICOCHET_RECORD_LOGS",
        "RICOCHET_RECORD_HISTORY",
    ] {
        assert!(ddl
            .iter()
            .any(|s| s.starts_with("CREATE TABLE IF NOT EXISTS") && s.contains(table)));
    }
    assert!(ddl
        .iter()
        .any(|s| s.contains("ENGINE=MergeTree ORDER BY tuple()")));
    let inserts: Vec<&ChRequest> = requests
        .iter()
        .filter(|r| {
            r.query_param
                .as_deref()
                .is_some_and(|q| q.contains("FORMAT JSONEachRow"))
        })
        .collect();
    assert_eq!(inserts.len(), 3, "run + logs + history inserts");
    let logs_insert = inserts
        .iter()
        .find(|r| {
            r.query_param
                .as_deref()
                .unwrap()
                .contains("RICOCHET_RECORD_LOGS")
        })
        .unwrap();
    assert!(logs_insert.body.contains("\"RECORD_KEY\":\"A1\""));
    assert!(logs_insert.body.contains("\"ERROR\":\"INVALID_FIELD\""));

    let dbt_stats = sample_dbt_stats();
    source
        .write_dbt_stats(&dbt_stats)
        .await
        .expect("ClickHouse dbt stats");
    let requests = state.requests.lock().unwrap().clone();
    let dbt_ddl: Vec<String> = requests
        .iter()
        .filter(|r| r.query_param.is_none())
        .map(|r| r.body.clone())
        .collect();
    for table in [
        "RICOCHET_DBT_RUNS",
        "RICOCHET_DBT_NODE_RUNS",
        "RICOCHET_DBT_LOGS",
    ] {
        assert!(dbt_ddl.iter().any(|s| {
            s.starts_with("CREATE TABLE IF NOT EXISTS")
                && s.contains(&format!("\"analytics\".\"{table}\""))
        }));
    }
    let dbt_inserts: Vec<&ChRequest> = requests
        .iter()
        .filter(|r| {
            r.query_param
                .as_deref()
                .is_some_and(|q| q.contains("FORMAT JSONEachRow") && q.contains("DBT"))
        })
        .collect();
    assert_eq!(dbt_inserts.len(), 3, "run + node + logs inserts");
    let dbt_run = dbt_inserts
        .iter()
        .find(|r| {
            r.query_param
                .as_deref()
                .unwrap()
                .contains("RICOCHET_DBT_RUNS")
        })
        .unwrap();
    let run_row: Value = serde_json::from_str(dbt_run.body.trim()).unwrap();
    assert_eq!(run_row["JOB_ID"], dbt_stats.job_id.to_string());
    assert_eq!(run_row["PROJECT_NAME"], "analytics");
    assert_eq!(run_row["NODE_COUNT"], 1);
    let logs_insert = dbt_inserts
        .iter()
        .find(|r| r.body.contains("\"STREAM\":\"stdout\""))
        .unwrap();
    let log_rows: Vec<Value> = logs_insert
        .body
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(log_rows.len(), 2);
    let stdout_row = log_rows
        .iter()
        .find(|row| row["STREAM"] == "stdout")
        .unwrap();
    assert_eq!(stdout_row["CONTENT"], "hello 'world'\nline");
}

// ---------- Redshift (Postgres wire) and query helper ----------

fn url_password(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split('/').next()?;
    let userinfo = authority.rsplit_once('@')?.0;
    userinfo.split_once(':').map(|(_, p)| p.to_string())
}

struct TempDb {
    db_name: String,
    host: String,
    port: u16,
    user: String,
    password: String,
    admin: PgPool,
    pool: PgPool,
}

impl TempDb {
    async fn new(prefix: &str) -> Self {
        let admin_url = std::env::var("TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://localhost/postgres".into());
        let (base, _) = admin_url.rsplit_once('/').expect("TEST_DATABASE_URL path");
        let db_name = format!("ricochet_{prefix}_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&admin_url)
            .await
            .expect("connect Postgres admin database");
        let opts = PgConnectOptions::from_str(&admin_url).expect("parse TEST_DATABASE_URL");
        let host = opts.get_host().to_string();
        let port = opts.get_port();
        let user: String = sqlx::query_scalar("SELECT current_user")
            .fetch_one(&admin)
            .await
            .unwrap();
        let password = url_password(&admin_url).unwrap_or_else(|| "unused".into());
        sqlx::query(&format!("CREATE DATABASE \"{db_name}\""))
            .execute(&admin)
            .await
            .expect("create test database");
        let pool = PgPool::connect(&format!("{base}/{db_name}"))
            .await
            .expect("connect test database");
        Self {
            db_name,
            host,
            port,
            user,
            password,
            admin,
            pool,
        }
    }

    async fn finish(self) {
        self.pool.close().await;
        let _ = sqlx::query(&format!(
            "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
            self.db_name
        ))
        .execute(&self.admin)
        .await;
        self.admin.close().await;
    }
}

#[tokio::test]
async fn redshift_source_uses_postgres_wire_and_varchar_audit() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let db = TempDb::new("redshift").await;
    sqlx::query("CREATE SCHEMA mart")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE mart.accounts (account_key TEXT PRIMARY KEY, account_name TEXT, employees INTEGER)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO mart.accounts VALUES ('A1', 'Northwind', 85), ('A2', NULL, 42)")
        .execute(&db.pool)
        .await
        .unwrap();

    let cfg = RedshiftConfig {
        host: db.host.clone(),
        port: db.port,
        database: db.db_name.clone(),
        schema: "mart".into(),
        user: db.user.clone(),
        password: db.password.clone(),
        ssl_mode: "disable".into(),
    };
    let source = RedshiftSource::new(cfg).expect("Redshift source over local Postgres");
    let columns = ["account_name", "employees"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let rows = source
        .fetch_rows("accounts", "account_key", &columns)
        .await
        .expect("Redshift rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "A1");
    assert_eq!(rows[0].values["account_name"], json!("Northwind"));

    let cols = source.columns("accounts").await.expect("Redshift columns");
    assert_eq!(cols.len(), 3);

    let (run, records) = sample_audit();
    source
        .write_audit(&run, &records)
        .await
        .expect("Redshift audit");
    let data_type: String = sqlx::query_scalar(
        "SELECT data_type FROM information_schema.columns \
         WHERE table_schema = 'mart' AND table_name = 'ricochet_record_logs' AND column_name = 'changed_fields'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        data_type, "character varying",
        "Redshift audit uses VARCHAR, not JSONB"
    );
    let stored: String = sqlx::query_scalar(
        "SELECT CHANGED_FIELDS FROM mart.RICOCHET_RECORD_LOGS WHERE RECORD_KEY = 'A1'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let parsed: Value = serde_json::from_str(&stored).unwrap();
    assert_eq!(parsed["Name"]["to"], "Northwind");
    let history: i64 = sqlx::query_scalar("SELECT count(*) FROM mart.RICOCHET_RECORD_HISTORY")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(history, 1);

    let dbt_stats = sample_dbt_stats();
    source
        .write_dbt_stats(&dbt_stats)
        .await
        .expect("Redshift dbt stats");
    source
        .write_dbt_stats(&dbt_stats)
        .await
        .expect("Redshift idempotent dbt stats DDL");
    let dbt_runs: i64 = sqlx::query_scalar("SELECT count(*) FROM mart.RICOCHET_DBT_RUNS")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(dbt_runs, 2);
    let (project_name, status, exit_code): (String, String, Option<i64>) = sqlx::query_as(
        "SELECT project_name, status, exit_code FROM mart.RICOCHET_DBT_RUNS \
         WHERE job_id = $1 LIMIT 1",
    )
    .bind(dbt_stats.job_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(project_name, "analytics");
    assert_eq!(status, "success");
    assert_eq!(exit_code, Some(0));
    let content: String = sqlx::query_scalar(
        "SELECT content FROM mart.RICOCHET_DBT_LOGS WHERE stream = 'stdout' LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(content, "hello 'world'\nline");
    let node_count: i64 = sqlx::query_scalar("SELECT count(*) FROM mart.RICOCHET_DBT_NODE_RUNS")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(node_count, 2);
    db.finish().await;
}

#[tokio::test]
async fn postgres_query_warehouse_json_helper() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let db = TempDb::new("queryhelper").await;
    sqlx::query("CREATE SCHEMA test_schema")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE test_schema.accounts (account_key TEXT, account_name TEXT, employees INTEGER)")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO test_schema.accounts VALUES ('A1', 'Northwind', 85)")
        .execute(&db.pool)
        .await
        .unwrap();
    let workspace_id = Uuid::new_v4();
    let cipher = Cipher::new([7u8; 32]);
    let config = json!({
        "host": db.host,
        "port": db.port,
        "database": db.db_name,
        "schema": "test_schema",
        "user": db.user,
        "password": db.password,
        "ssl_mode": "disable",
    });
    let config = cipher
        .encrypt(&workspace_id, &serde_json::to_vec(&config).unwrap())
        .unwrap();
    let connection = ConnectionRow {
        id: Uuid::new_v4(),
        workspace_id,
        kind: ConnectionKind::Postgres,
        name: "Warehouse".into(),
        config,
        created_at: Utc::now(),
    };
    let rows = query_warehouse_json(
        &connection,
        &cipher,
        &reqwest::Client::new(),
        "SELECT account_key, account_name, employees FROM test_schema.accounts",
    )
    .await
    .expect("query helper");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["account_key"], json!("A1"));
    assert_eq!(rows[0]["account_name"], json!("Northwind"));
    assert_eq!(rows[0]["employees"], json!(85));
    db.finish().await;
}

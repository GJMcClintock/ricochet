use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{TimeZone, Utc};
use ricochet::connectors::salesforce::{SalesforceConfig, SalesforceDestination};
use ricochet::connectors::snowflake::{SnowflakeConfig, SnowflakeSource};
use ricochet::connectors::{
    AuditRecord, AuditRun, Destination, Source, WriteAction, WriteActionKind,
};
use rsa::pkcs8::{EncodePrivateKey, LineEnding};
use rsa::RsaPrivateKey;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

// ---------- Snowflake SQL API mock ----------

#[derive(Clone, Default)]
struct SfSnowflakeState {
    statements: Arc<Mutex<Vec<Value>>>,
    auth_headers: Arc<Mutex<Vec<String>>>,
    token_types: Arc<Mutex<Vec<String>>>,
    polls: Arc<AtomicUsize>,
}

async fn snowflake_post(
    State(state): State<SfSnowflakeState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let token_type = headers
        .get("x-snowflake-authorization-token-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !auth.starts_with("Bearer ") || token_type != "KEYPAIR_JWT" {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"message": "missing keypair auth"})),
        )
            .into_response();
    }
    state.auth_headers.lock().unwrap().push(auth);
    state.token_types.lock().unwrap().push(token_type);
    state.statements.lock().unwrap().push(body.clone());
    let statement = body.get("statement").and_then(Value::as_str).unwrap_or("");
    if statement.contains("INFORMATION_SCHEMA.COLUMNS") {
        return Json(json!({
            "resultSetMetaData": {"rowType": [{"name": "name"}, {"name": "type"}]},
            "data": [["ACCOUNT_KEY", "TEXT"], ["ACCOUNT_NAME", "TEXT"]]
        }))
        .into_response();
    }
    if statement.starts_with("SELECT ") {
        return (
            StatusCode::ACCEPTED,
            Json(json!({"statementHandle": "handle-1", "code": "333334"})),
        )
            .into_response();
    }
    // DDL and INSERT statements
    Json(json!({"statementStatusUrl": "/api/v2/statements/ddl"})).into_response()
}

async fn snowflake_get(
    State(state): State<SfSnowflakeState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("Bearer "))
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"message": "missing auth"})),
        )
            .into_response();
    }
    if let Some(partition) = query.get("partition") {
        let data = if partition == "1" {
            json!([["A2", null, "42"]])
        } else {
            json!([])
        };
        return Json(json!({
            "statementHandle": "handle-1",
            "resultSetMetaData": {"partitionInfo": {"total": 2, "fetched": 1}},
            "data": data
        }))
        .into_response();
    }
    let poll = state.polls.fetch_add(1, Ordering::SeqCst) + 1;
    if poll == 1 {
        return (
            StatusCode::ACCEPTED,
            Json(json!({"statementHandle": "handle-1", "code": "333334"})),
        )
            .into_response();
    }
    Json(json!({
        "statementHandle": "handle-1",
        "resultSetMetaData": {"partitionInfo": {"total": 2}, "rowType": [{"name": "__key"}, {"name": "c0"}, {"name": "c1"}]},
        "data": [["A1", "Northwind", "85"]]
    }))
    .into_response()
}

async fn spawn_snowflake_mock() -> (String, SfSnowflakeState) {
    let state = SfSnowflakeState::default();
    let app = Router::new()
        .route("/api/v2/statements", post(snowflake_post))
        .route("/api/v2/statements/{handle}", get(snowflake_get))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

fn test_private_key_pem() -> String {
    let mut rng = rand::thread_rng();
    let key = RsaPrivateKey::new(&mut rng, 2048).expect("generate test RSA key");
    key.to_pkcs8_pem(LineEnding::LF)
        .expect("encode test key")
        .to_string()
}

#[tokio::test]
async fn snowflake_sql_api_flow_and_audit_writeback() {
    // Mock servers use loopback URLs; hosted production leaves this flag unset (default deny).
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let (base_url, mock) = spawn_snowflake_mock().await;
    let config = SnowflakeConfig {
        account: base_url,
        user: "loader".into(),
        private_key_pem: test_private_key_pem(),
        warehouse: "COMPUTE_WH".into(),
        database: "ANALYTICS".into(),
        schema: "MART".into(),
        role: Some("RICOCHET_ROLE".into()),
    };
    let source =
        SnowflakeSource::new(config, reqwest::Client::new()).expect("construct Snowflake source");

    // Query: POST -> 202 -> poll 202 -> poll 200 partition 0 -> GET partition 1.
    let rows = source
        .fetch_rows(
            "analytics.accounts",
            "account_key",
            &["account_name".into(), "number_of_employees".into()],
        )
        .await
        .expect("fetch rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "A1");
    assert_eq!(rows[0].values["account_name"], json!("Northwind"));
    assert_eq!(rows[0].values["number_of_employees"], json!("85"));
    assert_eq!(rows[1].key, "A2");
    assert_eq!(rows[1].values["account_name"], Value::Null);
    assert_eq!(rows[1].values["number_of_employees"], json!("42"));

    let columns = source.columns("analytics.accounts").await.expect("columns");
    assert_eq!(
        columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["ACCOUNT_KEY", "ACCOUNT_NAME"]
    );

    // JWT: RS256, 5 minute lifetime, fingerprint embedded in iss per Snowflake key-pair docs.
    let auth_header = mock.auth_headers.lock().unwrap().first().cloned().unwrap();
    let token = auth_header.strip_prefix("Bearer ").unwrap();
    let payload_b64 = token.split('.').nth(1).expect("JWT payload");
    let payload: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload_b64).unwrap()).unwrap();
    assert!(payload["iss"]
        .as_str()
        .unwrap()
        .starts_with("TEST-ACCOUNT.LOADER.SHA256:"));
    assert_eq!(payload["sub"], "TEST-ACCOUNT.LOADER");
    assert_eq!(
        payload["exp"].as_i64().unwrap() - payload["iat"].as_i64().unwrap(),
        300
    );

    // Audit DDL + run summary + record logs + history rows.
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

    let statements = mock.statements.lock().unwrap().clone();
    let texts: Vec<String> = statements
        .iter()
        .map(|s| s["statement"].as_str().unwrap_or("").to_string())
        .collect();
    for table in [
        "RICOCHET_SYNC_RUNS",
        "RICOCHET_RECORD_LOGS",
        "RICOCHET_RECORD_HISTORY",
    ] {
        assert!(
            texts
                .iter()
                .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(table)),
            "missing DDL for {table}"
        );
        assert!(
            texts
                .iter()
                .any(|t| t.starts_with("INSERT INTO") && t.contains(table)),
            "missing INSERT for {table}"
        );
    }
    let log_insert = statements
        .iter()
        .find(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO RICOCHET_RECORD_LOGS")
        })
        .expect("record log insert");
    let log_statement = log_insert["statement"].as_str().unwrap();
    assert!(
        log_statement.contains("PARSE_JSON(?)"),
        "variant fields must be bound as JSON text"
    );
    assert!(log_statement.contains("TO_TIMESTAMP_TZ(?)"));
    let bindings = log_insert["bindings"].as_array().unwrap();
    assert_eq!(bindings.len(), 24, "two record rows x 12 bindings");
    // Second row failed, so only one history row should be written.
    let history_insert = statements
        .iter()
        .find(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO RICOCHET_RECORD_HISTORY")
        })
        .expect("history insert");
    assert_eq!(
        history_insert["bindings"].as_array().unwrap().len(),
        10,
        "one successful record x 10 bindings"
    );
    // Fixed bindings must be strings per SQL API binding format.
    let run_insert = statements
        .iter()
        .find(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO RICOCHET_SYNC_RUNS")
        })
        .expect("run insert");
    let run_bindings = run_insert["bindings"].as_array().unwrap();
    assert_eq!(
        run_bindings[7],
        json!({"type": "FIXED", "value": "12"}),
        "rows_read binding"
    );
    assert!(run_insert["statement"]
        .as_str()
        .unwrap()
        .contains("TO_TIMESTAMP_TZ(?)"));
    // The statements carry the session context.
    assert_eq!(statements[0]["database"], "ANALYTICS");
    assert_eq!(statements[0]["schema"], "MART");
    assert_eq!(statements[0]["warehouse"], "COMPUTE_WH");
    assert_eq!(statements[0]["role"], "RICOCHET_ROLE");
}

// ---------- Salesforce Bulk API 2.0 mock ----------

#[derive(Clone)]
struct SfSalesforceState {
    base_url: String,
    jobs: Arc<Mutex<HashMap<String, SfJob>>>,
    seq: Arc<AtomicUsize>,
    token_calls: Arc<AtomicUsize>,
    job_bodies: Arc<Mutex<Vec<Value>>>,
    blank_insert_keys: Arc<AtomicBool>,
}

#[derive(Clone)]
struct SfJob {
    object: String,
    operation: String,
    external_id: Option<String>,
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
    polls: usize,
}

fn form_decode(body: &str) -> HashMap<String, String> {
    body.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.to_string(), v.replace('+', " ")))
        .collect()
}

async fn sf_token(State(state): State<SfSalesforceState>, body: Bytes) -> Response {
    let form = form_decode(&String::from_utf8_lossy(&body));
    if form.get("grant_type").map(String::as_str) == Some("client_credentials")
        && form.get("client_id").map(String::as_str) == Some("cid")
        && form.get("client_secret").map(String::as_str) == Some("secret")
    {
        state.token_calls.fetch_add(1, Ordering::SeqCst);
        Json(json!({"access_token": "test-access-token", "instance_url": state.base_url, "token_type": "Bearer", "expires_in": 3600})).into_response()
    } else {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_client"})),
        )
            .into_response()
    }
}

fn sf_auth_ok(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some("Bearer test-access-token")
}

async fn sf_create_job(
    State(state): State<SfSalesforceState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if !sf_auth_ok(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "bad token"})),
        )
            .into_response();
    }
    let id = format!("JOB{}", state.seq.fetch_add(1, Ordering::SeqCst) + 1);
    state.job_bodies.lock().unwrap().push(body.clone());
    let job = SfJob {
        object: body["object"].as_str().unwrap_or("").to_string(),
        operation: body["operation"].as_str().unwrap_or("").to_string(),
        external_id: body
            .get("externalIdFieldName")
            .and_then(Value::as_str)
            .map(str::to_string),
        columns: vec![],
        rows: vec![],
        polls: 0,
    };
    state.jobs.lock().unwrap().insert(id.clone(), job);
    Json(json!({"id": id, "state": "Open", "object": body["object"], "operation": body["operation"]})).into_response()
}

async fn sf_upload(
    State(state): State<SfSalesforceState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !sf_auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .from_reader(body.as_ref());
    let columns: Vec<String> = reader
        .headers()
        .map(|h| h.iter().map(str::to_string).collect())
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = reader
        .records()
        .filter_map(|r| r.ok())
        .map(|r| r.iter().map(str::to_string).collect())
        .collect();
    let mut jobs = state.jobs.lock().unwrap();
    let Some(job) = jobs.get_mut(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    job.columns = columns;
    job.rows = rows;
    StatusCode::CREATED.into_response()
}

async fn sf_close(
    State(state): State<SfSalesforceState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if !sf_auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if body["state"] != "UploadComplete" || !state.jobs.lock().unwrap().contains_key(&id) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    Json(json!({"id": id, "state": "UploadComplete"})).into_response()
}

fn sf_job_failed(job: &SfJob) -> bool {
    job.rows.iter().any(|row| {
        row.iter()
            .any(|cell| cell.contains("fail.example") || cell.starts_with("BAD"))
    })
}

async fn sf_get_job(
    State(state): State<SfSalesforceState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !sf_auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut jobs = state.jobs.lock().unwrap();
    let Some(job) = jobs.get_mut(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    job.polls += 1;
    let state_name = if job.polls < 2 {
        "InProgress"
    } else if sf_job_failed(job) {
        "Failed"
    } else {
        "JobComplete"
    };
    Json(json!({
        "id": id,
        "state": state_name,
        "errorMessage": if state_name == "Failed" { Some("Some records failed") } else { None },
        "numberRecordsFailed": if state_name == "Failed" { 1 } else { 0 }
    }))
    .into_response()
}

fn sf_csv(headers: &[String], rows: &[Vec<String>]) -> String {
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer.write_record(headers).unwrap();
    for row in rows {
        writer.write_record(row).unwrap();
    }
    String::from_utf8(writer.into_inner().unwrap()).unwrap()
}

async fn sf_results(
    State(state): State<SfSalesforceState>,
    Path((id, kind)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if !sf_auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let jobs = state.jobs.lock().unwrap();
    let Some(job) = jobs.get(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let id_index = job.columns.iter().position(|c| c == "Id");
    let is_fail = |row: &[String]| {
        row.iter()
            .any(|cell| cell.contains("fail.example") || cell.starts_with("BAD"))
    };
    let dest_id = |row: &[String], key: &str| -> String {
        id_index
            .and_then(|i| row.get(i))
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| format!("001{}", key.replace('-', "")))
    };
    let body = match kind.as_str() {
        "successfulResults" => {
            let mut out = Vec::new();
            for row in job.rows.iter().filter(|r| !is_fail(r)) {
                let key = row.first().cloned().unwrap_or_default();
                let created = if job.operation == "insert" {
                    true
                } else if job.operation == "upsert" {
                    !key.starts_with("EXIST")
                } else {
                    false
                };
                let mut out_row = vec![dest_id(row, &key), created.to_string()];
                out_row.extend(row.iter().cloned());
                // Simulate Salesforce returning blank echoed fields for an insert key column.
                if job.operation == "insert" && state.blank_insert_keys.load(Ordering::SeqCst) {
                    out_row[2] = String::new();
                }
                out.push(out_row);
            }
            let mut out_headers = vec!["sf__Id".to_string(), "sf__Created".to_string()];
            out_headers.extend(job.columns.iter().cloned());
            sf_csv(&out_headers, &out)
        }
        "failedResults" => {
            let mut out = Vec::new();
            for row in job.rows.iter().filter(|r| is_fail(r)) {
                let key = row.first().cloned().unwrap_or_default();
                let mut out_row = vec![
                    "INVALID_FIELD: simulated failure".to_string(),
                    dest_id(row, &key),
                ];
                out_row.extend(row.iter().cloned());
                if job.operation == "insert" && state.blank_insert_keys.load(Ordering::SeqCst) {
                    out_row[2] = String::new();
                }
                out.push(out_row);
            }
            let mut out_headers = vec!["sf__Error".to_string(), "sf__Id".to_string()];
            out_headers.extend(job.columns.iter().cloned());
            sf_csv(&out_headers, &out)
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    ([(header::CONTENT_TYPE, "text/csv")], body).into_response()
}

async fn sf_describe(headers: HeaderMap) -> Response {
    if !sf_auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(json!({
        "fields": [
            {"name": "Id", "label": "Record ID", "type": "id", "createable": false, "updateable": false, "externalId": false, "nillable": false},
            {"name": "Name", "label": "Account Name", "type": "string", "createable": true, "updateable": true, "externalId": false, "nillable": false},
            {"name": "External_Id__c", "label": "External ID", "type": "string", "createable": true, "updateable": true, "externalId": true, "nillable": true},
            {"name": "Formula__c", "label": "Formula", "type": "string", "createable": false, "updateable": false, "externalId": false, "nillable": true}
        ]
    }))
    .into_response()
}

async fn spawn_salesforce_mock() -> (String, SfSalesforceState) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let state = SfSalesforceState {
        base_url: base_url.clone(),
        jobs: Arc::new(Mutex::new(HashMap::new())),
        seq: Arc::new(AtomicUsize::new(0)),
        token_calls: Arc::new(AtomicUsize::new(0)),
        job_bodies: Arc::new(Mutex::new(Vec::new())),
        blank_insert_keys: Arc::new(AtomicBool::new(false)),
    };
    let base = "/services/data/v63.0";
    let app = Router::new()
        .route("/services/oauth2/token", post(sf_token))
        .route(&format!("{base}/jobs/ingest"), post(sf_create_job))
        .route(
            &format!("{base}/jobs/ingest/{{id}}/batches"),
            axum::routing::put(sf_upload),
        )
        .route(
            &format!("{base}/jobs/ingest/{{id}}"),
            patch(sf_close).get(sf_get_job),
        )
        .route(
            &format!("{base}/jobs/ingest/{{id}}/{{kind}}"),
            get(sf_results),
        )
        .route(
            &format!("{base}/sobjects/Account/describe"),
            get(sf_describe),
        )
        .with_state(state.clone());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (base_url, state)
}

fn action(key: &str, dest_id: Option<&str>, kind: WriteActionKind, fields: Value) -> WriteAction {
    WriteAction {
        key: key.into(),
        destination_record_id: dest_id.map(str::to_string),
        kind,
        fields: fields.as_object().unwrap().clone() as Map<String, Value>,
    }
}

#[tokio::test]
async fn salesforce_bulk_upsert_and_update_clear_delete_flow() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let (base_url, mock) = spawn_salesforce_mock().await;
    let config = SalesforceConfig {
        login_url: base_url,
        client_id: "cid".into(),
        client_secret: "secret".into(),
        api_version: "63.0".into(),
    };
    let dest = SalesforceDestination::new(config, reqwest::Client::new())
        .expect("construct Salesforce destination");

    let fields = dest.describe_fields("Account").await.expect("describe");
    let names: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["Name", "External_Id__c"],
        "non-writable Id and formula fields are omitted"
    );

    // Upsert batch: 2 successes (one newly created, one existing), 1 rejected row, null -> #N/A.
    let upserts = vec![
        action(
            "ACC-1",
            None,
            WriteActionKind::Upsert,
            json!({"Name": "Northwind", "Website": null}),
        ),
        action(
            "ACC-2",
            None,
            WriteActionKind::Upsert,
            json!({"Name": "Bad Co", "Website": "https://fail.example"}),
        ),
        action(
            "EXIST-1",
            None,
            WriteActionKind::Upsert,
            json!({"Name": "Existing Co", "Website": "https://existing.example"}),
        ),
    ];
    let outcomes = dest
        .apply_batch("Account", "External_Id__c", &upserts)
        .await
        .expect("upsert batch");
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].ok, "{:?}", outcomes[0]);
    assert_eq!(outcomes[0].created, Some(true));
    assert_eq!(
        outcomes[0].destination_record_id.as_deref(),
        Some("001ACC1")
    );
    assert!(!outcomes[1].ok);
    assert_eq!(outcomes[1].created, None);
    assert!(outcomes[1]
        .error
        .as_ref()
        .unwrap()
        .contains("INVALID_FIELD: simulated failure"));
    assert!(outcomes[2].ok);
    assert_eq!(
        outcomes[2].created,
        Some(false),
        "sf__Created=false must map to an update"
    );
    assert_eq!(
        outcomes[2].destination_record_id.as_deref(),
        Some("001EXIST1")
    );

    // Update, clear (nulls), delete (Id-only CSV), and a pre-flight failure for missing Id.
    let others = vec![
        action(
            "K1",
            Some("001OLD1"),
            WriteActionKind::Update,
            json!({"Name": "New Name"}),
        ),
        action(
            "K2",
            Some("001OLD2"),
            WriteActionKind::Clear,
            json!({"Name": null}),
        ),
        action("K3", Some("001OLD3"), WriteActionKind::Delete, json!({})),
        action(
            "K4",
            None,
            WriteActionKind::Update,
            json!({"Name": "No Id"}),
        ),
    ];
    let outcomes = dest
        .apply_batch("Account", "External_Id__c", &others)
        .await
        .expect("mixed batch");
    assert_eq!(outcomes.len(), 4);
    assert!(
        outcomes[0].ok && outcomes[1].ok && outcomes[2].ok,
        "{outcomes:?}"
    );
    assert_eq!(
        outcomes[0].destination_record_id.as_deref(),
        Some("001OLD1")
    );
    assert_eq!(
        outcomes[1].destination_record_id.as_deref(),
        Some("001OLD2")
    );
    assert_eq!(
        outcomes[2].destination_record_id.as_deref(),
        Some("001OLD3")
    );
    assert!(!outcomes[3].ok);
    assert!(outcomes[3]
        .error
        .as_ref()
        .unwrap()
        .contains("missing destination record id"));
    assert_eq!(
        mock.token_calls.load(Ordering::SeqCst),
        1,
        "OAuth token is cached for the destination's lifetime"
    );

    {
        let jobs = mock.jobs.lock().unwrap();
        let upsert_job = jobs
            .values()
            .find(|j| j.operation == "upsert")
            .expect("upsert job");
        assert_eq!(upsert_job.object, "Account");
        assert_eq!(upsert_job.external_id.as_deref(), Some("External_Id__c"));
        assert_eq!(
            upsert_job.columns,
            vec!["External_Id__c", "Name", "Website"]
        );
        assert_eq!(
            upsert_job.rows[0],
            vec!["ACC-1", "Northwind", "#N/A"],
            "explicit null marker for Salesforce CSV"
        );
        assert_eq!(upsert_job.rows[2][0], "EXIST-1");

        let update_job = jobs
            .values()
            .find(|j| j.operation == "update")
            .expect("update job");
        assert_eq!(
            update_job.columns,
            vec!["Id", "Name"],
            "update matches by Salesforce Id, not the external key"
        );
        assert_eq!(update_job.rows[0], vec!["001OLD1", "New Name"]);
        assert_eq!(
            update_job.rows[1],
            vec!["001OLD2", "#N/A"],
            "clear sends #N/A to null mapped fields"
        );

        let delete_job = jobs
            .values()
            .find(|j| j.operation == "delete")
            .expect("delete job");
        assert_eq!(
            delete_job.columns,
            vec!["Id"],
            "Bulk delete CSV must contain only Id"
        );
        assert_eq!(delete_job.rows, vec![vec!["001OLD3".to_string()]]);
        assert!(jobs
            .values()
            .all(|j| j.external_id.is_none() || j.operation == "upsert"));
    }

    // Insert mode is a real insert job (no externalIdFieldName) and still checkpoints outcomes.
    let inserts = vec![
        action(
            "INS-1",
            None,
            WriteActionKind::Insert,
            json!({"Name": "Alpha Co"}),
        ),
        action(
            "INS-2",
            None,
            WriteActionKind::Insert,
            json!({"Name": "Beta Co"}),
        ),
    ];
    let outcomes = dest
        .apply_batch("Account", "External_Id__c", &inserts)
        .await
        .expect("insert batch");
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes.iter().all(|o| o.ok && o.created == Some(true)),
        "{outcomes:?}"
    );
    assert_eq!(
        outcomes[0].destination_record_id.as_deref(),
        Some("001INS1")
    );
    {
        let jobs = mock.jobs.lock().unwrap();
        let insert_job = jobs
            .values()
            .find(|j| j.operation == "insert")
            .expect("insert job");
        assert_eq!(
            insert_job.external_id, None,
            "plain inserts must not send externalIdFieldName"
        );
        assert_eq!(insert_job.columns, vec!["External_Id__c", "Name"]);
        assert_eq!(insert_job.rows[0], vec!["INS-1", "Alpha Co"]);
    }

    // Even if a result row echoes a blank key column, a unique field signature recovers the match
    // so successful inserts are not misreported as failed and re-inserted forever.
    mock.blank_insert_keys.store(true, Ordering::SeqCst);
    let inserts = vec![
        action(
            "INS-3",
            None,
            WriteActionKind::Insert,
            json!({"Name": "Gamma Co"}),
        ),
        action(
            "INS-4",
            None,
            WriteActionKind::Insert,
            json!({"Name": "Delta Co"}),
        ),
    ];
    let outcomes = dest
        .apply_batch("Account", "External_Id__c", &inserts)
        .await
        .expect("insert batch fallback");
    assert!(
        outcomes.iter().all(|o| o.ok && o.created == Some(true)),
        "{outcomes:?}"
    );
    assert_eq!(
        outcomes[0].destination_record_id.as_deref(),
        Some("001INS3")
    );
    assert_eq!(
        outcomes[1].destination_record_id.as_deref(),
        Some("001INS4")
    );
}

#[tokio::test]
async fn snowflake_dbt_stats_writeback_is_qualified_and_bounded() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let (base_url, mock) = spawn_snowflake_mock().await;
    let config = SnowflakeConfig {
        account: base_url,
        user: "loader".into(),
        private_key_pem: test_private_key_pem(),
        warehouse: "COMPUTE_WH".into(),
        database: "ANALYTICS".into(),
        schema: "MART".into(),
        role: Some("RICOCHET_ROLE".into()),
    };
    let source =
        SnowflakeSource::new(config, reqwest::Client::new()).expect("construct Snowflake source");
    let payload = ricochet::connectors::DbtStatsPayload {
        job_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        project_name: Some("analytics".into()),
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
                "error": "x".repeat(5000)
            }),
        ],
        stdout: "hello\nworld".into(),
        stderr: "warn".into(),
    };
    source
        .write_dbt_stats(&payload)
        .await
        .expect("write Snowflake dbt stats");

    let statements = mock.statements.lock().unwrap().clone();
    let texts: Vec<String> = statements
        .iter()
        .map(|s| s["statement"].as_str().unwrap_or("").to_string())
        .collect();
    for table in [
        "RICOCHET_DBT_RUNS",
        "RICOCHET_DBT_NODE_RUNS",
        "RICOCHET_DBT_LOGS",
    ] {
        let qualified = format!("ANALYTICS.MART.{table}");
        assert!(
            texts
                .iter()
                .any(|t| t.starts_with("CREATE TABLE IF NOT EXISTS") && t.contains(&qualified)),
            "missing Snowflake DDL for {qualified}"
        );
        assert!(
            texts
                .iter()
                .any(|t| t.starts_with("INSERT INTO") && t.contains(&qualified)),
            "missing Snowflake INSERT for {qualified}"
        );
    }
    let run_insert = statements
        .iter()
        .find(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO ANALYTICS.MART.RICOCHET_DBT_RUNS")
        })
        .expect("dbt run insert");
    let run_bindings = run_insert["bindings"].as_array().unwrap();
    assert_eq!(run_bindings.len(), 10);
    assert_eq!(run_bindings[2]["value"], "analytics");
    assert_eq!(run_bindings[4]["type"], "FIXED");
    assert_eq!(run_bindings[4]["value"], "1");
    assert!(run_bindings[9]["value"].as_str().unwrap().contains('T'));

    let node_statements: Vec<&Value> = statements
        .iter()
        .filter(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO ANALYTICS.MART.RICOCHET_DBT_NODE_RUNS")
        })
        .collect();
    assert_eq!(node_statements.len(), 2);
    let first = node_statements[0]["bindings"].as_array().unwrap();
    assert_eq!(first.len(), 9);
    assert_eq!(first[4]["type"], "REAL");
    assert_eq!(first[4]["value"], "1.5");
    assert_eq!(first[6]["value"], "10");
    let second = node_statements[1]["bindings"].as_array().unwrap();
    assert_eq!(second[6]["value"], Value::Null);
    assert_eq!(second[7]["value"].as_str().unwrap().chars().count(), 4000);

    let log_statements: Vec<&Value> = statements
        .iter()
        .filter(|s| {
            s["statement"]
                .as_str()
                .unwrap_or("")
                .starts_with("INSERT INTO ANALYTICS.MART.RICOCHET_DBT_LOGS")
        })
        .collect();
    assert_eq!(log_statements.len(), 2);
    let log_bindings = log_statements[0]["bindings"].as_array().unwrap();
    assert_eq!(log_bindings[2]["value"], "stdout");
    assert_eq!(log_bindings[3]["value"], "hello\nworld");
}

use ricochet::auth;
use ricochet::config::Cipher;
use ricochet::engine::Engine;
use ricochet::models::{RunStatus, RunTrigger, SyncRun};
use ricochet::state::{http_client, AppState};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::str::FromStr;
use uuid::Uuid;

const KEY: [u8; 32] = [55u8; 32];

struct Harness {
    admin_url: String,
    dbs: Vec<String>,
    admin: PgPool,
}

impl Harness {
    async fn new() -> Self {
        let admin_url = std::env::var("TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://localhost/postgres".into());
        let admin = PgPool::connect(&admin_url).await.expect("admin connect");
        Self {
            admin_url,
            dbs: Vec::new(),
            admin,
        }
    }

    async fn create_db(&mut self, prefix: &str) -> String {
        let name = format!("ricochet_{prefix}_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&self.admin)
            .await
            .expect("create database");
        self.dbs.push(name.clone());
        let (base, _) = self.admin_url.rsplit_once('/').unwrap();
        format!("{base}/{name}")
    }

    async fn finish(self) {
        for name in &self.dbs {
            let _ = sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
                .execute(&self.admin)
                .await;
        }
    }
}

fn parts(url: &str) -> (String, u16, String, String, String) {
    let opts = PgConnectOptions::from_str(url).expect("parse postgres url");
    let db = opts.get_database().unwrap_or("postgres").to_string();
    let password = url
        .split_once("://")
        .and_then(|(_, rest)| rest.split('/').next())
        .and_then(|auth| auth.rsplit_once('@'))
        .and_then(|(userinfo, _)| userinfo.split_once(':'))
        .map(|(_, p)| p.to_string())
        .unwrap_or_else(|| "unused".into());
    (
        opts.get_host().to_string(),
        opts.get_port(),
        db,
        opts.get_username().to_string(),
        password,
    )
}

fn pg_config_json(url: &str, schema: &str) -> (Value, String) {
    let (host, port, db, user, password) = parts(url);
    (
        json!({
            "host": host,
            "port": port,
            "database": db,
            "schema": schema,
            "user": user,
            "password": password,
            "ssl_mode": "disable",
        }),
        db,
    )
}

async fn create_connection(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
    kind: &str,
    name: &str,
    config: &Value,
) -> Uuid {
    let id = Uuid::new_v4();
    let encrypted = cipher
        .encrypt(&workspace_id, &serde_json::to_vec(config).unwrap())
        .unwrap();
    sqlx::query("INSERT INTO connections (id, workspace_id, kind, name, config) VALUES ($1, $2, $3, $4, $5)")
        .bind(id)
        .bind(workspace_id)
        .bind(kind)
        .bind(name)
        .bind(encrypted)
        .execute(pool)
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn engine_writes_audit_to_configured_logging_connection_not_source() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    let mut harness = Harness::new().await;
    let control_url = harness.create_db("logging_ctl").await;
    let source_url = harness.create_db("logging_src").await;
    let target_url = harness.create_db("logging_dst").await;
    let (base, _) = control_url.rsplit_once('/').unwrap();
    let control = ricochet::db::connect(&control_url).await.unwrap();

    let source_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&source_url)
        .await
        .unwrap();
    sqlx::query("CREATE SCHEMA mart")
        .execute(&source_pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE mart.accounts (id TEXT PRIMARY KEY, name TEXT)")
        .execute(&source_pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO mart.accounts VALUES ('A1', 'Northwind'), ('A2', 'Contoso')")
        .execute(&source_pool)
        .await
        .unwrap();

    let target_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&target_url)
        .await
        .unwrap();
    sqlx::query("CREATE SCHEMA audit_log")
        .execute(&target_pool)
        .await
        .unwrap();

    let workspace_id = Uuid::new_v4();
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, 'Logging Test')")
        .bind(workspace_id)
        .execute(&control)
        .await
        .unwrap();
    let cipher = Cipher::new(KEY);
    let (source_cfg, _) = pg_config_json(&source_url, "mart");
    let source_conn = create_connection(
        &control,
        &cipher,
        workspace_id,
        "postgres",
        "Source PG",
        &source_cfg,
    )
    .await;
    // Target connection is intentionally configured for a different database/schema; the sync
    // overrides must redirect audit tables to the separate logging database/schema.
    let (mut target_cfg, target_db) = pg_config_json(&target_url, "public");
    target_cfg["database"] = json!("postgres");
    let target_conn = create_connection(
        &control,
        &cipher,
        workspace_id,
        "postgres",
        "Audit Target",
        &target_cfg,
    )
    .await;
    let demo_conn = create_connection(
        &control,
        &cipher,
        workspace_id,
        "demo",
        "Demo Dest",
        &json!({}),
    )
    .await;

    let sync_id = Uuid::new_v4();
    let mappings =
        json!([{"raw_column": "name", "model_column": "name", "destination_field": "Name"}]);
    sqlx::query(
        "INSERT INTO syncs (id, workspace_id, name, source_connection_id, destination_connection_id, raw_table, model_table, \
         destination_object, key_column, key_field, mappings, sync_mode, delete_behavior, initial_sync_mode, \
         batch_size, parallelism, logging_enabled, logging_connection_id, logging_database, logging_schema, enabled) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)",
    )
    .bind(sync_id)
    .bind(workspace_id)
    .bind("Configured logging")
    .bind(source_conn)
    .bind(demo_conn)
    .bind("mart.accounts")
    .bind("mart.accounts")
    .bind("Account")
    .bind("id")
    .bind("External_Id__c")
    .bind(mappings)
    .bind("upsert")
    .bind("ignore")
    .bind("hash_diff")
    .bind(200)
    .bind(4)
    .bind(true)
    .bind(target_conn)
    .bind(&target_db)
    .bind("audit_log")
    .bind(true)
    .execute(&control)
    .await
    .unwrap();

    let engine = Engine::new(control.clone(), cipher.clone(), http_client());
    let run_id = engine
        .start_run(workspace_id, sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    engine.execute_run(workspace_id, sync_id, run_id).await;
    let run: SyncRun = sqlx::query_as("SELECT * FROM sync_runs WHERE id = $1")
        .bind(run_id)
        .fetch_one(&control)
        .await
        .unwrap();
    assert_eq!(run.status, RunStatus::Success);
    assert_eq!(run.rows_inserted, 2);
    assert_eq!(run.logging_error, None);

    let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log.RICOCHET_SYNC_RUNS")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    assert_eq!(
        runs, 1,
        "audit run landed in configured logging database/schema"
    );
    let logs: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log.RICOCHET_RECORD_LOGS")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    assert_eq!(logs, 2);
    let history: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log.RICOCHET_RECORD_HISTORY")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    assert_eq!(history, 2);

    // Nothing was written to the source database.
    let source_audit: bool =
        sqlx::query_scalar("SELECT to_regclass('mart.ricochet_sync_runs') IS NOT NULL")
            .fetch_one(&source_pool)
            .await
            .unwrap();
    assert!(!source_audit, "source DB must not receive audit tables");
    let source_public: bool =
        sqlx::query_scalar("SELECT to_regclass('public.ricochet_sync_runs') IS NOT NULL")
            .fetch_one(&source_pool)
            .await
            .unwrap();
    assert!(!source_public);

    // A failing target is non-fatal and its error mentions the configured target connection.
    sqlx::query("UPDATE syncs SET logging_schema = 'missing_schema' WHERE id = $1")
        .bind(sync_id)
        .execute(&control)
        .await
        .unwrap();
    sqlx::query("INSERT INTO mart.accounts VALUES ('A3', 'Fabrikam')")
        .execute(&source_pool)
        .await
        .unwrap();
    let second_run_id = engine
        .start_run(workspace_id, sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    engine
        .execute_run(workspace_id, sync_id, second_run_id)
        .await;
    let second: SyncRun = sqlx::query_as("SELECT * FROM sync_runs WHERE id = $1")
        .bind(second_run_id)
        .fetch_one(&control)
        .await
        .unwrap();
    assert_eq!(second.status, RunStatus::Success);
    assert_eq!(second.rows_inserted, 1);
    let error = second.logging_error.expect("logging error recorded");
    assert!(
        error.contains("Audit Target"),
        "error should name target: {error}"
    );

    source_pool.close().await;
    target_pool.close().await;
    control.close().await;
    let _ = base;
    harness.finish().await;
}

#[tokio::test]
async fn api_validates_logging_connection_workspace_kind_and_identifiers() {
    let mut harness = Harness::new().await;
    let control_url = harness.create_db("logging_api").await;
    let pool = ricochet::db::connect(&control_url).await.unwrap();
    let cipher = Cipher::new(KEY);
    let http = http_client();
    let engine = Engine::new(pool.clone(), cipher.clone(), http.clone());
    let state = AppState {
        pool: pool.clone(),
        engine,
        cipher: cipher.clone(),
        http: http.clone(),
        public_url: None,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, ricochet::api::router(state))
            .await
            .unwrap();
    });
    let api_url = format!("http://{addr}");
    let (_ws_a, token_a) = auth::create_workspace(&pool, "Workspace A").await.unwrap();
    let (_ws_b, token_b) = auth::create_workspace(&pool, "Workspace B").await.unwrap();
    let client = http_client();

    async fn post_json(
        client: &reqwest::Client,
        url: &str,
        token: &str,
        body: &Value,
    ) -> (u16, Value) {
        let res = client
            .post(url)
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .unwrap();
        let status = res.status().as_u16();
        let value = res.json().await.unwrap_or(Value::Null);
        (status, value)
    }

    let demo_body = |name: &str| json!({"kind": "demo", "name": name, "config": {}});
    let (_, source_a) = post_json(
        &client,
        &format!("{api_url}/api/connections"),
        &token_a,
        &demo_body("Src A"),
    )
    .await;
    let (_, dest_a) = post_json(
        &client,
        &format!("{api_url}/api/connections"),
        &token_a,
        &demo_body("Dst A"),
    )
    .await;
    let (_, other_b) = post_json(
        &client,
        &format!("{api_url}/api/connections"),
        &token_b,
        &json!({
            "kind": "postgres",
            "name": "B Warehouse",
            "config": {"host": "db.example.com", "port": 5432, "database": "analytics", "schema": "public", "user": "loader", "password": "secret", "ssl_mode": "require"}
        }),
    )
    .await;
    let (status, wh_a) = post_json(
        &client,
        &format!("{api_url}/api/connections"),
        &token_a,
        &json!({
            "kind": "postgres",
            "name": "A Warehouse",
            "config": {"host": "db.example.com", "port": 5432, "database": "analytics", "schema": "public", "user": "loader", "password": "secret", "ssl_mode": "require"}
        }),
    )
    .await;
    assert_eq!(status, 201, "{wh_a}");
    let (_, wh_demo) = post_json(
        &client,
        &format!("{api_url}/api/connections"),
        &token_a,
        &demo_body("Demo log"),
    )
    .await;

    let base_sync = |logging_id: Option<&Value>, db: Option<&str>, schema: Option<&str>| {
        let mut body = json!({
            "name": "API logging validation",
            "source_connection_id": source_a["id"],
            "destination_connection_id": dest_a["id"],
            "raw_table": "raw.accounts",
            "model_table": "mart.accounts",
            "destination_object": "Account",
            "key_column": "id",
            "key_field": "External_Id__c",
            "mappings": [{"raw_column": "name", "model_column": "name", "destination_field": "Name"}],
            "sync_mode": "upsert",
        });
        if let Some(id) = logging_id {
            body["logging_connection_id"] = id.clone();
        }
        if let Some(db) = db {
            body["logging_database"] = json!(db);
        }
        if let Some(schema) = schema {
            body["logging_schema"] = json!(schema);
        }
        body
    };

    // Cross-workspace logging connection rejected.
    let (status, err) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(Some(&other_b["id"]), None, None),
    )
    .await;
    assert_eq!(status, 400, "{status} {err}");
    assert!(err["error"].as_str().unwrap().contains("workspace"));

    // Non-warehouse logging connection rejected.
    let (status, err) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(Some(&wh_demo["id"]), None, None),
    )
    .await;
    assert_eq!(status, 400);
    assert!(err["error"].as_str().unwrap().contains("warehouse"));

    // Overrides require a connection id.
    let (status, err) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(None, None, Some("audit")),
    )
    .await;
    assert_eq!(status, 400);
    assert!(err["error"]
        .as_str()
        .unwrap()
        .contains("logging_connection_id"));

    // Invalid identifiers rejected.
    let (status, _) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(Some(&wh_a["id"]), Some("bad database"), None),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(Some(&wh_a["id"]), None, Some("bad; schema")),
    )
    .await;
    assert_eq!(status, 400);

    // Valid logging target and overrides round-trip through create/get.
    let (status, created) = post_json(
        &client,
        &format!("{api_url}/api/syncs"),
        &token_a,
        &base_sync(Some(&wh_a["id"]), Some("analytics"), Some("audit")),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["logging_connection_id"], wh_a["id"]);
    assert_eq!(created["logging_database"], "analytics");
    assert_eq!(created["logging_schema"], "audit");
    let fetched: Value = client
        .get(format!(
            "{api_url}/api/syncs/{}",
            created["id"].as_str().unwrap()
        ))
        .bearer_auth(&token_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["logging_connection_id"], wh_a["id"]);

    server.abort();
    pool.close().await;
    harness.finish().await;
}

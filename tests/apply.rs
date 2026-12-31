use ricochet::api;
use ricochet::apply::{apply_config, ApplyError};
use ricochet::auth;
use ricochet::config::Cipher;
use ricochet::engine::Engine;
use ricochet::state::{http_client, AppState};
use sqlx::PgPool;
use std::collections::HashMap;
use uuid::Uuid;

struct TestDb {
    admin_url: String,
    db_name: String,
    pool: PgPool,
}

impl TestDb {
    async fn new() -> Self {
        let admin_url = std::env::var("TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://localhost/postgres".into());
        let (base, _) = admin_url
            .rsplit_once('/')
            .expect("TEST_DATABASE_URL must include a database path");
        let db_name = format!("ricochet_apply_test_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&admin_url)
            .await
            .expect("connect to admin database");
        sqlx::query(&format!("CREATE DATABASE \"{db_name}\""))
            .execute(&admin)
            .await
            .expect("create test database");
        admin.close().await;
        let pool = ricochet::db::connect(&format!("{base}/{db_name}"))
            .await
            .expect("connect + migrate test database");
        Self {
            admin_url,
            db_name,
            pool,
        }
    }

    async fn finish(self) {
        self.pool.close().await;
        let admin = PgPool::connect(&self.admin_url)
            .await
            .expect("connect admin for cleanup");
        let _ = sqlx::query(&format!(
            "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
            self.db_name
        ))
        .execute(&admin)
        .await;
    }
}

const CONFIG_V1: &str = r#"
version: 1
connections:
  - name: Config Source
    kind: demo
  - name: Config Destination
    kind: demo
syncs:
  - name: Config Accounts
    source: Config Source
    destination: Config Destination
    raw_table: raw.accounts
    model_table: mart.accounts
    destination_object: Account
    key_column: account_key
    key_field: External_Id__c
    sync_mode: upsert
    delete_behavior: delete
    schedule_cron: "0 6 * * *"
    batch_size: 25
    parallelism: 2
    mappings:
      - raw_column: acct_name
        model_column: account_name
        destination_field: Name
notifications:
  - name: ops-slack
    kind: slack
    config:
      webhook_url: https://hooks.slack.com/services/T000/B000/XXXX
"#;

const CONFIG_V2: &str = r#"
version: 1
connections:
  - name: Config Source
    kind: demo
  - name: Config Destination
    kind: demo
syncs:
  - name: Config Accounts
    source: Config Source
    destination: Config Destination
    raw_table: raw.accounts
    model_table: mart.accounts
    destination_object: Account
    key_column: account_key
    key_field: External_Id__c
    sync_mode: upsert
    delete_behavior: clear
    initial_sync_mode: full_reload
    schedule_cron: "*/15 * * * *"
    batch_size: 50
    parallelism: 3
    mappings:
      - raw_column: acct_name
        model_column: account_name
        destination_field: Name
      - raw_column: zip
        model_column: billing_postal_code
        destination_field: BillingPostalCode
notifications:
  - name: ops-slack
    kind: slack
    config:
      webhook_url: https://hooks.slack.com/services/T000/B000/YYYY
    events: [failed, partial, success]
  - name: ops-teams
    kind: teams
    config:
      webhook_url: https://example.logic.azure.com/workflows/demo
"#;

#[tokio::test]
async fn apply_creates_updates_and_skips_unchanged_resources() {
    let db = TestDb::new().await;
    let (workspace_id, token) = auth::create_workspace(&db.pool, "Apply Test")
        .await
        .unwrap();
    let cipher = Cipher::new([9u8; 32]);
    let http = http_client();
    let engine = Engine::new(db.pool.clone(), cipher.clone(), http.clone());
    let state = AppState {
        pool: db.pool.clone(),
        engine,
        cipher,
        http: http.clone(),
        public_url: None,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, api::router(state)).await.unwrap();
    });
    let api_url = format!("http://{addr}");
    let env = HashMap::new();

    // Dry run plans everything but writes nothing.
    let plan = apply_config(&http, &api_url, &token, CONFIG_V1, &env, true)
        .await
        .unwrap();
    assert_eq!(
        (
            plan.created_connections,
            plan.created_syncs,
            plan.created_notifications
        ),
        (2, 1, 1)
    );
    let client = http_client();
    let connections: Vec<serde_json::Value> = client
        .get(format!("{api_url}/api/connections"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        connections.is_empty(),
        "dry run must not create connections"
    );
    let notifications: Vec<serde_json::Value> = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        notifications.is_empty(),
        "dry run must not create notifications"
    );

    // First apply creates both connections, the sync, and the notification.
    let created = apply_config(&http, &api_url, &token, CONFIG_V1, &env, false)
        .await
        .unwrap();
    assert_eq!(
        (
            created.created_connections,
            created.unchanged_connections,
            created.created_syncs,
            created.updated_syncs,
            created.unchanged_syncs,
            created.created_notifications,
            created.updated_notifications,
            created.unchanged_notifications
        ),
        (2, 0, 1, 0, 0, 1, 0, 0)
    );
    let notifications: Vec<serde_json::Value> = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(notifications.len(), 1);
    let slack = &notifications[0];
    assert_eq!(slack["name"], "ops-slack");
    assert_eq!(slack["kind"], "slack");
    assert_eq!(slack["events"], serde_json::json!(["failed", "partial"]));
    assert_eq!(slack["enabled"], true);
    assert!(slack["config_fingerprint"]
        .as_str()
        .is_some_and(|f| f.len() == 64));
    let serialized = serde_json::to_string(&notifications).unwrap();
    assert!(
        !serialized.contains("webhook_url"),
        "secrets must not be returned"
    );
    assert!(
        !serialized.contains("/services/"),
        "secrets must not be returned"
    );
    assert!(!serialized.contains("XXXX"), "secrets must not be returned");
    let slack_fingerprint = slack["config_fingerprint"].as_str().unwrap().to_string();

    // Second apply is a no-op.
    let unchanged = apply_config(&http, &api_url, &token, CONFIG_V1, &env, false)
        .await
        .unwrap();
    assert_eq!(
        (
            unchanged.created_connections,
            unchanged.unchanged_connections,
            unchanged.created_syncs,
            unchanged.updated_syncs,
            unchanged.unchanged_syncs,
            unchanged.created_notifications,
            unchanged.updated_notifications,
            unchanged.unchanged_notifications
        ),
        (0, 2, 0, 0, 1, 0, 0, 1)
    );

    // Changing edit-mode fields updates the existing sync and notification, and creates the new one.
    let updated = apply_config(&http, &api_url, &token, CONFIG_V2, &env, false)
        .await
        .unwrap();
    assert_eq!(
        (
            updated.created_syncs,
            updated.updated_syncs,
            updated.unchanged_syncs,
            updated.created_notifications,
            updated.updated_notifications,
            updated.unchanged_notifications
        ),
        (0, 1, 0, 1, 1, 0)
    );
    let notifications: Vec<serde_json::Value> = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        notifications.len(),
        2,
        "update must not create a duplicate notification"
    );
    let slack = notifications
        .iter()
        .find(|n| n["name"] == "ops-slack")
        .unwrap();
    assert_eq!(slack["kind"], "slack");
    assert_eq!(
        slack["events"],
        serde_json::json!(["failed", "partial", "success"])
    );
    assert_ne!(
        slack["config_fingerprint"].as_str().unwrap(),
        slack_fingerprint
    );
    let teams = notifications
        .iter()
        .find(|n| n["name"] == "ops-teams")
        .unwrap();
    assert_eq!(teams["kind"], "teams");
    assert_eq!(teams["events"], serde_json::json!(["failed", "partial"]));
    let serialized = serde_json::to_string(&notifications).unwrap();
    assert!(
        !serialized.contains("webhook_url"),
        "secrets must not be returned"
    );
    assert!(
        !serialized.contains("/workflows/"),
        "secrets must not be returned"
    );
    assert!(!serialized.contains("YYYY"), "secrets must not be returned");
    let syncs: Vec<serde_json::Value> = client
        .get(format!("{api_url}/api/syncs"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(syncs.len(), 1, "update must not create a duplicate sync");
    let sync = &syncs[0];
    assert_eq!(sync["name"], "Config Accounts");
    assert_eq!(sync["batch_size"], 50);
    assert_eq!(sync["parallelism"], 3);
    assert_eq!(sync["delete_behavior"], "clear");
    assert_eq!(sync["initial_sync_mode"], "full_reload");
    assert_eq!(sync["schedule_cron"], "*/15 * * * *");
    assert_eq!(sync["mappings"].as_array().unwrap().len(), 2);
    assert_eq!(sync["workspace_id"], workspace_id.to_string());
    assert!(
        sync["next_run_at"].is_string(),
        "enabled scheduled sync gets a next run"
    );

    // A kind conflict fails before any write.
    let conflict = CONFIG_V1.replace(
        "name: Config Source\n    kind: demo",
        "name: Config Source\n    kind: snowflake",
    );
    let err = apply_config(&http, &api_url, &token, &conflict, &env, false)
        .await
        .unwrap_err();
    assert!(matches!(err, ApplyError::KindConflict { .. }), "{err:?}");

    server.abort();
    db.finish().await;
}

const CONFIG_LOGGING: &str = r#"
version: 1
connections:
  - name: Config Source
    kind: demo
  - name: Config Destination
    kind: demo
  - name: Audit Warehouse
    kind: postgres
    config:
      host: db.example.com
      port: 5432
      database: analytics
      schema: public
      user: loader
      password: secret
      ssl_mode: require
syncs:
  - name: Config Accounts
    source: Config Source
    destination: Config Destination
    raw_table: raw.accounts
    model_table: mart.accounts
    destination_object: Account
    key_column: account_key
    key_field: External_Id__c
    sync_mode: upsert
    logging_enabled: true
    logging_connection: Audit Warehouse
    logging_database: analytics
    logging_schema: audit
    mappings:
      - raw_column: acct_name
        model_column: account_name
        destination_field: Name
"#;

#[tokio::test]
async fn apply_roundtrips_logging_target_fields() {
    let db = TestDb::new().await;
    let (workspace_id, token) = auth::create_workspace(&db.pool, "Apply Logging Test")
        .await
        .unwrap();
    let cipher = Cipher::new([11u8; 32]);
    let http = http_client();
    let engine = Engine::new(db.pool.clone(), cipher.clone(), http.clone());
    let state = AppState {
        pool: db.pool.clone(),
        engine,
        cipher,
        http: http.clone(),
        public_url: None,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, api::router(state)).await.unwrap();
    });
    let api_url = format!("http://{addr}");
    let env = HashMap::new();

    let created = apply_config(&http, &api_url, &token, CONFIG_LOGGING, &env, false)
        .await
        .unwrap();
    assert_eq!(created.created_connections, 3);
    assert_eq!(created.created_syncs, 1);
    let connections: Vec<serde_json::Value> = http
        .get(format!("{api_url}/api/connections"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let audit_id = connections
        .iter()
        .find(|c| c["name"] == "Audit Warehouse")
        .unwrap()["id"]
        .clone();
    let syncs: Vec<serde_json::Value> = http
        .get(format!("{api_url}/api/syncs"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(syncs.len(), 1);
    assert_eq!(syncs[0]["logging_connection_id"], audit_id);
    assert_eq!(syncs[0]["logging_database"], "analytics");
    assert_eq!(syncs[0]["logging_schema"], "audit");
    assert_eq!(syncs[0]["workspace_id"], workspace_id.to_string());

    // Second apply is unchanged, including logging target fields.
    let again = apply_config(&http, &api_url, &token, CONFIG_LOGGING, &env, false)
        .await
        .unwrap();
    assert_eq!(again.created_connections, 0);
    assert_eq!(again.unchanged_connections, 3);
    assert_eq!(again.created_syncs, 0);
    assert_eq!(again.updated_syncs, 0);
    assert_eq!(again.unchanged_syncs, 1);

    // Changing the logging schema updates the sync.
    let changed = CONFIG_LOGGING.replace("logging_schema: audit", "logging_schema: audit_v2");
    let updated = apply_config(&http, &api_url, &token, &changed, &env, false)
        .await
        .unwrap();
    assert_eq!(updated.updated_syncs, 1);

    server.abort();
    db.finish().await;
}

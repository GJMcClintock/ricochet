use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use chrono::{Duration, Utc};
use ricochet::api;
use ricochet::auth;
use ricochet::config::Cipher;
use ricochet::demo;
use ricochet::engine::Engine;
use ricochet::models::{RunStatus, RunTrigger, SyncRun};
use ricochet::notifications::{self, NotificationInput};
use ricochet::state::{http_client, AppState};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const KEY: [u8; 32] = [7u8; 32];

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
        let db_name = format!("ricochet_notify_test_{}", Uuid::new_v4().simple());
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

#[derive(Clone, Debug)]
struct Recorded {
    kind: String,
    body: Value,
    headers: HeaderMap,
}

#[derive(Clone)]
struct MockState {
    requests: Arc<Mutex<Vec<Recorded>>>,
}

async fn mock_webhook(
    State(state): State<MockState>,
    Path(kind): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    state.requests.lock().unwrap().push(Recorded {
        kind: kind.clone(),
        body,
        headers,
    });
    if kind == "fail" {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "mock failure body".to_string(),
        )
    } else {
        (StatusCode::OK, "ok".to_string())
    }
}

async fn spawn_mock() -> (String, Arc<Mutex<Vec<Recorded>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let state = MockState {
        requests: requests.clone(),
    };
    let app = Router::new()
        .route("/{kind}", post(mock_webhook))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), requests)
}

async fn spawn_api(pool: PgPool, cipher: Cipher) -> (String, tokio::task::JoinHandle<()>) {
    let http = http_client();
    let engine = Engine::new(pool.clone(), cipher.clone(), http.clone());
    let state = AppState {
        pool,
        engine,
        cipher,
        http,
        public_url: None,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, api::router(state)).await.unwrap();
    });
    (format!("http://{addr}"), server)
}

#[tokio::test]
async fn notification_crud_and_secret_non_disclosure() {
    let db = TestDb::new().await;
    let (ws1, token1) = auth::create_workspace(&db.pool, "Notify WS 1")
        .await
        .unwrap();
    let (ws2, token2) = auth::create_workspace(&db.pool, "Notify WS 2")
        .await
        .unwrap();
    let cipher = Cipher::new(KEY);
    let (api_url, server) = spawn_api(db.pool.clone(), cipher).await;
    let client = http_client();

    // Create Slack channel with default events.
    let slack_config = json!({"webhook_url": "https://hooks.slack.com/services/T1/B2/abc"});
    let resp = client
        .post(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .json(&json!({"name": "Ops Slack", "kind": "slack", "config": slack_config}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    let slack_text = resp.text().await.unwrap();
    assert!(!slack_text.contains("webhook_url"));
    assert!(!slack_text.contains("/services/"));
    let slack: Value = serde_json::from_str(&slack_text).unwrap();
    let slack_id = slack["id"].as_str().unwrap().to_string();
    let slack_fp = slack["config_fingerprint"].as_str().unwrap().to_string();
    assert_eq!(slack_fp.len(), 64);
    assert!(slack_fp
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    assert_eq!(slack["events"], json!(["failed", "partial"]));
    assert_eq!(slack["enabled"], true);
    assert_eq!(slack["detail"], "Slack webhook → hooks.slack.com");
    assert_eq!(slack["workspace_id"], ws1.to_string());

    // Create Teams channel with explicit events; secret sig must not leak.
    let teams_url = "https://prod.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?api-version=2016-06-01&sig=topsecret";
    let resp = client
        .post(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .json(&json!({
            "name": "Teams Alerts",
            "kind": "teams",
            "config": {"webhook_url": teams_url},
            "events": ["success"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    let teams_text = resp.text().await.unwrap();
    assert!(!teams_text.contains("topsecret"));
    assert!(!teams_text.contains("webhook_url"));
    let teams: Value = serde_json::from_str(&teams_text).unwrap();
    assert_eq!(teams["events"], json!(["success"]));
    assert_eq!(teams["detail"], "Teams webhook → prod.logic.azure.com");
    assert_eq!(teams["config_fingerprint"].as_str().unwrap().len(), 64);

    // Create Email channel; password must not leak and recipient count is shown.
    let resp = client
        .post(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .json(&json!({
            "name": "Email Alerts",
            "kind": "email",
            "config": {
                "host": "smtp.example.com",
                "port": 587,
                "username": "mailer",
                "password": "super-secret-password",
                "from": "alerts@example.com",
                "to": ["ops@example.com", "oncall@example.com"],
                "tls": "starttls"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    let email_text = resp.text().await.unwrap();
    assert!(!email_text.contains("super-secret-password"));
    assert!(!email_text.contains("mailer"));
    let email: Value = serde_json::from_str(&email_text).unwrap();
    assert_eq!(
        email["detail"],
        "smtp smtp.example.com:587 → 2 recipient(s)"
    );
    assert_eq!(email["events"], json!(["failed", "partial"]));

    // Duplicate name is a conflict.
    let resp = client
        .post(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .json(&json!({"name": "Ops Slack", "kind": "slack", "config": slack_config}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);

    // Invalid config is rejected.
    for body in [
        json!({"name": "Bad Slack", "kind": "slack", "config": {"webhook_url": "https://evil.example/services/x"}}),
        json!({"name": "Bad Events", "kind": "slack", "config": slack_config, "events": ["failed", "failed"]}),
        json!({"name": "Bad TLS", "kind": "email", "config": {
            "host": "smtp.example.com", "port": 587, "from": "a@example.com", "to": ["b@example.com"], "tls": "none"
        }}),
    ] {
        let resp = client
            .post(format!("{api_url}/api/notifications"))
            .bearer_auth(&token1)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{body}");
    }

    // List is ordered and hides secrets.
    let list_text = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let list: Vec<Value> = serde_json::from_str(&list_text).unwrap();
    assert_eq!(list.len(), 3);
    assert!(!list_text.contains("super-secret-password"));
    assert!(!list_text.contains("topsecret"));
    assert!(!list_text.contains("webhook_url"));

    // Workspace 2 sees nothing and cannot mutate/delete/test workspace 1's channel.
    let other: Vec<Value> = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token2)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(other.is_empty());
    let resp = client
        .put(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token2)
        .json(&json!({"name": "Hijack", "kind": "slack", "config": slack_config}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    let resp = client
        .post(format!("{api_url}/api/notifications/{slack_id}/test"))
        .bearer_auth(&token2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    let resp = client
        .delete(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);

    // PUT replaces events/config and changes fingerprint.
    let updated_url = "https://hooks.slack.com/services/T9/B9/xyz";
    let resp = client
        .put(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token1)
        .json(&json!({
            "name": "Ops Slack",
            "kind": "slack",
            "config": {"webhook_url": updated_url},
            "events": ["success", "failed"],
            "enabled": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let updated: Value = resp.json().await.unwrap();
    assert_eq!(updated["events"], json!(["success", "failed"]));
    assert_eq!(updated["enabled"], false);
    let new_fp = updated["config_fingerprint"].as_str().unwrap().to_string();
    assert_ne!(new_fp, slack_fp);
    assert_eq!(new_fp.len(), 64);

    // Renaming to an existing name conflicts.
    let resp = client
        .put(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token1)
        .json(&json!({
            "name": "Teams Alerts",
            "kind": "slack",
            "config": {"webhook_url": updated_url}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);

    // Test on missing channel is 404.
    let missing = Uuid::new_v4();
    let resp = client
        .post(format!("{api_url}/api/notifications/{missing}/test"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);

    // Deliveries start empty.
    let deliveries: Vec<Value> = client
        .get(format!("{api_url}/api/notifications/deliveries?limit=50"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(deliveries.is_empty());

    // Delete scoped to workspace.
    let resp = client
        .delete(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);
    let resp = client
        .delete(format!("{api_url}/api/notifications/{slack_id}"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    let list: Vec<Value> = client
        .get(format!("{api_url}/api/notifications"))
        .bearer_auth(&token1)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.len(), 2);

    // Workspace 2's channel created independently still works.
    let resp = client
        .post(format!("{api_url}/api/notifications"))
        .bearer_auth(&token2)
        .json(&json!({"name": "Ops Slack", "kind": "slack", "config": slack_config}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);

    let _ = ws2;
    server.abort();
    db.finish().await;
}

#[tokio::test]
async fn notification_delivery_and_engine_hooks() {
    std::env::set_var("RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "1");
    std::env::set_var("RICOCHET_PUBLIC_URL", "https://ricochet.example/");
    let db = TestDb::new().await;
    let (ws, _token) = auth::create_workspace(&db.pool, "Notify Delivery")
        .await
        .unwrap();
    let cipher = Cipher::new(KEY);
    let http = http_client();
    let (mock_url, requests) = spawn_mock().await;

    let mk =
        |name: &str, kind: &str, path: &str, events: Option<Vec<&str>>, enabled: Option<bool>| {
            NotificationInput {
                name: name.into(),
                kind: match kind {
                    "slack" => notifications::NotificationKind::Slack,
                    "teams" => notifications::NotificationKind::Teams,
                    _ => notifications::NotificationKind::Email,
                },
                config: json!({"webhook_url": format!("{mock_url}/{path}")}),
                events: events.map(|e| e.into_iter().map(str::to_string).collect()),
                enabled,
            }
        };

    let slack = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        mk("Slack", "slack", "slack", None, None),
    )
    .await
    .unwrap();
    let teams = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        mk("Teams", "teams", "teams", Some(vec!["failed"]), None),
    )
    .await
    .unwrap();
    let success_only = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        mk(
            "Success Only",
            "slack",
            "success",
            Some(vec!["success"]),
            None,
        ),
    )
    .await
    .unwrap();
    let failing = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        mk("Failing", "slack", "fail", Some(vec!["failed"]), None),
    )
    .await
    .unwrap();
    let disabled = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        mk(
            "Disabled",
            "slack",
            "disabled",
            Some(vec!["failed"]),
            Some(false),
        ),
    )
    .await
    .unwrap();

    // Build a sync/run for FK references.
    let info = demo::setup_demo(&db.pool, &cipher, ws, false)
        .await
        .unwrap();
    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO sync_runs (id, workspace_id, sync_id, trigger, status) VALUES ($1, $2, $3, 'manual', 'failed')",
    )
    .bind(run_id)
    .bind(ws)
    .bind(info.sync_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let finished_at = Utc::now();
    let started_at = finished_at - Duration::seconds(4);
    let event = notifications::RunNotification {
        workspace_id: ws,
        run_id,
        sync_id: info.sync_id,
        sync_name: "Accounts Sync".into(),
        status: RunStatus::Failed,
        rows_read: 12,
        rows_inserted: 1,
        rows_updated: 2,
        rows_deleted: 3,
        rows_cleared: 4,
        rows_skipped: 5,
        rows_failed: 6,
        started_at,
        finished_at,
        error: Some("destination rejected <record & 1>".into()),
    };
    notifications::notify_run(&db.pool, &cipher, &http, &event).await;

    let recorded = requests.lock().unwrap().clone();
    let count = |kind: &str| recorded.iter().filter(|r| r.kind == kind).count();
    assert_eq!(count("slack"), 1);
    assert_eq!(count("teams"), 1);
    assert_eq!(count("success"), 0);
    assert_eq!(count("fail"), 1);
    assert_eq!(count("disabled"), 0);

    // Slack payload text.
    let slack_req = recorded.iter().find(|r| r.kind == "slack").unwrap();
    let slack_text = slack_req.body["text"].as_str().unwrap();
    assert!(slack_text.contains("Accounts Sync"));
    assert!(slack_text.contains("failed"));
    assert!(slack_text.contains(&format!("https://ricochet.example/#/runs/{run_id}")));
    assert!(slack_text.contains("Failed: 6"));
    assert!(slack_text.contains("&lt;record &amp; 1&gt;"));
    assert!(!slack_text.contains("<record"));

    // Teams Adaptive Card envelope, facts, link and no auth header.
    let teams_req = recorded.iter().find(|r| r.kind == "teams").unwrap();
    assert!(!teams_req.headers.contains_key("authorization"));
    assert_eq!(teams_req.body["type"], "message");
    let attachment = &teams_req.body["attachments"][0];
    assert_eq!(
        attachment["contentType"],
        "application/vnd.microsoft.card.adaptive"
    );
    assert!(attachment["contentUrl"].is_null());
    let body = attachment["content"]["body"].as_array().unwrap();
    assert!(body[0]["text"].as_str().unwrap().contains("Accounts Sync"));
    assert_eq!(body[0]["color"], "Attention");
    assert_eq!(body[0]["wrap"], true);
    assert_eq!(body[1]["type"], "FactSet");
    assert!(body.iter().any(|b| b["text"]
        .as_str()
        .is_some_and(|t| t.contains("destination rejected <record & 1>"))));
    assert!(body.iter().any(|b| b["text"]
        .as_str()
        .is_some_and(|t| t.contains(&format!("https://ricochet.example/#/runs/{run_id}")))));

    // Delivery rows: Slack sent, Teams sent, Failing failed; others untouched.
    let deliveries = notifications::list_deliveries(&db.pool, ws, 50)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 3);
    for channel in [&slack, &teams] {
        let row = deliveries
            .iter()
            .find(|d| d.channel_id == channel.id)
            .unwrap();
        assert_eq!(row.status, "sent");
        assert_eq!(row.run_id, Some(run_id));
        assert!(row.error.is_none());
    }
    let failed_row = deliveries
        .iter()
        .find(|d| d.channel_id == failing.id)
        .unwrap();
    assert_eq!(failed_row.status, "failed");
    assert_eq!(failed_row.run_id, Some(run_id));
    let err = failed_row.error.as_deref().unwrap();
    assert!(err.contains("500"));
    assert!(err.contains("mock failure body"));
    assert!(err.len() <= 1000);
    assert!(!deliveries.iter().any(|d| d.channel_id == success_only.id));
    assert!(!deliveries.iter().any(|d| d.channel_id == disabled.id));

    // Success event only reaches channels subscribed to success.
    let mut success_event = event.clone();
    success_event.status = RunStatus::Success;
    success_event.error = None;
    notifications::notify_run(&db.pool, &cipher, &http, &success_event).await;
    let recorded = requests.lock().unwrap().clone();
    assert_eq!(recorded.iter().filter(|r| r.kind == "success").count(), 1);
    assert_eq!(recorded.iter().filter(|r| r.kind == "slack").count(), 1);
    assert_eq!(recorded.iter().filter(|r| r.kind == "teams").count(), 1);
    let deliveries = notifications::list_deliveries(&db.pool, ws, 50)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 4);
    assert_eq!(deliveries[0].channel_id, success_only.id);
    assert_eq!(deliveries[0].status, "sent");

    // Test send records run_id NULL and synthetic title, with no run link.
    notifications::send_test(&db.pool, &cipher, &http, ws, slack.id)
        .await
        .expect("test send succeeds");
    let recorded = requests.lock().unwrap().clone();
    let test_req = recorded.iter().rev().find(|r| r.kind == "slack").unwrap();
    let test_text = test_req.body["text"].as_str().unwrap();
    assert!(test_text.contains("Ricochet test notification"));
    assert!(!test_text.contains("#/runs/"));
    let deliveries = notifications::list_deliveries(&db.pool, ws, 50)
        .await
        .unwrap();
    assert_eq!(deliveries[0].channel_id, slack.id);
    assert_eq!(deliveries[0].run_id, None);
    assert_eq!(deliveries[0].status, "sent");

    let err = notifications::send_test(&db.pool, &cipher, &http, ws, failing.id)
        .await
        .unwrap_err();
    assert!(err.contains("500"));
    let deliveries = notifications::list_deliveries(&db.pool, ws, 50)
        .await
        .unwrap();
    assert_eq!(deliveries[0].channel_id, failing.id);
    assert_eq!(deliveries[0].run_id, None);
    assert_eq!(deliveries[0].status, "failed");

    // Engine hook: successful run notifies subscribed channel without changing status.
    let engine = Engine::new(db.pool.clone(), cipher.clone(), http.clone());
    let hook_channel = notifications::create_channel(
        &db.pool,
        &cipher,
        ws,
        NotificationInput {
            name: "Hook Test".into(),
            kind: notifications::NotificationKind::Slack,
            config: json!({"webhook_url": format!("{mock_url}/hook")}),
            events: Some(vec!["success".into(), "failed".into(), "partial".into()]),
            enabled: None,
        },
    )
    .await
    .unwrap();
    let hook_run_id = engine
        .start_run(ws, info.sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    engine.execute_run(ws, info.sync_id, hook_run_id).await;
    let run = sqlx::query_as::<_, SyncRun>("SELECT * FROM sync_runs WHERE id = $1")
        .bind(hook_run_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(run.status, RunStatus::Success);
    let hook_deliveries: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notification_deliveries WHERE channel_id = $1 AND run_id = $2 AND status = 'sent'",
    )
    .bind(hook_channel.id)
    .bind(hook_run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(hook_deliveries, 1);
    let recorded = requests.lock().unwrap().clone();
    assert_eq!(recorded.iter().filter(|r| r.kind == "hook").count(), 1);

    // Engine failure path also notifies and keeps the failed status.
    sqlx::query("UPDATE syncs SET mappings = '[]'::jsonb WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let failed_run_id = engine
        .start_run(ws, info.sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    engine.execute_run(ws, info.sync_id, failed_run_id).await;
    let run = sqlx::query_as::<_, SyncRun>("SELECT * FROM sync_runs WHERE id = $1")
        .bind(failed_run_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(run.status, RunStatus::Failed);
    assert!(run.error.as_deref().unwrap().contains("no mappings"));
    let hook_failed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notification_deliveries WHERE channel_id = $1 AND run_id = $2 AND status = 'sent'",
    )
    .bind(hook_channel.id)
    .bind(failed_run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(hook_failed, 1);
    let recorded = requests.lock().unwrap().clone();
    let last_hook = recorded.iter().rev().find(|r| r.kind == "hook").unwrap();
    assert!(last_hook.body["text"].as_str().unwrap().contains("failed"));

    notifications::delete_channel(&db.pool, ws, hook_channel.id)
        .await
        .unwrap();
    db.finish().await;
}

use crate::auth::{authenticate, Workspace};
use crate::connectors;
use crate::demo::{self, DemoInfo};
use crate::engine::EngineError;
use crate::mapping::{self, PairSuggestion, TripleSuggestion};
use crate::models::*;
use crate::notifications::{self, NotificationError, NotificationInput, NotificationSummary};
use crate::schedule::next_run;
use crate::state::AppState;
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, QueryBuilder};
use uuid::Uuid;

const INDEX_HTML: &str = include_str!("../web/index.html");
const APP_JS: &str = include_str!("../web/app.js");
const STYLES_CSS: &str = include_str!("../web/styles.css");
const LOGO_SVG: &str = include_str!("../brand/logo-mark.svg");
const TOKENS_CSS: &str = include_str!("../brand/tokens.css");

pub fn router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/api/me", get(me))
        .route("/api/overview", get(overview))
        .route(
            "/api/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/api/connections/{id}",
            axum::routing::delete(delete_connection),
        )
        .route("/api/connections/{id}/columns", get(connection_columns))
        .route("/api/connections/{id}/fields", get(connection_fields))
        .route("/api/mapping/suggest", post(mapping_suggest))
        .route("/api/mapping/suggest-triple", post(mapping_suggest_triple))
        .route("/api/syncs", get(list_syncs).post(create_sync))
        .route(
            "/api/syncs/{id}",
            get(get_sync).put(update_sync).delete(delete_sync),
        )
        .route("/api/syncs/{id}/run", post(run_sync))
        .route("/api/syncs/{id}/runs", get(sync_runs))
        .route("/api/runs", get(list_runs))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/logs", get(run_logs))
        .route(
            "/api/notifications",
            get(list_notifications).post(create_notification),
        )
        .route(
            "/api/notifications/deliveries",
            get(list_notification_deliveries),
        )
        .route(
            "/api/notifications/{id}",
            put(update_notification).delete(delete_notification),
        )
        .route("/api/notifications/{id}/test", post(test_notification))
        .route("/api/demo/setup", post(demo_setup))
        .route("/api/demo/reset", post(demo_reset))
        .route("/api/demo/advance", post(demo_advance))
        .route("/api/demo/status", get(demo_status))
        .layer(middleware::from_fn_with_state(state.clone(), require_auth));

    Router::new()
        .route("/", get(index))
        .route("/app.js", get(app_js))
        .route("/styles.css", get(styles_css))
        .route("/tokens.css", get(tokens_css))
        .route("/logo-mark.svg", get(logo_svg))
        .route("/healthz", get(healthz))
        .route("/api/health", get(healthz))
        .merge(protected)
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

/// Headers applied to every response (including auth errors). The UI loads no third-party
/// assets and uses no inline scripts, so CSP can stay self-only. Inline style attributes in the
/// generated markup are covered by style-src 'unsafe-inline'.
async fn security_headers(req: Request, next: Next) -> Response {
    let is_api = req.uri().path().starts_with("/api/");
    let mut res = next.run(req).await;
    let headers = res.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        "permissions-policy",
        HeaderValue::from_static("camera=(), microphone=(), geolocation=(), payment=()"),
    );
    headers.insert(
        "content-security-policy",
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
             img-src 'self' data:; font-src 'self' data:; connect-src 'self'; object-src 'none'; \
             base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
        ),
    );
    headers.insert(
        "cross-origin-opener-policy",
        HeaderValue::from_static("same-origin"),
    );
    headers.insert(
        "cross-origin-resource-policy",
        HeaderValue::from_static("same-origin"),
    );
    if is_api {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    }
    res
}

pub struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
    fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }
    fn bad_gateway(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_GATEWAY, message)
    }
    fn internal(context: &str, err: impl std::fmt::Display) -> Self {
        tracing::error!(error = %err, "{context}");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{context} failed"),
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"error": self.message}))).into_response()
    }
}

impl From<EngineError> for ApiError {
    fn from(err: EngineError) -> Self {
        match err {
            EngineError::NotFound(m) => Self::not_found(m),
            EngineError::Conflict(m) => Self::conflict(m),
            EngineError::Invalid(m) => Self::bad_request(m),
            EngineError::Connector(e) => Self::bad_gateway(e.0),
            EngineError::Db(e) => Self::internal("database request", e),
        }
    }
}

impl From<NotificationError> for ApiError {
    fn from(err: NotificationError) -> Self {
        match err {
            NotificationError::Invalid(m) => Self::bad_request(m),
            NotificationError::NotFound => Self::not_found("notification channel not found"),
            NotificationError::Conflict => {
                Self::conflict("a notification channel with this name already exists")
            }
            NotificationError::Internal(m) => Self::internal("notification request", m),
        }
    }
}

async fn require_auth(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (scheme, value) = v.trim().split_once(' ')?;
            scheme
                .eq_ignore_ascii_case("bearer")
                .then(|| value.trim().to_string())
        })
        .filter(|t| !t.is_empty())
        .ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "missing bearer API token"))?;
    let workspace = authenticate(&state.pool, &token)
        .await
        .map_err(|e| ApiError::internal("authentication", e))?
        .ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "invalid or revoked API token"))?;
    req.extensions_mut().insert(workspace);
    Ok(next.run(req).await)
}

async fn index() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        INDEX_HTML,
    )
        .into_response()
}
async fn app_js() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        APP_JS,
    )
        .into_response()
}
async fn styles_css() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        STYLES_CSS,
    )
        .into_response()
}
async fn logo_svg() -> Response {
    (
        [
            (header::CONTENT_TYPE, "image/svg+xml"),
            (header::CACHE_CONTROL, "public, max-age=3600"),
        ],
        LOGO_SVG,
    )
        .into_response()
}
async fn tokens_css() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=3600"),
        ],
        TOKENS_CSS,
    )
        .into_response()
}
async fn healthz() -> Json<Value> {
    Json(json!({"status": "ok", "service": "ricochet", "version": env!("CARGO_PKG_VERSION")}))
}

async fn me(Extension(ws): Extension<Workspace>) -> Json<Value> {
    Json(json!({"id": ws.id, "name": ws.name}))
}

async fn overview(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<Value>, ApiError> {
    let connections: i64 =
        sqlx::query_scalar("SELECT count(*) FROM connections WHERE workspace_id = $1")
            .bind(ws.id)
            .fetch_one(&state.pool)
            .await
            .map_err(|e| ApiError::internal("overview", e))?;
    let syncs: i64 = sqlx::query_scalar("SELECT count(*) FROM syncs WHERE workspace_id = $1")
        .bind(ws.id)
        .fetch_one(&state.pool)
        .await
        .map_err(|e| ApiError::internal("overview", e))?;
    let enabled_syncs: i64 =
        sqlx::query_scalar("SELECT count(*) FROM syncs WHERE workspace_id = $1 AND enabled = true")
            .bind(ws.id)
            .fetch_one(&state.pool)
            .await
            .map_err(|e| ApiError::internal("overview", e))?;
    let (run_count, failed_runs): (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE status IN ('failed','partial')) FROM sync_runs WHERE workspace_id = $1",
    )
    .bind(ws.id)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| ApiError::internal("overview", e))?;
    let recent_runs: Vec<SyncRun> = sqlx::query_as(
        "SELECT * FROM sync_runs WHERE workspace_id = $1 ORDER BY started_at DESC LIMIT 8",
    )
    .bind(ws.id)
    .fetch_all(&state.pool)
    .await
    .map_err(|e| ApiError::internal("overview", e))?;
    // One latest run per sync, independent of the global recent-runs window.
    let latest_runs: Vec<SyncRun> = sqlx::query_as(
        "SELECT DISTINCT ON (sync_id) * FROM sync_runs WHERE workspace_id = $1 ORDER BY sync_id, started_at DESC",
    )
    .bind(ws.id)
    .fetch_all(&state.pool)
    .await
    .map_err(|e| ApiError::internal("overview", e))?;
    Ok(Json(json!({
        "connections": connections,
        "syncs": syncs,
        "enabled_syncs": enabled_syncs,
        "runs": run_count,
        "failed_runs": failed_runs,
        "recent_runs": recent_runs,
        "latest_runs": latest_runs,
    })))
}

// ---------- Connections ----------

fn connection_summary(state: &AppState, row: ConnectionRow) -> ConnectionSummary {
    let config = state
        .cipher
        .decrypt(&row.workspace_id, &row.config)
        .ok()
        .and_then(|plain| serde_json::from_slice::<Value>(&plain).ok());
    let detail = config
        .as_ref()
        .map(|config| connectors::connection_detail(row.kind, config))
        .unwrap_or_else(|| "config unavailable".into());
    let demo_role = config
        .as_ref()
        .and_then(|c| c.get("role"))
        .and_then(Value::as_str)
        .filter(|r| *r == "source" || *r == "destination")
        .map(str::to_string);
    ConnectionSummary {
        id: row.id,
        kind: row.kind,
        name: row.name,
        created_at: row.created_at,
        detail,
        demo_role,
    }
}

async fn list_connections(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<Vec<ConnectionSummary>>, ApiError> {
    let rows: Vec<ConnectionRow> =
        sqlx::query_as("SELECT * FROM connections WHERE workspace_id = $1 ORDER BY created_at")
            .bind(ws.id)
            .fetch_all(&state.pool)
            .await
            .map_err(|e| ApiError::internal("list connections", e))?;
    Ok(Json(
        rows.into_iter()
            .map(|row| connection_summary(&state, row))
            .collect(),
    ))
}

#[derive(Deserialize)]
struct NewConnection {
    kind: ConnectionKind,
    name: String,
    #[serde(default)]
    config: Value,
}

async fn create_connection(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Json(body): Json<NewConnection>,
) -> Result<(StatusCode, Json<ConnectionSummary>), ApiError> {
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 100 {
        return Err(ApiError::bad_request(
            "connection name must be 1-100 characters",
        ));
    }
    let config = if body.kind == ConnectionKind::Demo {
        json!({})
    } else {
        body.config.clone()
    };
    connectors::validate_connection_config(body.kind, &config).map_err(ApiError::bad_request)?;
    let plain = serde_json::to_vec(&config)
        .map_err(|e| ApiError::internal("encode connection config", e))?;
    let encrypted = state
        .cipher
        .encrypt(&ws.id, &plain)
        .map_err(|e| ApiError::internal("encrypt connection config", e))?;
    let id = Uuid::new_v4();
    let result = sqlx::query("INSERT INTO connections (id, workspace_id, kind, name, config) VALUES ($1, $2, $3, $4, $5)")
        .bind(id)
        .bind(ws.id)
        .bind(body.kind.as_str())
        .bind(name)
        .bind(encrypted)
        .execute(&state.pool)
        .await;
    match result {
        Ok(_) => {}
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(ApiError::conflict(
                "a connection with this name already exists",
            ));
        }
        Err(err) => return Err(ApiError::internal("create connection", err)),
    }
    let row = load_connection(&state.pool, ws.id, id).await?;
    Ok((StatusCode::CREATED, Json(connection_summary(&state, row))))
}

async fn delete_connection(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let _ = load_connection(&state.pool, ws.id, id).await?;
    let used: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM syncs WHERE workspace_id = $1 AND (source_connection_id = $2 OR destination_connection_id = $2 OR logging_connection_id = $2)",
    )
    .bind(ws.id)
    .bind(id)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| ApiError::internal("delete connection", e))?;
    if used > 0 {
        return Err(ApiError::conflict(format!(
            "connection is used by {used} sync(s); delete those syncs first"
        )));
    }
    sqlx::query("DELETE FROM connections WHERE workspace_id = $1 AND id = $2")
        .bind(ws.id)
        .bind(id)
        .execute(&state.pool)
        .await
        .map_err(|e| ApiError::internal("delete connection", e))?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct TableQuery {
    table: String,
}
#[derive(Deserialize)]
struct ObjectQuery {
    object: String,
}

async fn connection_columns(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Query(q): Query<TableQuery>,
) -> Result<Json<Value>, ApiError> {
    let row = load_connection(&state.pool, ws.id, id).await?;
    let source = connectors::build_source(&row, &state.cipher, &state.pool, &state.http)
        .await
        .map_err(|e| ApiError::bad_gateway(e.0))?;
    let columns = source
        .columns(q.table.trim())
        .await
        .map_err(|e| ApiError::bad_gateway(e.0))?;
    Ok(Json(json!({"columns": columns})))
}

async fn connection_fields(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Query(q): Query<ObjectQuery>,
) -> Result<Json<Value>, ApiError> {
    let row = load_connection(&state.pool, ws.id, id).await?;
    let destination = connectors::build_destination(&row, &state.cipher, &state.pool, &state.http)
        .await
        .map_err(|e| ApiError::bad_gateway(e.0))?;
    let fields = destination
        .describe_fields(q.object.trim())
        .await
        .map_err(|e| ApiError::bad_gateway(e.0))?;
    Ok(Json(json!({"fields": fields})))
}

// ---------- Smart mapping ----------

#[derive(Deserialize)]
struct SuggestRequest {
    source_columns: Vec<String>,
    destination_fields: Vec<String>,
}

async fn mapping_suggest(Json(req): Json<SuggestRequest>) -> Json<Vec<PairSuggestion>> {
    Json(mapping::suggest(
        &req.source_columns,
        &req.destination_fields,
    ))
}

#[derive(Deserialize)]
struct SuggestTripleRequest {
    raw_columns: Vec<String>,
    model_columns: Vec<String>,
    destination_fields: Vec<String>,
}

async fn mapping_suggest_triple(
    Json(req): Json<SuggestTripleRequest>,
) -> Json<Vec<TripleSuggestion>> {
    Json(mapping::suggest_triple(
        &req.raw_columns,
        &req.model_columns,
        &req.destination_fields,
    ))
}

// ---------- Syncs ----------

async fn list_syncs(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<Vec<Sync>>, ApiError> {
    let syncs: Vec<Sync> =
        sqlx::query_as("SELECT * FROM syncs WHERE workspace_id = $1 ORDER BY created_at DESC")
            .bind(ws.id)
            .fetch_all(&state.pool)
            .await
            .map_err(|e| ApiError::internal("list syncs", e))?;
    Ok(Json(syncs))
}

async fn get_sync(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<Json<Sync>, ApiError> {
    Ok(Json(load_sync_row(&state.pool, ws.id, id).await?))
}

fn scheduled_next(
    input: &SyncInput,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, ApiError> {
    let normalized =
        normalize_schedule(input.schedule_cron.as_deref()).map_err(ApiError::bad_request)?;
    if !input.enabled {
        return Ok(None);
    }
    match normalized {
        Some(expr) => next_run(&expr, now)
            .map(Some)
            .map_err(ApiError::bad_request),
        None => Ok(None),
    }
}

async fn validate_sync_dependencies(
    state: &AppState,
    ws: Uuid,
    input: &SyncInput,
) -> Result<(), ApiError> {
    let source = load_connection(&state.pool, ws, input.source_connection_id).await?;
    let dest = load_connection(&state.pool, ws, input.destination_connection_id).await?;
    validate_sync_input(input, source.kind, dest.kind).map_err(ApiError::bad_request)?;
    // Seeded demo connectors carry an explicit role. Manual demo connections have no role and
    // remain usable on either side.
    if source.kind == ConnectionKind::Demo
        && connection_summary(state, source).demo_role.as_deref() == Some("destination")
    {
        return Err(ApiError::bad_request(
            "this demo connection is a destination and cannot be used as the source",
        ));
    }
    if dest.kind == ConnectionKind::Demo
        && connection_summary(state, dest).demo_role.as_deref() == Some("source")
    {
        return Err(ApiError::bad_request(
            "this demo connection is a source and cannot be used as the destination",
        ));
    }
    if let Some(logging_id) = input.logging_connection_id {
        let target: Option<ConnectionRow> =
            sqlx::query_as("SELECT * FROM connections WHERE workspace_id = $1 AND id = $2")
                .bind(ws)
                .bind(logging_id)
                .fetch_optional(&state.pool)
                .await
                .map_err(|e| ApiError::internal("load logging connection", e))?;
        let target = target.ok_or_else(|| {
            ApiError::bad_request(
                "logging_connection_id must reference a connection in this workspace",
            )
        })?;
        if !target.kind.is_warehouse() {
            return Err(ApiError::bad_request(
                "logging_connection_id must be a warehouse connection",
            ));
        }
    }
    Ok(())
}

async fn create_sync(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Json(input): Json<SyncInput>,
) -> Result<(StatusCode, Json<Sync>), ApiError> {
    validate_sync_dependencies(&state, ws.id, &input).await?;
    let schedule =
        normalize_schedule(input.schedule_cron.as_deref()).map_err(ApiError::bad_request)?;
    let next = scheduled_next(&input, Utc::now())?;
    let mappings = serde_json::to_value(&input.mappings)
        .map_err(|e| ApiError::internal("encode mappings", e))?;
    let result = sqlx::query_as::<_, Sync>(
        "INSERT INTO syncs (id, workspace_id, name, source_connection_id, destination_connection_id, raw_table, model_table, \
         destination_object, key_column, key_field, mappings, sync_mode, delete_behavior, initial_sync_mode, schedule_cron, next_run_at, \
         batch_size, parallelism, logging_enabled, logging_connection_id, logging_database, logging_schema, enabled) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23) RETURNING *",
    )
    .bind(Uuid::new_v4())
    .bind(ws.id)
    .bind(input.name.trim())
    .bind(input.source_connection_id)
    .bind(input.destination_connection_id)
    .bind(input.raw_table.trim())
    .bind(input.model_table.trim())
    .bind(input.destination_object.trim())
    .bind(input.key_column.trim())
    .bind(input.key_field.trim())
    .bind(mappings)
    .bind(input.sync_mode.as_str())
    .bind(input.delete_behavior.as_str())
    .bind(input.initial_sync_mode.as_str())
    .bind(schedule.as_deref())
    .bind(next)
    .bind(input.batch_size)
    .bind(input.parallelism)
    .bind(input.logging_enabled)
    .bind(input.logging_connection_id)
    .bind(input.logging_database.as_deref().map(str::trim))
    .bind(input.logging_schema.as_deref().map(str::trim))
    .bind(input.enabled)
    .fetch_one(&state.pool)
    .await;
    match result {
        Ok(sync) => Ok((StatusCode::CREATED, Json(sync))),
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            Err(ApiError::conflict("a sync with this name already exists"))
        }
        Err(err) => Err(ApiError::internal("create sync", err)),
    }
}

async fn update_sync(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Json(input): Json<SyncInput>,
) -> Result<Json<Sync>, ApiError> {
    let existing = load_sync_row(&state.pool, ws.id, id).await?;
    validate_sync_dependencies(&state, ws.id, &input).await?;
    let schedule =
        normalize_schedule(input.schedule_cron.as_deref()).map_err(ApiError::bad_request)?;
    let next = scheduled_next(&input, Utc::now())?;
    let mappings = serde_json::to_value(&input.mappings)
        .map_err(|e| ApiError::internal("encode mappings", e))?;
    let identity_changed = existing.key_column != input.key_column
        || existing.key_field != input.key_field
        || existing.destination_object != input.destination_object
        || existing.destination_connection_id != input.destination_connection_id;

    let mut tx = state
        .pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("update sync", e))?;
    if identity_changed {
        // Membership describes records this sync previously touched at one destination identity.
        // Never carry it to a different object/key, or a later run could delete the wrong records.
        sqlx::query("DELETE FROM sync_membership WHERE sync_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(|e| ApiError::internal("update sync", e))?;
        // Drop saved state for the old identity when no other sync still targets it.
        sqlx::query(
            "DELETE FROM record_state rs WHERE rs.workspace_id = $1 AND rs.connection_id = $3 \
             AND rs.destination_object = $4 AND rs.key_field = $5 AND NOT EXISTS (\
               SELECT 1 FROM syncs s WHERE s.workspace_id = $1 AND s.id <> $2 AND s.destination_connection_id = $3 \
               AND s.destination_object = $4 AND s.key_field = $5)",
        )
        .bind(ws.id)
        .bind(id)
        .bind(existing.destination_connection_id)
        .bind(&existing.destination_object)
        .bind(&existing.key_field)
        .execute(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("update sync", e))?;
    }
    let result = sqlx::query_as::<_, Sync>(
        "UPDATE syncs SET name=$3, source_connection_id=$4, destination_connection_id=$5, raw_table=$6, model_table=$7, \
         destination_object=$8, key_column=$9, key_field=$10, mappings=$11, sync_mode=$12, delete_behavior=$13, \
         initial_sync_mode=$14, schedule_cron=$15, next_run_at=$16, batch_size=$17, parallelism=$18, logging_enabled=$19, \
         logging_connection_id=$20, logging_database=$21, logging_schema=$22, enabled=$23, updated_at=now() \
         WHERE workspace_id=$1 AND id=$2 RETURNING *",
    )
    .bind(ws.id)
    .bind(id)
    .bind(input.name.trim())
    .bind(input.source_connection_id)
    .bind(input.destination_connection_id)
    .bind(input.raw_table.trim())
    .bind(input.model_table.trim())
    .bind(input.destination_object.trim())
    .bind(input.key_column.trim())
    .bind(input.key_field.trim())
    .bind(mappings)
    .bind(input.sync_mode.as_str())
    .bind(input.delete_behavior.as_str())
    .bind(input.initial_sync_mode.as_str())
    .bind(schedule.as_deref())
    .bind(next)
    .bind(input.batch_size)
    .bind(input.parallelism)
    .bind(input.logging_enabled)
    .bind(input.logging_connection_id)
    .bind(input.logging_database.as_deref().map(str::trim))
    .bind(input.logging_schema.as_deref().map(str::trim))
    .bind(input.enabled)
    .fetch_optional(&mut *tx)
    .await;
    let sync = match result {
        Ok(Some(sync)) => sync,
        Ok(None) => return Err(ApiError::not_found("sync not found")),
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(ApiError::conflict("a sync with this name already exists"))
        }
        Err(err) => return Err(ApiError::internal("update sync", err)),
    };
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("update sync", e))?;
    Ok(Json(sync))
}

async fn delete_sync(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let sync = load_sync_row(&state.pool, ws.id, id).await?;
    let mut tx = state
        .pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("delete sync", e))?;
    sqlx::query("DELETE FROM syncs WHERE workspace_id = $1 AND id = $2")
        .bind(ws.id)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("delete sync", e))?;
    sqlx::query(
        "DELETE FROM record_state rs WHERE rs.workspace_id = $1 AND rs.connection_id = $2 AND rs.destination_object = $3 \
         AND rs.key_field = $4 AND NOT EXISTS (SELECT 1 FROM sync s WHERE s.workspace_id = $1 AND s.destination_connection_id = $2 \
         AND s.destination_object = $3 AND s.key_field = $4)",
    )
    .bind(ws.id)
    .bind(sync.destination_connection_id)
    .bind(&sync.destination_object)
    .bind(&sync.key_field)
    .execute(&mut *tx)
    .await
    .map_err(|e| ApiError::internal("delete sync", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("delete sync", e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn run_sync(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let run_id = state
        .engine
        .start_run(ws.id, id, RunTrigger::Manual)
        .await?;
    let engine = state.engine.clone();
    tokio::spawn(async move {
        engine.execute_run(ws.id, id, run_id).await;
    });
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"run_id": run_id, "status": "running"})),
    ))
}

#[derive(Deserialize)]
struct LimitQuery {
    limit: Option<i64>,
}

async fn sync_runs(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Vec<SyncRun>>, ApiError> {
    let _ = load_sync_row(&state.pool, ws.id, id).await?;
    let limit = q.limit.unwrap_or(25).clamp(1, 200);
    let runs: Vec<SyncRun> = sqlx::query_as("SELECT * FROM sync_runs WHERE workspace_id = $1 AND sync_id = $2 ORDER BY started_at DESC LIMIT $3")
        .bind(ws.id)
        .bind(id)
        .bind(limit)
        .fetch_all(&state.pool)
        .await
        .map_err(|e| ApiError::internal("list sync runs", e))?;
    Ok(Json(runs))
}

async fn list_runs(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Vec<SyncRun>>, ApiError> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let runs: Vec<SyncRun> = sqlx::query_as(
        "SELECT * FROM sync_runs WHERE workspace_id = $1 ORDER BY started_at DESC LIMIT $2",
    )
    .bind(ws.id)
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .map_err(|e| ApiError::internal("list runs", e))?;
    Ok(Json(runs))
}

async fn get_run(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<Json<SyncRun>, ApiError> {
    let run: SyncRun =
        sqlx::query_as("SELECT * FROM sync_runs WHERE workspace_id = $1 AND id = $2")
            .bind(ws.id)
            .bind(id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|e| ApiError::internal("get run", e))?
            .ok_or_else(|| ApiError::not_found("run not found"))?;
    Ok(Json(run))
}

#[derive(Deserialize)]
struct LogsQuery {
    action: Option<String>,
    record_key: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn run_logs(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Query(q): Query<LogsQuery>,
) -> Result<Json<Vec<RecordLog>>, ApiError> {
    let exists: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM sync_runs WHERE workspace_id = $1 AND id = $2")
            .bind(ws.id)
            .bind(id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|e| ApiError::internal("run logs", e))?;
    if exists.is_none() {
        return Err(ApiError::not_found("run not found"));
    }
    let limit = q.limit.unwrap_or(200).clamp(1, 1000);
    let offset = q.offset.unwrap_or(0).max(0);
    let mut qb: QueryBuilder<Postgres> =
        QueryBuilder::new("SELECT * FROM record_logs WHERE workspace_id = ");
    qb.push_bind(ws.id).push(" AND run_id = ").push_bind(id);
    if let Some(action) = q.action.filter(|a| !a.is_empty()) {
        qb.push(" AND action = ").push_bind(action);
    }
    if let Some(key) = q.record_key.filter(|k| !k.is_empty()) {
        qb.push(" AND record_key ILIKE ")
            .push_bind(format!("%{key}%"));
    }
    qb.push(" ORDER BY id LIMIT ")
        .push_bind(limit)
        .push(" OFFSET ")
        .push_bind(offset);
    let logs: Vec<RecordLog> = qb
        .build_query_as()
        .fetch_all(&state.pool)
        .await
        .map_err(|e| ApiError::internal("run logs", e))?;
    Ok(Json(logs))
}

// ---------- Notifications ----------

async fn list_notifications(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<Vec<NotificationSummary>>, ApiError> {
    Ok(Json(
        notifications::list_channels(&state.pool, &state.cipher, ws.id).await?,
    ))
}

async fn create_notification(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Json(input): Json<NotificationInput>,
) -> Result<(StatusCode, Json<NotificationSummary>), ApiError> {
    let summary = notifications::create_channel(&state.pool, &state.cipher, ws.id, input).await?;
    Ok((StatusCode::CREATED, Json(summary)))
}

async fn update_notification(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
    Json(input): Json<NotificationInput>,
) -> Result<Json<NotificationSummary>, ApiError> {
    let summary =
        notifications::update_channel(&state.pool, &state.cipher, ws.id, id, input).await?;
    Ok(Json(summary))
}

async fn delete_notification(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    notifications::delete_channel(&state.pool, ws.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn test_notification(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    let row = notifications::load_channel(&state.pool, ws.id, id)
        .await
        .map_err(|e| ApiError::internal("load notification channel", e))?;
    if row.is_none() {
        return Err(ApiError::not_found("notification channel not found"));
    }
    match notifications::send_test(&state.pool, &state.cipher, &state.http, ws.id, id).await {
        Ok(()) => Ok(Json(json!({"ok": true}))),
        Err(error) => Ok(Json(json!({"ok": false, "error": error}))),
    }
}

async fn list_notification_deliveries(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Vec<notifications::DeliveryRow>>, ApiError> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    Ok(Json(
        notifications::list_deliveries(&state.pool, ws.id, limit).await?,
    ))
}

// ---------- Demo ----------

async fn demo_setup(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<DemoInfo>, ApiError> {
    demo::setup_demo(&state.pool, &state.cipher, ws.id, false)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("demo setup", e))
}

async fn demo_reset(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<DemoInfo>, ApiError> {
    demo::setup_demo(&state.pool, &state.cipher, ws.id, true)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("demo reset", e))
}

async fn demo_advance(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<DemoInfo>, ApiError> {
    demo::advance_demo(&state.pool, &state.cipher, ws.id)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("demo advance", e))
}

async fn demo_status(
    State(state): State<AppState>,
    Extension(ws): Extension<Workspace>,
) -> Result<Json<DemoInfo>, ApiError> {
    let sync_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT s.id FROM syncs s JOIN connections c ON c.id = s.source_connection_id \
         WHERE s.workspace_id = $1 AND s.name = $2 AND c.kind = 'demo'",
    )
    .bind(ws.id)
    .bind(demo::DEMO_SYNC_NAME)
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| ApiError::internal("demo status", e))?;
    let Some(sync_id) = sync_id else {
        return Err(ApiError::not_found("demo is not set up"));
    };
    demo::demo_info(&state.pool, ws.id, sync_id)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("demo status", e))
}

// ---------- Helpers ----------

async fn load_connection(
    pool: &PgPool,
    workspace_id: Uuid,
    id: Uuid,
) -> Result<ConnectionRow, ApiError> {
    sqlx::query_as::<_, ConnectionRow>(
        "SELECT * FROM connections WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(|e| ApiError::internal("load connection", e))?
    .ok_or_else(|| ApiError::not_found("connection not found"))
}

async fn load_sync_row(pool: &PgPool, workspace_id: Uuid, id: Uuid) -> Result<Sync, ApiError> {
    sqlx::query_as::<_, Sync>("SELECT * FROM syncs WHERE workspace_id = $1 AND id = $2")
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|e| ApiError::internal("load sync", e))?
        .ok_or_else(|| ApiError::not_found("sync not found"))
}

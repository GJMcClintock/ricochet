use crate::config::Cipher;
use crate::models::RunStatus;
use chrono::{DateTime, Utc};
use lettre::message::{header::ContentType, Mailbox, Message};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool};
use std::collections::HashSet;
use std::time::Duration;
use uuid::Uuid;

const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_DELIVERY_ERROR: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum NotificationKind {
    Slack,
    Teams,
    Email,
}

impl NotificationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slack => "slack",
            Self::Teams => "teams",
            Self::Email => "email",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NotificationInput {
    pub name: String,
    pub kind: NotificationKind,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub events: Option<Vec<String>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NotificationSummary {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub name: String,
    pub kind: NotificationKind,
    pub events: Vec<String>,
    pub enabled: bool,
    pub detail: String,
    pub config_fingerprint: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct NotificationRow {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub name: String,
    pub kind: NotificationKind,
    pub config: Vec<u8>,
    pub events: Vec<String>,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct DeliveryRow {
    pub id: i64,
    pub channel_id: Uuid,
    pub channel_name: String,
    pub run_id: Option<Uuid>,
    pub status: String,
    pub error: Option<String>,
    pub attempted_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RunNotification {
    pub workspace_id: Uuid,
    pub run_id: Uuid,
    pub sync_id: Uuid,
    pub sync_name: String,
    pub status: RunStatus,
    pub rows_read: i32,
    pub rows_inserted: i32,
    pub rows_updated: i32,
    pub rows_deleted: i32,
    pub rows_cleared: i32,
    pub rows_skipped: i32,
    pub rows_failed: i32,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub error: Option<String>,
}

#[derive(Debug)]
pub enum NotificationError {
    Invalid(String),
    NotFound,
    Conflict,
    Internal(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SlackConfig {
    webhook_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TeamsConfig {
    webhook_url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum EmailTls {
    #[default]
    Starttls,
    Implicit,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmailConfig {
    host: String,
    #[serde(default = "default_smtp_port")]
    port: i64,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    from: String,
    to: Vec<String>,
    #[serde(default)]
    tls: EmailTls,
}

fn default_smtp_port() -> i64 {
    587
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim().to_ascii_lowercase();
    host == "127.0.0.1"
        || host.starts_with("127.")
        || host == "localhost"
        || host.ends_with(".localhost")
}

fn teams_host_allowed(host: &str) -> bool {
    const ALLOWED: [&str; 5] = [
        "logic.azure.com",
        "azure.com",
        "powerplatform.com",
        "powerautomate.com",
        "webhook.office.com",
    ];
    ALLOWED.iter().any(|domain| {
        host == *domain || host.strip_suffix(domain).is_some_and(|p| p.ends_with('.'))
    })
}

fn validate_webhook_url(
    kind: NotificationKind,
    raw: &str,
    allow_loopback: bool,
) -> Result<(), String> {
    let label = match kind {
        NotificationKind::Slack => "Slack",
        NotificationKind::Teams => "Teams",
        NotificationKind::Email => "Webhook",
    };
    let parsed = url::Url::parse(raw.trim())
        .map_err(|_| format!("{label} config: webhook_url is not a valid URL"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!(
            "{label} config: webhook_url must not include userinfo"
        ));
    }
    if parsed.fragment().is_some() {
        return Err(format!(
            "{label} config: webhook_url must not include a fragment"
        ));
    }
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    let loopback = allow_loopback
        && (host == "localhost" || host == "127.0.0.1")
        && parsed.port().is_some()
        && matches!(parsed.scheme(), "http" | "https");
    if loopback {
        return Ok(());
    }
    if parsed.scheme() != "https" {
        return Err(format!("{label} config: webhook_url must use https"));
    }
    let host_ok = match kind {
        NotificationKind::Slack => host == "hooks.slack.com",
        NotificationKind::Teams => teams_host_allowed(&host),
        NotificationKind::Email => false,
    };
    if !host_ok {
        return Err(match kind {
            NotificationKind::Slack => {
                "Slack config: webhook_url host must be hooks.slack.com".into()
            }
            NotificationKind::Teams => {
                "Teams config: webhook_url host must be a Microsoft-owned Workflows host".into()
            }
            NotificationKind::Email => "invalid webhook kind".into(),
        });
    }
    if kind == NotificationKind::Slack && !parsed.path().starts_with("/services/") {
        return Err("Slack config: webhook_url path must start with /services/".into());
    }
    Ok(())
}

fn valid_email_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
}

fn canonical_config(
    kind: NotificationKind,
    config: &Value,
    allow_loopback: bool,
) -> Result<Value, String> {
    match kind {
        NotificationKind::Slack => {
            let mut cfg: SlackConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Slack notification config: {e}"))?;
            cfg.webhook_url = cfg.webhook_url.trim().to_string();
            validate_webhook_url(kind, &cfg.webhook_url, allow_loopback)?;
            serde_json::to_value(cfg).map_err(|e| e.to_string())
        }
        NotificationKind::Teams => {
            let mut cfg: TeamsConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid Teams notification config: {e}"))?;
            cfg.webhook_url = cfg.webhook_url.trim().to_string();
            validate_webhook_url(kind, &cfg.webhook_url, allow_loopback)?;
            serde_json::to_value(cfg).map_err(|e| e.to_string())
        }
        NotificationKind::Email => {
            let mut cfg: EmailConfig = serde_json::from_value(config.clone())
                .map_err(|e| format!("invalid email notification config: {e}"))?;
            cfg.host = cfg.host.trim().to_ascii_lowercase();
            if cfg.host.is_empty() || cfg.host.contains('/') || cfg.host.contains('@') {
                return Err("Email config: host is required".into());
            }
            let loopback_host = is_loopback_host(&cfg.host);
            if loopback_host && !allow_loopback {
                return Err("Email config: host must not be localhost or loopback".into());
            }
            if !valid_email_host(&cfg.host) {
                return Err("Email config: host is not a valid hostname".into());
            }
            if !(1..=65535).contains(&cfg.port) {
                return Err("Email config: port must be between 1 and 65535".into());
            }
            if cfg.tls == EmailTls::None && !(allow_loopback && loopback_host) {
                return Err(
                    "Email config: tls \"none\" is only allowed for loopback test hosts".into(),
                );
            }
            match (&cfg.username, &cfg.password) {
                (None, None) => {}
                (Some(u), Some(p)) if !u.trim().is_empty() && !p.is_empty() => {}
                (Some(_), Some(_)) => {
                    return Err("Email config: username and password must both be non-empty".into())
                }
                _ => {
                    return Err(
                        "Email config: username and password must be provided together".into(),
                    )
                }
            }
            cfg.from = cfg.from.trim().to_string();
            cfg.from
                .parse::<Mailbox>()
                .map_err(|_| "Email config: from is not a valid email address".to_string())?;
            if cfg.to.is_empty() {
                return Err("Email config: at least one recipient is required".into());
            }
            for recipient in &mut cfg.to {
                *recipient = recipient.trim().to_string();
                recipient.parse::<Mailbox>().map_err(|_| {
                    "Email config: to contains an invalid email address".to_string()
                })?;
            }
            serde_json::to_value(cfg).map_err(|e| e.to_string())
        }
    }
}

pub fn validate_config(kind: NotificationKind, config: &Value) -> Result<(), String> {
    canonical_config(
        kind,
        config,
        crate::connectors::loopback_connectors_allowed(),
    )
    .map(|_| ())
}

fn normalize_events(input: Option<Vec<String>>) -> Result<Vec<String>, String> {
    let events = match input {
        None => return Ok(vec!["failed".into(), "partial".into()]),
        Some(events) => events,
    };
    if events.is_empty() {
        return Err("events must include at least one of failed, partial, success".into());
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(events.len());
    for event in events {
        if !matches!(event.as_str(), "failed" | "partial" | "success") {
            return Err("events may only contain failed, partial, success".into());
        }
        if !seen.insert(event.clone()) {
            return Err("events must not contain duplicates".into());
        }
        out.push(event);
    }
    Ok(out)
}

fn validate_name(name: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 100 {
        return Err("notification channel name must be 1-100 characters".into());
    }
    Ok(name.to_string())
}

pub fn config_fingerprint(value: &Value) -> Result<String, String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    Ok(hex::encode(Sha256::digest(&bytes)))
}

fn decrypt_config(cipher: &Cipher, row: &NotificationRow) -> Result<Value, String> {
    let plain = cipher
        .decrypt(&row.workspace_id, &row.config)
        .map_err(|_| "could not decrypt notification channel config".to_string())?;
    serde_json::from_slice(&plain).map_err(|_| "notification channel config is invalid".to_string())
}

fn config_detail(kind: NotificationKind, config: &Value) -> String {
    match kind {
        NotificationKind::Slack => "Slack webhook → hooks.slack.com".into(),
        NotificationKind::Teams => {
            let host = serde_json::from_value::<TeamsConfig>(config.clone())
                .ok()
                .and_then(|c| url::Url::parse(c.webhook_url.trim()).ok())
                .and_then(|u| u.host_str().map(str::to_string))
                .unwrap_or_else(|| "Microsoft Workflows".into());
            format!("Teams webhook → {host}")
        }
        NotificationKind::Email => {
            let cfg = serde_json::from_value::<EmailConfig>(config.clone()).ok();
            match cfg {
                Some(cfg) => format!(
                    "smtp {}:{} → {} recipient(s)",
                    cfg.host,
                    cfg.port,
                    cfg.to.len()
                ),
                None => "SMTP".into(),
            }
        }
    }
}

fn summarize(
    row: NotificationRow,
    cipher: &Cipher,
) -> Result<NotificationSummary, NotificationError> {
    let config = decrypt_config(cipher, &row).map_err(NotificationError::Internal)?;
    let fingerprint = config_fingerprint(&config).map_err(NotificationError::Internal)?;
    Ok(NotificationSummary {
        id: row.id,
        workspace_id: row.workspace_id,
        name: row.name,
        kind: row.kind,
        events: row.events,
        enabled: row.enabled,
        detail: config_detail(row.kind, &config),
        config_fingerprint: fingerprint,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

pub async fn list_channels(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
) -> Result<Vec<NotificationSummary>, NotificationError> {
    let rows: Vec<NotificationRow> = sqlx::query_as(
        "SELECT * FROM notification_channels WHERE workspace_id = $1 ORDER BY created_at, name",
    )
    .bind(workspace_id)
    .fetch_all(pool)
    .await
    .map_err(|e| NotificationError::Internal(e.to_string()))?;
    rows.into_iter().map(|row| summarize(row, cipher)).collect()
}

pub async fn create_channel(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
    input: NotificationInput,
) -> Result<NotificationSummary, NotificationError> {
    let name = validate_name(&input.name).map_err(NotificationError::Invalid)?;
    let events = normalize_events(input.events).map_err(NotificationError::Invalid)?;
    let canonical = canonical_config(
        input.kind,
        &input.config,
        crate::connectors::loopback_connectors_allowed(),
    )
    .map_err(NotificationError::Invalid)?;
    let plain =
        serde_json::to_vec(&canonical).map_err(|e| NotificationError::Internal(e.to_string()))?;
    let encrypted = cipher
        .encrypt(&workspace_id, &plain)
        .map_err(NotificationError::Internal)?;
    let id = Uuid::new_v4();
    let result = sqlx::query(
        "INSERT INTO notification_channels (id, workspace_id, name, kind, config, events, enabled) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(id)
    .bind(workspace_id)
    .bind(&name)
    .bind(input.kind.as_str())
    .bind(encrypted)
    .bind(&events)
    .bind(input.enabled.unwrap_or(true))
    .execute(pool)
    .await;
    match result {
        Ok(_) => {}
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(NotificationError::Conflict)
        }
        Err(err) => return Err(NotificationError::Internal(err.to_string())),
    }
    let row = load_channel(pool, workspace_id, id)
        .await
        .map_err(|e| NotificationError::Internal(e.to_string()))?
        .ok_or(NotificationError::NotFound)?;
    summarize(row, cipher)
}

pub async fn update_channel(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
    id: Uuid,
    input: NotificationInput,
) -> Result<NotificationSummary, NotificationError> {
    let name = validate_name(&input.name).map_err(NotificationError::Invalid)?;
    let events = normalize_events(input.events).map_err(NotificationError::Invalid)?;
    let canonical = canonical_config(
        input.kind,
        &input.config,
        crate::connectors::loopback_connectors_allowed(),
    )
    .map_err(NotificationError::Invalid)?;
    let plain =
        serde_json::to_vec(&canonical).map_err(|e| NotificationError::Internal(e.to_string()))?;
    let encrypted = cipher
        .encrypt(&workspace_id, &plain)
        .map_err(NotificationError::Internal)?;
    let row = sqlx::query_as::<_, NotificationRow>(
        "UPDATE notification_channels SET name = $3, kind = $4, config = $5, events = $6, \
         enabled = $7, updated_at = now() WHERE workspace_id = $1 AND id = $2 RETURNING *",
    )
    .bind(workspace_id)
    .bind(id)
    .bind(&name)
    .bind(input.kind.as_str())
    .bind(encrypted)
    .bind(&events)
    .bind(input.enabled.unwrap_or(true))
    .fetch_optional(pool)
    .await;
    let row = match row {
        Ok(Some(row)) => row,
        Ok(None) => return Err(NotificationError::NotFound),
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(NotificationError::Conflict)
        }
        Err(err) => return Err(NotificationError::Internal(err.to_string())),
    };
    summarize(row, cipher)
}

pub async fn delete_channel(
    pool: &PgPool,
    workspace_id: Uuid,
    id: Uuid,
) -> Result<(), NotificationError> {
    let result =
        sqlx::query("DELETE FROM notification_channels WHERE workspace_id = $1 AND id = $2")
            .bind(workspace_id)
            .bind(id)
            .execute(pool)
            .await
            .map_err(|e| NotificationError::Internal(e.to_string()))?;
    if result.rows_affected() == 0 {
        return Err(NotificationError::NotFound);
    }
    Ok(())
}

pub async fn load_channel(
    pool: &PgPool,
    workspace_id: Uuid,
    id: Uuid,
) -> Result<Option<NotificationRow>, sqlx::Error> {
    sqlx::query_as::<_, NotificationRow>(
        "SELECT * FROM notification_channels WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(id)
    .fetch_optional(pool)
    .await
}

pub async fn list_deliveries(
    pool: &PgPool,
    workspace_id: Uuid,
    limit: i64,
) -> Result<Vec<DeliveryRow>, NotificationError> {
    let limit = limit.clamp(1, 200);
    sqlx::query_as::<_, DeliveryRow>(
        "SELECT d.id, d.channel_id, c.name AS channel_name, d.run_id, d.status, d.error, d.attempted_at \
         FROM notification_deliveries d JOIN notification_channels c ON c.id = d.channel_id \
         WHERE d.workspace_id = $1 ORDER BY d.id DESC LIMIT $2",
    )
    .bind(workspace_id)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(|e| NotificationError::Internal(e.to_string()))
}

#[derive(Debug, Clone)]
struct MessageContext {
    title: String,
    sync_name: String,
    status: RunStatus,
    rows_read: i32,
    rows_inserted: i32,
    rows_updated: i32,
    rows_deleted: i32,
    rows_cleared: i32,
    rows_skipped: i32,
    rows_failed: i32,
    duration: chrono::Duration,
    error: Option<String>,
    link: Option<String>,
}

impl MessageContext {
    fn from_run(event: &RunNotification) -> Self {
        let duration = event.finished_at.signed_duration_since(event.started_at);
        Self {
            title: format!("Ricochet: {} {}", event.sync_name, event.status.as_str()),
            sync_name: event.sync_name.clone(),
            status: event.status,
            rows_read: event.rows_read,
            rows_inserted: event.rows_inserted,
            rows_updated: event.rows_updated,
            rows_deleted: event.rows_deleted,
            rows_cleared: event.rows_cleared,
            rows_skipped: event.rows_skipped,
            rows_failed: event.rows_failed,
            duration,
            error: event.error.clone(),
            link: run_link_for(public_base_url().as_deref(), Some(event.run_id)),
        }
    }

    fn for_test(channel_name: &str) -> Self {
        Self {
            title: "Ricochet test notification".into(),
            sync_name: channel_name.to_string(),
            status: RunStatus::Success,
            rows_read: 0,
            rows_inserted: 0,
            rows_updated: 0,
            rows_deleted: 0,
            rows_cleared: 0,
            rows_skipped: 0,
            rows_failed: 0,
            duration: chrono::Duration::zero(),
            error: None,
            link: None,
        }
    }

    fn counts_line(&self) -> String {
        format!(
            "Read: {} · Inserted: {} · Updated: {} · Deleted: {} · Cleared: {} · Skipped: {} · Failed: {}",
            self.rows_read,
            self.rows_inserted,
            self.rows_updated,
            self.rows_deleted,
            self.rows_cleared,
            self.rows_skipped,
            self.rows_failed
        )
    }

    fn duration_text(&self) -> String {
        let ms = self.duration.num_milliseconds().max(0);
        if ms >= 60_000 {
            format!("{}m {}s", ms / 60_000, (ms % 60_000) / 1000)
        } else {
            format!("{:.1}s", ms as f64 / 1000.0)
        }
    }
}

fn public_base_url() -> Option<String> {
    let raw = std::env::var("RICOCHET_PUBLIC_URL").ok()?;
    let trimmed = raw.trim().trim_end_matches('/').to_string();
    (trimmed.starts_with("http://") || trimmed.starts_with("https://")).then_some(trimmed)
}

fn run_link_for(base: Option<&str>, run_id: Option<Uuid>) -> Option<String> {
    let base = base?.trim().trim_end_matches('/');
    let run_id = run_id?;
    (base.starts_with("http://") || base.starts_with("https://"))
        .then(|| format!("{base}/#/runs/{run_id}"))
}

fn escape_slack(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn slack_payload(ctx: &MessageContext) -> Value {
    let mut text = format!(
        "{}\nSync: {}\nStatus: {}\n{}\nDuration: {}",
        escape_slack(&ctx.title),
        escape_slack(&ctx.sync_name),
        ctx.status.as_str(),
        ctx.counts_line(),
        ctx.duration_text()
    );
    if let Some(error) = &ctx.error {
        text.push_str(&format!("\nError: {}", escape_slack(error)));
    }
    if let Some(link) = &ctx.link {
        text.push_str(&format!("\nRun: {link}"));
    }
    json!({ "text": text })
}

fn teams_payload(ctx: &MessageContext) -> Value {
    let color = match ctx.status {
        RunStatus::Success => "Good",
        RunStatus::Partial => "Warning",
        RunStatus::Failed => "Attention",
        RunStatus::Running => "Default",
    };
    let facts = json!([
        { "title": "Status", "value": ctx.status.as_str() },
        { "title": "Sync", "value": ctx.sync_name },
        { "title": "Inserted", "value": ctx.rows_inserted.to_string() },
        { "title": "Updated", "value": ctx.rows_updated.to_string() },
        { "title": "Deleted", "value": ctx.rows_deleted.to_string() },
        { "title": "Cleared", "value": ctx.rows_cleared.to_string() },
        { "title": "Skipped", "value": ctx.rows_skipped.to_string() },
        { "title": "Failed", "value": ctx.rows_failed.to_string() },
        { "title": "Duration", "value": ctx.duration_text() },
    ]);
    let mut body = vec![
        json!({
            "type": "TextBlock",
            "text": ctx.title,
            "weight": "Bolder",
            "size": "Large",
            "color": color,
            "wrap": true
        }),
        json!({ "type": "FactSet", "facts": facts }),
    ];
    if let Some(error) = &ctx.error {
        let truncated: String = error.chars().take(1500).collect();
        body.push(json!({
            "type": "TextBlock",
            "text": format!("Error: {truncated}"),
            "wrap": true
        }));
    }
    if let Some(link) = &ctx.link {
        body.push(json!({
            "type": "TextBlock",
            "text": format!("[View run]({link})"),
            "wrap": true
        }));
    }
    json!({
        "type": "message",
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "contentUrl": null,
            "content": {
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "type": "AdaptiveCard",
                "version": "1.4",
                "body": body
            }
        }]
    })
}

fn sanitize_subject(value: &str) -> String {
    value
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn email_body(ctx: &MessageContext) -> String {
    let mut lines = vec![
        ctx.title.clone(),
        format!("Sync: {}", ctx.sync_name),
        format!("Status: {}", ctx.status.as_str()),
        ctx.counts_line(),
        format!("Duration: {}", ctx.duration_text()),
    ];
    if let Some(error) = &ctx.error {
        lines.push(format!("Error: {error}"));
    }
    if let Some(link) = &ctx.link {
        lines.push(format!("Run: {link}"));
    }
    lines.join("\n")
}

fn build_email(config: &EmailConfig, ctx: &MessageContext) -> Result<Message, String> {
    let from: Mailbox = config
        .from
        .trim()
        .parse()
        .map_err(|_| "Email config: from is not a valid email address".to_string())?;
    if config.to.is_empty() {
        return Err("Email config: at least one recipient is required".into());
    }
    let mut builder = Message::builder()
        .from(from)
        .subject(sanitize_subject(&ctx.title));
    for recipient in &config.to {
        let mailbox: Mailbox = recipient
            .trim()
            .parse()
            .map_err(|_| "Email config: to contains an invalid email address".to_string())?;
        builder = builder.to(mailbox);
    }
    builder
        .header(ContentType::TEXT_PLAIN)
        .body(email_body(ctx))
        .map_err(|e| format!("could not build email: {e}"))
}

fn parse_send_config(kind: NotificationKind, config: &Value) -> Result<Value, String> {
    // Stored configs were validated at write time. Revalidating here rejects loopback urls when
    // the test flag was turned off after creation.
    canonical_config(
        kind,
        config,
        crate::connectors::loopback_connectors_allowed(),
    )
}

async fn post_webhook(
    label: &str,
    http: &reqwest::Client,
    url: &str,
    payload: &Value,
) -> Result<(), String> {
    let response = http
        .post(url)
        .timeout(SEND_TIMEOUT)
        .json(payload)
        .send()
        .await
        .map_err(|e| format!("{label} webhook request failed: {}", e.without_url()))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        let snippet: String = body.chars().take(300).collect();
        return Err(format!(
            "{label} webhook returned HTTP {}: {}",
            status.as_u16(),
            snippet
        ));
    }
    Ok(())
}

async fn send_email(config: &EmailConfig, ctx: &MessageContext) -> Result<(), String> {
    let message = build_email(config, ctx)?;
    let host = config.host.trim();
    let builder = match config.tls {
        EmailTls::Starttls => AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(host)
            .map_err(|e| format!("invalid SMTP host: {e}"))?,
        EmailTls::Implicit => AsyncSmtpTransport::<Tokio1Executor>::relay(host)
            .map_err(|e| format!("invalid SMTP host: {e}"))?,
        EmailTls::None => AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(host),
    };
    let builder = builder.port(config.port as u16).timeout(Some(SEND_TIMEOUT));
    let builder = match (&config.username, &config.password) {
        (Some(username), Some(password)) => {
            builder.credentials(Credentials::new(username.clone(), password.clone()))
        }
        _ => builder,
    };
    let transport = builder.build();
    tokio::time::timeout(SEND_TIMEOUT, transport.send(message))
        .await
        .map_err(|_| "SMTP send timed out".to_string())?
        .map(|_| ())
        .map_err(|e| format!("SMTP send failed: {}", e))
}

async fn send_channel(
    kind: NotificationKind,
    config: &Value,
    ctx: &MessageContext,
    http: &reqwest::Client,
) -> Result<(), String> {
    let canonical = parse_send_config(kind, config)?;
    match kind {
        NotificationKind::Slack => {
            let cfg: SlackConfig = serde_json::from_value(canonical)
                .map_err(|_| "invalid Slack config".to_string())?;
            post_webhook("Slack", http, &cfg.webhook_url, &slack_payload(ctx)).await
        }
        NotificationKind::Teams => {
            let cfg: TeamsConfig = serde_json::from_value(canonical)
                .map_err(|_| "invalid Teams config".to_string())?;
            // Workflows "Anyone" triggers carry their signature in the URL; send no auth header.
            post_webhook("Teams", http, &cfg.webhook_url, &teams_payload(ctx)).await
        }
        NotificationKind::Email => {
            let cfg: EmailConfig = serde_json::from_value(canonical)
                .map_err(|_| "invalid email config".to_string())?;
            send_email(&cfg, ctx).await
        }
    }
}

fn truncate_error(err: &str) -> String {
    err.chars().take(MAX_DELIVERY_ERROR).collect()
}

async fn record_delivery(
    pool: &PgPool,
    workspace_id: Uuid,
    channel_id: Uuid,
    run_id: Option<Uuid>,
    result: &Result<(), String>,
) -> Result<(), sqlx::Error> {
    let (status, error) = match result {
        Ok(()) => ("sent", None),
        Err(err) => ("failed", Some(truncate_error(err))),
    };
    sqlx::query(
        "INSERT INTO notification_deliveries (workspace_id, channel_id, run_id, status, error) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(workspace_id)
    .bind(channel_id)
    .bind(run_id)
    .bind(status)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn notify_run(
    pool: &PgPool,
    cipher: &Cipher,
    http: &reqwest::Client,
    event: &RunNotification,
) {
    let rows: Result<Vec<NotificationRow>, sqlx::Error> = sqlx::query_as(
        "SELECT * FROM notification_channels WHERE workspace_id = $1 AND enabled = true \
         AND $2 = ANY(events) ORDER BY created_at, name",
    )
    .bind(event.workspace_id)
    .bind(event.status.as_str())
    .fetch_all(pool)
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(run_id = %event.run_id, error = %err, "could not load notification channels");
            return;
        }
    };
    let ctx = MessageContext::from_run(event);
    for row in rows {
        let result = match decrypt_config(cipher, &row) {
            Ok(config) => send_channel(row.kind, &config, &ctx, http).await,
            Err(err) => Err(err),
        };
        if let Err(err) = &result {
            tracing::warn!(
                run_id = %event.run_id,
                channel_id = %row.id,
                kind = row.kind.as_str(),
                error = %err,
                "notification delivery failed"
            );
        }
        if let Err(err) = record_delivery(
            pool,
            event.workspace_id,
            row.id,
            Some(event.run_id),
            &result,
        )
        .await
        {
            tracing::warn!(channel_id = %row.id, error = %err, "could not record notification delivery");
        }
    }
}

pub async fn send_test(
    pool: &PgPool,
    cipher: &Cipher,
    http: &reqwest::Client,
    workspace_id: Uuid,
    channel_id: Uuid,
) -> Result<(), String> {
    let row = load_channel(pool, workspace_id, channel_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "notification channel not found".to_string())?;
    let ctx = MessageContext::for_test(&row.name);
    let result = match decrypt_config(cipher, &row) {
        Ok(config) => send_channel(row.kind, &config, &ctx, http).await,
        Err(err) => Err(err),
    };
    record_delivery(pool, workspace_id, channel_id, None, &result)
        .await
        .map_err(|e| format!("could not record notification delivery: {e}"))?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn slack_url_validation() {
        let ok = json!({"webhook_url": "https://hooks.slack.com/services/T1/B2/abc"});
        assert!(canonical_config(NotificationKind::Slack, &ok, false).is_ok());
        for bad in [
            "http://hooks.slack.com/services/T1/B2/abc",
            "https://evil.example/services/T1/B2/abc",
            "https://user:pass@hooks.slack.com/services/T1/B2/abc",
            "https://hooks.slack.com/services/T1/B2/abc#frag",
            "https://hooks.slack.com/other",
        ] {
            let cfg = json!({"webhook_url": bad});
            assert!(
                canonical_config(NotificationKind::Slack, &cfg, false).is_err(),
                "should reject {bad}"
            );
        }
        let loopback = json!({"webhook_url": "http://127.0.0.1:9000/slack"});
        assert!(canonical_config(NotificationKind::Slack, &loopback, false).is_err());
        assert!(canonical_config(NotificationKind::Slack, &loopback, true).is_ok());
    }

    #[test]
    fn teams_url_validation() {
        let ok = json!({"webhook_url": "https://prod.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?api-version=2016-06-01&sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0&sig=secret"});
        assert!(canonical_config(NotificationKind::Teams, &ok, false).is_ok());
        let ok2 = json!({"webhook_url": "https://example.powerautomate.com/x?sig=1"});
        assert!(canonical_config(NotificationKind::Teams, &ok2, false).is_ok());
        for bad in [
            "http://prod.logic.azure.com/workflows/x",
            "https://evil.example/workflows/x",
            "https://user@prod.logic.azure.com/workflows/x",
            "https://prod.logic.azure.com/workflows/x#frag",
            "https://notazure.com/x",
        ] {
            let cfg = json!({"webhook_url": bad});
            assert!(
                canonical_config(NotificationKind::Teams, &cfg, false).is_err(),
                "should reject {bad}"
            );
        }
        let loopback = json!({"webhook_url": "http://localhost:9000/teams"});
        assert!(canonical_config(NotificationKind::Teams, &loopback, true).is_ok());
    }

    #[test]
    fn email_validation() {
        let base = |extra: Value| {
            let mut cfg = json!({
                "host": "smtp.example.com",
                "port": 587,
                "from": "alerts@example.com",
                "to": ["ops@example.com"],
                "tls": "starttls"
            });
            if let (Some(obj), Some(extra)) = (cfg.as_object_mut(), extra.as_object()) {
                for (k, v) in extra {
                    obj.insert(k.clone(), v.clone());
                }
            }
            cfg
        };
        assert!(canonical_config(NotificationKind::Email, &base(json!({})), false).is_ok());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"username": "u", "password": "p"})),
            false
        )
        .is_ok());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"username": "u"})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"password": "p"})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"to": ["not an email"]})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"from": "bad"})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"port": 70000})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"host": "localhost"})),
            false
        )
        .is_err());
        assert!(canonical_config(
            NotificationKind::Email,
            &base(json!({"tls": "none"})),
            false
        )
        .is_err());
        let loopback_none = base(json!({"host": "127.0.0.1", "port": 2525, "tls": "none"}));
        assert!(canonical_config(NotificationKind::Email, &loopback_none, false).is_err());
        assert!(canonical_config(NotificationKind::Email, &loopback_none, true).is_ok());
        let implicit = base(json!({"tls": "implicit"}));
        assert!(canonical_config(NotificationKind::Email, &implicit, false).is_ok());
    }

    #[test]
    fn events_validation() {
        assert_eq!(
            normalize_events(None).unwrap(),
            vec!["failed".to_string(), "partial".to_string()]
        );
        assert!(normalize_events(Some(vec![])).is_err());
        assert!(normalize_events(Some(vec!["failed".into(), "failed".into()])).is_err());
        assert!(normalize_events(Some(vec!["bogus".into()])).is_err());
        assert_eq!(
            normalize_events(Some(vec!["success".into()])).unwrap(),
            vec!["success".to_string()]
        );
    }

    #[test]
    fn slack_payload_escapes_untrusted_text() {
        let ctx = MessageContext {
            title: "Ricochet: <sync & co> failed".into(),
            sync_name: "<sync & co>".into(),
            status: RunStatus::Failed,
            rows_read: 10,
            rows_inserted: 1,
            rows_updated: 2,
            rows_deleted: 3,
            rows_cleared: 4,
            rows_skipped: 5,
            rows_failed: 6,
            duration: chrono::Duration::milliseconds(1500),
            error: Some("<boom & bust>".into()),
            link: Some("https://ricochet.example/#/runs/abc".into()),
        };
        let payload = slack_payload(&ctx);
        let text = payload["text"].as_str().unwrap();
        assert!(text.contains("&lt;sync &amp; co&gt;"));
        assert!(text.contains("&lt;boom &amp; bust&gt;"));
        assert!(!text.contains("<sync"));
        assert!(text.contains("https://ricochet.example/#/runs/abc"));
        assert!(text.contains("Failed: 6"));
    }

    #[test]
    fn teams_payload_shape() {
        let ctx = MessageContext {
            title: "Ricochet: Accounts partial".into(),
            sync_name: "Accounts".into(),
            status: RunStatus::Partial,
            rows_read: 5,
            rows_inserted: 1,
            rows_updated: 0,
            rows_deleted: 0,
            rows_cleared: 0,
            rows_skipped: 2,
            rows_failed: 2,
            duration: chrono::Duration::seconds(3),
            error: Some("x".repeat(3000)),
            link: Some("https://ricochet.example/#/runs/abc".into()),
        };
        let payload = teams_payload(&ctx);
        assert_eq!(payload["type"], "message");
        let attachment = &payload["attachments"][0];
        assert_eq!(
            attachment["contentType"],
            "application/vnd.microsoft.card.adaptive"
        );
        assert!(attachment["contentUrl"].is_null());
        let content = &attachment["content"];
        assert_eq!(content["type"], "AdaptiveCard");
        assert_eq!(content["version"], "1.4");
        let body = content["body"].as_array().unwrap();
        let title = &body[0];
        assert_eq!(title["type"], "TextBlock");
        assert_eq!(title["color"], "Warning");
        assert_eq!(title["weight"], "Bolder");
        assert_eq!(title["wrap"], true);
        assert_eq!(body[1]["type"], "FactSet");
        let error_len = body[2]["text"].as_str().unwrap().chars().count();
        assert!(error_len < 1600);
        assert_eq!(body[3]["wrap"], true);
        assert!(serde_json::to_vec(&payload).unwrap().len() < 28 * 1024);
    }

    #[test]
    fn email_subject_and_body() {
        let cfg: EmailConfig = serde_json::from_value(json!({
            "host": "smtp.example.com",
            "port": 587,
            "from": "alerts@example.com",
            "to": ["ops@example.com", "oncall@example.com"],
            "tls": "starttls"
        }))
        .unwrap();
        let ctx = MessageContext {
            title: "Ricochet: Accounts failed".into(),
            sync_name: "Accounts\r\nBcc: evil@example.com".into(),
            status: RunStatus::Failed,
            rows_read: 10,
            rows_inserted: 1,
            rows_updated: 2,
            rows_deleted: 3,
            rows_cleared: 4,
            rows_skipped: 5,
            rows_failed: 6,
            duration: chrono::Duration::milliseconds(2500),
            error: Some("destination boom".into()),
            link: Some("https://ricochet.example/#/runs/abc".into()),
        };
        let message = build_email(&cfg, &ctx).unwrap();
        let raw = String::from_utf8(message.formatted()).unwrap();
        assert!(raw.contains("Subject: Ricochet: Accounts failed"));
        assert!(raw.contains("From: alerts@example.com"));
        assert!(raw.contains("To: ops@example.com, oncall@example.com"));
        assert!(raw.contains("destination boom"));
        assert!(raw.contains("Failed: 6"));
        assert!(raw.contains("https://ricochet.example/#/runs/abc"));
        // Header injection in the sync name must not create a new header line.
        let injected = build_email(
            &cfg,
            &MessageContext {
                title: format!("Ricochet: {}", ctx.sync_name),
                ..ctx.clone()
            },
        )
        .unwrap();
        let injected_raw = String::from_utf8(injected.formatted()).unwrap();
        let header_block = injected_raw.split("\r\n\r\n").next().unwrap();
        assert!(header_block
            .split("\r\n")
            .all(|line| !line.starts_with("Bcc:")));
    }

    #[test]
    fn public_url_link_rules() {
        let id = Uuid::new_v4();
        assert_eq!(
            run_link_for(Some("https://ricochet.example/"), Some(id)).unwrap(),
            format!("https://ricochet.example/#/runs/{id}")
        );
        assert!(run_link_for(Some("ftp://x"), Some(id)).is_none());
        assert!(run_link_for(None, Some(id)).is_none());
    }
}

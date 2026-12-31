//! Repo-native config-as-code: `ricochet.yml` -> API apply.
//!
//! The YAML schema is intentionally strict. Connection secrets stay out of the file as
//! `${ENV_VAR}` references that are expanded in the CLI/CI process before the request is sent
//! to the workspace API.

use crate::connectors;
use crate::models::{
    normalize_schedule, validate_sync_input, ConnectionKind, DeleteBehavior, InitialSyncMode,
    Mapping, SyncInput, SyncMode,
};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigFile {
    pub version: u32,
    #[serde(default)]
    pub connections: Vec<ConfigConnection>,
    #[serde(default)]
    pub syncs: Vec<ConfigSync>,
    #[serde(default)]
    pub notifications: Vec<ConfigNotification>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationKindValue {
    Slack,
    Teams,
    Email,
}

impl NotificationKindValue {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slack => "slack",
            Self::Teams => "teams",
            Self::Email => "email",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigNotification {
    pub name: String,
    pub kind: NotificationKindValue,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub events: Option<Vec<String>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigConnection {
    pub name: String,
    pub kind: ConnectionKind,
    #[serde(default)]
    pub config: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigSync {
    pub name: String,
    pub source: String,
    pub destination: String,
    pub raw_table: String,
    pub model_table: String,
    pub destination_object: String,
    pub key_column: String,
    pub key_field: String,
    pub mappings: Vec<Mapping>,
    pub sync_mode: SyncMode,
    #[serde(default = "default_delete_behavior")]
    pub delete_behavior: DeleteBehavior,
    #[serde(default = "default_initial_sync_mode")]
    pub initial_sync_mode: InitialSyncMode,
    #[serde(default)]
    pub schedule_cron: Option<String>,
    #[serde(default = "default_batch_size")]
    pub batch_size: i32,
    #[serde(default = "default_parallelism")]
    pub parallelism: i32,
    #[serde(default = "default_true")]
    pub logging_enabled: bool,
    #[serde(default)]
    pub logging_connection: Option<String>,
    #[serde(default)]
    pub logging_database: Option<String>,
    #[serde(default)]
    pub logging_schema: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_delete_behavior() -> DeleteBehavior {
    DeleteBehavior::Ignore
}
fn default_initial_sync_mode() -> InitialSyncMode {
    InitialSyncMode::HashDiff
}
fn default_batch_size() -> i32 {
    200
}
fn default_parallelism() -> i32 {
    4
}
fn default_true() -> bool {
    true
}

#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    #[error("{0}")]
    Config(String),
    #[error("API request failed: {0}")]
    Api(String),
    #[error("connection '{0}' is referenced by a sync but is not declared in ricochet.yml or the workspace")]
    MissingConnection(String),
    #[error("connection '{name}' already exists with a different kind than ricochet.yml declares")]
    KindConflict { name: String },
}

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct ApplyReport {
    pub created_connections: u32,
    pub unchanged_connections: u32,
    pub created_syncs: u32,
    pub updated_syncs: u32,
    pub unchanged_syncs: u32,
    pub created_notifications: u32,
    pub updated_notifications: u32,
    pub unchanged_notifications: u32,
    pub lines: Vec<String>,
}

impl ConfigFile {
    /// Parse YAML, expand `${VAR}` references, validate version and local uniqueness.
    pub fn parse(text: &str, env: &HashMap<String, String>) -> Result<Self, ApplyError> {
        let mut raw: serde_yaml::Value = serde_yaml::from_str(text)
            .map_err(|e| ApplyError::Config(format!("invalid YAML: {e}")))?;
        interpolate_yaml(&mut raw, env)?;
        Self::from_yaml_value(raw)
    }

    /// Parse YAML without expanding `${VAR}` references. Used by hosted Git pickup where secrets
    /// are injected later from workspace secret stores rather than the API process environment.
    pub fn parse_raw(text: &str) -> Result<Self, ApplyError> {
        let raw: serde_yaml::Value = serde_yaml::from_str(text)
            .map_err(|e| ApplyError::Config(format!("invalid YAML: {e}")))?;
        Self::from_yaml_value(raw)
    }

    fn from_yaml_value(raw: serde_yaml::Value) -> Result<Self, ApplyError> {
        let file: ConfigFile = serde_yaml::from_value(raw)
            .map_err(|e| ApplyError::Config(format!("invalid ricochet.yml: {e}")))?;
        if file.version != 1 {
            return Err(ApplyError::Config(format!(
                "unsupported ricochet.yml version {} (expected version: 1)",
                file.version
            )));
        }
        let mut connection_names = HashSet::new();
        for connection in &file.connections {
            if connection.name.trim().is_empty() {
                return Err(ApplyError::Config("connection name cannot be empty".into()));
            }
            if !connection_names.insert(connection.name.trim().to_string()) {
                return Err(ApplyError::Config(format!(
                    "connection '{}' is declared more than once",
                    connection.name
                )));
            }
        }
        let mut sync_names = HashSet::new();
        for sync in &file.syncs {
            if sync.name.trim().is_empty() {
                return Err(ApplyError::Config("sync name cannot be empty".into()));
            }
            if !sync_names.insert(sync.name.trim().to_string()) {
                return Err(ApplyError::Config(format!(
                    "sync '{}' is declared more than once",
                    sync.name
                )));
            }
        }
        let mut notification_names = HashSet::new();
        for notification in &file.notifications {
            if notification.name.trim().is_empty() {
                return Err(ApplyError::Config(
                    "notification name cannot be empty".into(),
                ));
            }
            if !notification_names.insert(notification.name.trim().to_string()) {
                return Err(ApplyError::Config(format!(
                    "notification '{}' is declared more than once",
                    notification.name
                )));
            }
        }
        Ok(file)
    }
}

fn interpolate_yaml(
    value: &mut serde_yaml::Value,
    env: &HashMap<String, String>,
) -> Result<(), ApplyError> {
    match value {
        serde_yaml::Value::String(text) => {
            *text = interpolate_string(text, env)?;
        }
        serde_yaml::Value::Sequence(items) => {
            for item in items {
                interpolate_yaml(item, env)?;
            }
        }
        serde_yaml::Value::Mapping(map) => {
            for (_, item) in map.iter_mut() {
                interpolate_yaml(item, env)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn interpolate_string(input: &str, env: &HashMap<String, String>) -> Result<String, ApplyError> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(ApplyError::Config(
                "unterminated ${...} reference in ricochet.yml".into(),
            ));
        };
        let name = &after[..end];
        let valid = !name.is_empty()
            && name
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            return Err(ApplyError::Config(format!(
                "invalid environment reference '${{{name}}}' in ricochet.yml"
            )));
        }
        let Some(value) = env.get(name) else {
            return Err(ApplyError::Config(format!(
                "environment variable {name} is not set (referenced in ricochet.yml)"
            )));
        };
        out.push_str(value);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

// ---------- API client ----------

#[derive(Debug, Clone, Deserialize)]
struct ApiConnection {
    id: Uuid,
    kind: ConnectionKind,
    name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct ApiSync {
    id: Uuid,
    name: String,
    source_connection_id: Uuid,
    destination_connection_id: Uuid,
    raw_table: String,
    model_table: String,
    destination_object: String,
    key_column: String,
    key_field: String,
    mappings: Value,
    sync_mode: SyncMode,
    delete_behavior: DeleteBehavior,
    initial_sync_mode: InitialSyncMode,
    schedule_cron: Option<String>,
    batch_size: i32,
    parallelism: i32,
    logging_enabled: bool,
    #[serde(default)]
    logging_connection_id: Option<Uuid>,
    #[serde(default)]
    logging_database: Option<String>,
    #[serde(default)]
    logging_schema: Option<String>,
    enabled: bool,
}

async fn api_call<T: DeserializeOwned>(
    http: &reqwest::Client,
    method: Method,
    url: &str,
    token: &str,
    body: Option<&Value>,
) -> Result<T, ApplyError> {
    let mut request = http
        .request(method.clone(), url)
        .bearer_auth(token)
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(body) = body {
        request = request.json(body);
    }
    let response = request
        .send()
        .await
        .map_err(|e| ApplyError::Api(format!("{method} {url}: {e}")))?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        let message = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_string))
            .unwrap_or_else(|| text.chars().take(300).collect());
        return Err(ApplyError::Api(format!(
            "{method} {url} returned {status}: {message}"
        )));
    }
    serde_json::from_str(&text)
        .map_err(|e| ApplyError::Api(format!("{method} {url} returned invalid JSON: {e}")))
}

fn sync_input(
    sync: &ConfigSync,
    source_connection_id: Uuid,
    destination_connection_id: Uuid,
    logging_connection_id: Option<Uuid>,
) -> Result<SyncInput, ApplyError> {
    let mappings = sync
        .mappings
        .iter()
        .map(|m| Mapping {
            raw_column: m.raw_column.trim().to_string(),
            model_column: m.model_column.trim().to_string(),
            destination_field: m.destination_field.trim().to_string(),
        })
        .collect();
    Ok(SyncInput {
        name: sync.name.trim().to_string(),
        source_connection_id,
        destination_connection_id,
        raw_table: sync.raw_table.trim().to_string(),
        model_table: sync.model_table.trim().to_string(),
        destination_object: sync.destination_object.trim().to_string(),
        key_column: sync.key_column.trim().to_string(),
        key_field: sync.key_field.trim().to_string(),
        mappings,
        sync_mode: sync.sync_mode,
        delete_behavior: sync.delete_behavior,
        initial_sync_mode: sync.initial_sync_mode,
        schedule_cron: normalize_schedule(sync.schedule_cron.as_deref())
            .map_err(ApplyError::Config)?,
        batch_size: sync.batch_size,
        parallelism: sync.parallelism,
        logging_enabled: sync.logging_enabled,
        logging_connection_id,
        logging_database: sync
            .logging_database
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        logging_schema: sync
            .logging_schema
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        enabled: sync.enabled,
    })
}

fn same_sync(existing: &ApiSync, input: &SyncInput, mappings: &Value) -> bool {
    existing.name == input.name
        && existing.source_connection_id == input.source_connection_id
        && existing.destination_connection_id == input.destination_connection_id
        && existing.raw_table == input.raw_table
        && existing.model_table == input.model_table
        && existing.destination_object == input.destination_object
        && existing.key_column == input.key_column
        && existing.key_field == input.key_field
        && &existing.mappings == mappings
        && existing.sync_mode == input.sync_mode
        && existing.delete_behavior == input.delete_behavior
        && existing.initial_sync_mode == input.initial_sync_mode
        && existing.schedule_cron == input.schedule_cron
        && existing.batch_size == input.batch_size
        && existing.parallelism == input.parallelism
        && existing.logging_enabled == input.logging_enabled
        && existing.logging_connection_id == input.logging_connection_id
        && existing.logging_database == input.logging_database
        && existing.logging_schema == input.logging_schema
        && existing.enabled == input.enabled
}

#[derive(Debug, Clone, Deserialize)]
struct ApiNotification {
    id: Uuid,
    name: String,
    kind: String,
    events: Vec<String>,
    enabled: bool,
    config_fingerprint: String,
}

struct DesiredNotification {
    name: String,
    kind: &'static str,
    config: Value,
    events: Vec<String>,
    enabled: bool,
    fingerprint: String,
}

/// Canonicalize notification config to the exact shape the API stores so the fingerprint matches.
fn normalize_notification_config(kind: NotificationKindValue, raw: &Value) -> Value {
    match kind {
        NotificationKindValue::Slack | NotificationKindValue::Teams => {
            serde_json::json!({ "webhook_url": raw.get("webhook_url").cloned().unwrap_or(Value::Null) })
        }
        NotificationKindValue::Email => {
            let mut map = serde_json::Map::new();
            for key in ["host", "port", "from", "to"] {
                map.insert(
                    key.to_string(),
                    raw.get(key).cloned().unwrap_or(Value::Null),
                );
            }
            let tls = raw
                .get("tls")
                .filter(|v| !v.is_null())
                .cloned()
                .unwrap_or_else(|| Value::String("starttls".into()));
            map.insert("tls".into(), tls);
            for key in ["username", "password"] {
                let value = raw.get(key).filter(|v| match v {
                    Value::Null => false,
                    Value::String(s) => !s.is_empty(),
                    _ => true,
                });
                if let Some(value) = value {
                    map.insert(key.to_string(), value.clone());
                }
            }
            Value::Object(map)
        }
    }
}

fn desired_notification(n: &ConfigNotification) -> DesiredNotification {
    let config = normalize_notification_config(n.kind, &n.config);
    let digest = Sha256::digest(serde_json::to_vec(&config).unwrap_or_default());
    DesiredNotification {
        name: n.name.trim().to_string(),
        kind: n.kind.as_str(),
        config,
        events: n
            .events
            .clone()
            .unwrap_or_else(|| vec!["failed".into(), "partial".into()]),
        enabled: n.enabled.unwrap_or(true),
        fingerprint: hex::encode(digest),
    }
}

fn same_notification(existing: &ApiNotification, desired: &DesiredNotification) -> bool {
    let existing_events: HashSet<&str> = existing.events.iter().map(String::as_str).collect();
    let desired_events: HashSet<&str> = desired.events.iter().map(String::as_str).collect();
    existing.name == desired.name
        && existing.kind == desired.kind
        && existing_events == desired_events
        && existing.enabled == desired.enabled
        && existing.config_fingerprint == desired.fingerprint
}

fn connection_payload(connection: &ConfigConnection) -> Result<Value, ApplyError> {
    let config = if connection.kind == ConnectionKind::Demo {
        serde_json::json!({})
    } else {
        connection.config.clone()
    };
    connectors::validate_connection_config(connection.kind, &config).map_err(ApplyError::Config)?;
    Ok(serde_json::json!({
        "kind": connection.kind,
        "name": connection.name.trim(),
        "config": config,
    }))
}

/// Apply a parsed `ricochet.yml` to a workspace through the public API.
///
/// Order: create missing connections, then create/update syncs by name. Existing connections are
/// never modified or deleted. Syncs absent from the file are never pruned.
pub async fn apply_config(
    http: &reqwest::Client,
    api_url: &str,
    token: &str,
    yaml: &str,
    env: &HashMap<String, String>,
    dry_run: bool,
) -> Result<ApplyReport, ApplyError> {
    let base = api_url.trim().trim_end_matches('/');
    if !(base.starts_with("https://")
        || base.starts_with("http://127.0.0.1")
        || base.starts_with("http://localhost"))
    {
        return Err(ApplyError::Config(
            "RICOCHET_API_URL must be https:// (http is allowed only for localhost)".into(),
        ));
    }
    if token.trim().is_empty() {
        return Err(ApplyError::Config(
            "RICOCHET_API_TOKEN is required (workspace API token)".into(),
        ));
    }
    let config = ConfigFile::parse(yaml, env)?;
    let mut report = ApplyReport::default();

    let remote_connections: Vec<ApiConnection> = api_call(
        http,
        Method::GET,
        &format!("{base}/api/connections"),
        token,
        None,
    )
    .await?;
    let mut connections: HashMap<String, (Uuid, ConnectionKind)> = remote_connections
        .into_iter()
        .map(|c| (c.name, (c.id, c.kind)))
        .collect();

    for connection in &config.connections {
        let name = connection.name.trim().to_string();
        if let Some((_, existing_kind)) = connections.get(&name) {
            if *existing_kind != connection.kind {
                return Err(ApplyError::KindConflict { name });
            }
            report.unchanged_connections += 1;
            report.lines.push(format!(
                "unchanged connection {name} ({})",
                connection.kind.as_str()
            ));
            continue;
        }
        report.created_connections += 1;
        report.lines.push(format!(
            "create connection {name} ({})",
            connection.kind.as_str()
        ));
        if dry_run {
            connections.insert(name, (Uuid::nil(), connection.kind));
            continue;
        }
        let payload = connection_payload(connection)?;
        let created: ApiConnection = api_call(
            http,
            Method::POST,
            &format!("{base}/api/connections"),
            token,
            Some(&payload),
        )
        .await?;
        connections.insert(created.name, (created.id, created.kind));
    }

    let remote_syncs: Vec<ApiSync> =
        api_call(http, Method::GET, &format!("{base}/api/syncs"), token, None).await?;
    let mut syncs_by_name: HashMap<String, ApiSync> = remote_syncs
        .into_iter()
        .map(|s| (s.name.clone(), s))
        .collect();

    for sync in &config.syncs {
        let source = connections
            .get(sync.source.trim())
            .ok_or_else(|| ApplyError::MissingConnection(sync.source.trim().to_string()))?;
        let destination = connections
            .get(sync.destination.trim())
            .ok_or_else(|| ApplyError::MissingConnection(sync.destination.trim().to_string()))?;
        let logging_connection_id = match sync
            .logging_connection
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(name) => {
                let (id, kind) = connections
                    .get(name)
                    .ok_or_else(|| ApplyError::MissingConnection(name.to_string()))?;
                if !kind.is_warehouse() {
                    return Err(ApplyError::Config(format!(
                        "logging connection '{name}' must be a warehouse connection"
                    )));
                }
                Some(*id)
            }
            None => None,
        };
        let input = sync_input(sync, source.0, destination.0, logging_connection_id)?;
        validate_sync_input(&input, source.1, destination.1).map_err(ApplyError::Config)?;
        let mappings = serde_json::to_value(&input.mappings)
            .map_err(|e| ApplyError::Config(format!("could not encode mappings: {e}")))?;
        let payload = serde_json::to_value(&input)
            .map_err(|e| ApplyError::Config(format!("could not encode sync: {e}")))?;

        if let Some(existing) = syncs_by_name.get(&input.name) {
            if same_sync(existing, &input, &mappings) {
                report.unchanged_syncs += 1;
                report.lines.push(format!("unchanged sync {}", input.name));
                continue;
            }
            report.updated_syncs += 1;
            report.lines.push(format!("update sync {}", input.name));
            if !dry_run {
                let _: Value = api_call(
                    http,
                    Method::PUT,
                    &format!("{base}/api/syncs/{}", existing.id),
                    token,
                    Some(&payload),
                )
                .await?;
            }
        } else {
            report.created_syncs += 1;
            report.lines.push(format!("create sync {}", input.name));
            if !dry_run {
                let _: Value = api_call(
                    http,
                    Method::POST,
                    &format!("{base}/api/syncs"),
                    token,
                    Some(&payload),
                )
                .await?;
            }
            // Avoid a duplicate error if the same name appeared twice in dry-run (parse already rejects it).
            syncs_by_name.insert(
                input.name.clone(),
                ApiSync {
                    id: Uuid::nil(),
                    name: input.name.clone(),
                    source_connection_id: input.source_connection_id,
                    destination_connection_id: input.destination_connection_id,
                    raw_table: input.raw_table.clone(),
                    model_table: input.model_table.clone(),
                    destination_object: input.destination_object.clone(),
                    key_column: input.key_column.clone(),
                    key_field: input.key_field.clone(),
                    mappings: mappings.clone(),
                    sync_mode: input.sync_mode,
                    delete_behavior: input.delete_behavior,
                    initial_sync_mode: input.initial_sync_mode,
                    schedule_cron: input.schedule_cron.clone(),
                    batch_size: input.batch_size,
                    parallelism: input.parallelism,
                    logging_enabled: input.logging_enabled,
                    logging_connection_id: input.logging_connection_id,
                    logging_database: input.logging_database.clone(),
                    logging_schema: input.logging_schema.clone(),
                    enabled: input.enabled,
                },
            );
        }
    }

    let remote_notifications: Vec<ApiNotification> = api_call(
        http,
        Method::GET,
        &format!("{base}/api/notifications"),
        token,
        None,
    )
    .await?;
    let notifications_by_name: HashMap<String, ApiNotification> = remote_notifications
        .into_iter()
        .map(|n| (n.name.clone(), n))
        .collect();

    for notification in &config.notifications {
        let desired = desired_notification(notification);
        let payload = serde_json::json!({
            "name": &desired.name,
            "kind": desired.kind,
            "config": &desired.config,
            "events": &desired.events,
            "enabled": desired.enabled,
        });
        if let Some(existing) = notifications_by_name.get(&desired.name) {
            if same_notification(existing, &desired) {
                report.unchanged_notifications += 1;
                report.lines.push(format!(
                    "unchanged notification {} ({})",
                    desired.name, desired.kind
                ));
                continue;
            }
            report.updated_notifications += 1;
            report.lines.push(format!(
                "update notification {} ({})",
                desired.name, desired.kind
            ));
            if !dry_run {
                let _: Value = api_call(
                    http,
                    Method::PUT,
                    &format!("{base}/api/notifications/{}", existing.id),
                    token,
                    Some(&payload),
                )
                .await?;
            }
        } else {
            report.created_notifications += 1;
            report.lines.push(format!(
                "create notification {} ({})",
                desired.name, desired.kind
            ));
            if !dry_run {
                let _: Value = api_call(
                    http,
                    Method::POST,
                    &format!("{base}/api/notifications"),
                    token,
                    Some(&payload),
                )
                .await?;
            }
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    const MINIMAL: &str = r#"
version: 1
connections:
  - name: warehouse
    kind: snowflake
    config:
      account: org-account
      user: RICOCHET
      private_key_pem: "${SNOWFLAKE_PRIVATE_KEY}"
      warehouse: COMPUTE_WH
      database: ANALYTICS
      schema: RAW
syncs:
  - name: accounts
    source: warehouse
    destination: crm
    raw_table: RAW.ACCOUNTS
    model_table: MART.ACCOUNTS
    destination_object: Account
    key_column: account_key
    key_field: External_Id__c
    sync_mode: upsert
    delete_behavior: delete
    schedule_cron: "0 6 * * 1-5"
    mappings:
      - raw_column: acct_name
        model_column: account_name
        destination_field: Name
"#;

    #[test]
    fn expands_secret_references_and_parses_defaults() {
        let parsed = ConfigFile::parse(
            MINIMAL,
            &env(&[(
                "SNOWFLAKE_PRIVATE_KEY",
                "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----",
            )]),
        )
        .unwrap();
        assert_eq!(parsed.version, 1);
        assert_eq!(
            parsed.connections[0].config["private_key_pem"],
            "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----"
        );
        let sync = &parsed.syncs[0];
        assert_eq!(sync.initial_sync_mode, InitialSyncMode::HashDiff);
        assert_eq!(sync.batch_size, 200);
        assert_eq!(sync.parallelism, 4);
        assert!(sync.logging_enabled);
        assert_eq!(sync.mappings.len(), 1);
    }

    #[test]
    fn missing_environment_variable_is_a_clear_error() {
        let err = ConfigFile::parse(MINIMAL, &env(&[])).unwrap_err();
        assert!(err.to_string().contains("SNOWFLAKE_PRIVATE_KEY"));
    }

    #[test]
    fn unknown_fields_and_versions_are_rejected() {
        let unknown = "version: 1\nsyncs: []\nprune: true\n";
        assert!(ConfigFile::parse(unknown, &env(&[]))
            .unwrap_err()
            .to_string()
            .contains("prune"));
        let bad_version = MINIMAL.replace("version: 1", "version: 2");
        let env = env(&[("SNOWFLAKE_PRIVATE_KEY", "key")]);
        assert!(ConfigFile::parse(&bad_version, &env)
            .unwrap_err()
            .to_string()
            .contains("version 2"));
    }

    #[test]
    fn duplicate_names_and_malformed_references_are_rejected() {
        let env = env(&[("SNOWFLAKE_PRIVATE_KEY", "key")]);
        let dup_conn =
            "version: 1\nconnections:\n  - {name: a, kind: demo}\n  - {name: a, kind: demo}\n";
        assert!(ConfigFile::parse(dup_conn, &env)
            .unwrap_err()
            .to_string()
            .contains("more than once"));
        let broken = MINIMAL.replace("${SNOWFLAKE_PRIVATE_KEY}", "${NOT-VALID}");
        assert!(ConfigFile::parse(&broken, &env)
            .unwrap_err()
            .to_string()
            .contains("invalid environment reference"));
        let unterminated = MINIMAL.replace("${SNOWFLAKE_PRIVATE_KEY}", "${SNOWFLAKE_PRIVATE_KEY");
        assert!(ConfigFile::parse(&unterminated, &env)
            .unwrap_err()
            .to_string()
            .contains("unterminated"));
    }

    #[test]
    fn parses_notifications_with_defaults_and_rejects_duplicates() {
        let yaml = "version: 1\nnotifications:\n  - name: ops\n    kind: slack\n    config:\n      webhook_url: https://hooks.slack.com/services/T/B/X\n  - name: mail\n    kind: email\n    config:\n      host: smtp.example.com\n      from: a@example.com\n      to: [b@example.com]\n";
        let parsed = ConfigFile::parse(yaml, &env(&[])).unwrap();
        assert_eq!(parsed.notifications.len(), 2);
        let slack = desired_notification(&parsed.notifications[0]);
        assert_eq!(slack.kind, "slack");
        assert_eq!(slack.events, vec!["failed", "partial"]);
        assert!(slack.enabled);
        assert_eq!(slack.fingerprint.len(), 64);
        let email = desired_notification(&parsed.notifications[1]);
        assert_eq!(email.config["tls"], "starttls");
        assert!(email.config.get("username").is_none());
        let dup = "version: 1\nnotifications:\n  - {name: ops, kind: slack}\n  - {name: ops, kind: teams}\n";
        assert!(ConfigFile::parse(dup, &env(&[]))
            .unwrap_err()
            .to_string()
            .contains("more than once"));
    }

    #[test]
    fn parses_optional_logging_target_fields() {
        let yaml = format!(
            "{MINIMAL}    logging_connection: warehouse\n    logging_database: ANALYTICS\n    logging_schema: AUDIT\n"
        );
        let parsed = ConfigFile::parse(
            &yaml,
            &env(&[(
                "SNOWFLAKE_PRIVATE_KEY",
                "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----",
            )]),
        )
        .unwrap();
        let sync = &parsed.syncs[0];
        assert_eq!(sync.logging_connection.as_deref(), Some("warehouse"));
        assert_eq!(sync.logging_database.as_deref(), Some("ANALYTICS"));
        assert_eq!(sync.logging_schema.as_deref(), Some("AUDIT"));
    }

    #[test]
    fn rejects_insecure_remote_api_url() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let err = runtime
            .block_on(apply_config(
                &reqwest::Client::new(),
                "http://example.com",
                "token",
                "version: 1",
                &env(&[]),
                true,
            ))
            .unwrap_err();
        assert!(err.to_string().contains("RICOCHET_API_URL"));
    }
}

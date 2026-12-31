use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use uuid::Uuid;

pub const MAX_BATCH_SIZE: i32 = 10_000;
pub const MAX_PARALLELISM: i32 = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum ConnectionKind {
    Snowflake,
    Postgres,
    Salesforce,
    Demo,
}

impl ConnectionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Snowflake => "snowflake",
            Self::Postgres => "postgres",
            Self::Salesforce => "salesforce",
            Self::Demo => "demo",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Insert,
    Update,
    Upsert,
}

impl SyncMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Upsert => "upsert",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum DeleteBehavior {
    Ignore,
    Delete,
    Clear,
}

impl DeleteBehavior {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ignore => "ignore",
            Self::Delete => "delete",
            Self::Clear => "clear",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum InitialSyncMode {
    HashDiff,
    FullReload,
}

impl InitialSyncMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HashDiff => "hash_diff",
            Self::FullReload => "full_reload",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    Success,
    Partial,
    Failed,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Success => "success",
            Self::Partial => "partial",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum RunTrigger {
    Manual,
    Schedule,
}

impl RunTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Schedule => "schedule",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Mapping {
    pub raw_column: String,
    pub model_column: String,
    pub destination_field: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncInput {
    pub name: String,
    pub source_connection_id: Uuid,
    pub destination_connection_id: Uuid,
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

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Sync {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub name: String,
    pub source_connection_id: Uuid,
    pub destination_connection_id: Uuid,
    pub raw_table: String,
    pub model_table: String,
    pub destination_object: String,
    pub key_column: String,
    pub key_field: String,
    pub mappings: serde_json::Value,
    pub sync_mode: SyncMode,
    pub delete_behavior: DeleteBehavior,
    pub initial_sync_mode: InitialSyncMode,
    pub schedule_cron: Option<String>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub batch_size: i32,
    pub parallelism: i32,
    pub logging_enabled: bool,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Sync {
    pub fn parsed_mappings(&self) -> Vec<Mapping> {
        serde_json::from_value(self.mappings.clone()).unwrap_or_default()
    }
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct SyncRun {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub sync_id: Uuid,
    pub trigger: RunTrigger,
    pub status: RunStatus,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub rows_read: i32,
    pub rows_inserted: i32,
    pub rows_updated: i32,
    pub rows_deleted: i32,
    pub rows_cleared: i32,
    pub rows_skipped: i32,
    pub rows_failed: i32,
    pub error: Option<String>,
    pub logging_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct RecordLog {
    pub id: i64,
    pub workspace_id: Uuid,
    pub sync_id: Uuid,
    pub run_id: Uuid,
    pub record_key: String,
    pub action: String,
    pub destination_object: String,
    pub destination_record_id: Option<String>,
    pub fields: Option<serde_json::Value>,
    pub changed_fields: serde_json::Value,
    pub lineage: serde_json::Value,
    pub row_hash: Option<String>,
    pub error: Option<String>,
    pub created: Option<bool>,
    pub occurred_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ConnectionRow {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub kind: ConnectionKind,
    pub name: String,
    pub config: Vec<u8>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionSummary {
    pub id: Uuid,
    pub kind: ConnectionKind,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub detail: String,
    /// Demo connections are either a seeded source or destination. `None` means either role.
    pub demo_role: Option<String>,
}

pub fn valid_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    value.len() <= 255 && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// Table names may be unqualified or schema/database-qualified. Each part must be a simple
/// identifier so it can be safely double-quoted into SQL.
pub fn valid_table_name(value: &str) -> bool {
    !value.is_empty() && value.split('.').count() <= 3 && value.split('.').all(valid_identifier)
}

pub fn normalize_schedule(input: Option<&str>) -> Result<Option<String>, String> {
    match input.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(expr) => {
            crate::schedule::validate_cron(expr)?;
            Ok(Some(expr.to_string()))
        }
    }
}

pub fn validate_sync_input(
    input: &SyncInput,
    source_kind: ConnectionKind,
    dest_kind: ConnectionKind,
) -> Result<(), String> {
    let name = input.name.trim();
    if name.is_empty() || name.chars().count() > 120 {
        return Err("name must be 1-120 characters".into());
    }
    if !matches!(
        source_kind,
        ConnectionKind::Snowflake | ConnectionKind::Postgres | ConnectionKind::Demo
    ) {
        return Err("source must be a Snowflake, Postgres, or demo connection".into());
    }
    if !matches!(dest_kind, ConnectionKind::Salesforce | ConnectionKind::Demo) {
        return Err("destination must be a Salesforce or demo connection".into());
    }
    if !valid_table_name(&input.raw_table) {
        return Err("raw_table must be a valid table name (letters, digits, _, $, up to 3 dot-separated parts)".into());
    }
    if !valid_table_name(&input.model_table) {
        return Err("model_table must be a valid table name (letters, digits, _, $, up to 3 dot-separated parts)".into());
    }
    if !valid_identifier(&input.destination_object) {
        return Err("destination_object must be a valid API object name".into());
    }
    if !valid_identifier(&input.key_column) {
        return Err("key_column must be a valid column name".into());
    }
    if !valid_identifier(&input.key_field) {
        return Err("key_field must be a valid destination field name".into());
    }
    if input.mappings.is_empty() {
        return Err("at least one mapping is required".into());
    }
    if input.mappings.len() > 500 {
        return Err("a sync supports at most 500 mappings".into());
    }
    let mut model_cols = HashSet::new();
    let mut dest_fields = HashSet::new();
    for (i, mapping) in input.mappings.iter().enumerate() {
        let row = i + 1;
        if !valid_identifier(&mapping.raw_column) {
            return Err(format!(
                "mapping {row}: raw_column is not a valid column name"
            ));
        }
        if !valid_identifier(&mapping.model_column) {
            return Err(format!(
                "mapping {row}: model_column is not a valid column name"
            ));
        }
        if !valid_identifier(&mapping.destination_field) {
            return Err(format!(
                "mapping {row}: destination_field is not a valid API field name"
            ));
        }
        if !model_cols.insert(mapping.model_column.clone()) {
            return Err(format!(
                "mapping {row}: model_column '{}' is mapped more than once",
                mapping.model_column
            ));
        }
        if !dest_fields.insert(mapping.destination_field.clone()) {
            return Err(format!(
                "mapping {row}: destination_field '{}' is mapped more than once",
                mapping.destination_field
            ));
        }
        if mapping.destination_field == input.key_field {
            return Err(format!(
                "mapping {row}: destination_field cannot be the key_field '{0}'",
                input.key_field
            ));
        }
        if mapping.model_column == input.key_column {
            return Err(format!(
                "mapping {row}: use key_column for the record key instead of mapping '{0}'",
                input.key_column
            ));
        }
    }
    if !(1..=MAX_BATCH_SIZE).contains(&input.batch_size) {
        return Err(format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"));
    }
    if !(1..=MAX_PARALLELISM).contains(&input.parallelism) {
        return Err(format!(
            "parallelism must be between 1 and {MAX_PARALLELISM}"
        ));
    }
    normalize_schedule(input.schedule_cron.as_deref())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_names_are_strict_but_qualified_ok() {
        assert!(valid_table_name("analytics.accounts"));
        assert!(valid_table_name("DB.RAW.accounts_2026"));
        assert!(!valid_table_name("accounts; drop table x"));
        assert!(!valid_table_name("a..b"));
        assert!(!valid_table_name("1accounts"));
        assert!(!valid_table_name(""));
    }

    #[test]
    fn sync_input_allows_postgres_source_only() {
        let input = SyncInput {
            name: "accounts".into(),
            source_connection_id: Uuid::new_v4(),
            destination_connection_id: Uuid::new_v4(),
            raw_table: "RAW.ACCOUNTS".into(),
            model_table: "public.accounts".into(),
            destination_object: "Account".into(),
            key_column: "id".into(),
            key_field: "External_Id__c".into(),
            mappings: vec![Mapping {
                raw_column: "name".into(),
                model_column: "name".into(),
                destination_field: "Name".into(),
            }],
            sync_mode: SyncMode::Upsert,
            delete_behavior: DeleteBehavior::Ignore,
            initial_sync_mode: InitialSyncMode::HashDiff,
            schedule_cron: None,
            batch_size: 200,
            parallelism: 4,
            logging_enabled: true,
            enabled: true,
        };
        assert!(
            validate_sync_input(&input, ConnectionKind::Postgres, ConnectionKind::Demo).is_ok()
        );
        assert_eq!(
            validate_sync_input(&input, ConnectionKind::Postgres, ConnectionKind::Postgres)
                .unwrap_err(),
            "destination must be a Salesforce or demo connection"
        );
        assert_eq!(
            validate_sync_input(&input, ConnectionKind::Salesforce, ConnectionKind::Demo)
                .unwrap_err(),
            "source must be a Snowflake, Postgres, or demo connection"
        );
    }
}

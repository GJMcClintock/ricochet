use crate::config::Cipher;
use crate::connectors::demo::{
    baseline_model_rows, growth_model_rows, model_to_raw_row, DEMO_MODEL_TABLE, DEMO_RAW_TABLE,
};
use crate::models::validate_sync_input;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

pub const DEMO_SOURCE_NAME: &str = "Demo Warehouse (source)";
pub const DEMO_DEST_NAME: &str = "Demo CRM (destination)";
pub const DEMO_SYNC_NAME: &str = "Accounts -> Demo CRM";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DemoInfo {
    pub sync_id: Uuid,
    pub source_connection_id: Uuid,
    pub destination_connection_id: Uuid,
    pub variant: String,
    pub source_rows: i64,
    pub destination_rows: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum DemoError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("{0}")]
    Other(String),
}

/// Create the demo workspace slice. If it already exists, return it untouched. `fresh` deletes
/// every demo connection first (cascading demo syncs, runs, logs, state and records) and rebuilds.
pub async fn setup_demo(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
    fresh: bool,
) -> Result<DemoInfo, DemoError> {
    if fresh {
        sqlx::query("DELETE FROM connections WHERE workspace_id = $1 AND kind = 'demo'")
            .bind(workspace_id)
            .execute(pool)
            .await?;
    }

    let existing_sync: Option<Uuid> = sqlx::query_scalar(
        "SELECT s.id FROM syncs s JOIN connections c ON c.id = s.source_connection_id \
         WHERE s.workspace_id = $1 AND s.name = $2 AND c.kind = 'demo'",
    )
    .bind(workspace_id)
    .bind(DEMO_SYNC_NAME)
    .fetch_optional(pool)
    .await?;
    if let Some(sync_id) = existing_sync {
        return info_for(pool, workspace_id, sync_id).await;
    }

    let source_id =
        ensure_demo_connection(pool, cipher, workspace_id, DEMO_SOURCE_NAME, "source").await?;
    let dest_id =
        ensure_demo_connection(pool, cipher, workspace_id, DEMO_DEST_NAME, "destination").await?;

    seed_source_rows(pool, workspace_id, source_id, &baseline_model_rows()).await?;

    let mappings = json!([
        {"raw_column": "acct_name", "model_column": "account_name", "destination_field": "Name"},
        {"raw_column": "street", "model_column": "billing_street", "destination_field": "BillingStreet"},
        {"raw_column": "city", "model_column": "billing_city", "destination_field": "BillingCity"},
        {"raw_column": "state", "model_column": "billing_state", "destination_field": "BillingState"},
        {"raw_column": "zip", "model_column": "billing_postal_code", "destination_field": "BillingPostalCode"},
        {"raw_column": "country", "model_column": "billing_country", "destination_field": "BillingCountry"},
        {"raw_column": "website_url", "model_column": "website", "destination_field": "Website"},
        {"raw_column": "phone_number", "model_column": "phone", "destination_field": "Phone"},
        {"raw_column": "industry", "model_column": "industry", "destination_field": "Industry"},
        {"raw_column": "annual_rev", "model_column": "annual_revenue", "destination_field": "AnnualRevenue"},
        {"raw_column": "employee_count", "model_column": "number_of_employees", "destination_field": "NumberOfEmployees"},
        {"raw_column": "acct_description", "model_column": "description", "destination_field": "Description"},
        {"raw_column": "acct_type", "model_column": "account_type", "destination_field": "Type"}
    ]);
    // Reuse the public validator so demo setup cannot drift from real sync requirements.
    let input: crate::models::SyncInput = serde_json::from_value(json!({
        "name": DEMO_SYNC_NAME,
        "source_connection_id": source_id,
        "destination_connection_id": dest_id,
        "raw_table": DEMO_RAW_TABLE,
        "model_table": DEMO_MODEL_TABLE,
        "destination_object": "Account",
        "key_column": "account_key",
        "key_field": "External_Id__c",
        "mappings": mappings,
        "sync_mode": "upsert",
        "delete_behavior": "delete",
        "initial_sync_mode": "hash_diff",
        "schedule_cron": null,
        "batch_size": 25,
        "parallelism": 3,
        "logging_enabled": true,
        "enabled": true
    }))
    .map_err(|e| DemoError::Other(format!("demo sync definition is invalid: {e}")))?;
    validate_sync_input(
        &input,
        crate::models::ConnectionKind::Demo,
        crate::models::ConnectionKind::Demo,
    )
    .map_err(DemoError::Other)?;
    let sync_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO syncs (id, workspace_id, name, source_connection_id, destination_connection_id, raw_table, model_table, \
         destination_object, key_column, key_field, mappings, sync_mode, delete_behavior, initial_sync_mode, batch_size, parallelism, \
         logging_enabled, enabled) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'upsert','delete','hash_diff',$12,$13,true,true)",
    )
    .bind(sync_id)
    .bind(workspace_id)
    .bind(DEMO_SYNC_NAME)
    .bind(source_id)
    .bind(dest_id)
    .bind(DEMO_RAW_TABLE)
    .bind(DEMO_MODEL_TABLE)
    .bind("Account")
    .bind("account_key")
    .bind("External_Id__c")
    .bind(&mappings)
    .bind(25)
    .bind(3)
    .execute(pool)
    .await?;
    info_for(pool, workspace_id, sync_id).await
}

/// Switch demo source data from the baseline to the growth variant (idempotent).
pub async fn advance_demo(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
) -> Result<DemoInfo, DemoError> {
    let info = setup_demo(pool, cipher, workspace_id, false).await?;
    if info.variant == "growth" {
        return Ok(info);
    }
    seed_source_rows(
        pool,
        workspace_id,
        info.source_connection_id,
        &growth_model_rows(),
    )
    .await?;
    info_for(pool, workspace_id, info.sync_id).await
}

pub async fn demo_info(
    pool: &PgPool,
    workspace_id: Uuid,
    sync_id: Uuid,
) -> Result<DemoInfo, DemoError> {
    info_for(pool, workspace_id, sync_id).await
}

async fn ensure_demo_connection(
    pool: &PgPool,
    cipher: &Cipher,
    workspace_id: Uuid,
    name: &str,
    role: &str,
) -> Result<Uuid, DemoError> {
    if let Some(id) = sqlx::query_scalar::<_, Uuid>(
        "SELECT id FROM connections WHERE workspace_id = $1 AND kind = 'demo' AND name = $2",
    )
    .bind(workspace_id)
    .bind(name)
    .fetch_optional(pool)
    .await?
    {
        return Ok(id);
    }
    let id = Uuid::new_v4();
    let config = json!({ "role": role }).to_string();
    let ciphertext = cipher
        .encrypt(&workspace_id, config.as_bytes())
        .map_err(DemoError::Other)?;
    sqlx::query("INSERT INTO connections (id, workspace_id, kind, name, config) VALUES ($1, $2, 'demo', $3, $4)")
        .bind(id)
        .bind(workspace_id)
        .bind(name)
        .bind(ciphertext)
        .execute(pool)
        .await?;
    Ok(id)
}

async fn seed_source_rows(
    pool: &PgPool,
    workspace_id: Uuid,
    connection_id: Uuid,
    model_rows: &[Value],
) -> Result<(), DemoError> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM demo_source_rows WHERE workspace_id = $1 AND connection_id = $2 AND table_name = ANY($3)")
        .bind(workspace_id)
        .bind(connection_id)
        .bind(vec![DEMO_MODEL_TABLE.to_string(), DEMO_RAW_TABLE.to_string()])
        .execute(&mut *tx)
        .await?;
    for row in model_rows {
        let key = row["account_key"].as_str().unwrap_or_default().to_string();
        let raw = model_to_raw_row(row);
        for (table, data) in [(DEMO_MODEL_TABLE, row.clone()), (DEMO_RAW_TABLE, raw)] {
            sqlx::query("INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) VALUES ($1, $2, $3, $4, $5)")
                .bind(workspace_id)
                .bind(connection_id)
                .bind(table)
                .bind(&key)
                .bind(data)
                .execute(&mut *tx)
                .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn info_for(pool: &PgPool, workspace_id: Uuid, sync_id: Uuid) -> Result<DemoInfo, DemoError> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT s.source_connection_id, s.destination_connection_id FROM syncs s WHERE s.workspace_id = $1 AND s.id = $2",
    )
    .bind(workspace_id)
    .bind(sync_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| DemoError::Other("demo sync not found".into()))?;
    let source_id: Uuid = row.try_get("source_connection_id")?;
    let dest_id: Uuid = row.try_get("destination_connection_id")?;
    let has_growth: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM demo_source_rows WHERE workspace_id = $1 AND connection_id = $2 AND table_name = $3 AND record_key = 'ACC-011')",
    )
    .bind(workspace_id)
    .bind(source_id)
    .bind(DEMO_MODEL_TABLE)
    .fetch_one(pool)
    .await?;
    let source_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM demo_source_rows WHERE workspace_id = $1 AND connection_id = $2 AND table_name = $3",
    )
    .bind(workspace_id)
    .bind(source_id)
    .bind(DEMO_MODEL_TABLE)
    .fetch_one(pool)
    .await?;
    let destination_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 AND object_name = 'Account'",
    )
    .bind(workspace_id)
    .bind(dest_id)
    .fetch_one(pool)
    .await?;
    Ok(DemoInfo {
        sync_id,
        source_connection_id: source_id,
        destination_connection_id: dest_id,
        variant: if has_growth {
            "growth".into()
        } else {
            "baseline".into()
        },
        source_rows,
        destination_rows,
    })
}

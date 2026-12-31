use super::{
    ColumnInfo, ConnectorError, Destination, FieldInfo, RecordOutcome, Source, SourceRow,
    WriteAction, WriteActionKind,
};
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

/// Demo table names. `raw_accounts` holds the raw-ish column names used for three-level mapping
/// demos; `accounts_model` is the modeled table the engine actually reads.
pub const DEMO_RAW_TABLE: &str = "raw_accounts";
pub const DEMO_MODEL_TABLE: &str = "accounts_model";

#[derive(Clone)]
pub struct DemoSource {
    pool: PgPool,
    workspace_id: Uuid,
    connection_id: Uuid,
}

impl DemoSource {
    pub fn new(pool: PgPool, workspace_id: Uuid, connection_id: Uuid) -> Self {
        Self {
            pool,
            workspace_id,
            connection_id,
        }
    }
}

#[async_trait]
impl Source for DemoSource {
    async fn fetch_rows(
        &self,
        table: &str,
        key_column: &str,
        _model_columns: &[String],
    ) -> Result<Vec<SourceRow>, ConnectorError> {
        let rows = sqlx::query(
            "SELECT record_key, data FROM demo_source_rows WHERE workspace_id = $1 AND connection_id = $2 AND table_name = $3 ORDER BY record_key",
        )
        .bind(self.workspace_id)
        .bind(self.connection_id)
        .bind(table)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| ConnectorError::new(format!("demo source query failed: {e}")))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let stored_key: String = row
                .try_get("record_key")
                .map_err(|e| ConnectorError::new(e.to_string()))?;
            let data: Value = row
                .try_get("data")
                .map_err(|e| ConnectorError::new(e.to_string()))?;
            let mut values = data.as_object().cloned().unwrap_or_default();
            let key = values
                .get(key_column)
                .and_then(value_to_key)
                .or_else(|| (!stored_key.is_empty()).then_some(stored_key))
                .ok_or_else(|| {
                    ConnectorError::new(format!(
                        "demo row has no value for key column '{key_column}'"
                    ))
                })?;
            // The key column is part of the row contract even when a fixture stores it differently.
            values
                .entry(key_column.to_string())
                .or_insert_with(|| json!(key));
            out.push(SourceRow { key, values });
        }
        Ok(out)
    }

    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, ConnectorError> {
        let data: Option<Value> = sqlx::query_scalar(
            "SELECT data FROM demo_source_rows WHERE workspace_id = $1 AND connection_id = $2 AND table_name = $3 ORDER BY record_key LIMIT 1",
        )
        .bind(self.workspace_id)
        .bind(self.connection_id)
        .bind(table)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| ConnectorError::new(format!("demo source introspection failed: {e}")))?;
        let data = data.ok_or_else(|| {
            ConnectorError::new(format!("demo table '{table}' has no rows to inspect"))
        })?;
        let mut columns: Vec<ColumnInfo> = data
            .as_object()
            .map(|obj| {
                obj.iter()
                    .map(|(name, value)| ColumnInfo {
                        name: name.clone(),
                        data_type: demo_type(value).into(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        columns.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(columns)
    }
}

fn demo_type(value: &Value) -> &'static str {
    match value {
        Value::Number(_) => "NUMBER",
        Value::Bool(_) => "BOOLEAN",
        _ => "TEXT",
    }
}

#[derive(Clone)]
pub struct DemoDestination {
    pool: PgPool,
    workspace_id: Uuid,
    connection_id: Uuid,
}

impl DemoDestination {
    pub fn new(pool: PgPool, workspace_id: Uuid, connection_id: Uuid) -> Self {
        Self {
            pool,
            workspace_id,
            connection_id,
        }
    }
}

#[async_trait]
impl Destination for DemoDestination {
    async fn apply_batch(
        &self,
        object: &str,
        key_field: &str,
        actions: &[WriteAction],
    ) -> Result<Vec<RecordOutcome>, ConnectorError> {
        let mut outcomes = Vec::with_capacity(actions.len());
        for action in actions {
            outcomes.push(self.apply_one(object, key_field, action).await?);
        }
        Ok(outcomes)
    }

    async fn describe_fields(&self, _object: &str) -> Result<Vec<FieldInfo>, ConnectorError> {
        Ok(demo_fields())
    }
}

impl DemoDestination {
    async fn apply_one(
        &self,
        object: &str,
        key_field: &str,
        action: &WriteAction,
    ) -> Result<RecordOutcome, ConnectorError> {
        // Deterministic failure hook so failure paths can be exercised without a live CRM.
        if action.key.starts_with("FAIL-")
            || action
                .fields
                .values()
                .any(|v| v.as_str().is_some_and(|s| s.contains("fail.example")))
        {
            return Ok(RecordOutcome::failed(
                &action.key,
                "Demo destination rejected this record (simulated validation error)",
            ));
        }
        let existing = sqlx::query(
            "SELECT dest_id, record_key, fields FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 AND object_name = $3 AND record_key = $4",
        )
        .bind(self.workspace_id)
        .bind(self.connection_id)
        .bind(object)
        .bind(&action.key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| ConnectorError::new(format!("demo destination lookup failed: {e}")))?;

        match action.kind {
            WriteActionKind::Insert => {
                if existing.is_some() {
                    return Ok(RecordOutcome::failed(
                        &action.key,
                        "DUPLICATE_VALUE: a demo record already exists for this key",
                    ));
                }
                let mut fields = action.fields.clone();
                fields.insert(key_field.to_string(), json!(action.key));
                let dest_id =
                    demo_dest_id(self.workspace_id, self.connection_id, object, &action.key);
                self.insert(object, &action.key, &dest_id, &fields).await?;
                Ok(RecordOutcome {
                    key: action.key.clone(),
                    ok: true,
                    destination_record_id: Some(dest_id),
                    created: Some(true),
                    error: None,
                })
            }
            WriteActionKind::Upsert => {
                let dest_id = match &existing {
                    Some(row) => row
                        .try_get::<String, _>("dest_id")
                        .map_err(|e| ConnectorError::new(e.to_string()))?,
                    None => {
                        demo_dest_id(self.workspace_id, self.connection_id, object, &action.key)
                    }
                };
                let mut fields = match &existing {
                    Some(row) => row
                        .try_get::<Value, _>("fields")
                        .ok()
                        .and_then(|v| v.as_object().cloned())
                        .unwrap_or_default(),
                    None => Map::new(),
                };
                for (k, v) in &action.fields {
                    fields.insert(k.clone(), v.clone());
                }
                fields.insert(key_field.to_string(), json!(action.key));
                let created = existing.is_none();
                self.upsert(object, &action.key, &dest_id, &fields).await?;
                Ok(RecordOutcome {
                    key: action.key.clone(),
                    ok: true,
                    destination_record_id: Some(dest_id),
                    created: Some(created),
                    error: None,
                })
            }
            WriteActionKind::Update | WriteActionKind::Clear => {
                let Some(dest_record_id) = &action.destination_record_id else {
                    return Ok(RecordOutcome::failed(
                        &action.key,
                        "missing destination record id for update",
                    ));
                };
                let row = sqlx::query(
                    "SELECT fields FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 AND object_name = $3 AND dest_id = $4",
                )
                .bind(self.workspace_id)
                .bind(self.connection_id)
                .bind(object)
                .bind(dest_record_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| ConnectorError::new(format!("demo destination lookup failed: {e}")))?;
                let Some(row) = row else {
                    return Ok(RecordOutcome::failed(
                        &action.key,
                        "INVALID_CROSS_REFERENCE_KEY: destination record no longer exists",
                    ));
                };
                let mut fields = row
                    .try_get::<Value, _>("fields")
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();
                for (k, v) in &action.fields {
                    fields.insert(k.clone(), v.clone());
                }
                sqlx::query(
                    "UPDATE demo_destination_records SET fields = $1, updated_at = now() WHERE workspace_id = $2 AND connection_id = $3 AND object_name = $4 AND dest_id = $5",
                )
                .bind(Value::Object(fields))
                .bind(self.workspace_id)
                .bind(self.connection_id)
                .bind(object)
                .bind(dest_record_id)
                .execute(&self.pool)
                .await
                .map_err(|e| ConnectorError::new(format!("demo destination update failed: {e}")))?;
                Ok(RecordOutcome {
                    key: action.key.clone(),
                    ok: true,
                    destination_record_id: Some(dest_record_id.clone()),
                    created: Some(false),
                    error: None,
                })
            }
            WriteActionKind::Delete => {
                let Some(dest_record_id) = &action.destination_record_id else {
                    return Ok(RecordOutcome::failed(
                        &action.key,
                        "missing destination record id for delete",
                    ));
                };
                let result = sqlx::query(
                    "DELETE FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 AND object_name = $3 AND dest_id = $4",
                )
                .bind(self.workspace_id)
                .bind(self.connection_id)
                .bind(object)
                .bind(dest_record_id)
                .execute(&self.pool)
                .await
                .map_err(|e| ConnectorError::new(format!("demo destination delete failed: {e}")))?;
                if result.rows_affected() == 0 {
                    return Ok(RecordOutcome::failed(
                        &action.key,
                        "INVALID_CROSS_REFERENCE_KEY: destination record no longer exists",
                    ));
                }
                Ok(RecordOutcome {
                    key: action.key.clone(),
                    ok: true,
                    destination_record_id: Some(dest_record_id.clone()),
                    created: Some(false),
                    error: None,
                })
            }
        }
    }

    async fn insert(
        &self,
        object: &str,
        key: &str,
        dest_id: &str,
        fields: &Map<String, Value>,
    ) -> Result<(), ConnectorError> {
        sqlx::query(
            "INSERT INTO demo_destination_records (workspace_id, connection_id, object_name, record_key, dest_id, fields) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(self.workspace_id)
        .bind(self.connection_id)
        .bind(object)
        .bind(key)
        .bind(dest_id)
        .bind(Value::Object(fields.clone()))
        .execute(&self.pool)
        .await
        .map_err(|e| ConnectorError::new(format!("demo destination insert failed: {e}")))?;
        Ok(())
    }

    async fn upsert(
        &self,
        object: &str,
        key: &str,
        dest_id: &str,
        fields: &Map<String, Value>,
    ) -> Result<(), ConnectorError> {
        sqlx::query(
            "INSERT INTO demo_destination_records (workspace_id, connection_id, object_name, record_key, dest_id, fields) VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (workspace_id, connection_id, object_name, record_key) DO UPDATE SET fields = EXCLUDED.fields, updated_at = now()",
        )
        .bind(self.workspace_id)
        .bind(self.connection_id)
        .bind(object)
        .bind(key)
        .bind(dest_id)
        .bind(Value::Object(fields.clone()))
        .execute(&self.pool)
        .await
        .map_err(|e| ConnectorError::new(format!("demo destination upsert failed: {e}")))?;
        Ok(())
    }
}

fn demo_dest_id(workspace_id: Uuid, connection_id: Uuid, object: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(workspace_id.as_bytes());
    hasher.update(connection_id.as_bytes());
    hasher.update(object.as_bytes());
    hasher.update(key.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("001DEMO{}", digest[..12].to_ascii_uppercase())
}

fn value_to_key(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn demo_fields() -> Vec<FieldInfo> {
    let f = |name: &str, label: &str, data_type: &str, external_id: bool| FieldInfo {
        name: name.into(),
        label: label.into(),
        data_type: data_type.into(),
        external_id,
        createable: true,
        updateable: true,
        nillable: true,
    };
    vec![
        f("Name", "Account Name", "string", false),
        f("BillingStreet", "Billing Street", "textarea", false),
        f("BillingCity", "Billing City", "string", false),
        f("BillingState", "Billing State/Province", "string", false),
        f(
            "BillingPostalCode",
            "Billing Zip/Postal Code",
            "string",
            false,
        ),
        f("BillingCountry", "Billing Country", "string", false),
        f("Website", "Website", "url", false),
        f("Phone", "Phone", "phone", false),
        f("Industry", "Industry", "picklist", false),
        f("AnnualRevenue", "Annual Revenue", "currency", false),
        f("NumberOfEmployees", "Employees", "int", false),
        f("Description", "Description", "textarea", false),
        f("Type", "Account Type", "picklist", false),
        f("External_Id__c", "External ID", "string", true),
    ]
}

/// Baseline demo model rows (`accounts_model`).
pub fn baseline_model_rows() -> Vec<Value> {
    let row = |key: &str,
               name: &str,
               street: &str,
               city: &str,
               state: &str,
               postal: &str,
               country: &str,
               website: &str,
               phone: &str,
               industry: &str,
               revenue: i64,
               employees: i64,
               description: &str,
               account_type: &str| {
        json!({
            "account_key": key,
            "account_name": name,
            "billing_street": street,
            "billing_city": city,
            "billing_state": state,
            "billing_postal_code": postal,
            "billing_country": country,
            "website": website,
            "phone": phone,
            "industry": industry,
            "annual_revenue": revenue,
            "number_of_employees": employees,
            "description": description,
            "account_type": account_type,
        })
    };
    vec![
        row(
            "ACC-001",
            "Northwind Labs",
            "101 Harbor St",
            "Seattle",
            "WA",
            "98101",
            "USA",
            "https://northwind.example",
            "+1-206-555-0101",
            "Software",
            1_250_000,
            85,
            "Enterprise trial account",
            "Customer",
        ),
        row(
            "ACC-002",
            "Bluepeak Analytics",
            "42 Cedar Ave",
            "Austin",
            "TX",
            "78701",
            "USA",
            "https://bluepeak.example",
            "+1-512-555-0102",
            "Analytics",
            980_000,
            60,
            "Expansion conversation open",
            "Customer",
        ),
        row(
            "ACC-003",
            "Solstice Energy",
            "880 Market St",
            "San Francisco",
            "CA",
            "94103",
            "USA",
            "https://solstice.example",
            "+1-415-555-0103",
            "Energy",
            4_300_000,
            220,
            "Strategic account",
            "Customer",
        ),
        row(
            "ACC-004",
            "Harborline Logistics",
            "15 Dock Rd",
            "Portland",
            "OR",
            "97209",
            "USA",
            "https://harborline.example",
            "+1-503-555-0104",
            "Logistics",
            1_900_000,
            130,
            "Renewal in Q3",
            "Customer",
        ),
        row(
            "ACC-005",
            "Kestrel Health",
            "230 Peachtree St",
            "Atlanta",
            "GA",
            "30303",
            "USA",
            "https://kestrel.example",
            "+1-404-555-0105",
            "Healthcare",
            2_750_000,
            175,
            "Security review complete",
            "Customer",
        ),
        row(
            "ACC-006",
            "Fable & Finch",
            "77 Queen St W",
            "Toronto",
            "ON",
            "M5H 2N2",
            "Canada",
            "https://fablefinch.example",
            "+1-416-555-0106",
            "Retail",
            640_000,
            38,
            "SMB growth segment",
            "Prospect",
        ),
        row(
            "ACC-007",
            "Juniper Robotics",
            "9 Innovation Way",
            "Boston",
            "MA",
            "02210",
            "USA",
            "https://juniper.example",
            "+1-617-555-0107",
            "Manufacturing",
            3_100_000,
            150,
            "Pilot started this month",
            "Prospect",
        ),
        row(
            "ACC-008",
            "Meridian Foods",
            "300 W Madison St",
            "Chicago",
            "IL",
            "60606",
            "USA",
            "https://meridian.example",
            "+1-312-555-0108",
            "Consumer Goods",
            5_600_000,
            410,
            "Multi-region rollout",
            "Customer",
        ),
        row(
            "ACC-009",
            "Tidewater Media",
            "55 Water St",
            "New York",
            "NY",
            "10041",
            "USA",
            "https://tidewater.example",
            "+1-212-555-0109",
            "Media",
            1_450_000,
            95,
            "New leadership team",
            "Customer",
        ),
        row(
            "ACC-010",
            "Lantern Studio",
            "12 King St",
            "Charleston",
            "SC",
            "29401",
            "USA",
            "https://lantern.example",
            "+1-843-555-0110",
            "Design",
            320_000,
            18,
            "Seasonal account",
            "Prospect",
        ),
    ]
}

/// Growth variant: two records change, one is added, one disappears.
pub fn growth_model_rows() -> Vec<Value> {
    let mut rows = baseline_model_rows();
    rows.retain(|r| r["account_key"] != "ACC-010");
    for row in &mut rows {
        match row["account_key"].as_str() {
            Some("ACC-002") => {
                row["account_name"] = json!("Bluepeak Analytics (Renamed)");
                row["industry"] = json!("Data & AI");
                row["number_of_employees"] = json!(140);
                row["annual_revenue"] = json!(1_650_000);
            }
            Some("ACC-004") => {
                row["annual_revenue"] = json!(2_300_000);
                row["website"] = json!("https://harborline.example");
            }
            _ => {}
        }
    }
    rows.push(json!({
        "account_key": "ACC-011",
        "account_name": "Cinder Bio",
        "billing_street": "400 Mission St",
        "billing_city": "San Francisco",
        "billing_state": "CA",
        "billing_postal_code": "94105",
        "billing_country": "USA",
        "website": "https://cinderbio.example",
        "phone": "+1-415-555-0111",
        "industry": "Biotech",
        "annual_revenue": 870000,
        "number_of_employees": 52,
        "description": "New inbound account",
        "account_type": "Prospect",
    }));
    rows.sort_by(|a, b| a["account_key"].as_str().cmp(&b["account_key"].as_str()));
    rows
}

/// Translate model columns to the raw-ish column names stored in `raw_accounts`.
pub fn model_to_raw_row(model: &Value) -> Value {
    let pairs = [
        ("account_key", "account_key"),
        ("account_name", "acct_name"),
        ("billing_street", "street"),
        ("billing_city", "city"),
        ("billing_state", "state"),
        ("billing_postal_code", "zip"),
        ("billing_country", "country"),
        ("website", "website_url"),
        ("phone", "phone_number"),
        ("industry", "industry"),
        ("annual_revenue", "annual_rev"),
        ("number_of_employees", "employee_count"),
        ("description", "acct_description"),
        ("account_type", "acct_type"),
    ];
    let mut raw = Map::new();
    for (model_key, raw_key) in pairs {
        if let Some(value) = model.get(model_key) {
            raw.insert(raw_key.to_string(), value.clone());
        }
    }
    Value::Object(raw)
}

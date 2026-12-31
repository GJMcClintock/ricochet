use super::{
    csv_value, field_columns, ConnectorError, Destination, FieldInfo, RecordOutcome, WriteAction,
    WriteActionKind,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalesforceConfig {
    #[serde(default = "default_login_url")]
    pub login_url: String,
    pub client_id: String,
    pub client_secret: String,
    #[serde(default = "default_api_version")]
    pub api_version: String,
}

fn default_login_url() -> String {
    "https://login.salesforce.com".into()
}
fn default_api_version() -> String {
    "63.0".into()
}

impl SalesforceConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_with(crate::connectors::loopback_connectors_allowed())
    }

    fn validate_with(&self, allow_loopback: bool) -> Result<(), String> {
        if self.client_id.trim().is_empty() || self.client_secret.trim().is_empty() {
            return Err("Salesforce config: client_id and client_secret are required".into());
        }
        // Restrict OAuth traffic to Salesforce hosts. Besides being correct for My Domain, this
        // stops a workspace from using the connector as an SSRF proxy to arbitrary HTTPS hosts.
        // Plain http and loopback are accepted only for localhost connector tests.
        let url = self.login_url.trim().trim_end_matches('/');
        let parsed = url::Url::parse(url)
            .map_err(|_| "Salesforce config: login_url is not a valid URL".to_string())?;
        let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
        let loopback = allow_loopback && (host == "localhost" || host == "127.0.0.1");
        let salesforce_host = host == "salesforce.com" || host.ends_with(".salesforce.com");
        let scheme_ok = parsed.scheme() == "https" || (parsed.scheme() == "http" && loopback);
        let path_ok = parsed.path().is_empty() || parsed.path() == "/";
        if !scheme_ok
            || !(salesforce_host || loopback)
            || !path_ok
            || parsed.username() != ""
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(
                "Salesforce config: login_url must be an https Salesforce URL (*.salesforce.com)"
                    .into(),
            );
        }
        let version = self.api_version.trim();
        let valid_version = version.split_once('.').is_some_and(|(major, minor)| {
            !major.is_empty() && major.chars().all(|c| c.is_ascii_digit()) && minor == "0"
        });
        if !valid_version {
            return Err("Salesforce config: api_version must look like 63.0".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct Token {
    access_token: String,
    instance_url: String,
    expires_at: Instant,
}

pub struct SalesforceDestination {
    config: SalesforceConfig,
    http: reqwest::Client,
    token: RwLock<Option<Token>>,
}

impl SalesforceDestination {
    pub fn new(config: SalesforceConfig, http: reqwest::Client) -> Result<Self, ConnectorError> {
        config.validate().map_err(ConnectorError::new)?;
        Ok(Self {
            config,
            http,
            token: RwLock::new(None),
        })
    }

    async fn token(&self) -> Result<Token, ConnectorError> {
        if let Some(token) = self.token.read().await.clone() {
            if Instant::now() < token.expires_at {
                return Ok(token);
            }
        }
        let url = format!(
            "{}/services/oauth2/token",
            self.config.login_url.trim_end_matches('/')
        );
        let response = self
            .http
            .post(&url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.config.client_id.as_str()),
                ("client_secret", self.config.client_secret.as_str()),
            ])
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce token request failed: {e}")))?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Salesforce OAuth failed ({status}): {}",
                truncate(&body, 500)
            )));
        }
        let parsed: Value = serde_json::from_str(&body).map_err(|e| {
            ConnectorError::new(format!("Salesforce OAuth returned invalid JSON: {e}"))
        })?;
        let access_token = parsed
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ConnectorError::new("Salesforce OAuth response had no access_token"))?
            .to_string();
        let instance_url = parsed
            .get("instance_url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ConnectorError::new("Salesforce OAuth response had no instance_url"))?
            .trim_end_matches('/')
            .to_string();
        // Salesforce does not always return expires_in. Refresh conservatively so a long-running
        // batch (large backfills) never keeps using an expired session.
        let expires_in = parsed
            .get("expires_in")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .unwrap_or(1800);
        let ttl = expires_in.saturating_sub(60).clamp(15, 1800);
        let token = Token {
            access_token,
            instance_url,
            expires_at: Instant::now() + Duration::from_secs(ttl),
        };
        *self.token.write().await = Some(token.clone());
        Ok(token)
    }

    fn api_base(token: &Token, api_version: &str) -> String {
        format!("{}/services/data/v{}", token.instance_url, api_version)
    }

    fn auth_header(token: &Token) -> String {
        format!("Bearer {}", token.access_token)
    }

    async fn create_job(
        &self,
        token: &Token,
        object: &str,
        operation: &str,
        external_key: Option<&str>,
    ) -> Result<String, ConnectorError> {
        let mut body = json!({"object": object, "operation": operation, "contentType": "CSV", "lineEnding": "LF"});
        if let Some(field) = external_key {
            body["externalIdFieldName"] = json!(field);
        }
        let url = format!(
            "{}/jobs/ingest",
            Self::api_base(token, &self.config.api_version)
        );
        let response = self
            .http
            .post(&url)
            .header("Authorization", Self::auth_header(token))
            .json(&body)
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce create job failed: {e}")))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Salesforce create job ({operation}) failed ({status}): {}",
                truncate(&text, 500)
            )));
        }
        let parsed: Value = serde_json::from_str(&text).map_err(|e| {
            ConnectorError::new(format!("Salesforce create job returned invalid JSON: {e}"))
        })?;
        parsed
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| ConnectorError::new("Salesforce create job response had no job id"))
    }

    async fn upload_csv(
        &self,
        token: &Token,
        job_id: &str,
        csv: Vec<u8>,
    ) -> Result<(), ConnectorError> {
        let url = format!(
            "{}/jobs/ingest/{job_id}/batches",
            Self::api_base(token, &self.config.api_version)
        );
        let response = self
            .http
            .put(&url)
            .header("Authorization", Self::auth_header(token))
            .header("Content-Type", "text/csv")
            .body(csv)
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce upload failed: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(ConnectorError::new(format!(
                "Salesforce upload failed ({status}): {}",
                truncate(&text, 500)
            )));
        }
        Ok(())
    }

    async fn close_job(&self, token: &Token, job_id: &str) -> Result<(), ConnectorError> {
        let url = format!(
            "{}/jobs/ingest/{job_id}",
            Self::api_base(token, &self.config.api_version)
        );
        let response = self
            .http
            .patch(&url)
            .header("Authorization", Self::auth_header(token))
            .json(&json!({"state": "UploadComplete"}))
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce close job failed: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(ConnectorError::new(format!(
                "Salesforce close job failed ({status}): {}",
                truncate(&text, 500)
            )));
        }
        Ok(())
    }

    /// Returns the job-level error message for a `Failed` job, if Salesforce supplied one.
    async fn wait_for_job(
        &self,
        token: &Token,
        job_id: &str,
    ) -> Result<Option<String>, ConnectorError> {
        let url = format!(
            "{}/jobs/ingest/{job_id}",
            Self::api_base(token, &self.config.api_version)
        );
        for _ in 0..1200 {
            let response = self
                .http
                .get(&url)
                .header("Authorization", Self::auth_header(token))
                .send()
                .await
                .map_err(|e| ConnectorError::new(format!("Salesforce job poll failed: {e}")))?;
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(ConnectorError::new(format!(
                    "Salesforce job poll failed ({status}): {}",
                    truncate(&text, 500)
                )));
            }
            let parsed: Value = serde_json::from_str(&text).map_err(|e| {
                ConnectorError::new(format!("Salesforce job poll returned invalid JSON: {e}"))
            })?;
            let state = parsed.get("state").and_then(Value::as_str).unwrap_or("");
            match state {
                "JobComplete" => return Ok(None),
                "Failed" => {
                    return Ok(Some(
                        parsed
                            .get("errorMessage")
                            .and_then(Value::as_str)
                            .filter(|m| !m.is_empty())
                            .unwrap_or("Salesforce job failed")
                            .to_string(),
                    ))
                }
                "Aborted" => {
                    let message = parsed
                        .get("errorMessage")
                        .and_then(Value::as_str)
                        .unwrap_or("job aborted");
                    return Err(ConnectorError::new(format!(
                        "Salesforce job was aborted: {}",
                        truncate(message, 500)
                    )));
                }
                _ => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
        Err(ConnectorError::new(
            "Salesforce job timed out waiting for completion",
        ))
    }

    async fn fetch_results(
        &self,
        token: &Token,
        job_id: &str,
        kind: &str,
    ) -> Result<Vec<HashMap<String, String>>, ConnectorError> {
        let url = format!(
            "{}/jobs/ingest/{job_id}/{kind}",
            Self::api_base(token, &self.config.api_version)
        );
        let response = self
            .http
            .get(&url)
            .header("Authorization", Self::auth_header(token))
            .header("Accept", "text/csv")
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce {kind} fetch failed: {e}")))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Salesforce {kind} fetch failed ({status}): {}",
                truncate(&text, 500)
            )));
        }
        parse_csv(&text)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_job(
        &self,
        token: &Token,
        object: &str,
        key_field: &str,
        operation: &str,
        csv: Vec<u8>,
        lookup_column: &str,
        actions: &[&WriteAction],
    ) -> Result<Vec<RecordOutcome>, ConnectorError> {
        let external_key = (operation == "upsert").then_some(key_field);
        let job_id = self
            .create_job(token, object, operation, external_key)
            .await?;
        self.upload_csv(token, &job_id, csv).await?;
        self.close_job(token, &job_id).await?;
        let job_error = self.wait_for_job(token, &job_id).await?;

        let success = self
            .fetch_results(token, &job_id, "successfulResults")
            .await?;
        let failed = self.fetch_results(token, &job_id, "failedResults").await?;
        if success.is_empty() && failed.is_empty() {
            if let Some(message) = job_error {
                return Err(ConnectorError::new(format!(
                    "Salesforce job failed: {}",
                    truncate(&message, 500)
                )));
            }
        }

        // Bulk API 2.0 echoes the original CSV fields plus sf__Id/sf__Created/sf__Error, but the
        // row order is not guaranteed. Match by external key (insert/upsert) or Salesforce Id
        // (update/delete), with a case-insensitive key and unique field-signature fallback.
        let mut by_lookup: HashMap<String, usize> = HashMap::new();
        let mut by_lookup_ci: HashMap<String, usize> = HashMap::new();
        let mut by_dest_id: HashMap<String, usize> = HashMap::new();
        let mut by_signature: HashMap<String, Option<usize>> = HashMap::new();
        let signature_fields: BTreeSet<String> = actions
            .iter()
            .flat_map(|a| a.fields.keys().cloned())
            .collect();
        for (i, action) in actions.iter().enumerate() {
            if matches!(
                action.kind,
                WriteActionKind::Insert | WriteActionKind::Upsert
            ) {
                by_lookup.insert(action.key.clone(), i);
                by_lookup_ci.insert(action.key.to_ascii_lowercase(), i);
            }
            if let Some(id) = &action.destination_record_id {
                by_dest_id.insert(id.clone(), i);
                if matches!(
                    action.kind,
                    WriteActionKind::Update | WriteActionKind::Clear | WriteActionKind::Delete
                ) {
                    by_lookup.insert(id.clone(), i);
                }
            }
            let signature = action_signature(action, &signature_fields);
            by_signature
                .entry(signature)
                .and_modify(|existing| *existing = None)
                .or_insert(Some(i));
        }
        let find_action = |row: &HashMap<String, String>| -> Option<usize> {
            let lookup = row.get(lookup_column).map(String::as_str).unwrap_or("");
            if !lookup.is_empty() {
                if let Some(&idx) = by_lookup.get(lookup) {
                    return Some(idx);
                }
                if let Some(&idx) = by_lookup_ci.get(&lookup.to_ascii_lowercase()) {
                    return Some(idx);
                }
            }
            let sf_id = row.get("sf__Id").map(String::as_str).unwrap_or("");
            if !sf_id.is_empty() {
                if let Some(&idx) = by_dest_id.get(sf_id) {
                    return Some(idx);
                }
            }
            let signature = result_signature(row, &signature_fields);
            by_signature.get(&signature).copied().flatten()
        };

        let mut outcomes: Vec<RecordOutcome> = actions
            .iter()
            .map(|a| {
                RecordOutcome::failed(
                    &a.key,
                    "Salesforce did not report a result for this record (unprocessed)",
                )
            })
            .collect();
        let mut unmatched_success = 0usize;
        for row in success {
            let Some(idx) = find_action(&row) else {
                unmatched_success += 1;
                continue;
            };
            outcomes[idx] = RecordOutcome {
                key: actions[idx].key.clone(),
                ok: true,
                destination_record_id: row.get("sf__Id").filter(|s| !s.is_empty()).cloned(),
                created: row
                    .get("sf__Created")
                    .map(|v| v.eq_ignore_ascii_case("true")),
                error: None,
            };
        }
        let mut unmatched_failed = 0usize;
        for row in failed {
            let Some(idx) = find_action(&row) else {
                unmatched_failed += 1;
                continue;
            };
            let error = row
                .get("sf__Error")
                .filter(|s| !s.is_empty())
                .cloned()
                .unwrap_or_else(|| "Salesforce rejected this record".into());
            outcomes[idx] = RecordOutcome::failed(&actions[idx].key, error);
        }
        if unmatched_success > 0 || unmatched_failed > 0 {
            tracing::warn!(
                operation,
                object,
                unmatched_success,
                unmatched_failed,
                "Salesforce returned result rows that could not be matched to input records"
            );
        }
        Ok(outcomes)
    }

    async fn apply_group(
        &self,
        token: &Token,
        object: &str,
        key_field: &str,
        actions: &[&WriteAction],
        operation: &str,
    ) -> Result<Vec<RecordOutcome>, ConnectorError> {
        let mut columns: Vec<String> = Vec::new();
        let mut rows: Vec<Vec<String>> = Vec::new();
        let mut lookup_column = key_field.to_string();

        match operation {
            "delete" => {
                columns.push("Id".into());
                lookup_column = "Id".into();
                for action in actions {
                    let id = action
                        .destination_record_id
                        .as_deref()
                        .ok_or_else(|| ConnectorError::new("missing destination record id"))?;
                    rows.push(vec![id.to_string()]);
                }
            }
            "update" => {
                columns.push("Id".into());
                columns.extend(field_columns(
                    &actions.iter().map(|a| (*a).clone()).collect::<Vec<_>>(),
                ));
                lookup_column = "Id".into();
                for action in actions {
                    let id = action
                        .destination_record_id
                        .as_deref()
                        .ok_or_else(|| ConnectorError::new("missing destination record id"))?;
                    let mut row = vec![id.to_string()];
                    for col in columns.iter().skip(1) {
                        row.push(csv_value(action.fields.get(col).unwrap_or(&Value::Null)));
                    }
                    rows.push(row);
                }
            }
            "insert" | "upsert" => {
                columns.push(key_field.to_string());
                columns.extend(field_columns(
                    &actions.iter().map(|a| (*a).clone()).collect::<Vec<_>>(),
                ));
                for action in actions {
                    let mut row = vec![action.key.clone()];
                    for col in columns.iter().skip(1) {
                        row.push(csv_value(action.fields.get(col).unwrap_or(&Value::Null)));
                    }
                    rows.push(row);
                }
            }
            other => {
                return Err(ConnectorError::new(format!(
                    "unsupported Salesforce operation '{other}'"
                )))
            }
        }

        let csv = build_csv(&columns, &rows)?;
        self.run_job(
            token,
            object,
            key_field,
            operation,
            csv,
            &lookup_column,
            actions,
        )
        .await
    }
}

#[async_trait]
impl Destination for SalesforceDestination {
    async fn apply_batch(
        &self,
        object: &str,
        key_field: &str,
        actions: &[WriteAction],
    ) -> Result<Vec<RecordOutcome>, ConnectorError> {
        let token = self.token().await?;
        let mut outcomes: Vec<Option<RecordOutcome>> = vec![None; actions.len()];

        let groups: [(&str, Vec<usize>); 4] = [
            (
                "delete",
                actions
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.kind == WriteActionKind::Delete)
                    .map(|(i, _)| i)
                    .collect(),
            ),
            (
                "update",
                actions
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| {
                        matches!(a.kind, WriteActionKind::Update | WriteActionKind::Clear)
                    })
                    .map(|(i, _)| i)
                    .collect(),
            ),
            (
                "insert",
                actions
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.kind == WriteActionKind::Insert)
                    .map(|(i, _)| i)
                    .collect(),
            ),
            (
                "upsert",
                actions
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.kind == WriteActionKind::Upsert)
                    .map(|(i, _)| i)
                    .collect(),
            ),
        ];

        for (operation, indices) in groups {
            if indices.is_empty() {
                continue;
            }
            // Update/clear and delete require a Salesforce Id from the last successful sync.
            let mut runnable = Vec::new();
            for &idx in &indices {
                let action = &actions[idx];
                if matches!(
                    action.kind,
                    WriteActionKind::Update | WriteActionKind::Clear | WriteActionKind::Delete
                ) && action.destination_record_id.is_none()
                {
                    outcomes[idx] = Some(RecordOutcome::failed(
                        &action.key,
                        "missing destination record id for this operation",
                    ));
                } else {
                    runnable.push(idx);
                }
            }
            if runnable.is_empty() {
                continue;
            }
            let group_actions: Vec<&WriteAction> = runnable.iter().map(|&i| &actions[i]).collect();
            match self
                .apply_group(&token, object, key_field, &group_actions, operation)
                .await
            {
                Ok(group_outcomes) => {
                    for (idx, outcome) in runnable.into_iter().zip(group_outcomes) {
                        outcomes[idx] = Some(outcome);
                    }
                }
                Err(err) => {
                    for idx in runnable {
                        outcomes[idx] =
                            Some(RecordOutcome::failed(&actions[idx].key, err.0.clone()));
                    }
                }
            }
        }

        Ok(outcomes
            .into_iter()
            .enumerate()
            .map(|(i, outcome)| {
                outcome.unwrap_or_else(|| {
                    RecordOutcome::failed(&actions[i].key, "record was not processed")
                })
            })
            .collect())
    }

    async fn describe_fields(&self, object: &str) -> Result<Vec<FieldInfo>, ConnectorError> {
        let token = self.token().await?;
        let url = format!(
            "{}/sobjects/{object}/describe",
            Self::api_base(&token, &self.config.api_version)
        );
        let response = self
            .http
            .get(&url)
            .header("Authorization", Self::auth_header(&token))
            .send()
            .await
            .map_err(|e| ConnectorError::new(format!("Salesforce describe failed: {e}")))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(ConnectorError::new(format!(
                "Salesforce describe '{object}' failed ({status}): {}",
                truncate(&text, 500)
            )));
        }
        let parsed: Value = serde_json::from_str(&text).map_err(|e| {
            ConnectorError::new(format!("Salesforce describe returned invalid JSON: {e}"))
        })?;
        let fields = parsed
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| ConnectorError::new("Salesforce describe response had no fields"))?
            .iter()
            .filter_map(|f| {
                let name = f.get("name")?.as_str()?.to_string();
                let createable = f
                    .get("createable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let updateable = f
                    .get("updateable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let external_id = f
                    .get("externalId")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !(createable || updateable || external_id) {
                    return None;
                }
                Some(FieldInfo {
                    label: f
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or(&name)
                        .to_string(),
                    data_type: f
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("string")
                        .to_string(),
                    name,
                    external_id,
                    createable,
                    updateable,
                    nillable: f.get("nillable").and_then(Value::as_bool).unwrap_or(true),
                })
            })
            .collect();
        Ok(fields)
    }
}

fn signature_cell(value: &str) -> &str {
    if value == "#N/A" {
        ""
    } else {
        value
    }
}

fn action_signature(action: &WriteAction, fields: &BTreeSet<String>) -> String {
    fields
        .iter()
        .map(|field| {
            let value = csv_value(action.fields.get(field).unwrap_or(&Value::Null));
            format!("{field}\u{1f}{}", signature_cell(&value))
        })
        .collect::<Vec<_>>()
        .join("\u{1e}")
}

fn result_signature(row: &HashMap<String, String>, fields: &BTreeSet<String>) -> String {
    fields
        .iter()
        .map(|field| {
            let value = row.get(field).map(String::as_str).unwrap_or("");
            format!("{field}\u{1f}{}", signature_cell(value))
        })
        .collect::<Vec<_>>()
        .join("\u{1e}")
}

fn build_csv(columns: &[String], rows: &[Vec<String>]) -> Result<Vec<u8>, ConnectorError> {
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer
        .write_record(columns)
        .map_err(|e| ConnectorError::new(format!("CSV header failed: {e}")))?;
    for row in rows {
        writer
            .write_record(row)
            .map_err(|e| ConnectorError::new(format!("CSV row failed: {e}")))?;
    }
    writer
        .into_inner()
        .map_err(|e| ConnectorError::new(format!("CSV finalize failed: {e}")))
}

/// Parses Bulk API result CSV into header-keyed rows. Empty bodies are valid (zero results).
fn parse_csv(body: &str) -> Result<Vec<HashMap<String, String>>, ConnectorError> {
    let body = body.trim_start_matches('\u{feff}');
    if body.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .from_reader(body.as_bytes());
    let headers: Vec<String> = reader
        .headers()
        .map_err(|e| ConnectorError::new(format!("Salesforce result CSV header failed: {e}")))?
        .iter()
        .map(|h| h.trim().to_string())
        .collect();
    let mut out = Vec::new();
    for record in reader.records() {
        let record = record
            .map_err(|e| ConnectorError::new(format!("Salesforce result CSV parse failed: {e}")))?;
        let mut row = HashMap::new();
        for (i, header) in headers.iter().enumerate() {
            row.insert(header.clone(), record.get(i).unwrap_or("").to_string());
        }
        out.push(row);
    }
    Ok(out)
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_string()
    } else {
        let cut: String = text.chars().take(max).collect();
        format!("{cut}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(login_url: &str) -> SalesforceConfig {
        SalesforceConfig {
            login_url: login_url.into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            api_version: "63.0".into(),
        }
    }

    #[test]
    fn requires_https_except_localhost() {
        assert!(config("https://login.salesforce.com").validate().is_ok());
        assert!(config("https://acme.my.salesforce.com").validate().is_ok());
        assert!(
            config("http://127.0.0.1:9000")
                .validate_with(false)
                .is_err(),
            "loopback is off by default"
        );
        assert!(config("http://127.0.0.1:9000").validate_with(true).is_ok());
        assert!(config("http://evil.example").validate().is_err());
        assert!(
            config("https://evil.example").validate().is_err(),
            "non-Salesforce https hosts must be rejected (SSRF)"
        );
        assert!(config("https://login.salesforce.com.evil.example")
            .validate()
            .is_err());
        assert!(config("https://user:pass@login.salesforce.com")
            .validate()
            .is_err());
        let mut bad = config("https://login.salesforce.com");
        bad.api_version = "latest".into();
        assert!(bad.validate().is_err());
    }

    #[test]
    fn parse_csv_is_flexible_and_handles_empty() {
        assert!(parse_csv("").unwrap().is_empty());
        let rows = parse_csv("sf__Id,sf__Created,External_Id__c\n001A,true,ACC-1\n").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["sf__Id"], "001A");
        assert_eq!(rows[0]["External_Id__c"], "ACC-1");
    }
}

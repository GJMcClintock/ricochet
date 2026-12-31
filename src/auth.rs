use crate::config::{hash_token, random_token};
use sqlx::PgPool;
use uuid::Uuid;

/// Create a workspace and return its API token exactly once. Only the SHA-256 hash is stored.
pub async fn create_workspace(pool: &PgPool, name: &str) -> Result<(Uuid, String), sqlx::Error> {
    let workspace_id = Uuid::new_v4();
    let token = random_token("rc");
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
        .bind(workspace_id)
        .bind(name.trim())
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO api_keys (id, workspace_id, name, token_hash) VALUES ($1, $2, 'default', $3)",
    )
    .bind(Uuid::new_v4())
    .bind(workspace_id)
    .bind(hash_token(&token))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((workspace_id, token))
}

/// Self-host/convenience bootstrap: if RICOCHET_API_TOKEN is set, make sure it authenticates a
/// workspace. Safe to call on every start; an existing token is left untouched.
pub async fn ensure_bootstrap_token(pool: &PgPool, token: &str) -> Result<Uuid, sqlx::Error> {
    let token_hash = hash_token(token);
    if let Some(workspace_id) = sqlx::query_scalar::<_, Uuid>(
        "SELECT workspace_id FROM api_keys WHERE token_hash = $1 AND revoked_at IS NULL",
    )
    .bind(&token_hash)
    .fetch_optional(pool)
    .await?
    {
        return Ok(workspace_id);
    }
    let workspace_id = Uuid::new_v4();
    let mut tx = pool.begin().await?;
    // Serialize bootstrap across multiple app instances starting together.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('ricochet-bootstrap'))")
        .execute(&mut *tx)
        .await?;
    if let Some(existing) = sqlx::query_scalar::<_, Uuid>(
        "SELECT workspace_id FROM api_keys WHERE token_hash = $1 AND revoked_at IS NULL",
    )
    .bind(&token_hash)
    .fetch_optional(&mut *tx)
    .await?
    {
        tx.commit().await?;
        return Ok(existing);
    }
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, 'Default')")
        .bind(workspace_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO api_keys (id, workspace_id, name, token_hash) VALUES ($1, $2, 'bootstrap', $3)")
        .bind(Uuid::new_v4())
        .bind(workspace_id)
        .bind(&token_hash)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(workspace_id)
}

pub async fn authenticate(pool: &PgPool, token: &str) -> Result<Option<Workspace>, sqlx::Error> {
    let token_hash = hash_token(token);
    let row: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT w.id, w.name FROM api_keys k JOIN workspaces w ON w.id = k.workspace_id \
         WHERE k.token_hash = $1 AND k.revoked_at IS NULL",
    )
    .bind(token_hash)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(id, name)| Workspace { id, name }))
}

#[derive(Debug, Clone)]
pub struct Workspace {
    pub id: Uuid,
    pub name: String,
}

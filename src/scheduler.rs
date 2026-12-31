use crate::engine::{Engine, EngineError};
use crate::models::{RunTrigger, Sync};
use crate::schedule::next_run;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

/// Claim and start every due scheduled sync once. Multi-instance safe: the conditional UPDATE
/// ensures only one process advances a given `next_run_at`, and `Engine::start_run` refuses to
/// overlap runs of the same sync.
pub async fn scheduler_tick(
    pool: &PgPool,
    engine: &Engine,
    now: DateTime<Utc>,
) -> Result<usize, sqlx::Error> {
    let due: Vec<(Uuid, Uuid, String)> = sqlx::query_as(
        "SELECT id, workspace_id, schedule_cron FROM syncs \
         WHERE enabled = true AND schedule_cron IS NOT NULL AND next_run_at IS NOT NULL AND next_run_at <= $1 \
         ORDER BY next_run_at LIMIT 100",
    )
    .bind(now)
    .fetch_all(pool)
    .await?;

    let mut started = 0;
    for (sync_id, workspace_id, cron) in due {
        let next = match next_run(&cron, now) {
            Ok(next) => next,
            Err(err) => {
                tracing::error!(%sync_id, error = %err, "scheduled sync has an invalid cron expression");
                continue;
            }
        };
        let claimed = sqlx::query(
            "UPDATE syncs SET next_run_at = $2 WHERE id = $1 AND workspace_id = $3 AND enabled = true \
             AND schedule_cron IS NOT NULL AND next_run_at IS NOT NULL AND next_run_at <= $4",
        )
        .bind(sync_id)
        .bind(next)
        .bind(workspace_id)
        .bind(now)
        .execute(pool)
        .await?;
        if claimed.rows_affected() == 0 {
            continue;
        }
        match engine
            .start_run(workspace_id, sync_id, RunTrigger::Schedule)
            .await
        {
            Ok(run_id) => {
                let engine = engine.clone();
                tokio::spawn(async move {
                    engine.execute_run(workspace_id, sync_id, run_id).await;
                });
                started += 1;
            }
            Err(EngineError::Conflict(_)) => {
                tracing::warn!(%sync_id, "scheduled run skipped because the previous run is still active");
            }
            Err(err) => {
                tracing::error!(%sync_id, error = %err, "could not start scheduled sync");
            }
        }
    }
    Ok(started)
}

pub async fn scheduler_loop(pool: PgPool, engine: Engine, interval_secs: u64) {
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if let Err(err) = scheduler_tick(&pool, &engine, Utc::now()).await {
            tracing::error!(error = %err, "scheduler tick failed");
        }
    }
}

pub fn next_run_for(sync: &Sync, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if !sync.enabled {
        return None;
    }
    sync.schedule_cron
        .as_deref()
        .and_then(|expr| next_run(expr, now).ok())
}

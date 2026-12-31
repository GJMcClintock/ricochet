use ricochet::config::Cipher;
use ricochet::connectors::demo::baseline_model_rows;
use ricochet::demo::{self, DemoInfo};
use ricochet::engine::Engine;
use ricochet::models::{RecordLog, RunStatus, RunTrigger, SyncRun};
use ricochet::scheduler::scheduler_tick;
use ricochet::state::http_client;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

const KEY: [u8; 32] = [42u8; 32];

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
        let db_name = format!("ricochet_test_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&admin_url)
            .await
            .expect("connect to Postgres admin database");
        sqlx::query(&format!("CREATE DATABASE \"{db_name}\""))
            .execute(&admin)
            .await
            .expect("create test database");
        admin.close().await;
        let test_url = format!("{base}/{db_name}");
        let pool = ricochet::db::connect(&test_url)
            .await
            .expect("connect + migrate test database");
        Self {
            admin_url,
            db_name,
            pool,
        }
    }

    async fn workspace(&self) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, 'Test workspace')")
            .bind(id)
            .execute(&self.pool)
            .await
            .unwrap();
        id
    }

    async fn setup(&self) -> (Uuid, Engine, DemoInfo) {
        let workspace_id = self.workspace().await;
        let cipher = Cipher::new(KEY);
        let info = demo::setup_demo(&self.pool, &cipher, workspace_id, false)
            .await
            .expect("demo setup");
        let engine = Engine::new(self.pool.clone(), cipher, http_client());
        (workspace_id, engine, info)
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

async fn execute(engine: &Engine, pool: &PgPool, workspace_id: Uuid, sync_id: Uuid) -> SyncRun {
    let run_id = engine
        .start_run(workspace_id, sync_id, RunTrigger::Manual)
        .await
        .expect("start run");
    engine.execute_run(workspace_id, sync_id, run_id).await;
    sqlx::query_as::<_, SyncRun>("SELECT * FROM sync_runs WHERE id = $1")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("load run")
}

async fn logs_for(pool: &PgPool, run_id: Uuid) -> Vec<RecordLog> {
    sqlx::query_as::<_, RecordLog>("SELECT * FROM record_logs WHERE run_id = $1 ORDER BY id")
        .bind(run_id)
        .fetch_all(pool)
        .await
        .expect("load logs")
}

async fn dest_keys(pool: &PgPool, workspace_id: Uuid, connection_id: Uuid) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT record_key FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 ORDER BY record_key",
    )
    .bind(workspace_id)
    .bind(connection_id)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn copy_model_and_create_sibling_sync(
    pool: &PgPool,
    workspace_id: Uuid,
    info: &DemoInfo,
    name: &str,
    model_table: &str,
) -> Uuid {
    if model_table != "accounts_model" {
        sqlx::query(
            "INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) \
             SELECT workspace_id, connection_id, $3, record_key, data FROM demo_source_rows \
             WHERE workspace_id = $1 AND connection_id = $2 AND table_name = 'accounts_model'",
        )
        .bind(workspace_id)
        .bind(info.source_connection_id)
        .bind(model_table)
        .execute(pool)
        .await
        .unwrap();
    }
    let sync_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO syncs (id, workspace_id, name, source_connection_id, destination_connection_id, raw_table, model_table, \
         destination_object, key_column, key_field, mappings, sync_mode, delete_behavior, initial_sync_mode, batch_size, parallelism, logging_enabled, enabled) \
         SELECT $1, workspace_id, $3, source_connection_id, destination_connection_id, raw_table, $4, \
         destination_object, key_column, key_field, mappings, 'upsert', 'delete', 'hash_diff', 25, 3, true, true FROM syncs WHERE id = $2",
    )
    .bind(sync_id)
    .bind(info.sync_id)
    .bind(name)
    .bind(model_table)
    .execute(pool)
    .await
    .unwrap();
    sync_id
}

async fn dest_fields(pool: &PgPool, workspace_id: Uuid, connection_id: Uuid, key: &str) -> Value {
    sqlx::query_scalar(
        "SELECT fields FROM demo_destination_records WHERE workspace_id = $1 AND connection_id = $2 AND record_key = $3",
    )
    .bind(workspace_id)
    .bind(connection_id)
    .bind(key)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn hash_diff_upsert_lifecycle_and_logs() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.status, RunStatus::Success);
    assert_eq!(
        (
            first.rows_read,
            first.rows_inserted,
            first.rows_updated,
            first.rows_skipped,
            first.rows_failed
        ),
        (10, 10, 0, 0, 0)
    );
    let first_logs = logs_for(&db.pool, first.id).await;
    assert_eq!(first_logs.len(), 10);
    let acc1 = first_logs
        .iter()
        .find(|l| l.record_key == "ACC-001")
        .unwrap();
    assert_eq!(acc1.action, "upsert");
    assert_eq!(acc1.created, Some(true));
    assert_eq!(acc1.changed_fields["Name"]["to"], "Northwind Labs");
    assert_eq!(acc1.lineage.as_array().unwrap().len(), 13);
    assert_eq!(acc1.lineage[0]["raw_column"], "acct_name");
    assert_eq!(acc1.lineage[0]["model_column"], "account_name");
    assert_eq!(acc1.lineage[0]["destination_field"], "Name");
    assert_eq!(acc1.row_hash.as_ref().unwrap().len(), 64);
    assert_eq!(
        dest_keys(&db.pool, ws, info.destination_connection_id)
            .await
            .len(),
        10
    );

    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(second.status, RunStatus::Success);
    assert_eq!(
        (
            second.rows_read,
            second.rows_inserted,
            second.rows_updated,
            second.rows_deleted,
            second.rows_skipped
        ),
        (10, 0, 0, 0, 10)
    );
    assert!(
        logs_for(&db.pool, second.id).await.is_empty(),
        "unchanged rows should not be re-pushed or logged"
    );

    let advanced = demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    assert_eq!(advanced.variant, "growth");
    assert_eq!(advanced.source_rows, 10);
    let third = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(third.status, RunStatus::Success, "error: {:?}", third.error);
    assert_eq!(
        (
            third.rows_read,
            third.rows_inserted,
            third.rows_updated,
            third.rows_deleted,
            third.rows_skipped,
            third.rows_failed
        ),
        (10, 1, 2, 1, 7, 0)
    );
    let third_logs = logs_for(&db.pool, third.id).await;
    assert_eq!(third_logs.len(), 4);
    let acc2 = third_logs
        .iter()
        .find(|l| l.record_key == "ACC-002")
        .unwrap();
    assert_eq!(acc2.action, "upsert");
    assert_eq!(acc2.created, Some(false));
    let changed = acc2.changed_fields.as_object().unwrap();
    assert_eq!(
        changed.len(),
        4,
        "only the four changed fields should be reported: {changed:?}"
    );
    assert_eq!(changed["Name"]["from"], "Bluepeak Analytics");
    assert_eq!(changed["Name"]["to"], "Bluepeak Analytics (Renamed)");
    let acc10 = third_logs
        .iter()
        .find(|l| l.record_key == "ACC-010")
        .unwrap();
    assert_eq!(acc10.action, "delete");
    assert_eq!(acc10.changed_fields["Name"]["to"], Value::Null);
    let acc11 = third_logs
        .iter()
        .find(|l| l.record_key == "ACC-011")
        .unwrap();
    assert_eq!(acc11.created, Some(true));

    let keys = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert_eq!(keys.len(), 10);
    assert!(!keys.contains(&"ACC-010".to_string()));
    assert!(keys.contains(&"ACC-011".to_string()));
    assert_eq!(
        dest_fields(&db.pool, ws, info.destination_connection_id, "ACC-002").await["Name"],
        "Bluepeak Analytics (Renamed)"
    );
    assert_eq!(
        dest_fields(&db.pool, ws, info.destination_connection_id, "ACC-002").await
            ["NumberOfEmployees"],
        140
    );

    let fourth = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        (
            fourth.rows_inserted,
            fourth.rows_updated,
            fourth.rows_deleted,
            fourth.rows_skipped
        ),
        (0, 0, 0, 10)
    );
    db.finish().await;
}

#[tokio::test]
async fn full_reload_repushes_everything_and_clear_keeps_record() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    sqlx::query("UPDATE syncs SET initial_sync_mode = 'full_reload', delete_behavior = 'clear' WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        (first.rows_inserted, first.rows_updated, first.rows_failed),
        (10, 0, 0)
    );
    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(second.status, RunStatus::Success);
    assert_eq!(
        (
            second.rows_inserted,
            second.rows_updated,
            second.rows_skipped,
            second.rows_failed
        ),
        (0, 10, 0, 0)
    );
    assert_eq!(logs_for(&db.pool, second.id).await.len(), 10);

    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let third = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(third.status, RunStatus::Success, "error: {:?}", third.error);
    // Full reload: all 10 current rows are re-upserted (one is new), plus one removed row is cleared.
    assert_eq!(
        (
            third.rows_inserted,
            third.rows_updated,
            third.rows_cleared,
            third.rows_failed,
            third.rows_skipped
        ),
        (1, 9, 1, 0, 0)
    );
    let keys = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert!(
        keys.contains(&"ACC-010".to_string()),
        "clear must not delete the destination record"
    );
    let cleared = dest_fields(&db.pool, ws, info.destination_connection_id, "ACC-010").await;
    assert_eq!(cleared["Name"], Value::Null);
    assert_eq!(cleared["Phone"], Value::Null);
    assert_eq!(
        cleared["External_Id__c"], "ACC-010",
        "key field is not cleared"
    );
    let logs = logs_for(&db.pool, third.id).await;
    let clear_log = logs.iter().find(|l| l.record_key == "ACC-010").unwrap();
    assert_eq!(clear_log.action, "clear");
    assert_eq!(clear_log.changed_fields["Name"]["to"], Value::Null);
    assert_eq!(clear_log.changed_fields["Name"]["from"], "Lantern Studio");
    db.finish().await;
}

#[tokio::test]
async fn ignore_delete_behavior_keeps_removed_record_and_logs_it_once() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    sqlx::query("UPDATE syncs SET delete_behavior = 'ignore' WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);
    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(second.status, RunStatus::Success);
    assert_eq!(
        (
            second.rows_inserted,
            second.rows_updated,
            second.rows_deleted,
            second.rows_skipped,
            second.rows_failed
        ),
        (1, 2, 0, 8, 0)
    );
    let logs = logs_for(&db.pool, second.id).await;
    let ignored = logs.iter().find(|l| l.record_key == "ACC-010").unwrap();
    assert_eq!(ignored.action, "ignore");
    assert_eq!(ignored.fields.as_ref().unwrap()["Name"], "Lantern Studio");
    let keys = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert_eq!(keys.len(), 11);
    assert!(keys.contains(&"ACC-010".to_string()));

    let third = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        (
            third.rows_inserted,
            third.rows_updated,
            third.rows_deleted,
            third.rows_skipped,
            third.rows_failed
        ),
        (0, 0, 0, 10, 0)
    );
    // The removed key was forgotten after the ignore run, so it is not logged forever.
    assert!(logs_for(&db.pool, third.id).await.is_empty());
    db.finish().await;
}

#[tokio::test]
async fn ignored_row_returning_to_insert_sync_is_not_duplicated() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    sqlx::query("UPDATE syncs SET sync_mode = 'insert', delete_behavior = 'ignore' WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);
    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        second.status,
        RunStatus::Success,
        "error: {:?}",
        second.error
    );
    // 9 existing keys skip (7 unchanged + 2 changed; insert never updates), ACC-011 inserts,
    // and the removed ACC-010 is ignored: 10 skipped total.
    assert_eq!(
        (
            second.rows_read,
            second.rows_inserted,
            second.rows_skipped,
            second.rows_failed
        ),
        (10, 1, 10, 0)
    );

    // Return to baseline: remove ACC-011 and re-add ACC-010 (which was removed while delete_behavior=ignore).
    sqlx::query("DELETE FROM demo_source_rows WHERE workspace_id=$1 AND connection_id=$2 AND table_name='accounts_model' AND record_key='ACC-011'")
        .bind(ws)
        .bind(info.source_connection_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let acc10 = baseline_model_rows()
        .into_iter()
        .find(|r| r["account_key"] == "ACC-010")
        .unwrap();
    sqlx::query("INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) VALUES ($1,$2,'accounts_model','ACC-010',$3)")
        .bind(ws)
        .bind(info.source_connection_id)
        .bind(&acc10)
        .execute(&db.pool)
        .await
        .unwrap();

    let third = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(third.status, RunStatus::Success, "error: {:?}", third.error);
    assert_eq!(
        third.rows_failed, 0,
        "returning ACC-010 must not be blindly re-inserted as a duplicate"
    );
    assert_eq!(
        (third.rows_inserted, third.rows_updated, third.rows_deleted),
        (0, 0, 0)
    );
    let third_logs = logs_for(&db.pool, third.id).await;
    assert_eq!(third_logs.len(), 1);
    assert_eq!(third_logs[0].record_key, "ACC-011");
    assert_eq!(third_logs[0].action, "ignore");
    let keys = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert_eq!(
        keys.len(),
        11,
        "both ACC-010 and ACC-011 remain in the untouched destination"
    );
    assert!(keys.contains(&"ACC-010".to_string()));

    let fourth = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        (
            fourth.rows_inserted,
            fourth.rows_updated,
            fourth.rows_skipped,
            fourth.rows_failed
        ),
        (0, 0, 10, 0)
    );
    assert!(logs_for(&db.pool, fourth.id).await.is_empty());
    db.finish().await;
}

#[tokio::test]
async fn insert_and_update_modes_follow_their_contracts() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    sqlx::query("UPDATE syncs SET sync_mode = 'insert', delete_behavior = 'ignore' WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);
    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(second.status, RunStatus::Success);
    // Insert only creates ACC-011. Changed ACC-002/ACC-004 are skipped, removed ACC-010 is ignored.
    // 9 unchanged/changed existing rows skipped + 1 removed ACC-010 ignored = 10 skipped.
    assert_eq!(
        (
            second.rows_inserted,
            second.rows_updated,
            second.rows_deleted,
            second.rows_skipped,
            second.rows_failed
        ),
        (1, 0, 0, 10, 0)
    );
    assert_eq!(
        dest_fields(&db.pool, ws, info.destination_connection_id, "ACC-002").await["Name"],
        "Bluepeak Analytics"
    );
    let base = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert_eq!(
        base.len(),
        11,
        "insert never deletes or updates existing records"
    );

    // Update mode: only existing keys, only when their mapped fields changed.
    sqlx::query(
        "UPDATE syncs SET sync_mode = 'update', initial_sync_mode = 'hash_diff' WHERE id = $1",
    )
    .bind(info.sync_id)
    .execute(&db.pool)
    .await
    .unwrap();
    // Add a brand-new source row that update mode must skip.
    let mut new_row = baseline_model_rows()[0].clone();
    new_row["account_key"] = json!("ACC-012");
    new_row["account_name"] = json!("New Inbound Co");
    sqlx::query("INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) VALUES ($1,$2,'accounts_model','ACC-012',$3)")
        .bind(ws)
        .bind(info.source_connection_id)
        .bind(&new_row)
        .execute(&db.pool)
        .await
        .unwrap();
    // Change one already-synced row.
    sqlx::query("UPDATE demo_source_rows SET data = jsonb_set(data, '{account_name}', '\"Bluepeak Analytics (Renamed)\"') WHERE workspace_id=$1 AND connection_id=$2 AND table_name='accounts_model' AND record_key='ACC-002'")
        .bind(ws)
        .bind(info.source_connection_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let third = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(third.status, RunStatus::Success, "error: {:?}", third.error);
    // ACC-002 and ACC-004 are pending updates from the insert run; 8 unchanged existing rows +
    // new ACC-012 are skipped. ACC-010 was already forgotten after the ignore run.
    assert_eq!(
        (
            third.rows_inserted,
            third.rows_updated,
            third.rows_skipped,
            third.rows_failed
        ),
        (0, 2, 9, 0)
    );
    assert_eq!(
        dest_fields(&db.pool, ws, info.destination_connection_id, "ACC-002").await["Name"],
        "Bluepeak Analytics (Renamed)"
    );
    let after = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert!(
        !after.contains(&"ACC-012".to_string()),
        "update mode must not insert unknown keys"
    );
    db.finish().await;
}

#[tokio::test]
async fn second_model_reuses_state_and_avoids_full_reload() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);

    // A second model table with identical rows stands in for a newly added model.
    sqlx::query(
        "INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) \
         SELECT workspace_id, connection_id, 'accounts_model_v2', record_key, data FROM demo_source_rows \
         WHERE workspace_id = $1 AND connection_id = $2 AND table_name = 'accounts_model'",
    )
    .bind(ws)
    .bind(info.source_connection_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let second_sync = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO syncs (id, workspace_id, name, source_connection_id, destination_connection_id, raw_table, model_table, \
         destination_object, key_column, key_field, mappings, sync_mode, delete_behavior, initial_sync_mode, batch_size, parallelism, logging_enabled, enabled) \
         SELECT $1, workspace_id, 'Accounts v2 -> Demo CRM', source_connection_id, destination_connection_id, raw_table, 'accounts_model_v2', \
         destination_object, key_column, key_field, mappings, 'upsert', 'delete', 'hash_diff', 25, 3, true, true FROM syncs WHERE id = $2",
    )
    .bind(second_sync)
    .bind(info.sync_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let run = execute(&engine, &db.pool, ws, second_sync).await;
    assert_eq!(run.status, RunStatus::Success, "error: {:?}", run.error);
    assert_eq!(
        (
            run.rows_read,
            run.rows_inserted,
            run.rows_updated,
            run.rows_skipped,
            run.rows_failed
        ),
        (10, 0, 0, 10, 0)
    );
    assert!(
        logs_for(&db.pool, run.id).await.is_empty(),
        "shared state should skip identical records for the new model"
    );

    // Adding a genuinely new destination column means records must be written once to populate it.
    sqlx::query(
        "UPDATE syncs SET mappings = mappings || '[{\"raw_column\":\"acct_description\",\"model_column\":\"description\",\"destination_field\":\"Description__c\"}]'::jsonb WHERE id = $1",
    )
    .bind(info.sync_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let added = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(added.status, RunStatus::Success, "error: {:?}", added.error);
    assert_eq!(
        (added.rows_updated, added.rows_inserted, added.rows_skipped),
        (10, 0, 0)
    );
    let added_logs = logs_for(&db.pool, added.id).await;
    assert_eq!(added_logs.len(), 10);
    let acc1 = added_logs
        .iter()
        .find(|l| l.record_key == "ACC-001")
        .unwrap();
    assert!(acc1
        .changed_fields
        .as_object()
        .unwrap()
        .contains_key("Description__c"));
    assert_eq!(
        acc1.changed_fields.as_object().unwrap().len(),
        1,
        "only the newly mapped field is sent as changed"
    );
    db.finish().await;
}

#[tokio::test]
async fn failed_records_are_logged_not_checkpointed_and_retried() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let mut bad = baseline_model_rows()[0].clone();
    bad["account_key"] = json!("ACC-099");
    bad["account_name"] = json!("Fail Co");
    bad["website"] = json!("https://fail.example");
    sqlx::query("INSERT INTO demo_source_rows (workspace_id, connection_id, table_name, record_key, data) VALUES ($1,$2,'accounts_model','ACC-099',$3)")
        .bind(ws)
        .bind(info.source_connection_id)
        .bind(&bad)
        .execute(&db.pool)
        .await
        .unwrap();

    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.status, RunStatus::Partial);
    assert_eq!(
        (
            first.rows_read,
            first.rows_inserted,
            first.rows_failed,
            first.rows_skipped
        ),
        (11, 10, 1, 0)
    );
    let logs = logs_for(&db.pool, first.id).await;
    let failed = logs.iter().find(|l| l.record_key == "ACC-099").unwrap();
    assert!(failed
        .error
        .as_ref()
        .unwrap()
        .contains("simulated validation error"));
    assert_eq!(failed.created, None, "a rejected record was not created");
    assert!(!dest_keys(&db.pool, ws, info.destination_connection_id)
        .await
        .contains(&"ACC-099".to_string()));
    let state_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM record_state WHERE workspace_id=$1 AND record_key='ACC-099'",
    )
    .bind(ws)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(state_count, 0, "failed records must not be checkpointed");

    sqlx::query("UPDATE demo_source_rows SET data = jsonb_set(data, '{website}', '\"https://fixed.example\"') WHERE workspace_id=$1 AND connection_id=$2 AND table_name='accounts_model' AND record_key='ACC-099'")
        .bind(ws)
        .bind(info.source_connection_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let second = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        second.status,
        RunStatus::Success,
        "error: {:?}",
        second.error
    );
    assert_eq!(
        (
            second.rows_inserted,
            second.rows_updated,
            second.rows_skipped,
            second.rows_failed
        ),
        (1, 0, 10, 0)
    );
    assert!(dest_keys(&db.pool, ws, info.destination_connection_id)
        .await
        .contains(&"ACC-099".to_string()));
    db.finish().await;
}

#[tokio::test]
async fn insert_sync_never_deletes_records_it_did_not_create() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);

    // A second sync on the same object is insert-only with delete_behavior=delete.
    let sibling = copy_model_and_create_sibling_sync(
        &db.pool,
        ws,
        &info,
        "Insert-only -> Demo CRM",
        "accounts_model",
    )
    .await;
    sqlx::query("UPDATE syncs SET sync_mode = 'insert', delete_behavior = 'delete' WHERE id = $1")
        .bind(sibling)
        .execute(&db.pool)
        .await
        .unwrap();
    let baseline = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(
        baseline.status,
        RunStatus::Success,
        "error: {:?}",
        baseline.error
    );
    assert_eq!(
        (
            baseline.rows_inserted,
            baseline.rows_skipped,
            baseline.rows_deleted
        ),
        (0, 10, 0)
    );
    let adopted: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_membership WHERE sync_id = $1")
            .bind(sibling)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        adopted, 0,
        "insert mode must not adopt foreign records into membership"
    );

    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let growth = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(
        growth.status,
        RunStatus::Success,
        "error: {:?}",
        growth.error
    );
    // Only ACC-011 is new; ACC-010 has no membership in this insert sync and must survive.
    assert_eq!(
        (
            growth.rows_inserted,
            growth.rows_updated,
            growth.rows_deleted,
            growth.rows_skipped,
            growth.rows_failed
        ),
        (1, 0, 0, 9, 0)
    );
    let keys = dest_keys(&db.pool, ws, info.destination_connection_id).await;
    assert!(
        keys.contains(&"ACC-010".to_string()),
        "insert sync deleted a record it did not create"
    );
    assert!(keys.contains(&"ACC-011".to_string()));
    db.finish().await;
}

#[tokio::test]
async fn a_new_model_adopts_membership_so_removals_are_deleted_once() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);

    // The sibling is a separate sync/model definition reading the same modeled table.
    let sibling = copy_model_and_create_sibling_sync(
        &db.pool,
        ws,
        &info,
        "Accounts v2 -> Demo CRM",
        "accounts_model",
    )
    .await;
    let baseline = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(
        baseline.status,
        RunStatus::Success,
        "error: {:?}",
        baseline.error
    );
    assert_eq!(
        (
            baseline.rows_inserted,
            baseline.rows_updated,
            baseline.rows_skipped,
            baseline.rows_failed
        ),
        (0, 0, 10, 0)
    );
    let adopted: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_membership WHERE sync_id = $1")
            .bind(sibling)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        adopted, 10,
        "skipped rows backed by shared state must still be adopted into this sync's membership"
    );

    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    let growth = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(
        growth.status,
        RunStatus::Success,
        "error: {:?}",
        growth.error
    );
    assert_eq!(
        (
            growth.rows_inserted,
            growth.rows_updated,
            growth.rows_deleted,
            growth.rows_skipped,
            growth.rows_failed
        ),
        (1, 2, 1, 7, 0)
    );
    assert!(!dest_keys(&db.pool, ws, info.destination_connection_id)
        .await
        .contains(&"ACC-010".to_string()));

    // The sibling's delete reset shared state and memberships for ACC-010, so the original sync
    // must not attempt a second, failing delete of the same already-removed record.
    let first_after = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        first_after.status,
        RunStatus::Success,
        "error: {:?}",
        first_after.error
    );
    assert_eq!(
        (
            first_after.rows_inserted,
            first_after.rows_updated,
            first_after.rows_deleted,
            first_after.rows_skipped,
            first_after.rows_failed
        ),
        (0, 0, 0, 10, 0)
    );
    assert_eq!(
        dest_keys(&db.pool, ws, info.destination_connection_id)
            .await
            .len(),
        10
    );
    db.finish().await;
}

#[tokio::test]
async fn ignore_removal_keeps_shared_state_for_the_other_sync() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let first = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(first.rows_inserted, 10);
    let sibling = copy_model_and_create_sibling_sync(
        &db.pool,
        ws,
        &info,
        "Accounts v2 -> Demo CRM",
        "accounts_model",
    )
    .await;
    let baseline = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(baseline.rows_skipped, 10);

    demo::advance_demo(&db.pool, &Cipher::new(KEY), ws)
        .await
        .unwrap();
    sqlx::query("UPDATE syncs SET delete_behavior = 'ignore' WHERE id = $1")
        .bind(info.sync_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let ignored_run = execute(&engine, &db.pool, ws, info.sync_id).await;
    assert_eq!(
        ignored_run.status,
        RunStatus::Success,
        "error: {:?}",
        ignored_run.error
    );
    assert_eq!(
        (
            ignored_run.rows_inserted,
            ignored_run.rows_updated,
            ignored_run.rows_deleted,
            ignored_run.rows_skipped,
            ignored_run.rows_failed
        ),
        (1, 2, 0, 8, 0)
    );
    assert!(dest_keys(&db.pool, ws, info.destination_connection_id)
        .await
        .contains(&"ACC-010".to_string()));

    // The ignoring sync forgot ACC-010, but the sibling still tracks it and wants deletes.
    let sibling_run = execute(&engine, &db.pool, ws, sibling).await;
    assert_eq!(
        sibling_run.status,
        RunStatus::Success,
        "error: {:?}",
        sibling_run.error
    );
    assert_eq!(
        (
            sibling_run.rows_inserted,
            sibling_run.rows_updated,
            sibling_run.rows_deleted,
            sibling_run.rows_skipped,
            sibling_run.rows_failed
        ),
        (0, 0, 1, 10, 0)
    );
    assert!(!dest_keys(&db.pool, ws, info.destination_connection_id)
        .await
        .contains(&"ACC-010".to_string()));
    db.finish().await;
}

#[tokio::test]
async fn a_sync_cannot_overlap_itself() {
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let run_id = engine
        .start_run(ws, info.sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    let conflict = engine.start_run(ws, info.sync_id, RunTrigger::Manual).await;
    assert!(matches!(
        conflict,
        Err(ricochet::engine::EngineError::Conflict(_))
    ));
    engine.execute_run(ws, info.sync_id, run_id).await;
    // After completion a new run is allowed.
    let next = engine
        .start_run(ws, info.sync_id, RunTrigger::Manual)
        .await
        .unwrap();
    engine.execute_run(ws, info.sync_id, next).await;
    let status: RunStatus = sqlx::query_scalar("SELECT status FROM sync_runs WHERE id = $1")
        .bind(next)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, RunStatus::Success);
    db.finish().await;
}

#[tokio::test]
async fn scheduler_claims_a_due_sync_once() {
    use chrono::{Duration, Utc};
    let db = TestDb::new().await;
    let (ws, engine, info) = db.setup().await;
    let now = Utc::now();
    sqlx::query("UPDATE syncs SET schedule_cron = '*/5 * * * *', next_run_at = $2 WHERE id = $1")
        .bind(info.sync_id)
        .bind(now - Duration::minutes(1))
        .execute(&db.pool)
        .await
        .unwrap();

    let started = scheduler_tick(&db.pool, &engine, now).await.unwrap();
    assert_eq!(started, 1);
    let again = scheduler_tick(&db.pool, &engine, now).await.unwrap();
    assert_eq!(
        again, 0,
        "next_run_at advanced, so the same tick cannot start it twice"
    );

    // The spawned run runs against this test database; wait for it before dropping the database.
    for _ in 0..100 {
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sync_runs WHERE workspace_id = $1 AND status = 'running'",
        )
        .bind(ws)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        if running == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let run: SyncRun = sqlx::query_as(
        "SELECT * FROM sync_runs WHERE workspace_id = $1 ORDER BY started_at DESC LIMIT 1",
    )
    .bind(ws)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(run.trigger, RunTrigger::Schedule);
    assert_eq!(run.status, RunStatus::Success);
    let next: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT next_run_at FROM syncs WHERE id = $1")
            .bind(info.sync_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(next > now);
    db.finish().await;
}

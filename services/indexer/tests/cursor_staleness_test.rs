//! Integration test: a quiet chain does not make the cursor stale (issue #1961).
//!
//! Requires a live, migrated Postgres and is `#[ignore]`d like the other
//! DB-backed suites in this crate. Run it with:
//!
//! ```bash
//! TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/ancore_test \
//!   cargo test --test cursor_staleness_test -- --ignored
//! ```
//!
//! The same behaviour is covered without a database by the worker, metrics and
//! checkpoint unit tests.

use ancore_indexer::api::metrics::overall_status;
use ancore_indexer::ingest::{
    Checkpoint, CheckpointStore, IngestWorker, MemorySink, PostgresCheckpointStore, VecSource,
    WorkerConfig,
};
use ancore_indexer::metrics::{get_cursor_metrics_for_stream, CURSOR_STALE_THRESHOLD_SECONDS};
use sqlx::PgPool;

const STREAM: &str = "test-quiet-chain";

async fn pool() -> PgPool {
    dotenvy::dotenv().ok();
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/ancore_test".to_string()
    });
    PgPool::connect(&database_url)
        .await
        .expect("Failed to connect to test database")
}

#[tokio::test]
#[ignore]
async fn empty_poll_after_quiet_period_reports_not_stale() {
    let pool = pool().await;
    let store = PostgresCheckpointStore::new(pool.clone());
    store
        .save(&Checkpoint {
            stream: STREAM.into(),
            last_ledger_seq: 5,
        })
        .await
        .unwrap();
    // Simulate no events since the cursor last moved, longer than the threshold.
    sqlx::query(
        "UPDATE ingest_checkpoints SET updated_at = NOW() - make_interval(secs => $2) \
         WHERE stream = $1",
    )
    .bind(STREAM)
    .bind((CURSOR_STALE_THRESHOLD_SECONDS + 100) as f64)
    .execute(&pool)
    .await
    .unwrap();
    let before = get_cursor_metrics_for_stream(&pool, STREAM)
        .await
        .unwrap()
        .unwrap();
    assert!(
        before.is_stale,
        "precondition: cursor looks stale before the poll"
    );

    let config = WorkerConfig {
        stream: STREAM.into(),
        ..WorkerConfig::default()
    };
    let mut worker = IngestWorker::with_checkpoint_store(
        config,
        VecSource::new(vec![]),
        MemorySink::default(),
        store,
    );
    worker.run_once().await.unwrap();

    let after = get_cursor_metrics_for_stream(&pool, STREAM)
        .await
        .unwrap()
        .unwrap();
    assert!(!after.is_stale);
    assert_eq!(after.last_ledger_seq, 5);
    assert_eq!(overall_status(&[after]), "ok");

    sqlx::query("DELETE FROM ingest_checkpoints WHERE stream = $1")
        .bind(STREAM)
        .execute(&pool)
        .await
        .unwrap();
}

use sqlx::{PgPool, query};
use tokio::time::sleep;
use std::{sync::Arc, time::Duration};

use crate::db::queries::claim_pending_jobs;

pub async fn run(pool: Arc<PgPool>) {
    // run every N seconds (loop + tokio::time::sleep)
    // call claim_pending_jobs
    // for each claimed job, NOTIFY on a Postgres channel
    loop {
        sleep(Duration::from_millis(500)).await;
        let jobs = claim_pending_jobs(&pool).await.unwrap_or_default();
        for job in jobs {
            query("SELECT pg_notify('job_channel', $1)")
                .bind(job.id.0.to_string())
                .execute(&*pool)
                .await
                .ok();
        }
    }
}
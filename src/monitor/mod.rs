use sqlx::PgPool;
use std::sync::Arc;

use crate::db::queries;

pub async fn run(pool: Arc<PgPool>) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;

        let failed_jobs = match queries::fail_timed_out_jobs(&pool).await {
            Ok(jobs) => jobs,
            Err(e) => {
                eprintln!("monitor: fail timed-out jobs error: {e}");
                continue;
            }
        };

        for job in failed_jobs {
            if job.retry_count < job.max_retries.get() {
                if let Err(e) = queries::reset_job_for_retry(&pool, &job.id).await {
                    eprintln!("monitor: retry reset error for job {}: {e}", job.id.0);
                }
            } else {
                if let Err(e) = queries::mark_job_permanently_failed(&pool, &job.id).await {
                    eprintln!("monitor: permanent fail error for job {}: {e}", job.id.0);
                }
            }
        }
    }
}

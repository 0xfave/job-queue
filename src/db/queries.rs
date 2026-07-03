use crate::domain::job::{Job, JobId, JobStatus, MaxRetries};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub async fn insert_job(
    pool: &PgPool,
    payload: &serde_json::Value,
    scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
    max_retries: &MaxRetries,
) -> Result<JobId, sqlx::Error> {
    let result = sqlx::query("INSERT INTO jobs (payload, scheduled_at, max_retries) VALUES ($1, $2, $3) RETURNING id")
        .bind(payload)
        .bind(scheduled_at)
        .bind(max_retries.get())
        .fetch_one(pool)
        .await?;
    Ok(JobId(result.get::<Uuid, _>("id")))
}

pub async fn get_job_by_id(pool: &PgPool, job_id: &JobId) -> Result<Option<Job>, sqlx::Error> {
    let result = sqlx::query("SELECT * FROM jobs WHERE id = $1").bind(job_id.0).fetch_optional(pool).await?;
    Ok(result.map(|row| Job {
        id: JobId(row.get::<Uuid, _>("id")),
        payload: row.get::<serde_json::Value, _>("payload"),
        status: row.get::<JobStatus, _>("status"),
        max_retries: MaxRetries(row.get::<i32, _>("max_retries")),
        retry_count: row.get::<i32, _>("retry_count"),
        last_error: row.get::<Option<String>, _>("last_error"),
        scheduled_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("scheduled_at"),
        created_at: row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
        started_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("started_at"),
        completed_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("completed_at"),
        result: row.get::<Option<String>, _>("result"),
        last_heartbeat_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_heartbeat_at"),
    }))
}

// For the scheduler to get all pending jobs and scheduled_at <= NOW()
pub async fn claim_pending_jobs(pool: &PgPool) -> Result<Vec<Job>, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE jobs SET status = 'Running', started_at = NOW(), last_heartbeat_at = NOW() WHERE status = 'Pending' AND (scheduled_at <= NOW() OR scheduled_at IS NULL) RETURNING *",
    )
    .fetch_all(pool)
    .await?;
    Ok(result
        .into_iter()
        .map(|row| Job {
            id: JobId(row.get::<Uuid, _>("id")),
            payload: row.get::<serde_json::Value, _>("payload"),
            status: row.get::<JobStatus, _>("status"),
            max_retries: MaxRetries(row.get::<i32, _>("max_retries")),
            retry_count: row.get::<i32, _>("retry_count"),
            last_error: row.get::<Option<String>, _>("last_error"),
            scheduled_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("scheduled_at"),
            created_at: row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
            started_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("started_at"),
            completed_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("completed_at"),
            result: row.get::<Option<String>, _>("result"),
            last_heartbeat_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_heartbeat_at"),
        })
        .collect())
}

// reset job to Pending for retry
pub async fn reset_job_for_retry(pool: &PgPool, job_id: &JobId) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE jobs SET status = 'Pending', retry_count = retry_count + 1, last_error = NULL, started_at = NULL, last_heartbeat_at = NULL WHERE id = $1",
    )
    .bind(job_id.0)
    .execute(pool)
    .await?;
    Ok(())
}

// mark job as PermanentlyFailed
pub async fn mark_job_permanently_failed(pool: &PgPool, job_id: &JobId) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO dead_letter SELECT * FROM jobs WHERE id = $1").bind(job_id.0).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM jobs WHERE id = $1").bind(job_id.0).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

// atomically claim timed-out jobs and mark them Failed
pub async fn fail_timed_out_jobs(pool: &PgPool) -> Result<Vec<Job>, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE jobs SET status = 'Failed', last_error = 'heartbeat timeout' WHERE status = 'Running' AND last_heartbeat_at < NOW() - INTERVAL '30 seconds' RETURNING *",
    )
    .fetch_all(pool)
    .await?;
    Ok(result
        .into_iter()
        .map(|row| Job {
            id: JobId(row.get::<Uuid, _>("id")),
            payload: row.get::<serde_json::Value, _>("payload"),
            status: row.get::<JobStatus, _>("status"),
            max_retries: MaxRetries(row.get::<i32, _>("max_retries")),
            retry_count: row.get::<i32, _>("retry_count"),
            last_error: row.get::<Option<String>, _>("last_error"),
            scheduled_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("scheduled_at"),
            created_at: row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
            started_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("started_at"),
            completed_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("completed_at"),
            result: row.get::<Option<String>, _>("result"),
            last_heartbeat_at: row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_heartbeat_at"),
        })
        .collect())
}

// complete query to set status = 'Completed', completed_at = NOW()
pub async fn complete_job(pool: &PgPool, job_id: &JobId, result: Option<String>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET status = 'Completed', completed_at = NOW(), result = $2 WHERE id = $1")
        .bind(job_id.0)
        .bind(result)
        .execute(pool)
        .await?;
    Ok(())
}

// touch query to update last_heartbeat_at = NOW()
pub async fn touch_heartbeat(pool: &PgPool, job_id: &JobId) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET last_heartbeat_at = NOW() WHERE id = $1").bind(job_id.0).execute(pool).await?;
    Ok(())
}

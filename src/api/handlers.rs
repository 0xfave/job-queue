use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use sqlx::PgPool;
use std::sync::Arc;

use crate::{
    api::types::{SubmitJobRequest, SubmitJobResponse},
    db::queries::{get_job_by_id, insert_job},
    domain::job::{Job, JobId, MaxRetries},
};

pub async fn submit_job(
    State(pool): State<Arc<PgPool>>,
    Json(body): Json<SubmitJobRequest>,
) -> Result<Json<SubmitJobResponse>, StatusCode> {
    // build the job and submit it to the queue
    let payload = serde_json::json!({ "prompt": body.prompt });

    // determine max_retries
    let max_retries = MaxRetries::try_new(body.max_retries.unwrap_or(3)).map_err(|_| StatusCode::BAD_REQUEST)?;

    // determine scheduled_at
    let scheduled_at = body.scheduled_at.unwrap_or_else(|| chrono::Utc::now());

    // submit the job to the queue
    let job_id = insert_job(&*pool, &payload, Some(scheduled_at), &max_retries)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(SubmitJobResponse { id: job_id }))
}

pub async fn get_job(State(pool): State<Arc<PgPool>>, Path(job_id): Path<JobId>) -> Result<Json<Job>, StatusCode> {
    let job = get_job_by_id(&*pool, &job_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(job))
}

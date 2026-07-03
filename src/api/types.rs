use serde::{Deserialize, Serialize};

use crate::domain::job::JobId;


#[derive(Debug, Clone, Deserialize)]
pub struct SubmitJobRequest {
    pub prompt: String,
    pub scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
    pub max_retries: Option<i32>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SubmitJobResponse {
    pub id: JobId,
}

use axum::http;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DomainError {
    #[error("Max retries cannot exceed 5, got {0}")]
    MaxRetriesExceeded(i32),
}

#[derive(Debug, Error)]
pub enum LlmError {
    #[error("HTTP request failed: {0}")]
    HttpError(#[from] reqwest::Error),

    #[error("Groq API error: {status} - {body}")]
    Api { status: http::StatusCode, body: String },

    #[error("rate limited: {0}")]
    RateLimited(String),

    #[error("unexpected response: {0}")]
    Parse(String),
}

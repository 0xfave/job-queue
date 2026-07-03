
#[derive(Debug, thiserror::Error)]
pub enum DomainError {
    #[error("Max retries cannot exceed 5, got {0}")]
    MaxRetriesExceeded(i32),    
}
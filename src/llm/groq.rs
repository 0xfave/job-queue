use axum::http;
use reqwest::Client;
use serde::{Deserialize, Serialize};

use crate::error::LlmError;

#[derive(Serialize)]
pub struct GroqRequest {
    model: String,
    messages: Vec<Message>,
    stream: bool,
}

#[derive(Serialize)]
pub struct Message {
    role: String,
    content: String,
}

#[derive(Deserialize)]
pub struct GroqResponse {
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
pub struct Choice {
    message: ChoiceMessage,
}

#[derive(Deserialize)]
pub struct ChoiceMessage {
    content: String,
}

pub async fn call_groq(prompt: &str, api_key: &str, model: &str) -> Result<String, LlmError> {
    let client = Client::new();
    let resp = client
        .post("https://api.groq.com/openai/v1/chat/completions")
        .header("Authorization", format!("Bearer {}", api_key))
        .json(&GroqRequest {
            model: model.to_string(),
            messages: vec![Message { role: "user".to_string(), content: prompt.to_string() }],
            stream: false,
        })
        .send()
        .await?;

    let status = resp.status();
    if status == http::StatusCode::TOO_MANY_REQUESTS {
        return Err(LlmError::RateLimited("429 rate limited".to_string()));
    }
    if !status.is_success() {
        let body = resp.text().await?;
        return Err(LlmError::Api { status, body });
    }
    let body: GroqResponse = resp.json().await?;
    let content = body
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| LlmError::Parse("no choices in response".to_string()))?
        .message
        .content;
    Ok(content)
}

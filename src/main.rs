mod scheduler;
mod domain;
mod error;
mod api;
mod worker;
mod monitor;
mod db;

use axum::{Router, routing::{get, post}};
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().expect("failed to load .env file");
    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
    let pool = Arc::new(
        PgPoolOptions::new()
            .connect(&db_url)
            .await
            .expect("failed to connect to database"),
    );
    
    // Background tasks
    tokio::spawn(scheduler::run(pool.clone()));
    tokio::spawn(worker::run_worker(pool.clone()));
    tokio::spawn(monitor::run(pool.clone()));
    
    // start axum server
    let app = Router::new()
        .route("/jobs", post(api::handlers::submit_job))
        .route("/jobs/{id}", get(api::handlers::get_job))
        .with_state(pool);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.expect("failed to bind listener");
    axum::serve(listener, app).await.expect("failed to start server");
}

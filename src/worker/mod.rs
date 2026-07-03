use std::sync::Arc;

use sqlx::{postgres::PgListener, PgPool};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{db::queries, domain::job::JobId, llm::groq::call_groq};

pub async fn run_worker(pool: Arc<PgPool>) {
    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
    let max_concurrency: usize = std::env::var("WORKER_CONCURRENCY").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
    let semaphore = Arc::new(Semaphore::new(max_concurrency));

    let mut listener = match PgListener::connect(&db_url).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("worker: failed to connect listener: {e}");
            return;
        }
    };

    if let Err(e) = listener.listen("job_channel").await {
        eprintln!("worker: failed to listen on job_channel: {e}");
        return;
    }

    loop {
        let notification = match listener.recv().await {
            Ok(n) => n,
            Err(e) => {
                eprintln!("worker: recv error: {e}");
                continue;
            }
        };

        let job_id = match Uuid::parse_str(notification.payload()) {
            Ok(id) => id,
            Err(e) => {
                eprintln!("worker: invalid payload: {e}");
                continue;
            }
        };

        let permit = Arc::clone(&semaphore).acquire_owned().await;
        let permit = match permit {
            Ok(p) => p,
            Err(e) => {
                eprintln!("worker: semaphore error: {e}");
                continue;
            }
        };

        let task_pool = pool.clone();
        tokio::spawn(async move {
            println!("[{}] worker: processing job {job_id}", chrono::Utc::now().format("%H:%M:%S%.3f"));

            // Fetch job to get the prompt
            let job = match queries::get_job_by_id(&task_pool, &JobId(job_id)).await {
                Ok(Some(j)) => j,
                Ok(None) => {
                    eprintln!("worker: job {job_id} not found");
                    drop(permit);
                    return;
                }
                Err(e) => {
                    eprintln!("worker: failed to fetch job {job_id}: {e}");
                    drop(permit);
                    return;
                }
            };

            let prompt = job.payload.get("prompt").and_then(|v| v.as_str()).unwrap_or("");

            let hb_pool = task_pool.clone();
            let hb_id = job_id;
            let hb_handle = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    if queries::touch_heartbeat(&hb_pool, &JobId(hb_id)).await.is_err() {
                        break;
                    }
                }
            });

            // Call Groq API
            let api_key = std::env::var("GROQ_API_KEY").expect("GROQ_API_KEY not set");
            let model = std::env::var("GROQ_MODEL").unwrap_or_else(|_| "llama-3.1-8b-instant".to_string());
            let response = match call_groq(prompt, &api_key, &model).await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("worker: Groq call failed for job {job_id}: {e}");
                    hb_handle.abort();
                    drop(permit);
                    return;
                }
            };

            hb_handle.abort();

            // Complete job with response
            if let Err(e) = queries::complete_job(&task_pool, &JobId(job_id), Some(response)).await {
                eprintln!("worker: failed to complete job {job_id}: {e}");
            }
            println!("[{}] worker: job {job_id} done", chrono::Utc::now().format("%H:%M:%S%.3f"));

            drop(permit);
        });
    }
}

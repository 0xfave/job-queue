use std::sync::Arc;

use sqlx::{PgPool, postgres::PgListener};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{db::queries, domain::job::JobId};

pub async fn run_worker(pool: Arc<PgPool>) {
    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
    let max_concurrency: usize = std::env::var("WORKER_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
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

            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            hb_handle.abort();

            if let Err(e) = queries::complete_job(&task_pool, &JobId(job_id)).await {
                eprintln!("worker: failed to complete job {job_id}: {e}");
            }
            println!("[{}] worker: job {job_id} done", chrono::Utc::now().format("%H:%M:%S%.3f"));

            drop(permit);
        });
    }
}
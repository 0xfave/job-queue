use clap::Parser;
use reqwest::Client;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://localhost:3000")]
    url: String,

    #[arg(long, default_value_t = 10)]
    concurrency: usize,

    #[arg(long, default_value_t = 100)]
    total_jobs: usize,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let client = reqwest::Client::new();
    let jobs_per_worker = args.total_jobs / args.concurrency;
    let start = std::time::Instant::now();
    
    let handles: Vec<_> = (0..args.concurrency)
        .map(|_| {
            let client = client.clone();
            let url = args.url.clone();
            tokio::spawn(async move {
                run_worker(&client, &url, jobs_per_worker).await
            })
        })
        .collect();

    let mut total_success = 0usize;
    let mut total_errors = 0usize;
    let mut all_latencies = Vec::new();
    
    for handle in handles {
        let (success, errors, latencies) = handle.await.unwrap();
        total_success += success;
        total_errors += errors;
        all_latencies.extend(latencies);
    }
    // print summary
    let total = total_success + total_errors;
    let total_time = all_latencies.iter().sum::<f64>();
    let elapsed = start.elapsed().as_secs_f64();
    println!("Total: {} ({} success, {} errors)", total, total_success, total_errors);
    println!("Average latency: {}ms", total_time / total as f64 * 1000.0);
    println!("Throughput: {:.1} jobs/sec", total as f64 / elapsed);
}

async fn run_worker(
    client: &Client,
    url: &str,
    count: usize,
) -> (usize, usize, Vec<f64>) {
    let mut success = 0;
    let mut errors = 0;
    let mut latencies = Vec::new();

    for _ in 0..count {
        let start = std::time::Instant::now();
        let resp = client
            .post(format!("{}/jobs", url))
            .json(&serde_json::json!({"prompt": "benchmark"}))
            .send()
            .await;

        match resp {
            Ok(r) if r.status().is_success() => {
                latencies.push(start.elapsed().as_secs_f64());
                success += 1;
            }
            _ => {
                errors += 1;
            }
        }
    }

    (success, errors, latencies)
}
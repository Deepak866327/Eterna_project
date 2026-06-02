use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use rand::Rng;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use shared::models::{EnqueueRequest, HealthResponse, MMR_MAX, MMR_MIN};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tower_http::trace::TraceLayer;
use tracing::{error, info, warn};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

const REGIONS: &[&str] = &["NA", "EU", "ASIA", "SA", "OCE"];

#[derive(Debug, Clone)]
struct SimConfig {
    listen_addr: SocketAddr,
    gateway_url: String,
    default_players: usize,
    default_concurrency: usize,
    arrival_rate_ms: u64,
}

impl SimConfig {
    fn from_env() -> Self {
        Self {
            listen_addr: std::env::var("SIMULATOR_LISTEN")
                .unwrap_or_else(|_| "0.0.0.0:8085".into())
                .parse()
                .expect("invalid SIMULATOR_LISTEN"),
            gateway_url: std::env::var("GATEWAY_URL")
                .unwrap_or_else(|_| "http://api-gateway:8080".into()),
            default_players: std::env::var("DEFAULT_PLAYERS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2000),
            default_concurrency: std::env::var("DEFAULT_CONCURRENCY")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(200),
            arrival_rate_ms: std::env::var("ARRIVAL_RATE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),
        }
    }
}

// ---------------------------------------------------------------------------
// Simulation state
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct SimStats {
    submitted: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    total_latency_us: AtomicU64,
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct RunSimRequest {
    players: Option<usize>,
    concurrency: Option<usize>,
    arrival_rate_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
struct SimReport {
    players_submitted: u64,
    players_succeeded: u64,
    players_failed: u64,
    duration_secs: f64,
    avg_enqueue_latency_ms: f64,
    throughput_players_per_sec: f64,
}

#[derive(Clone)]
struct AppState {
    config: Arc<SimConfig>,
    http_client: Client,
}

async fn run_simulation_handler(
    State(state): State<AppState>,
    Json(req): Json<RunSimRequest>,
) -> Json<SimReport> {
    let players = req.players.unwrap_or(state.config.default_players);
    let concurrency = req.concurrency.unwrap_or(state.config.default_concurrency);
    let arrival_ms = req.arrival_rate_ms.unwrap_or(state.config.arrival_rate_ms);

    info!(players, concurrency, arrival_ms, "simulation starting");

    let report = run_load_test(
        state.http_client.clone(),
        state.config.gateway_url.clone(),
        players,
        concurrency,
        arrival_ms,
    )
    .await;

    info!(
        players_submitted = report.players_submitted,
        players_succeeded = report.players_succeeded,
        duration_secs = report.duration_secs,
        throughput = report.throughput_players_per_sec,
        "simulation complete"
    );

    Json(report)
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        service: "simulator-service".into(),
    })
}

// ---------------------------------------------------------------------------
// Load test engine
// ---------------------------------------------------------------------------

async fn run_load_test(
    client: Client,
    gateway_url: String,
    total_players: usize,
    concurrency: usize,
    arrival_rate_ms: u64,
) -> SimReport {
    let stats = Arc::new(SimStats::default());
    let sem = Arc::new(Semaphore::new(concurrency));
    let start = Instant::now();

    let mut handles = Vec::with_capacity(total_players);

    for i in 0..total_players {
        let permit = sem.clone().acquire_owned().await.expect("semaphore closed");
        let client = client.clone();
        let url = format!("{}/enqueue", gateway_url);
        let stats = stats.clone();

        let player_req = generate_player(i);

        let handle = tokio::spawn(async move {
            let _permit = permit;
            let t0 = Instant::now();

            match client.post(&url).json(&player_req).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let latency_us = t0.elapsed().as_micros() as u64;
                    stats.succeeded.fetch_add(1, Ordering::Relaxed);
                    stats.total_latency_us.fetch_add(latency_us, Ordering::Relaxed);
                }
                Ok(resp) => {
                    warn!(status = resp.status().as_u16(), player_id = %player_req.player_id, "enqueue rejected");
                    stats.failed.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    error!(error = %e, player_id = %player_req.player_id, "enqueue error");
                    stats.failed.fetch_add(1, Ordering::Relaxed);
                }
            }

            stats.submitted.fetch_add(1, Ordering::Relaxed);
        });

        handles.push(handle);

        if arrival_rate_ms > 0 && i % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(arrival_rate_ms)).await;
        }
    }

    for h in handles {
        let _ = h.await;
    }

    let elapsed = start.elapsed().as_secs_f64();
    let submitted = stats.submitted.load(Ordering::Relaxed);
    let succeeded = stats.succeeded.load(Ordering::Relaxed);
    let failed = stats.failed.load(Ordering::Relaxed);
    let total_lat_us = stats.total_latency_us.load(Ordering::Relaxed);

    let avg_enqueue_latency_ms = if succeeded > 0 {
        (total_lat_us as f64 / succeeded as f64) / 1000.0
    } else {
        0.0
    };

    SimReport {
        players_submitted: submitted,
        players_succeeded: succeeded,
        players_failed: failed,
        duration_secs: elapsed,
        avg_enqueue_latency_ms,
        throughput_players_per_sec: if elapsed > 0.0 {
            submitted as f64 / elapsed
        } else {
            0.0
        },
    }
}

fn generate_player(seed: usize) -> EnqueueRequest {
    let mut rng = rand::thread_rng();

    // Produce a realistic bell-curve MMR distribution centered around 1500.
    // Use a clamped normal approximation: sum of uniforms (CLT).
    let mmr_raw: f64 = (0..12)
        .map(|_| rng.gen::<f64>())
        .sum::<f64>()
        - 6.0; // mean 0, std ~1
    let mmr = ((mmr_raw * 500.0 + 1500.0).round() as i64)
        .clamp(MMR_MIN as i64, MMR_MAX as i64) as u32;

    let region = REGIONS[seed % REGIONS.len()];

    EnqueueRequest {
        player_id: Uuid::new_v4().to_string(),
        mmr,
        region: region.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("simulator_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let config = SimConfig::from_env();
    let addr = config.listen_addr;

    let http_client = Client::builder()
        .timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(concurrency_limit(&config))
        .build()
        .expect("http client build");

    let state = AppState {
        config: Arc::new(config),
        http_client,
    };

    let app = Router::new()
        .route("/simulate", post(run_simulation_handler))
        .route("/health", get(health_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    info!(addr = %addr, "simulator-service starting");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind failed");
    axum::serve(listener, app).await.expect("server error");
}

fn concurrency_limit(config: &SimConfig) -> usize {
    config.default_concurrency.max(64)
}

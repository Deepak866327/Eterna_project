mod balancing;
mod matchmaker;
mod queue;
mod reservation;

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use matchmaker::{MatchmakerConfig, MatchmakerPool};
use queue::RegionalQueue;
use reqwest::Client;
use serde_json::json;
use shared::{
    events::BroadcastEventBus,
    metrics::Metrics,
    models::{validate_enqueue, EnqueueRequest, EnqueueResponse, HealthResponse, Player, ValidationError},
};
use std::{net::SocketAddr, sync::Arc};
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ServiceConfig {
    listen_addr: SocketAddr,
    metrics_service_url: String,
    num_workers: Option<usize>,
    bucket_size: u32,
    event_bus_capacity: usize,
    use_optimal_balance: bool,
}

impl ServiceConfig {
    fn from_env() -> Self {
        Self {
            listen_addr: std::env::var("MATCHMAKING_LISTEN")
                .unwrap_or_else(|_| "0.0.0.0:8082".into())
                .parse()
                .expect("invalid MATCHMAKING_LISTEN"),
            metrics_service_url: std::env::var("METRICS_SERVICE_URL")
                .unwrap_or_else(|_| "http://metrics-service:8084".into()),
            num_workers: std::env::var("NUM_WORKERS")
                .ok()
                .and_then(|v| v.parse().ok()),
            bucket_size: std::env::var("MMR_BUCKET_SIZE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(queue::DEFAULT_BUCKET_SIZE),
            event_bus_capacity: std::env::var("EVENT_BUS_CAPACITY")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(65536),
            use_optimal_balance: std::env::var("USE_OPTIMAL_BALANCE")
                .map(|v| v == "true" || v == "1")
                .unwrap_or(false),
        }
    }
}

// ---------------------------------------------------------------------------
// App state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    queue: Arc<RegionalQueue>,
    event_bus: Arc<BroadcastEventBus>,
    metrics: Arc<Metrics>,
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
enum ServiceError {
    #[error("validation: {0}")]
    Validation(#[from] ValidationError),
}

impl IntoResponse for ServiceError {
    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": self.to_string() })),
        )
            .into_response()
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// Internal endpoint called by player-service when a player joins the queue.
async fn player_queued_handler(
    State(state): State<AppState>,
    Json(req): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, ServiceError> {
    validate_enqueue(&req)?;

    let player = Arc::new(Player::new(req.player_id.clone(), req.mmr, req.region.clone()));
    state.queue.push(player);

    info!(
        player_id = %req.player_id,
        mmr = req.mmr,
        region = %req.region,
        queue_size = state.queue.waiting_count(),
        "player_enqueued_into_matchmaking"
    );

    Ok(Json(EnqueueResponse {
        status: "queued".into(),
        queue_position: None,
    }))
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        service: "matchmaking-service".into(),
    })
}

async fn metrics_handler(
    State(state): State<AppState>,
) -> Json<shared::metrics::MetricsSnapshot> {
    Json(state.metrics.snapshot())
}

async fn queue_stats_handler(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    Json(json!({
        "waiting_players": state.queue.waiting_count(),
        "regions": state.queue.regions(),
    }))
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("matchmaking_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let config = ServiceConfig::from_env();
    let addr = config.listen_addr;

    let metrics = Metrics::new();
    let queue = RegionalQueue::new(config.bucket_size);
    let event_bus = Arc::new(BroadcastEventBus::new(config.event_bus_capacity));

    let mm_config = MatchmakerConfig {
        num_workers: config.num_workers.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
        }),
        idle_sleep_ms: 20,
        use_optimal_balance: config.use_optimal_balance,
    };

    let num_workers = mm_config.num_workers;

    let pool = Arc::new(MatchmakerPool::new(
        queue.clone(),
        event_bus.clone(),
        metrics.clone(),
        mm_config,
    ));
    pool.clone().spawn();

    // Metrics push loop: publish snapshots to metrics-service.
    {
        let metrics_clone = metrics.clone();
        let metrics_url = config.metrics_service_url.clone();
        tokio::spawn(async move {
            metrics_push_loop(metrics_clone, metrics_url).await;
        });
    }

    let state = AppState {
        queue,
        event_bus,
        metrics,
    };

    let app = Router::new()
        .route("/internal/player-queued", post(player_queued_handler))
        .route("/health", get(health_handler))
        .route("/internal/metrics", get(metrics_handler))
        .route("/internal/queue-stats", get(queue_stats_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    info!(addr = %addr, workers = num_workers, "matchmaking-service starting");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind failed");
    axum::serve(listener, app).await.expect("server error");
}

async fn metrics_push_loop(metrics: Arc<Metrics>, base_url: String) {
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .expect("http client");
    let url = format!("{}/internal/push-metrics", base_url);
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));

    loop {
        interval.tick().await;
        let snapshot = metrics.snapshot();
        if let Err(e) = client.post(&url).json(&snapshot).send().await {
            warn!(error = %e, "metrics push failed");
        }
    }
}

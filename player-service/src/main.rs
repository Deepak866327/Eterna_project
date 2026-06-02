use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use dashmap::DashMap;
use serde_json::json;
use shared::{
    events::{BroadcastEventBus, EventPublisher, GameEvent},
    metrics::Metrics,
    models::{
        validate_enqueue, EnqueueRequest, EnqueueResponse, HealthResponse, Player,
        PlayerState, ValidationError,
    },
};
use std::{net::SocketAddr, sync::Arc};
use tower_http::trace::TraceLayer;
use tracing::{info, instrument, warn};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ServiceConfig {
    listen_addr: SocketAddr,
    matchmaking_service_url: String,
    event_bus_capacity: usize,
}

impl ServiceConfig {
    fn from_env() -> Self {
        Self {
            listen_addr: std::env::var("PLAYER_SERVICE_LISTEN")
                .unwrap_or_else(|_| "0.0.0.0:8081".into())
                .parse()
                .expect("invalid PLAYER_SERVICE_LISTEN"),
            matchmaking_service_url: std::env::var("MATCHMAKING_SERVICE_URL")
                .unwrap_or_else(|_| "http://matchmaking-service:8082".into()),
            event_bus_capacity: std::env::var("EVENT_BUS_CAPACITY")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(65536),
        }
    }
}

// ---------------------------------------------------------------------------
// Player store
// ---------------------------------------------------------------------------

/// Thread-safe player registry.
///
/// `DashMap` provides shard-level locking (default 64 shards) – far more
/// scalable than a `Mutex<HashMap>` because concurrent reads and writes to
/// different shards proceed without any contention.
pub struct PlayerStore {
    players: DashMap<String, Arc<Player>>,
    metrics: Arc<Metrics>,
}

impl PlayerStore {
    pub fn new(metrics: Arc<Metrics>) -> Arc<Self> {
        Arc::new(Self {
            players: DashMap::with_capacity_and_shard_amount(65536, 64),
            metrics,
        })
    }

    pub fn insert(&self, player: Arc<Player>) {
        self.metrics.record_queued();
        self.players.insert(player.player_id.clone(), player);
    }

    pub fn get(&self, player_id: &str) -> Option<Arc<Player>> {
        self.players.get(player_id).map(|r| r.clone())
    }

    /// Remove all players whose state is `Matched`.
    /// Called periodically to reclaim memory.
    pub fn gc_matched(&self) {
        self.players.retain(|_, p| {
            p.current_state() != PlayerState::Matched
        });
    }

    pub fn queue_size(&self) -> usize {
        self.players
            .iter()
            .filter(|r| r.current_state() == PlayerState::Waiting)
            .count()
    }

    pub fn len(&self) -> usize {
        self.players.len()
    }
}

// ---------------------------------------------------------------------------
// App state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    store: Arc<PlayerStore>,
    event_bus: Arc<BroadcastEventBus>,
    metrics: Arc<Metrics>,
    config: Arc<ServiceConfig>,
    http_client: reqwest::Client,
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
enum ServiceError {
    #[error("validation: {0}")]
    Validation(#[from] ValidationError),
    #[error("player already queued")]
    AlreadyQueued,
}

impl IntoResponse for ServiceError {
    fn into_response(self) -> Response {
        let (code, msg) = match &self {
            ServiceError::Validation(e) => (StatusCode::BAD_REQUEST, e.to_string()),
            ServiceError::AlreadyQueued => {
                (StatusCode::CONFLICT, "player already in queue".into())
            }
        };
        (code, Json(json!({ "error": msg }))).into_response()
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

#[instrument(skip(state), fields(player_id = %req.player_id, mmr = req.mmr))]
async fn enqueue_handler(
    State(state): State<AppState>,
    Json(req): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, ServiceError> {
    validate_enqueue(&req)?;

    // Reject if player is already in a non-Matched state.
    if let Some(existing) = state.store.get(&req.player_id) {
        if existing.current_state() != PlayerState::Matched {
            return Err(ServiceError::AlreadyQueued);
        }
    }

    let player = Arc::new(Player::new(
        req.player_id.clone(),
        req.mmr,
        req.region.clone(),
    ));

    state.store.insert(player);

    let event = GameEvent::player_queued(req.player_id.clone(), req.mmr, req.region.clone());
    if let Err(e) = state.event_bus.publish(event).await {
        warn!(error = %e, "failed to publish PlayerQueued event");
    }

    info!(
        player_id = %req.player_id,
        mmr = req.mmr,
        region = %req.region,
        queue_size = state.store.queue_size(),
        "player_queued"
    );

    // Notify matchmaking service of new player (fire-and-forget).
    let client = state.http_client.clone();
    let mm_url = state.config.matchmaking_service_url.clone();
    let req_clone = req.clone();
    tokio::spawn(async move {
        let url = format!("{}/internal/player-queued", mm_url);
        if let Err(e) = client.post(&url).json(&req_clone).send().await {
            warn!(error = %e, "failed to notify matchmaking service");
        }
    });

    Ok(Json(EnqueueResponse {
        status: "queued".into(),
        queue_position: None,
    }))
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        service: "player-service".into(),
    })
}

async fn internal_metrics_handler(
    State(state): State<AppState>,
) -> Json<shared::metrics::MetricsSnapshot> {
    Json(state.metrics.snapshot())
}

// ---------------------------------------------------------------------------
// Background GC task
// ---------------------------------------------------------------------------

async fn gc_loop(store: Arc<PlayerStore>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
    loop {
        interval.tick().await;
        store.gc_matched();
        info!(total_players = store.len(), "gc_matched completed");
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
                .add_directive("player_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let config = ServiceConfig::from_env();
    let addr = config.listen_addr;
    let metrics = Metrics::new();
    let store = PlayerStore::new(metrics.clone());
    let event_bus = Arc::new(BroadcastEventBus::new(config.event_bus_capacity));

    let http_client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(2000))
        .pool_max_idle_per_host(32)
        .build()
        .expect("http client build failed");

    let state = AppState {
        store: store.clone(),
        event_bus,
        metrics,
        config: Arc::new(config),
        http_client,
    };

    tokio::spawn(gc_loop(store));

    let app = Router::new()
        .route("/players/enqueue", post(enqueue_handler))
        .route("/health", get(health_handler))
        .route("/internal/metrics", get(internal_metrics_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    info!(addr = %addr, "player-service starting");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind failed");
    axum::serve(listener, app).await.expect("server error");
}

use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use shared::metrics::MetricsSnapshot;
use shared::models::HealthResponse;
use std::{net::SocketAddr, sync::Arc};
use tower_http::trace::TraceLayer;
use tracing::info;

// ---------------------------------------------------------------------------
// Aggregated metrics store
// ---------------------------------------------------------------------------

/// Aggregated view of metrics pushed by matchmaking-service and others.
/// Uses `RwLock` (parking_lot) for fast concurrent reads.
#[derive(Debug, Default)]
struct MetricsStore {
    latest: RwLock<Option<AggregatedMetrics>>,
    history: RwLock<Vec<TimestampedSnapshot>>,
}

#[derive(Debug, Clone, Serialize)]
struct AggregatedMetrics {
    received_at: DateTime<Utc>,
    matchmaking: MetricsSnapshot,
}

#[derive(Debug, Clone, Serialize)]
struct TimestampedSnapshot {
    ts: DateTime<Utc>,
    snapshot: MetricsSnapshot,
}

impl MetricsStore {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn push(&self, snapshot: MetricsSnapshot) {
        let now = Utc::now();
        {
            let mut w = self.latest.write();
            *w = Some(AggregatedMetrics {
                received_at: now,
                matchmaking: snapshot.clone(),
            });
        }
        {
            let mut h = self.history.write();
            h.push(TimestampedSnapshot {
                ts: now,
                snapshot,
            });
            // Keep last 1000 snapshots.
            if h.len() > 1000 {
                let drain_to = h.len() - 1000;
                h.drain(0..drain_to);
            }
        }
    }

    fn latest(&self) -> Option<AggregatedMetrics> {
        self.latest.read().clone()
    }

    fn history_since(&self, limit: usize) -> Vec<TimestampedSnapshot> {
        let h = self.history.read();
        let start = h.len().saturating_sub(limit);
        h[start..].to_vec()
    }
}

// ---------------------------------------------------------------------------
// App state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    store: Arc<MetricsStore>,
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn get_metrics_handler(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    match state.store.latest() {
        Some(m) => Json(serde_json::to_value(m).unwrap_or_default()),
        None => Json(serde_json::json!({ "status": "no data yet" })),
    }
}

async fn push_metrics_handler(
    State(state): State<AppState>,
    Json(snapshot): Json<MetricsSnapshot>,
) -> Json<serde_json::Value> {
    state.store.push(snapshot);
    Json(serde_json::json!({ "status": "ok" }))
}

async fn history_handler(
    State(state): State<AppState>,
) -> Json<Vec<TimestampedSnapshot>> {
    Json(state.store.history_since(100))
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        service: "metrics-service".into(),
    })
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("metrics_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let addr: SocketAddr = std::env::var("METRICS_SERVICE_LISTEN")
        .unwrap_or_else(|_| "0.0.0.0:8084".into())
        .parse()
        .expect("invalid METRICS_SERVICE_LISTEN");

    let state = AppState {
        store: MetricsStore::new(),
    };

    let app = Router::new()
        .route("/metrics", get(get_metrics_handler))
        .route("/internal/push-metrics", post(push_metrics_handler))
        .route("/internal/history", get(history_handler))
        .route("/health", get(health_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    info!(addr = %addr, "metrics-service starting");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind failed");
    axum::serve(listener, app).await.expect("server error");
}

use axum::{
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use reqwest::Client;
use serde_json::json;
use shared::models::{
    validate_enqueue, EnqueueRequest, EnqueueResponse, HealthResponse, ValidationError,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{error, info, instrument, warn};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct GatewayConfig {
    listen_addr: SocketAddr,
    player_service_url: String,
    metrics_service_url: String,
    request_timeout_ms: u64,
}

impl GatewayConfig {
    fn from_env() -> Self {
        Self {
            listen_addr: std::env::var("GATEWAY_LISTEN")
                .unwrap_or_else(|_| "0.0.0.0:8080".into())
                .parse()
                .expect("invalid GATEWAY_LISTEN"),
            player_service_url: std::env::var("PLAYER_SERVICE_URL")
                .unwrap_or_else(|_| "http://player-service:8081".into()),
            metrics_service_url: std::env::var("METRICS_SERVICE_URL")
                .unwrap_or_else(|_| "http://metrics-service:8084".into()),
            request_timeout_ms: std::env::var("REQUEST_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5000),
        }
    }
}

// ---------------------------------------------------------------------------
// Application state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    config: Arc<GatewayConfig>,
    http_client: Client,
}

impl AppState {
    fn new(config: GatewayConfig) -> Self {
        let http_client = Client::builder()
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .pool_max_idle_per_host(64)
            .build()
            .expect("failed to build HTTP client");
        Self {
            config: Arc::new(config),
            http_client,
        }
    }
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
enum GatewayError {
    #[error("validation failed: {0}")]
    Validation(#[from] ValidationError),
    #[error("upstream player-service unavailable: {0}")]
    Upstream(#[from] reqwest::Error),
    #[error("upstream returned error status {status}: {body}")]
    UpstreamStatus { status: u16, body: String },
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let (code, message) = match &self {
            GatewayError::Validation(e) => (StatusCode::BAD_REQUEST, e.to_string()),
            GatewayError::Upstream(e) => {
                error!(error = %e, "upstream call failed");
                (StatusCode::BAD_GATEWAY, "upstream unavailable".into())
            }
            GatewayError::UpstreamStatus { status, body } => {
                warn!(status, body, "upstream returned non-2xx");
                (
                    StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY),
                    body.clone(),
                )
            }
        };
        (code, Json(json!({ "error": message }))).into_response()
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

#[instrument(skip(state), fields(player_id = %req.player_id, mmr = req.mmr, region = %req.region))]
async fn enqueue_handler(
    State(state): State<AppState>,
    Json(req): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, GatewayError> {
    validate_enqueue(&req)?;

    info!("forwarding enqueue request");

    let url = format!("{}/players/enqueue", state.config.player_service_url);
    let resp = state.http_client.post(&url).json(&req).send().await?;

    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        return Err(GatewayError::UpstreamStatus { status, body });
    }

    let enqueue_resp: EnqueueResponse = resp.json().await?;
    Ok(Json(enqueue_resp))
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        service: "api-gateway".into(),
    })
}

async fn metrics_proxy_handler(State(state): State<AppState>) -> Result<Response, GatewayError> {
    let url = format!("{}/metrics", state.config.metrics_service_url);
    let resp = state.http_client.get(&url).send().await?;

    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        return Err(GatewayError::UpstreamStatus { status, body });
    }

    let body = resp.text().await?;
    Ok((StatusCode::OK, [("content-type", "application/json")], body).into_response())
}

// ---------------------------------------------------------------------------
// Logging middleware — Axum 0.7: Next is not generic
// ---------------------------------------------------------------------------

async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let resp = next.run(req).await;
    let status = resp.status();
    info!(method = %method, uri = %uri, status = status.as_u16(), "request completed");
    resp
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("api_gateway=info".parse().unwrap()),
        )
        .json()
        .init();

    let config = GatewayConfig::from_env();
    let addr = config.listen_addr;
    let state = AppState::new(config);

    let app = Router::new()
        .route("/enqueue", post(enqueue_handler))
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_proxy_handler))
        .layer(middleware::from_fn(log_request))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state);

    info!(addr = %addr, "api-gateway starting");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind");
    axum::serve(listener, app).await.expect("server error");
}

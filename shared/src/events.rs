use crate::models::{Match, PlayerSnapshot};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

/// All domain events published on the internal event bus.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum GameEvent {
    PlayerQueued(PlayerQueuedEvent),
    MatchCreated(MatchCreatedEvent),
    PlayerMatched(PlayerMatchedEvent),
    ReservationFailed(ReservationFailedEvent),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerQueuedEvent {
    pub event_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub player_id: String,
    pub mmr: u32,
    pub region: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchCreatedEvent {
    pub event_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub match_id: Uuid,
    pub region: String,
    pub avg_team_a_mmr: f64,
    pub avg_team_b_mmr: f64,
    pub mmr_difference: f64,
    pub team_a: Vec<PlayerSnapshot>,
    pub team_b: Vec<PlayerSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerMatchedEvent {
    pub event_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub player_id: String,
    pub match_id: Uuid,
    pub team: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReservationFailedEvent {
    pub event_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub worker_id: usize,
    pub conflicting_player_id: String,
}

impl GameEvent {
    pub fn player_queued(player_id: String, mmr: u32, region: String) -> Self {
        Self::PlayerQueued(PlayerQueuedEvent {
            event_id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            player_id,
            mmr,
            region,
        })
    }

    pub fn match_created(m: &Match) -> Self {
        Self::MatchCreated(MatchCreatedEvent {
            event_id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            match_id: m.match_id,
            region: m.region.clone(),
            avg_team_a_mmr: m.avg_team_a_mmr,
            avg_team_b_mmr: m.avg_team_b_mmr,
            mmr_difference: m.mmr_difference,
            team_a: m.team_a.clone(),
            team_b: m.team_b.clone(),
        })
    }

    pub fn player_matched(player_id: String, match_id: Uuid, team: &str) -> Self {
        Self::PlayerMatched(PlayerMatchedEvent {
            event_id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            player_id,
            match_id,
            team: team.to_string(),
        })
    }

    pub fn reservation_failed(worker_id: usize, conflicting_player_id: String) -> Self {
        Self::ReservationFailed(ReservationFailedEvent {
            event_id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            worker_id,
            conflicting_player_id,
        })
    }
}

/// Trait abstraction over event publishing.
/// Designed so a Kafka producer can drop in later by implementing this trait.
#[async_trait]
pub trait EventPublisher: Send + Sync {
    async fn publish(&self, event: GameEvent) -> Result<(), EventBusError>;
}

/// Trait abstraction over event consumption.
#[async_trait]
pub trait EventConsumer: Send + Sync {
    async fn subscribe(&self) -> broadcast::Receiver<GameEvent>;
}

#[derive(Debug, thiserror::Error)]
pub enum EventBusError {
    #[error("channel closed")]
    ChannelClosed,
    #[error("publish error: {0}")]
    PublishError(String),
}

/// In-process event bus backed by a Tokio broadcast channel.
/// The broadcast channel is the seam where Kafka would be inserted:
/// replace `BroadcastEventBus` with a `KafkaEventBus` that implements
/// the same traits without changing any consumer code.
#[derive(Clone)]
pub struct BroadcastEventBus {
    sender: broadcast::Sender<GameEvent>,
}

impl BroadcastEventBus {
    /// `capacity` controls the number of unread events before oldest are dropped.
    /// For production under high load use 16384+.
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self { sender }
    }

    pub fn subscribe_raw(&self) -> broadcast::Receiver<GameEvent> {
        self.sender.subscribe()
    }
}

#[async_trait]
impl EventPublisher for BroadcastEventBus {
    async fn publish(&self, event: GameEvent) -> Result<(), EventBusError> {
        // send() only errors when there are no receivers; that is not fatal.
        let _ = self.sender.send(event);
        Ok(())
    }
}

#[async_trait]
impl EventConsumer for BroadcastEventBus {
    async fn subscribe(&self) -> broadcast::Receiver<GameEvent> {
        self.sender.subscribe()
    }
}

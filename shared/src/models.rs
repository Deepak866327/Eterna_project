use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use uuid::Uuid;

/// MMR valid range
pub const MMR_MIN: u32 = 0;
pub const MMR_MAX: u32 = 5000;

/// Players per match (5v5)
pub const PLAYERS_PER_MATCH: usize = 10;

/// Initial MMR window (±50)
pub const BASE_MMR_WINDOW: u32 = 50;

/// Window expansion per interval
pub const MMR_WINDOW_STEP: u32 = 50;

/// Expansion interval in seconds
pub const RELAXATION_INTERVAL_SECS: u64 = 10;

/// Player reservation state machine.
///
/// Transitions:
///   Waiting(0) -> Reserved(1): atomic compare_exchange by a worker
///   Reserved(1) -> Matched(2): on successful match formation
///   Reserved(1) -> Waiting(0): on rollback after failed group reservation
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayerState {
    Waiting = 0,
    Reserved = 1,
    Matched = 2,
}

impl PlayerState {
    #[inline]
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

impl TryFrom<u8> for PlayerState {
    type Error = u8;
    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::Waiting),
            1 => Ok(Self::Reserved),
            2 => Ok(Self::Matched),
            other => Err(other),
        }
    }
}

/// Wire format for enqueueing a player from the API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueRequest {
    pub player_id: String,
    pub mmr: u32,
    pub region: String,
}

/// Response returned to the caller after successful enqueue.
#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueResponse {
    pub status: String,
    pub queue_position: Option<u64>,
}

/// Core in-memory player representation.
///
/// `state` is an `AtomicU8` so workers can atomically claim players
/// without holding a mutex across the entire candidate-selection pass.
#[derive(Debug)]
pub struct Player {
    pub player_id: String,
    pub mmr: u32,
    pub region: String,
    /// Wall-clock enqueue time used for constraint relaxation.
    pub enqueued_at: DateTime<Utc>,
    /// Atomic reservation state – see [`PlayerState`].
    pub state: AtomicU8,
}

impl Player {
    pub fn new(player_id: String, mmr: u32, region: String) -> Self {
        Self {
            player_id,
            mmr,
            region,
            enqueued_at: Utc::now(),
            state: AtomicU8::new(PlayerState::Waiting.as_u8()),
        }
    }

    /// Compute how many seconds this player has been waiting.
    pub fn wait_seconds(&self) -> u64 {
        let elapsed = Utc::now() - self.enqueued_at;
        elapsed.num_seconds().max(0) as u64
    }

    /// Compute the current allowed MMR delta for this player based on wait time.
    ///
    /// Formula: 50 + (wait_seconds / 10) * 50
    pub fn allowed_mmr_delta(&self) -> u32 {
        let intervals = self.wait_seconds() / RELAXATION_INTERVAL_SECS;
        BASE_MMR_WINDOW + (intervals as u32 * MMR_WINDOW_STEP)
    }

    /// Try to atomically transition Waiting -> Reserved.
    /// Returns true if this call won the reservation.
    #[inline]
    pub fn try_reserve(&self) -> bool {
        self.state
            .compare_exchange(
                PlayerState::Waiting.as_u8(),
                PlayerState::Reserved.as_u8(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Release a reservation back to Waiting (rollback path).
    #[inline]
    pub fn release_reservation(&self) {
        self.state
            .store(PlayerState::Waiting.as_u8(), Ordering::Release);
    }

    /// Finalize: transition Reserved -> Matched.
    /// Panics in debug if state was not Reserved (indicates a logic bug).
    #[inline]
    pub fn finalize(&self) {
        debug_assert_eq!(
            self.state.load(Ordering::Acquire),
            PlayerState::Reserved.as_u8(),
            "finalize() called on player not in Reserved state"
        );
        self.state
            .store(PlayerState::Matched.as_u8(), Ordering::Release);
    }

    /// Current state (relaxed load – used for logging only).
    pub fn current_state(&self) -> PlayerState {
        PlayerState::try_from(self.state.load(Ordering::Relaxed))
            .unwrap_or(PlayerState::Waiting)
    }
}

/// Serializable snapshot of a player used in match records and events.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerSnapshot {
    pub player_id: String,
    pub mmr: u32,
    pub region: String,
    pub wait_ms: u64,
}

impl PlayerSnapshot {
    pub fn from_player(p: &Arc<Player>) -> Self {
        let wait_ms = (Utc::now() - p.enqueued_at)
            .num_milliseconds()
            .max(0) as u64;
        Self {
            player_id: p.player_id.clone(),
            mmr: p.mmr,
            region: p.region.clone(),
            wait_ms,
        }
    }
}

/// A completed match with balanced teams.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Match {
    pub match_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub region: String,
    pub team_a: Vec<PlayerSnapshot>,
    pub team_b: Vec<PlayerSnapshot>,
    pub avg_team_a_mmr: f64,
    pub avg_team_b_mmr: f64,
    pub mmr_difference: f64,
}

impl Match {
    pub fn new(
        region: String,
        team_a: Vec<PlayerSnapshot>,
        team_b: Vec<PlayerSnapshot>,
    ) -> Self {
        let avg_a = team_a.iter().map(|p| p.mmr as f64).sum::<f64>() / team_a.len() as f64;
        let avg_b = team_b.iter().map(|p| p.mmr as f64).sum::<f64>() / team_b.len() as f64;
        Self {
            match_id: Uuid::new_v4(),
            created_at: Utc::now(),
            region,
            avg_team_a_mmr: avg_a,
            avg_team_b_mmr: avg_b,
            mmr_difference: (avg_a - avg_b).abs(),
            team_a,
            team_b,
        }
    }
}

/// HTTP health response.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ValidationError {
    #[error("MMR {0} is out of valid range [0, 5000]")]
    MmrOutOfRange(u32),
    #[error("player_id must not be empty")]
    EmptyPlayerId,
    #[error("region must not be empty")]
    EmptyRegion,
}

pub fn validate_enqueue(req: &EnqueueRequest) -> Result<(), ValidationError> {
    if req.player_id.trim().is_empty() {
        return Err(ValidationError::EmptyPlayerId);
    }
    if req.region.trim().is_empty() {
        return Err(ValidationError::EmptyRegion);
    }
    if req.mmr > MMR_MAX {
        return Err(ValidationError::MmrOutOfRange(req.mmr));
    }
    Ok(())
}

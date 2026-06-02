use shared::models::{Player, PLAYERS_PER_MATCH};
use std::sync::Arc;
use tracing::{debug, warn};

/// Result of an atomic group reservation attempt.
pub enum ReservationResult {
    /// All 10 players successfully claimed.
    Success(Vec<Arc<Player>>),
    /// At least one player was claimed by another worker.
    /// All previously claimed players in this attempt have been released.
    Failed { conflicting_player_id: String },
}

/// Attempt to atomically reserve exactly `PLAYERS_PER_MATCH` players.
///
/// ## Race-condition handling
///
/// Multiple worker tasks scan the queue concurrently. Each worker calls
/// `try_reserve_group` on its chosen candidate list. The key invariant is:
///
///   "A player transitions Waiting→Reserved only once."
///
/// We use `AtomicU8::compare_exchange(Waiting, Reserved)` on each player.
/// If any CAS fails (another worker won that player), we roll back ALL
/// already-reserved players in this batch back to Waiting, then return
/// `Failed`. The caller retries with a fresh candidate set.
///
/// This is the "lock-free optimistic reservation" pattern – it is correct
/// because:
///   1. CAS is atomic.
///   2. Rollback restores Waiting so other workers can pick up the player.
///   3. A player in state Matched is never reset; it is GC'd from the queue.
///
/// Worst-case: O(10) CAS operations per match attempt. In practice contention
/// is low because workers operate on different MMR windows.
pub fn try_reserve_group(candidates: Vec<Arc<Player>>) -> ReservationResult {
    debug_assert!(
        candidates.len() >= PLAYERS_PER_MATCH,
        "caller must provide at least PLAYERS_PER_MATCH candidates"
    );

    let mut reserved: Vec<Arc<Player>> = Vec::with_capacity(PLAYERS_PER_MATCH);

    for player in candidates.iter().take(PLAYERS_PER_MATCH) {
        if player.try_reserve() {
            reserved.push(player.clone());
        } else {
            // Another worker won this player. Roll back and report failure.
            let conflict_id = player.player_id.clone();
            for r in &reserved {
                r.release_reservation();
            }
            debug!(
                conflicting_player = %conflict_id,
                rolled_back = reserved.len(),
                "reservation rollback"
            );
            return ReservationResult::Failed {
                conflicting_player_id: conflict_id,
            };
        }
    }

    if reserved.len() == PLAYERS_PER_MATCH {
        ReservationResult::Success(reserved)
    } else {
        // Insufficient candidates even after pre-filtering – release and bail.
        for r in &reserved {
            r.release_reservation();
        }
        warn!("reservation bailed: insufficient candidates after CAS");
        ReservationResult::Failed {
            conflicting_player_id: String::new(),
        }
    }
}

/// After a successful match is formed, finalize all player states.
/// Transitions: Reserved → Matched.
pub fn finalize_group(players: &[Arc<Player>]) {
    for p in players {
        p.finalize();
    }
}

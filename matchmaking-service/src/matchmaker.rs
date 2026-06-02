use crate::{
    balancing::balance_teams,
    queue::RegionalQueue,
    reservation::{finalize_group, try_reserve_group, ReservationResult},
};
use shared::{
    events::{BroadcastEventBus, EventPublisher, GameEvent},
    metrics::Metrics,
    models::{Match, Player, PLAYERS_PER_MATCH},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// Maximum reservation retries before a worker skips a region on this cycle.
const MAX_RETRIES: usize = 5;

/// How long a worker sleeps when the queue is empty or below threshold.
const IDLE_SLEEP_MS: u64 = 20;

/// Configuration for a matchmaking worker pool.
pub struct MatchmakerConfig {
    pub num_workers: usize,
    pub idle_sleep_ms: u64,
    pub use_optimal_balance: bool,
}

impl Default for MatchmakerConfig {
    fn default() -> Self {
        let parallelism = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            num_workers: parallelism,
            idle_sleep_ms: IDLE_SLEEP_MS,
            use_optimal_balance: false,
        }
    }
}

/// Sender side used by the REST endpoint to push newly queued players into
/// a worker's local fanout queue without touching the shared regional queue.
pub type PlayerNotifySender = mpsc::Sender<Arc<Player>>;

/// Owns and drives the worker pool.
pub struct MatchmakerPool {
    queue: Arc<RegionalQueue>,
    event_bus: Arc<BroadcastEventBus>,
    metrics: Arc<Metrics>,
    config: MatchmakerConfig,
}

impl MatchmakerPool {
    pub fn new(
        queue: Arc<RegionalQueue>,
        event_bus: Arc<BroadcastEventBus>,
        metrics: Arc<Metrics>,
        config: MatchmakerConfig,
    ) -> Self {
        Self {
            queue,
            event_bus,
            metrics,
            config,
        }
    }

    /// Spawn `num_workers` concurrent Tokio tasks.
    pub fn spawn(self: Arc<Self>) {
        for worker_id in 0..self.config.num_workers {
            let pool = self.clone();
            tokio::spawn(async move {
                pool.run_worker(worker_id).await;
            });
        }
        info!(workers = self.config.num_workers, "matchmaker pool started");
    }

    /// Worker loop: scan the queue, attempt to form matches, sleep when idle.
    async fn run_worker(&self, worker_id: usize) {
        let idle_sleep = Duration::from_millis(self.config.idle_sleep_ms);

        loop {
            self.metrics.record_cycle();

            let regions = self.queue.regions();
            let mut matched_any = false;

            for region in &regions {
                if let Some(m) = self.try_form_match(worker_id, region).await {
                    matched_any = true;
                    self.emit_match_events(&m).await;
                    self.queue.gc_matched();
                }
            }

            if !matched_any {
                tokio::time::sleep(idle_sleep).await;
            }
        }
    }

    /// Attempt to collect 10 candidates from a region and form a match.
    /// Returns `Some(Match)` on success, `None` if the queue is too thin or
    /// retries are exhausted.
    async fn try_form_match(&self, worker_id: usize, region: &str) -> Option<Match> {
        // Use the player who has waited the longest as the MMR pivot so that
        // long-waiting players always make progress. We pick any waiting player
        // from the region to anchor the MMR window, then relax based on their
        // wait time. In production we'd maintain a min-heap by enqueue_time.
        let all_waiting = self.queue.candidates(region, 2500, 2500, PLAYERS_PER_MATCH * 20);
        if all_waiting.len() < PLAYERS_PER_MATCH {
            return None;
        }

        // Find the oldest waiting player to use as the pivot.
        let pivot = all_waiting
            .iter()
            .min_by_key(|p| p.enqueued_at)?
            .clone();

        let delta = pivot.allowed_mmr_delta();

        let candidates = self.queue.candidates(region, pivot.mmr, delta, PLAYERS_PER_MATCH * 4);
        if candidates.len() < PLAYERS_PER_MATCH {
            debug!(
                worker_id,
                region,
                pivot_mmr = pivot.mmr,
                delta,
                candidate_count = candidates.len(),
                "insufficient candidates"
            );
            return None;
        }

        // Sort by proximity to pivot MMR so we pick the tightest group first.
        let mut sorted = candidates;
        sorted.sort_unstable_by_key(|p| {
            (p.mmr as i64 - pivot.mmr as i64).unsigned_abs()
        });

        for attempt in 0..MAX_RETRIES {
            match try_reserve_group(sorted.clone()) {
                ReservationResult::Success(reserved) => {
                    debug!(
                        worker_id,
                        region,
                        attempt,
                        "reservation succeeded"
                    );

                    // Balance teams from the reserved group.
                    let balanced = balance_teams(reserved.clone());
                    finalize_group(&reserved);

                    let m = Match::new(
                        region.to_string(),
                        balanced.team_a,
                        balanced.team_b,
                    );

                    info!(
                        worker_id,
                        match_id = %m.match_id,
                        region = %m.region,
                        avg_a = m.avg_team_a_mmr,
                        avg_b = m.avg_team_b_mmr,
                        diff = m.mmr_difference,
                        "match_created"
                    );

                    self.metrics.record_match_created();
                    for p in &m.team_a {
                        self.metrics.record_matched(p.wait_ms);
                    }
                    for p in &m.team_b {
                        self.metrics.record_matched(p.wait_ms);
                    }

                    return Some(m);
                }
                ReservationResult::Failed { conflicting_player_id } => {
                    if !conflicting_player_id.is_empty() {
                        warn!(
                            worker_id,
                            attempt,
                            conflicting_player_id = %conflicting_player_id,
                            "reservation_failed"
                        );
                        self.metrics.record_reservation_failed();

                        let event = GameEvent::reservation_failed(
                            worker_id,
                            conflicting_player_id,
                        );
                        let _ = self.event_bus.publish(event).await;
                    }

                    if attempt + 1 < MAX_RETRIES {
                        self.metrics.record_reservation_retry();
                        // Re-fetch candidates on retry to get fresh state.
                        sorted = {
                            let mut fresh = self.queue.candidates(
                                region,
                                pivot.mmr,
                                delta,
                                PLAYERS_PER_MATCH * 4,
                            );
                            fresh.sort_unstable_by_key(|p| {
                                (p.mmr as i64 - pivot.mmr as i64).unsigned_abs()
                            });
                            fresh
                        };
                        if sorted.len() < PLAYERS_PER_MATCH {
                            return None;
                        }
                    }
                }
            }
        }

        None
    }

    async fn emit_match_events(&self, m: &Match) {
        let event = GameEvent::match_created(m);
        if let Err(e) = self.event_bus.publish(event).await {
            warn!(error = %e, "failed to publish MatchCreated event");
        }

        for p in m.team_a.iter().chain(m.team_b.iter()) {
            let team = if m.team_a.iter().any(|x| x.player_id == p.player_id) {
                "a"
            } else {
                "b"
            };
            let ev = GameEvent::player_matched(p.player_id.clone(), m.match_id, team);
            let _ = self.event_bus.publish(ev).await;
        }
    }
}

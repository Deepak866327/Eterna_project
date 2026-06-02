use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Lock-free metrics store using `AtomicU64` counters.
///
/// All increments use `Relaxed` ordering – we care about throughput, not
/// happens-before relationships across counters. The values are only ever
/// read for reporting so occasional jitter is acceptable.
///
/// Wait-time percentiles are approximated with a simple HDR-style fixed bucket
/// histogram (1 ms resolution, max 300 s). This avoids any allocations on the
/// hot path.
#[derive(Debug)]
pub struct Metrics {
    pub players_queued: AtomicU64,
    pub players_matched: AtomicU64,
    pub matches_created: AtomicU64,
    pub matchmaking_cycles: AtomicU64,
    pub failed_reservations: AtomicU64,
    pub reservation_retries: AtomicU64,
    pub total_wait_ms: AtomicU64,

    /// Wait-time histogram: bucket index = wait_ms / BUCKET_RESOLUTION_MS,
    /// clamped to HISTOGRAM_BUCKETS-1.
    wait_histogram: Box<[AtomicU64; HISTOGRAM_BUCKETS]>,
}

const BUCKET_RESOLUTION_MS: u64 = 100;
const HISTOGRAM_BUCKETS: usize = 3000; // 0–300 s in 100 ms steps

impl Default for Metrics {
    fn default() -> Self {
        // AtomicU64 doesn't implement Copy so we build the array on the heap
        // using a macro-generated literal.
        let buckets: Vec<AtomicU64> = (0..HISTOGRAM_BUCKETS)
            .map(|_| AtomicU64::new(0))
            .collect();
        // SAFETY: Vec<AtomicU64> with exactly HISTOGRAM_BUCKETS elements
        let boxed: Box<[AtomicU64; HISTOGRAM_BUCKETS]> = buckets
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("bucket count mismatch"));
        Self {
            players_queued: AtomicU64::new(0),
            players_matched: AtomicU64::new(0),
            matches_created: AtomicU64::new(0),
            matchmaking_cycles: AtomicU64::new(0),
            failed_reservations: AtomicU64::new(0),
            reservation_retries: AtomicU64::new(0),
            total_wait_ms: AtomicU64::new(0),
            wait_histogram: boxed,
        }
    }
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    #[inline]
    pub fn record_queued(&self) {
        self.players_queued.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_matched(&self, wait_ms: u64) {
        self.players_matched.fetch_add(1, Ordering::Relaxed);
        self.total_wait_ms.fetch_add(wait_ms, Ordering::Relaxed);
        let bucket = ((wait_ms / BUCKET_RESOLUTION_MS) as usize).min(HISTOGRAM_BUCKETS - 1);
        self.wait_histogram[bucket].fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_match_created(&self) {
        self.matches_created.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_cycle(&self) {
        self.matchmaking_cycles.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_reservation_failed(&self) {
        self.failed_reservations.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_reservation_retry(&self) {
        self.reservation_retries.fetch_add(1, Ordering::Relaxed);
    }

    /// Snapshot all counters and compute derived statistics.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let matched = self.players_matched.load(Ordering::Relaxed);
        let total_wait = self.total_wait_ms.load(Ordering::Relaxed);
        let avg_wait = if matched > 0 {
            total_wait as f64 / matched as f64
        } else {
            0.0
        };

        let (p50, p95, p99) = self.percentiles();

        MetricsSnapshot {
            players_queued: self.players_queued.load(Ordering::Relaxed),
            players_matched: matched,
            matches_created: self.matches_created.load(Ordering::Relaxed),
            matchmaking_cycles: self.matchmaking_cycles.load(Ordering::Relaxed),
            failed_reservations: self.failed_reservations.load(Ordering::Relaxed),
            reservation_retries: self.reservation_retries.load(Ordering::Relaxed),
            average_wait_time_ms: avg_wait,
            p50_wait_time_ms: p50,
            p95_wait_time_ms: p95,
            p99_wait_time_ms: p99,
        }
    }

    fn percentiles(&self) -> (u64, u64, u64) {
        // Read histogram snapshot
        let counts: Vec<u64> = self
            .wait_histogram
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect();

        let total: u64 = counts.iter().sum();
        if total == 0 {
            return (0, 0, 0);
        }

        let mut p50 = 0u64;
        let mut p95 = 0u64;
        let mut p99 = 0u64;
        let mut cumulative = 0u64;

        for (i, &count) in counts.iter().enumerate() {
            cumulative += count;
            let pct = cumulative * 100 / total;
            if p50 == 0 && pct >= 50 {
                p50 = (i as u64 + 1) * BUCKET_RESOLUTION_MS;
            }
            if p95 == 0 && pct >= 95 {
                p95 = (i as u64 + 1) * BUCKET_RESOLUTION_MS;
            }
            if p99 == 0 && pct >= 99 {
                p99 = (i as u64 + 1) * BUCKET_RESOLUTION_MS;
            }
        }

        (p50, p95, p99)
    }
}

/// Serializable metrics snapshot for HTTP exposure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub players_queued: u64,
    pub players_matched: u64,
    pub matches_created: u64,
    pub matchmaking_cycles: u64,
    pub failed_reservations: u64,
    pub reservation_retries: u64,
    pub average_wait_time_ms: f64,
    pub p50_wait_time_ms: u64,
    pub p95_wait_time_ms: u64,
    pub p99_wait_time_ms: u64,
}

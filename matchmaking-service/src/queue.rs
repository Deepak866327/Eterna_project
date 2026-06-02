use dashmap::DashMap;
use shared::models::{Player, PlayerState};
use std::sync::Arc;

/// Per-region, per-MMR-bucket queue.
///
/// Instead of one global mutex we shard the queue space by region first,
/// then by MMR bucket. Each bucket is a `DashMap` shard which gives us
/// fine-grained concurrency: workers in different regions never contend,
/// and workers in the same region but different buckets rarely contend.
///
/// Layout:
///   region -> Vec<bucket_index> -> Vec<Arc<Player>>
///
/// We use a flat `DashMap<(String, u32), Vec<Arc<Player>>>` where
/// the key is `(region, bucket_id)`. This allows O(1) shard lookup without
/// any nested locking.
///
/// Bucket resolution is configurable (default 100 MMR → 0-99, 100-199, …).

pub const DEFAULT_BUCKET_SIZE: u32 = 100;

pub type QueueKey = (String, u32); // (region, bucket_id)

pub struct RegionalQueue {
    /// Key: (region, bucket_id).  Value: list of waiting players.
    inner: DashMap<QueueKey, Vec<Arc<Player>>>,
    bucket_size: u32,
}

impl RegionalQueue {
    pub fn new(bucket_size: u32) -> Arc<Self> {
        Arc::new(Self {
            inner: DashMap::with_shard_amount(64),
            bucket_size,
        })
    }

    /// Bucket index for a given MMR.
    #[inline]
    pub fn bucket_for(&self, mmr: u32) -> u32 {
        mmr / self.bucket_size
    }

    /// Insert a player into the correct bucket.
    pub fn push(&self, player: Arc<Player>) {
        let key = (player.region.clone(), self.bucket_for(player.mmr));
        self.inner.entry(key).or_default().push(player);
    }

    /// Snapshot all players across all buckets that could potentially fill a
    /// match for the given pivot player.
    ///
    /// We look across the MMR range [pivot_mmr - delta .. pivot_mmr + delta]
    /// so we may touch multiple adjacent buckets. We only return players that
    /// are in the `Waiting` state; Reserved/Matched players are skipped here
    /// and filtered again during the atomic reservation phase.
    pub fn candidates(
        &self,
        region: &str,
        pivot_mmr: u32,
        allowed_delta: u32,
        limit: usize,
    ) -> Vec<Arc<Player>> {
        let low_mmr = pivot_mmr.saturating_sub(allowed_delta);
        let high_mmr = pivot_mmr.saturating_add(allowed_delta);

        let low_bucket = low_mmr / self.bucket_size;
        let high_bucket = high_mmr / self.bucket_size;

        let mut candidates = Vec::with_capacity(limit * 2);

        for bucket_id in low_bucket..=high_bucket {
            let key: QueueKey = (region.to_string(), bucket_id);
            if let Some(bucket) = self.inner.get(&key) {
                for player in bucket.iter() {
                    if candidates.len() >= limit * 4 {
                        break;
                    }
                    // Quick pre-filter: skip non-waiting players.
                    // The actual atomic claim happens in the reservation phase.
                    if player.current_state() == PlayerState::Waiting {
                        candidates.push(player.clone());
                    }
                }
            }
        }

        candidates
    }

    /// Remove all Matched players from all buckets.
    /// Called after every successful match to reclaim bucket memory.
    pub fn gc_matched(&self) {
        self.inner.iter_mut().for_each(|mut entry| {
            entry.value_mut().retain(|p| p.current_state() != PlayerState::Matched);
        });
        // Also drop empty buckets entirely.
        self.inner.retain(|_, v| !v.is_empty());
    }

    /// All distinct regions currently in the queue.
    pub fn regions(&self) -> Vec<String> {
        let mut seen = std::collections::HashSet::new();
        for r in self.inner.iter() {
            seen.insert(r.key().0.clone());
        }
        seen.into_iter().collect()
    }

    /// Approximate number of waiting players.
    pub fn waiting_count(&self) -> usize {
        self.inner
            .iter()
            .map(|e| {
                e.value()
                    .iter()
                    .filter(|p| p.current_state() == PlayerState::Waiting)
                    .count()
            })
            .sum()
    }
}

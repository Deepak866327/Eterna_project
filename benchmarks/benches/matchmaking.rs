use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use dashmap::DashMap;
use rand::Rng;
use shared::models::{Player, PlayerState, PLAYERS_PER_MATCH};
use std::sync::Arc;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn make_player(mmr: u32, region: &str) -> Arc<Player> {
    Arc::new(Player::new(Uuid::new_v4().to_string(), mmr, region.to_string()))
}

fn make_players(count: usize, base_mmr: u32) -> Vec<Arc<Player>> {
    let mut rng = rand::thread_rng();
    (0..count)
        .map(|_| {
            let mmr = (base_mmr as i64 + rng.gen_range(-200..=200))
                .clamp(0, 5000) as u32;
            make_player(mmr, "NA")
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Bench: enqueue into DashMap
// ---------------------------------------------------------------------------

fn bench_enqueue(c: &mut Criterion) {
    let map: Arc<DashMap<String, Arc<Player>>> = Arc::new(DashMap::with_shard_amount(64));
    let mut group = c.benchmark_group("enqueue");
    group.throughput(Throughput::Elements(1));

    group.bench_function("dashmap_insert", |b| {
        b.iter(|| {
            let p = make_player(1500, "NA");
            map.insert(p.player_id.clone(), p);
        });
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// Bench: candidate selection
// ---------------------------------------------------------------------------

fn bench_candidate_selection(c: &mut Criterion) {
    let pool = make_players(10_000, 1500);
    let mut group = c.benchmark_group("candidate_selection");

    for pool_size in [100usize, 1_000, 5_000, 10_000] {
        group.throughput(Throughput::Elements(pool_size as u64));
        group.bench_with_input(
            BenchmarkId::new("filter_by_mmr_window", pool_size),
            &pool_size,
            |b, &size| {
                let slice = &pool[..size];
                b.iter(|| {
                    let pivot = 1500u32;
                    let delta = 100u32;
                    let candidates: Vec<&Arc<Player>> = slice
                        .iter()
                        .filter(|p| {
                            p.current_state() == PlayerState::Waiting
                                && p.mmr.abs_diff(pivot) <= delta
                        })
                        .take(PLAYERS_PER_MATCH * 4)
                        .collect();
                    black_box(candidates.len())
                });
            },
        );
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// Bench: atomic reservation
// ---------------------------------------------------------------------------

fn bench_reservation(c: &mut Criterion) {
    let mut group = c.benchmark_group("reservation");
    group.throughput(Throughput::Elements(PLAYERS_PER_MATCH as u64));

    group.bench_function("compare_exchange_10_players", |b| {
        b.iter_batched(
            || make_players(PLAYERS_PER_MATCH, 1500),
            |players| {
                let mut reserved = Vec::with_capacity(PLAYERS_PER_MATCH);
                for p in &players {
                    if p.try_reserve() {
                        reserved.push(p.clone());
                    } else {
                        for r in &reserved {
                            r.release_reservation();
                        }
                        reserved.clear();
                        break;
                    }
                }
                black_box(reserved.len())
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// Bench: team balancing
// ---------------------------------------------------------------------------

fn snake_balance(mut players: Vec<Arc<Player>>) -> (Vec<Arc<Player>>, Vec<Arc<Player>>) {
    players.sort_unstable_by(|a, b| b.mmr.cmp(&a.mmr));
    const ASSIGNMENT: [usize; 10] = [0, 1, 1, 0, 0, 1, 1, 0, 0, 1];
    let mut team_a = Vec::with_capacity(5);
    let mut team_b = Vec::with_capacity(5);
    for (i, p) in players.into_iter().enumerate() {
        if ASSIGNMENT[i] == 0 {
            team_a.push(p);
        } else {
            team_b.push(p);
        }
    }
    (team_a, team_b)
}

fn optimal_balance(players: Vec<Arc<Player>>) -> (Vec<Arc<Player>>, Vec<Arc<Player>>) {
    let n = players.len();
    let half = n / 2;
    let mut best_diff = f64::MAX;
    let mut best_mask = 0u32;
    for mask in 0u32..(1 << n) {
        if mask.count_ones() as usize != half {
            continue;
        }
        let sum_a: u32 = (0..n).filter(|&i| mask & (1 << i) != 0).map(|i| players[i].mmr).sum();
        let sum_b: u32 = (0..n).filter(|&i| mask & (1 << i) == 0).map(|i| players[i].mmr).sum();
        let diff = ((sum_a as f64 / half as f64) - (sum_b as f64 / half as f64)).abs();
        if diff < best_diff {
            best_diff = diff;
            best_mask = mask;
            if diff == 0.0 { break; }
        }
    }
    let mut ta = vec![];
    let mut tb = vec![];
    for i in 0..n {
        if best_mask & (1 << i) != 0 { ta.push(players[i].clone()); }
        else { tb.push(players[i].clone()); }
    }
    (ta, tb)
}

fn bench_team_balancing(c: &mut Criterion) {
    let mut group = c.benchmark_group("team_balancing");
    group.throughput(Throughput::Elements(PLAYERS_PER_MATCH as u64));

    group.bench_function("snake_draft", |b| {
        b.iter_batched(
            || make_players(PLAYERS_PER_MATCH, 1500),
            |players| black_box(snake_balance(players)),
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("optimal_brute_force_c10_5", |b| {
        b.iter_batched(
            || make_players(PLAYERS_PER_MATCH, 1500),
            |players| black_box(optimal_balance(players)),
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// Bench: full match creation pipeline
// ---------------------------------------------------------------------------

fn bench_match_creation(c: &mut Criterion) {
    let mut group = c.benchmark_group("match_creation");
    group.throughput(Throughput::Elements(1));

    group.bench_function("reserve_balance_finalize", |b| {
        b.iter_batched(
            || make_players(PLAYERS_PER_MATCH, 1500),
            |players| {
                // Reserve all
                let mut reserved = Vec::with_capacity(PLAYERS_PER_MATCH);
                for p in &players {
                    if p.try_reserve() {
                        reserved.push(p.clone());
                    }
                }
                // Balance
                let balanced = snake_balance(reserved.clone());
                // Finalize
                for p in &reserved {
                    p.finalize();
                }
                black_box(balanced.0.len() + balanced.1.len())
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_enqueue,
    bench_candidate_selection,
    bench_reservation,
    bench_team_balancing,
    bench_match_creation
);
criterion_main!(benches);

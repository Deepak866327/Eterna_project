use shared::models::{Player, PlayerSnapshot, PLAYERS_PER_MATCH};
use std::sync::Arc;

/// Output of the team balancing algorithm.
pub struct BalancedTeams {
    pub team_a: Vec<PlayerSnapshot>,
    pub team_b: Vec<PlayerSnapshot>,
    pub avg_a: f64,
    pub avg_b: f64,
    pub mmr_difference: f64,
}

/// Snake-draft team balancing.
///
/// ## Algorithm
///
/// Sort all 10 reserved players by MMR descending. Assign them alternately:
///
///   Rank 1 → Team A  (highest MMR anchor)
///   Rank 2 → Team B
///   Rank 3 → Team B
///   Rank 4 → Team A
///   Rank 5 → Team A
///   Rank 6 → Team B
///   ...
///
/// This "snake" pattern minimises the average MMR delta between teams because
/// it interleaves high and low MMR players. The pattern repeats every 4 picks
/// (AABB AABB …) with the first pick going to the team with fewer players.
///
/// ## Why not brute-force search?
///
/// C(10,5) = 252 partitions – small enough that we could try all of them in
/// <1 µs. We provide both implementations and select based on config.
///
/// ## Time complexity: O(n log n) for the sort, O(n) for assignment.
/// ## Space complexity: O(n).

pub fn balance_teams(players: Vec<Arc<Player>>) -> BalancedTeams {
    assert_eq!(players.len(), PLAYERS_PER_MATCH);

    // Sort descending by MMR.
    let mut sorted = players;
    sorted.sort_unstable_by(|a, b| b.mmr.cmp(&a.mmr));

    let mut team_a: Vec<Arc<Player>> = Vec::with_capacity(5);
    let mut team_b: Vec<Arc<Player>> = Vec::with_capacity(5);

    // Snake-draft assignment: A, B, B, A, A, B, B, A, A, B
    // Pattern repeats: assign index i → team A if (i/2) % 2 == 0 && i is even
    //                                  or (i/2) % 2 == 1 && i is odd
    // Simpler: use the sequence directly.
    const ASSIGNMENT: [usize; 10] = [0, 1, 1, 0, 0, 1, 1, 0, 0, 1]; // 0=A, 1=B

    for (i, player) in sorted.into_iter().enumerate() {
        if ASSIGNMENT[i] == 0 {
            team_a.push(player);
        } else {
            team_b.push(player);
        }
    }

    let avg_a = avg_mmr(&team_a);
    let avg_b = avg_mmr(&team_b);

    // Capture snapshots (includes wait_ms) before finalizing state.
    let snapshots_a: Vec<PlayerSnapshot> = team_a.iter().map(PlayerSnapshot::from_player).collect();
    let snapshots_b: Vec<PlayerSnapshot> = team_b.iter().map(PlayerSnapshot::from_player).collect();

    BalancedTeams {
        team_a: snapshots_a,
        team_b: snapshots_b,
        avg_a,
        avg_b,
        mmr_difference: (avg_a - avg_b).abs(),
    }
}

/// Optimal brute-force balance using all C(10,5)=252 partitions.
///
/// For a latency-sensitive path prefer `balance_teams`. Use this for
/// post-hoc analysis or when match quality is paramount.
pub fn balance_teams_optimal(players: Vec<Arc<Player>>) -> BalancedTeams {
    assert_eq!(players.len(), PLAYERS_PER_MATCH);

    let n = players.len();
    let half = n / 2;

    let mut best_diff = f64::MAX;
    let mut best_mask = 0u32;

    // Enumerate all C(10,5) subsets of indices for team A.
    for mask in 0u32..(1 << n) {
        if mask.count_ones() as usize != half {
            continue;
        }
        let sum_a: u32 = (0..n)
            .filter(|&i| mask & (1 << i) != 0)
            .map(|i| players[i].mmr)
            .sum();
        let sum_b: u32 = (0..n)
            .filter(|&i| mask & (1 << i) == 0)
            .map(|i| players[i].mmr)
            .sum();
        let diff = ((sum_a as f64 / half as f64) - (sum_b as f64 / half as f64)).abs();
        if diff < best_diff {
            best_diff = diff;
            best_mask = mask;
            if diff == 0.0 {
                break; // Perfect balance.
            }
        }
    }

    let mut team_a = Vec::with_capacity(5);
    let mut team_b = Vec::with_capacity(5);
    for i in 0..n {
        if best_mask & (1 << i) != 0 {
            team_a.push(players[i].clone());
        } else {
            team_b.push(players[i].clone());
        }
    }

    let avg_a = avg_mmr(&team_a);
    let avg_b = avg_mmr(&team_b);

    BalancedTeams {
        team_a: team_a.iter().map(PlayerSnapshot::from_player).collect(),
        team_b: team_b.iter().map(PlayerSnapshot::from_player).collect(),
        avg_a,
        avg_b,
        mmr_difference: (avg_a - avg_b).abs(),
    }
}

fn avg_mmr(players: &[Arc<Player>]) -> f64 {
    if players.is_empty() {
        return 0.0;
    }
    players.iter().map(|p| p.mmr as f64).sum::<f64>() / players.len() as f64
}

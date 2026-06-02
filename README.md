# 5v5 Real-Time Competitive Matchmaking System

Production-quality Rust microservices implementation of a high-throughput, low-latency matchmaking engine designed for competitive multiplayer games.

---

## Architecture Diagram

```
                        ┌──────────────────────────────────────────┐
                        │              Clients / Load Balancer      │
                        └──────────────────────┬───────────────────┘
                                               │
                                    POST /enqueue, GET /metrics
                                               │
                        ┌──────────────────────▼───────────────────┐
                        │              API Gateway :8080            │
                        │  • Input validation                       │
                        │  • Request logging middleware             │
                        │  • Proxy to Player Service                │
                        │  • Proxy /metrics to Metrics Service      │
                        └──────────┬───────────────────────────────┘
                                   │
                      HTTP POST /players/enqueue
                                   │
                        ┌──────────▼────────────────────────────────┐
                        │           Player Service :8081             │
                        │  • DashMap[player_id → Arc<Player>]       │
                        │  • Duplicate-enqueue rejection             │
                        │  • Publishes PlayerQueued event            │
                        │  • Notifies Matchmaking Service            │
                        │  • Background GC for matched players       │
                        └──────────┬────────────────────────────────┘
                                   │ HTTP POST /internal/player-queued
                                   │
                        ┌──────────▼────────────────────────────────┐
                        │       Matchmaking Service :8082            │
                        │  ┌─────────────────────────────────────┐  │
                        │  │    RegionalQueue (DashMap sharded)  │  │
                        │  │    Key: (region, mmr_bucket)        │  │
                        │  └──────────────────┬──────────────────┘  │
                        │                     │                      │
                        │  ┌──────────────────▼──────────────────┐  │
                        │  │  Worker Pool (N = available_cpus)   │  │
                        │  │  Each worker:                        │  │
                        │  │  1. Finds oldest waiting player     │  │
                        │  │  2. Computes MMR window w/ decay    │  │
                        │  │  3. Collects candidates             │  │
                        │  │  4. Atomically reserves 10 players  │  │
                        │  │  5. Snake-draft team balancing      │  │
                        │  │  6. Emits MatchCreated event        │  │
                        │  └─────────────────────────────────────┘  │
                        └──────────┬────────────────────────────────┘
                                   │ HTTP POST /internal/push-metrics
                                   │
                        ┌──────────▼────────────────────────────────┐
                        │          Metrics Service :8084             │
                        │  • Receives metric snapshots (push model) │
                        │  • Stores last 1000 snapshots             │
                        │  • Exposes GET /metrics (JSON)            │
                        └───────────────────────────────────────────┘

                        ┌───────────────────────────────────────────┐
                        │         Simulator Service :8085            │
                        │  • POST /simulate triggers load test       │
                        │  • Configurable concurrency + player count │
                        │  • Bell-curve MMR distribution             │
                        │  • Reports throughput, latency percentiles │
                        └───────────────────────────────────────────┘
```

---

## Service Responsibilities

| Service | Port | Responsibility |
|---|---|---|
| api-gateway | 8080 | Validation, rate limiting, request logging, proxy |
| player-service | 8081 | Player registration, deduplication, DashMap storage |
| matchmaking-service | 8082 | Queue management, worker pool, match formation |
| metrics-service | 8084 | Metrics aggregation and HTTP exposure |
| simulator-service | 8085 | Load testing, throughput benchmarking |

---

## Concurrency Model

### DashMap Sharded Queue

The matchmaking queue uses `DashMap<(region, bucket_id), Vec<Arc<Player>>>` with 64 shards. Workers in different regions never contend. Workers in the same region but different MMR buckets rarely contend. This scales linearly with number of CPU cores.

### Worker Pool

`N = available_parallelism()` Tokio tasks run concurrently. Each worker:

1. Scans its region candidates without holding any global lock
2. Sorts candidates by proximity to the pivot MMR
3. Attempts atomic reservation of 10 players
4. On conflict, rolls back all reservations and retries (up to 5 times)
5. On success, performs snake-draft balancing and emits events

Workers sleep 20ms when the queue is below threshold to avoid busy-spin burning CPU when idle.

### Why Not a Global Mutex?

A single `Mutex<HashMap>` would serialize all workers. Under 30K concurrent players across 8 CPUs, each matchmaking cycle (~1µs of CPU work) would queue behind 7 other workers. DashMap reduces this to single-shard contention affecting ≈1/64 of operations.

---

## Atomic Reservation Strategy

This is the most critical correctness requirement: **a player must never appear in two matches simultaneously**.

### State Machine

```
     try_reserve()          finalize()
Waiting ──────────► Reserved ────────► Matched
   ▲                    │
   └────────────────────┘
      release_reservation()
           (rollback)
```

Implemented as `AtomicU8` with `compare_exchange(Waiting, Reserved, AcqRel, Acquire)`.

### Why This Is Correct

- `compare_exchange` is atomic: exactly one worker wins per player per attempt
- Workers that lose the CAS immediately roll back all previously reserved players in their batch
- `AcqRel` ordering ensures the Reserved state is visible to all CPUs before any worker proceeds
- The `finalize()` transition (Reserved → Matched) only runs after all 10 players in a group are successfully reserved — there is no partial-match state

### Race Condition Coverage

| Scenario | Handling |
|---|---|
| Two workers pick the same player | First CAS wins; second gets `Err`, triggers rollback |
| Worker crashes after partial reservation | Rollback releases all Reserved players back to Waiting |
| Worker reads stale Waiting state | Next CAS on that player fails; retry fetches fresh candidates |
| Player re-queues after match | `finalize()` sets Matched; GC removes the entry; new `Arc<Player>` inserted |

---

## Match Quality Algorithm

### Snake Draft (default, O(n log n))

Sort 10 reserved players by MMR descending. Assign with pattern `A,B,B,A,A,B,B,A,A,B`:

```
Rank  MMR   Team
1     3000   A   ← highest anchor to A
2     2900   B
3     2800   B
4     2700   A
5     2600   A
6     2500   B
7     2400   B
8     2300   A
9     2200   A
10    2100   B

Team A avg: (3000+2700+2600+2300+2200)/5 = 2560
Team B avg: (2900+2800+2500+2400+2100)/5 = 2540
Difference: 20 MMR  ✓
```

### Optimal Brute Force (optional, O(2^n))

Enumerate all C(10,5) = 252 partitions to find minimum |avg_A - avg_B|. Enabled via `USE_OPTIMAL_BALANCE=true`. ~252 iterations at <1ns each = <1µs total, acceptable for production if you need best-possible balance.

---

## Constraint Relaxation

Players waiting longer get a wider MMR window to prevent starvation:

```
allowed_delta = 50 + (wait_seconds / 10) * 50

t=0s:   ±50 MMR
t=10s:  ±100 MMR
t=20s:  ±150 MMR
t=30s:  ±200 MMR
t=60s:  ±350 MMR
```

The oldest waiting player in each region anchors the window. This ensures long-waiting players always progress rather than being skipped by newer players with tighter windows.

---

## Time & Space Complexity

| Operation | Time | Space |
|---|---|---|
| Enqueue player | O(1) amortized (DashMap insert) | O(1) |
| Candidate selection | O(k) where k = candidates scanned | O(k) |
| Atomic reservation | O(10) CAS operations | O(10) |
| Snake-draft balance | O(n log n) = O(10 log 10) ≈ O(1) | O(n) |
| Optimal balance | O(C(n,n/2)) = O(252) ≈ O(1) | O(n) |
| Match creation | O(1) (UUID + timestamp) | O(n) |
| Queue GC | O(total_players) | O(1) |
| Metrics histogram | O(1) per record, O(B) per percentile read | O(B) buckets |

---

## Scaling Strategy

### 2,000 Concurrent Players

Single node handles this trivially:
- DashMap with 64 shards + N CPU workers
- Target: <5ms average wait time
- Hardware: 4-core, 1GB RAM

### 30,000 Concurrent Players

Requires horizontal scaling:

#### Shard by Region

Deploy one matchmaking-service per region (`NA`, `EU`, `ASIA`, `SA`, `OCE`). Each service is independently scaled. No cross-shard communication required for match formation.

```
api-gateway
├── matchmaking-service-NA  (2 replicas)
├── matchmaking-service-EU  (2 replicas)
├── matchmaking-service-ASIA (2 replicas)
└── ...
```

#### Shard by MMR Bucket (within region)

Further shard by MMR range: `0-1000`, `1000-2000`, etc. Workers only contend within a shard.

#### Redis Queue (cross-process)

Replace in-process `DashMap` with Redis sorted sets (`ZADD mmr_score player_id`). Enables multiple matchmaking-service replicas to share state.

```
ZADD queue:NA:bucket:15 1500 "player-123"  # bucket = mmr/100
ZPOPMIN queue:NA:bucket:15 10              # fetch 10 closest players
```

#### Kafka Migration

Replace `BroadcastEventBus` with a `KafkaEventBus` implementing the same `EventPublisher` / `EventConsumer` traits. Partition by region for locality. No consumer code changes required.

```rust
// Drop-in replacement:
let event_bus = Arc::new(KafkaEventBus::new(kafka_config));
//                            ↑ same trait, different impl
```

#### Consistent Hashing for Player Routing

Hash `player_id` to route enqueue requests to the correct matchmaking shard. Prevents a player from appearing in two different shard queues.

---

## Metrics Collected

| Metric | Type | Description |
|---|---|---|
| players_queued | Counter | Total players ever enqueued |
| players_matched | Counter | Total players successfully matched |
| matches_created | Counter | Total matches formed |
| matchmaking_cycles | Counter | Total worker loop iterations |
| failed_reservations | Counter | CAS failures (contention events) |
| reservation_retries | Counter | Retry attempts after failure |
| average_wait_time_ms | Gauge | Mean time from enqueue to match |
| p50_wait_time_ms | Gauge | Median wait time |
| p95_wait_time_ms | Gauge | 95th percentile wait time |
| p99_wait_time_ms | Gauge | 99th percentile wait time |

All counters use `AtomicU64` with `Relaxed` ordering — zero contention on hot path.

Wait-time percentiles use a fixed-bucket histogram (100ms buckets, 0–300s range) with O(1) record and O(B) read — no locks, no allocations.

---

## Potential Bottlenecks & Mitigations

| Bottleneck | Mitigation |
|---|---|
| DashMap shard contention at extreme scale | Switch to Redis or per-region in-process shards |
| Broadcast event bus dropping events at high volume | Increase channel capacity; migrate to Kafka |
| HTTP round-trip player-service → matchmaking-service | Replace with shared library or gRPC streaming |
| GC scanning all players on every cycle | Maintain a min-heap by `enqueued_at` per region |
| Snake-draft sort on every match | Pre-sort players on insert; maintain sorted structure |
| reqwest connection pool exhaustion | Tune `pool_max_idle_per_host`; use connection pooling proxy |

---

## Quick Start

```bash
# Build and start all services
docker compose up --build

# Enqueue a player
curl -X POST http://localhost:8080/enqueue \
  -H 'Content-Type: application/json' \
  -d '{"player_id":"p1","mmr":1500,"region":"NA"}'

# Check metrics
curl http://localhost:8080/metrics

# Run load test (2000 players, 200 concurrent)
curl -X POST http://localhost:8085/simulate \
  -H 'Content-Type: application/json' \
  -d '{"players":2000,"concurrency":200,"arrival_rate_ms":5}'

# Check all service health
curl http://localhost:8080/health
curl http://localhost:8081/health
curl http://localhost:8082/health
curl http://localhost:8084/health
curl http://localhost:8085/health
```

## Run Benchmarks

```bash
cargo bench -p benchmarks
```

---

## Environment Variables

### api-gateway
| Variable | Default | Description |
|---|---|---|
| GATEWAY_LISTEN | 0.0.0.0:8080 | Bind address |
| PLAYER_SERVICE_URL | http://player-service:8081 | Player service base URL |
| METRICS_SERVICE_URL | http://metrics-service:8084 | Metrics service base URL |
| REQUEST_TIMEOUT_MS | 5000 | Upstream HTTP timeout |

### matchmaking-service
| Variable | Default | Description |
|---|---|---|
| NUM_WORKERS | available_parallelism | Matchmaking worker count |
| MMR_BUCKET_SIZE | 100 | MMR points per queue bucket |
| USE_OPTIMAL_BALANCE | false | Use brute-force C(10,5) balancing |
| EVENT_BUS_CAPACITY | 65536 | Broadcast channel buffer size |

### simulator-service
| Variable | Default | Description |
|---|---|---|
| DEFAULT_PLAYERS | 2000 | Players per simulation run |
| DEFAULT_CONCURRENCY | 200 | Max concurrent HTTP requests |
| ARRIVAL_RATE_MS | 5 | Delay between batches of 10 players |

#!/usr/bin/env python3
"""
5v5 Matchmaking Load Simulator
Injects thousands of concurrent player requests and reports real-time performance.

Requirements:
    pip install aiohttp

Usage:
    python simulate.py                          # 2000 players, 200 concurrent
    python simulate.py --players 5000           # 5000 players
    python simulate.py --players 500 --concurrency 50 --arrival-rate 0
    python simulate.py --url http://localhost:8080
"""

import asyncio
import aiohttp
import time
import random
import uuid
import argparse
import json
import sys
import os
from dataclasses import dataclass, field
from typing import List, Optional

# Force UTF-8 output on Windows so Unicode characters don't crash
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ──────────────────────────────────────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────────────────────────────────────

REGIONS = ["NA", "EU", "ASIA", "SA", "OCE"]
DEFAULT_URL = "http://localhost:8080"

# Use plain ASCII progress chars on Windows unless WT / TERM is set
_IS_WIN  = os.name == "nt"
_HAS_VT  = "WT_SESSION" in os.environ or "TERM" in os.environ
BLOCK    = "#" if (_IS_WIN and not _HAS_VT) else "█"
EMPTY    = "-" if (_IS_WIN and not _HAS_VT) else "░"
CHECK    = "[OK]" if (_IS_WIN and not _HAS_VT) else "✓"

RESET  = "\033[0m"
BOLD   = "\033[1m"
GREEN  = "\033[32m"
YELLOW = "\033[33m"
CYAN   = "\033[36m"
RED    = "\033[31m"
DIM    = "\033[2m"

def color(text: str, code: str) -> str:
    if _IS_WIN and not _HAS_VT:
        return text
    return f"{code}{text}{RESET}"

# ──────────────────────────────────────────────────────────────────────────────
# Stats
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class SimStats:
    submitted:      int   = 0
    succeeded:      int   = 0
    failed:         int   = 0
    latencies_ms:   List[float] = field(default_factory=list)
    start_time:     float = field(default_factory=time.monotonic)
    lock:           asyncio.Lock = field(default_factory=asyncio.Lock)

    async def record_ok(self, latency_ms: float):
        async with self.lock:
            self.submitted  += 1
            self.succeeded  += 1
            self.latencies_ms.append(latency_ms)

    async def record_err(self):
        async with self.lock:
            self.submitted += 1
            self.failed    += 1

    def snapshot(self):
        elapsed = time.monotonic() - self.start_time
        return {
            "submitted":  self.submitted,
            "succeeded":  self.succeeded,
            "failed":     self.failed,
            "elapsed":    elapsed,
            "rps":        self.submitted / max(elapsed, 0.001),
            "latencies":  list(self.latencies_ms),
        }

# ──────────────────────────────────────────────────────────────────────────────
# Player generation
# ──────────────────────────────────────────────────────────────────────────────

def generate_player(seed: int) -> dict:
    # Central-limit-theorem bell curve centred at 1500 MMR, sigma ≈ 500
    raw = sum(random.random() for _ in range(12)) - 6.0   # mean 0, std ~1
    mmr = max(0, min(5000, int(raw * 500 + 1500)))
    return {
        "player_id": str(uuid.uuid4()),
        "mmr":       mmr,
        "region":    REGIONS[seed % len(REGIONS)],
    }

# ──────────────────────────────────────────────────────────────────────────────
# HTTP worker
# ──────────────────────────────────────────────────────────────────────────────

async def enqueue_player(
    session:   aiohttp.ClientSession,
    stats:     SimStats,
    semaphore: asyncio.Semaphore,
    gateway:   str,
    player:    dict,
):
    async with semaphore:
        t0 = time.monotonic()
        try:
            async with session.post(
                f"{gateway}/enqueue",
                json=player,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                elapsed_ms = (time.monotonic() - t0) * 1000
                if resp.status == 200:
                    await stats.record_ok(elapsed_ms)
                else:
                    body = await resp.text()
                    await stats.record_err()
        except asyncio.TimeoutError:
            await stats.record_err()
        except aiohttp.ClientError:
            await stats.record_err()

# ──────────────────────────────────────────────────────────────────────────────
# Metrics fetch
# ──────────────────────────────────────────────────────────────────────────────

async def fetch_metrics(session: aiohttp.ClientSession, gateway: str) -> Optional[dict]:
    try:
        async with session.get(
            f"{gateway}/metrics",
            timeout=aiohttp.ClientTimeout(total=3),
        ) as resp:
            if resp.status == 200:
                return await resp.json(content_type=None)
    except Exception:
        pass
    return None

async def fetch_metrics_url(session: aiohttp.ClientSession, url: str) -> Optional[dict]:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=3)) as resp:
            if resp.status == 200:
                return await resp.json(content_type=None)
    except Exception:
        pass
    return None

# ──────────────────────────────────────────────────────────────────────────────
# Statistics helpers
# ──────────────────────────────────────────────────────────────────────────────

def percentile(data: List[float], p: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    idx = max(0, min(int(len(s) * p / 100), len(s) - 1))
    return s[idx]

# ──────────────────────────────────────────────────────────────────────────────
# Progress display
# ──────────────────────────────────────────────────────────────────────────────

def render_progress(snap: dict, total: int, matches: int) -> str:
    submitted = snap["submitted"]
    pct       = submitted / total * 100 if total else 0
    rps       = snap["rps"]
    lats      = snap["latencies"]
    p50       = percentile(lats, 50)
    p95       = percentile(lats, 95)
    errors    = snap["failed"]

    bar_width = 25
    filled    = int(bar_width * submitted / max(total, 1))
    bar       = color(BLOCK * filled, GREEN) + color(EMPTY * (bar_width - filled), DIM)

    return (
        f"\r[{bar}] {pct:5.1f}%  "
        f"{color(str(submitted), CYAN)}/{total}  "
        f"{color(f'{rps:6.1f}', BOLD)} req/s  "
        f"p50={color(f'{p50:.0f}ms', GREEN)}  "
        f"p95={color(f'{p95:.0f}ms', YELLOW)}  "
        f"matches={color(str(matches), CYAN)}  "
        f"err={color(str(errors), RED if errors else DIM)}"
    )

# ──────────────────────────────────────────────────────────────────────────────
# Main simulation
# ──────────────────────────────────────────────────────────────────────────────

async def run_simulation(
    total_players:   int,
    concurrency:     int,
    arrival_rate_ms: int,
    gateway:         str,
):
    print(f"\n{color('=' * 68, BOLD)}")
    print(f"  {color('5v5 Matchmaking Engine - Load Simulator', BOLD)}")
    print(f"{color('=' * 68, BOLD)}")
    print(f"  Players      : {color(str(total_players), CYAN)}")
    print(f"  Concurrency  : {color(str(concurrency), CYAN)}")
    print(f"  Arrival rate : {color(f'{arrival_rate_ms}ms / 10 players', CYAN)}")
    print(f"  Gateway      : {color(gateway, CYAN)}")
    print(f"{color('=' * 68, BOLD)}\n")

    connector = aiohttp.TCPConnector(limit=concurrency + 32, ttl_dns_cache=300)
    timeout   = aiohttp.ClientTimeout(total=15)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:

        # ── Health check ─────────────────────────────────────────────────────
        print("  Checking gateway... ", end="", flush=True)
        try:
            async with session.get(f"{gateway}/health", timeout=aiohttp.ClientTimeout(total=4)) as r:
                if r.status != 200:
                    print(color(f"FAILED (HTTP {r.status})", RED))
                    print("  Start the stack with: docker compose up\n")
                    return
            print(color("healthy " + CHECK, GREEN))
        except Exception as e:
            print(color("UNREACHABLE - " + str(e), RED))
            print("  Start the stack with: docker compose up\n")
            return

        print(f"\n  Injecting {total_players} players...\n")

        stats      = SimStats()
        semaphore  = asyncio.Semaphore(concurrency)
        tasks      = []
        matches    = 0
        last_fetch = time.monotonic()

        for i in range(total_players):
            player = generate_player(i)
            task   = asyncio.create_task(
                enqueue_player(session, stats, semaphore, gateway, player)
            )
            tasks.append(task)

            # Throttle arrival rate
            if arrival_rate_ms > 0 and i > 0 and i % 10 == 0:
                await asyncio.sleep(arrival_rate_ms / 1000.0)

            # Refresh metrics + progress every ~100 submissions
            if i % 100 == 0:
                now = time.monotonic()
                if now - last_fetch >= 1.5:
                    m = await fetch_metrics(session, gateway)
                    if m and "matchmaking" in m:
                        matches = int(m["matchmaking"].get("matches_created", 0))
                    last_fetch = now
                snap = stats.snapshot()
                print(render_progress(snap, total_players, matches), end="", flush=True)

        # ── Drain remaining tasks ─────────────────────────────────────────────
        await asyncio.gather(*tasks, return_exceptions=True)

        # Wait for matchmaking workers to drain the queue and for the
        # metrics push interval (5s) to fire at least once.
        print("\n\n  Waiting 7s for matchmaking to settle and metrics to propagate...",
              end="", flush=True)
        await asyncio.sleep(7)
        print(" done.")

        # Try matchmaking-service internal endpoint first (faster/more accurate),
        # fall back to the metrics-service push model.
        mm_host = gateway.replace(":8080", ":8082")
        direct = await fetch_metrics_url(session, f"{mm_host}/internal/metrics")
        final_metrics = direct or await fetch_metrics(session, gateway)
        mm = {}
        if direct:
            mm = direct
            matches = int(mm.get("matches_created", 0))
        elif final_metrics and "matchmaking" in final_metrics:
            mm = final_metrics["matchmaking"]
            matches = int(mm.get("matches_created", 0))

        snap = stats.snapshot()
        print(render_progress(snap, total_players, matches))

    # ── Report ────────────────────────────────────────────────────────────────
    elapsed = snap["elapsed"]
    lats    = snap["latencies"]

    print(f"\n\n{color('=' * 68, BOLD)}")
    print(f"  {color('SIMULATION RESULTS', BOLD)}")
    print(f"{color('=' * 68, BOLD)}")
    dur_str  = f"{elapsed:.2f}s"
    rps_str  = f"{snap['rps']:.1f} players/sec"
    p50_str  = f"{percentile(lats, 50):.1f} ms"
    p95_str  = f"{percentile(lats, 95):.1f} ms"
    p99_str  = f"{percentile(lats, 99):.1f} ms"
    max_str  = f"{max(lats) if lats else 0:.1f} ms"
    fail_col = RED if snap['failed'] else DIM

    print(f"  Duration            {color(dur_str, CYAN)}")
    print(f"  Players submitted   {color(str(snap['submitted']), CYAN)}")
    print(f"  Succeeded           {color(str(snap['succeeded']), GREEN)}")
    print(f"  Failed              {color(str(snap['failed']), fail_col)}")
    print(f"  Throughput          {color(rps_str, BOLD)}")
    print()
    print(f"  {color('Enqueue Latency (gateway round-trip)', BOLD)}")
    print(f"    p50   {color(p50_str, GREEN)}")
    print(f"    p95   {color(p95_str, YELLOW)}")
    print(f"    p99   {color(p99_str, YELLOW)}")
    print(f"    max   {color(max_str, RED)}")

    if mm:
        total_matched  = int(mm.get("players_matched", 0))
        match_rate_pct = total_matched / max(snap["succeeded"], 1) * 100
        cycles         = int(mm.get("matchmaking_cycles", 0))
        matches_ps     = matches / max(elapsed, 0.001)

        avg_wait  = f"{mm.get('average_wait_time_ms', 0):.0f} ms"
        p50_wait  = f"{mm.get('p50_wait_time_ms', 0)} ms"
        p95_wait  = f"{mm.get('p95_wait_time_ms', 0)} ms"
        mps_str   = f"{matches_ps:.2f} matches/sec"
        rate_str  = f"({match_rate_pct:.1f}% of queued)"

        print()
        print(f"  {color('Matchmaking Engine Metrics', BOLD)}")
        print(f"    Matches created     {color(str(matches), CYAN)}")
        print(f"    Players matched     {color(str(total_matched), CYAN)}  {color(rate_str, DIM)}")
        print(f"    Match throughput    {color(mps_str, BOLD)}")
        print(f"    Avg wait time       {color(avg_wait, GREEN)}")
        print(f"    p50 wait            {color(p50_wait, GREEN)}")
        print(f"    p95 wait            {color(p95_wait, YELLOW)}")
        print(f"    Worker cycles       {color(str(cycles), DIM)}")
        print(f"    Failed reservations {color(str(mm.get('failed_reservations', 0)), DIM)}")
        print(f"    Reservation retries {color(str(mm.get('reservation_retries', 0)), DIM)}")

    print(f"\n{color('=' * 68, BOLD)}\n")

# ──────────────────────────────────────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="5v5 Matchmaking Engine — Load Simulator",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--players",      type=int, default=2000,
                        help="Total players to inject")
    parser.add_argument("--concurrency",  type=int, default=200,
                        help="Max concurrent in-flight HTTP requests")
    parser.add_argument("--arrival-rate", type=int, default=5,
                        help="Milliseconds between every 10 player arrivals (0=flood)")
    parser.add_argument("--url",          type=str, default=DEFAULT_URL,
                        help="API Gateway base URL")
    args = parser.parse_args()

    try:
        asyncio.run(
            run_simulation(
                total_players=args.players,
                concurrency=args.concurrency,
                arrival_rate_ms=args.arrival_rate,
                gateway=args.url,
            )
        )
    except KeyboardInterrupt:
        print(f"\n\n  {color('Simulation interrupted.', YELLOW)}\n")

if __name__ == "__main__":
    main()

<#
.SYNOPSIS
    5v5 Matchmaking Engine - PowerShell Load Simulator

.DESCRIPTION
    Injects concurrent player requests into the matchmaking engine and
    prints a performance report. No dependencies beyond PowerShell 5.1+.

.PARAMETER Players
    Total number of players to inject. Default: 500

.PARAMETER Concurrency
    Max simultaneous HTTP requests. Default: 50

.PARAMETER GatewayUrl
    API Gateway URL. Default: http://localhost:8080

.EXAMPLE
    .\simulate.ps1
    .\simulate.ps1 -Players 1000 -Concurrency 100
    .\simulate.ps1 -Players 200 -GatewayUrl http://localhost:8080
#>

param(
    [int]    $Players     = 500,
    [int]    $Concurrency = 50,
    [string] $GatewayUrl  = "http://localhost:8080"
)

$ErrorActionPreference = "SilentlyContinue"

$Regions = @("NA","EU","ASIA","SA","OCE")

function New-Player([int]$Seed) {
    # Bell-curve MMR centered at 1500 via CLT approximation
    $rng = [System.Random]::new()
    $raw = 0.0
    for ($i = 0; $i -lt 12; $i++) { $raw += $rng.NextDouble() }
    $raw -= 6.0
    $mmr = [Math]::Max(0, [Math]::Min(5000, [int]($raw * 500 + 1500)))
    return @{
        player_id = [System.Guid]::NewGuid().ToString()
        mmr       = $mmr
        region    = $Regions[$Seed % $Regions.Length]
    }
}

function Get-Percentile([double[]]$Data, [double]$P) {
    if ($Data.Count -eq 0) { return 0.0 }
    $sorted = $Data | Sort-Object
    $idx = [Math]::Max(0, [Math]::Min([int]($sorted.Count * $P / 100), $sorted.Count - 1))
    return $sorted[$idx]
}

function Get-Metrics {
    try {
        $resp = Invoke-RestMethod -Uri "$GatewayUrl/metrics" -Method Get -TimeoutSec 3
        return $resp
    } catch { return $null }
}

# ── Header ────────────────────────────────────────────────────────────────────
Write-Host ""
Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host "  5v5 Matchmaking Engine - Load Simulator" -ForegroundColor White
Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host "  Players      : $Players"
Write-Host "  Concurrency  : $Concurrency"
Write-Host "  Gateway      : $GatewayUrl"
Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host ""

# ── Health check ─────────────────────────────────────────────────────────────
Write-Host "  Checking gateway..." -NoNewline
try {
    $h = Invoke-RestMethod -Uri "$GatewayUrl/health" -Method Get -TimeoutSec 4
    Write-Host " healthy " -ForegroundColor Green -NoNewline
    Write-Host "[OK]" -ForegroundColor Green
} catch {
    Write-Host " UNREACHABLE" -ForegroundColor Red
    Write-Host "  Start the stack with: docker compose up" -ForegroundColor Yellow
    exit 1
}
Write-Host ""

# ── Simulation ────────────────────────────────────────────────────────────────
$results     = [System.Collections.Concurrent.ConcurrentBag[hashtable]]::new()
$throttle    = [System.Threading.SemaphoreSlim]::new($Concurrency, $Concurrency)
$stopwatch   = [System.Diagnostics.Stopwatch]::StartNew()
$jobs        = @()

Write-Host "  Injecting $Players players..." -ForegroundColor Yellow
Write-Host ""

$enqueueUrl = "$GatewayUrl/enqueue"

for ($i = 0; $i -lt $Players; $i++) {
    $player = New-Player $i
    $playerJson = $player | ConvertTo-Json -Compress

    $throttle.Wait()

    $job = [System.Threading.Tasks.Task]::Run([scriptblock] {
        param($url, $body, $sem, $bag)
        $t0 = [System.Diagnostics.Stopwatch]::StartNew()
        try {
            $req = [System.Net.WebRequest]::Create($url)
            $req.Method = "POST"
            $req.ContentType = "application/json"
            $bytes = [System.Text.Encoding]::UTF8.GetBytes($body)
            $req.ContentLength = $bytes.Length
            $req.Timeout = 10000
            $stream = $req.GetRequestStream()
            $stream.Write($bytes, 0, $bytes.Length)
            $stream.Close()
            $resp = $req.GetResponse()
            $status = [int]$resp.StatusCode
            $resp.Close()
            $bag.Add(@{ ok = ($status -eq 200); ms = $t0.Elapsed.TotalMilliseconds })
        } catch {
            $bag.Add(@{ ok = $false; ms = $t0.Elapsed.TotalMilliseconds })
        } finally {
            $sem.Release()
        }
    }.GetNewClosure(), @($enqueueUrl, $playerJson, $throttle, $results))

    $jobs += $job

    # Print progress every 50 players
    if ($i % 50 -eq 0 -and $i -gt 0) {
        $done = $results.Count
        $pct  = [int]($done * 100 / $Players)
        $rps  = if ($stopwatch.Elapsed.TotalSeconds -gt 0) {
                    [int]($done / $stopwatch.Elapsed.TotalSeconds) } else { 0 }
        Write-Host "`r  [$('█' * ($pct/4))$('░' * (25-$pct/4))] $pct% | $done/$Players | ${rps} req/s    " `
            -NoNewline -ForegroundColor Cyan
    }
}

# Wait for all jobs
[System.Threading.Tasks.Task]::WaitAll($jobs)
$elapsed = $stopwatch.Elapsed.TotalSeconds

# ── Compute stats ─────────────────────────────────────────────────────────────
$allResults = $results.ToArray()
$succeeded  = ($allResults | Where-Object { $_.ok }).Count
$failed     = ($allResults | Where-Object { -not $_.ok }).Count
$latencies  = [double[]]($allResults | Where-Object { $_.ok } | ForEach-Object { $_.ms })

$p50 = Get-Percentile $latencies 50
$p95 = Get-Percentile $latencies 95
$p99 = Get-Percentile $latencies 99
$max = if ($latencies.Count -gt 0) { ($latencies | Measure-Object -Maximum).Maximum } else { 0 }
$rps = if ($elapsed -gt 0) { [Math]::Round($allResults.Count / $elapsed, 1) } else { 0 }

# ── Fetch final metrics ───────────────────────────────────────────────────────
Start-Sleep -Milliseconds 500
$mm = Get-Metrics

# ── Report ────────────────────────────────────────────────────────────────────
Write-Host "`r" -NoNewline
Write-Host ""
Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host "  SIMULATION RESULTS" -ForegroundColor White
Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host ("  Duration          : {0:F2}s"    -f $elapsed)
Write-Host ("  Players submitted : {0}"         -f $allResults.Count)
Write-Host ("  Succeeded         : {0}" -f $succeeded) -ForegroundColor Green
Write-Host ("  Failed            : {0}" -f $failed) `
    -ForegroundColor $(if ($failed -gt 0) { "Red" } else { "Gray" })
Write-Host ("  Throughput        : {0} players/sec" -f $rps) -ForegroundColor White
Write-Host ""
Write-Host "  Enqueue Latency (gateway round-trip):" -ForegroundColor White
Write-Host ("    p50 : {0:F1} ms" -f $p50) -ForegroundColor Green
Write-Host ("    p95 : {0:F1} ms" -f $p95) -ForegroundColor Yellow
Write-Host ("    p99 : {0:F1} ms" -f $p99) -ForegroundColor Yellow
Write-Host ("    max : {0:F1} ms" -f $max) -ForegroundColor Red

if ($mm -and $mm.matchmaking) {
    $m          = $mm.matchmaking
    $matched    = [int]$m.players_matched
    $matchCount = [int]$m.matches_created
    $matchRate  = if ($succeeded -gt 0) { [Math]::Round($matched * 100.0 / $succeeded, 1) } else { 0 }
    $matchPS    = if ($elapsed -gt 0) { [Math]::Round($matchCount / $elapsed, 2) } else { 0 }

    Write-Host ""
    Write-Host "  Matchmaking Engine Metrics:" -ForegroundColor White
    Write-Host ("    Matches created     : {0}"        -f $matchCount) -ForegroundColor Cyan
    Write-Host ("    Players matched     : {0} ({1}%)" -f $matched, $matchRate) -ForegroundColor Cyan
    Write-Host ("    Match throughput    : {0} matches/sec" -f $matchPS) -ForegroundColor White
    Write-Host ("    Avg wait time       : {0:F0} ms"  -f $m.average_wait_time_ms) -ForegroundColor Green
    Write-Host ("    p50 wait            : {0} ms"     -f $m.p50_wait_time_ms) -ForegroundColor Green
    Write-Host ("    p95 wait            : {0} ms"     -f $m.p95_wait_time_ms) -ForegroundColor Yellow
    Write-Host ("    Failed reservations : {0}"        -f $m.failed_reservations) -ForegroundColor Gray
    Write-Host ("    Reservation retries : {0}"        -f $m.reservation_retries) -ForegroundColor Gray
}

Write-Host ("=" * 62) -ForegroundColor Cyan
Write-Host ""

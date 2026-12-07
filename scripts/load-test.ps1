# Load test: k6 submits jobs at a fixed rate, then this script waits for every one of them to finish
# and reports exact numbers from Postgres plus peak saturation from Prometheus.
#
# Needs the stack running:  docker compose --profile apps up -d --build
# Usage:                    powershell -File scripts/load-test.ps1 -Rate 500 [-Duration 60] [-JobMs 10]
#
# Numbers that matter (DECISIONS.md ADR-008, 010, 011, 021):
#   submit p99      API latency seen by clients (k6)
#   start delay     job start - scheduled time, exact percentiles (Postgres, not histogram_quantile: ADR-020)
#   drain           last job finished - submit stopped; > a few seconds means the system fell behind
param(
    [int]$Rate = 100,
    [int]$Duration = 60,
    [int]$JobMs = 10,
    [int]$HighPct = 0,                 # ADR-010: % of jobs submitted as HIGH priority (rest NORMAL)
    [int]$DrainTimeoutSeconds = 300,
    [string]$Prometheus = "http://localhost:9091"
)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; that is not an error
$root = Split-Path $PSScriptRoot -Parent
$runId = "load-$Rate" + $(if ($HighPct -gt 0) { "-h$HighPct" } else { "" }) + "-$(Get-Date -Format HHmmss)"

function Invoke-Sql([string]$sql) {
    docker compose -f "$root/docker-compose.yml" exec -T postgres psql -U jobs -d jobs -At -c $sql
}

# Keep Windows awake while this process runs. A laptop that drops into Modern Standby mid-run freezes
# every container and turns the numbers into garbage (it happened: a 60 s run "took" 2.5 h).
Add-Type -Namespace Win32 -Name Power -MemberDefinition `
    '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
# PowerShell 5.1 reads 0x80000003 as a negative Int32, so build the UInt32 from hex text.
[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000003', 16))   # CONTINUOUS + SYSTEM + DISPLAY_REQUIRED

Write-Host "== $runId : $Rate jobs/s for $Duration s, job length $JobMs ms ==" -ForegroundColor Cyan
$started = Get-Date
Get-Content "$root/ops/k6/submit-load.js" -Raw | docker run --rm -i --network job-scheduler_default `
    -e RATE=$Rate -e DURATION="${Duration}s" -e RUN_ID=$runId -e JOB_MS=$JobMs -e HIGH_PCT=$HighPct `
    grafana/k6:1.0.0 run --quiet - 2>&1 |
    Select-String -Pattern "http_req_duration|http_req_failed|http_reqs|dropped_iterations|checks|THRESHOLD|crossed" |
    ForEach-Object { "  k6 " + $_.Line.Trim() }
$k6Seconds = ((Get-Date) - $started).TotalSeconds
# k6 needs Duration + a few seconds of startup and its own graceful stop. Much more = the machine paused.
$invalid = $k6Seconds -gt $Duration + 60

Write-Host "Waiting for all $runId jobs to finish..."
$deadline = (Get-Date).AddSeconds($DrainTimeoutSeconds)
do {
    $open = [int](Invoke-Sql "SELECT count(*) FROM job_run r JOIN job j ON j.id = r.job_id
        WHERE j.payload->>'loadRun' = '$runId' AND r.status NOT IN ('SUCCEEDED','DEAD','CANCELLED')")
    if ($open -gt 0) { Start-Sleep -Seconds 2 }
} while ($open -gt 0 -and (Get-Date) -lt $deadline)
if ($open -gt 0) { Write-Host "  TIMEOUT: $open runs still open" -ForegroundColor Red }
$window = [int]((Get-Date) - $started).TotalSeconds + 15

$stats = Invoke-Sql @"
WITH j AS (SELECT id, created_at FROM job WHERE payload->>'loadRun' = '$runId'),
     a AS (SELECT j.created_at, r.id AS run_id, r.status, a.started_at, a.finished_at, a.attempt_no,
                  CASE WHEN a.attempt_no = 1 THEN extract(epoch FROM a.started_at - r.next_attempt_at) END AS d
           FROM j JOIN job_run r ON r.job_id = j.id LEFT JOIN job_attempt a ON a.run_id = r.id)
SELECT concat_ws('|',
  (SELECT count(*) FROM j),
  count(DISTINCT run_id) FILTER (WHERE status = 'SUCCEEDED'),
  count(*) FILTER (WHERE attempt_no > 1),
  round(extract(epoch FROM max(created_at) - min(created_at))::numeric, 1),
  round(((SELECT count(*) FROM j) / nullif(extract(epoch FROM max(created_at) - min(created_at)), 0))::numeric, 0),
  round(percentile_cont(0.50) WITHIN GROUP (ORDER BY d)::numeric, 3),
  round(percentile_cont(0.95) WITHIN GROUP (ORDER BY d)::numeric, 3),
  round(percentile_cont(0.99) WITHIN GROUP (ORDER BY d)::numeric, 3),
  round(max(d)::numeric, 3),
  round(100.0 * count(*) FILTER (WHERE d <= 2) / nullif(count(d), 0), 1),
  round(extract(epoch FROM max(finished_at) - max(created_at))::numeric, 1),
  round((count(finished_at) / nullif(extract(epoch FROM max(finished_at) - min(started_at)), 0))::numeric, 0))
FROM a
"@
$f = $stats -split '\|'

function Get-PromMax([string]$expr) {
    $q = "max_over_time(($expr)[${window}s:1s])"
    try {
        $r = Invoke-RestMethod "$Prometheus/api/v1/query?query=$([uri]::EscapeDataString($q))"
        [math]::Round([double]$r.data.result[0].value[1], 2)
    } catch { "n/a" }
}

Write-Host ""
Write-Host "Result $runId (exact, from Postgres)" -ForegroundColor Cyan
"  jobs submitted        {0}  (succeeded {1}, extra attempts {2})" -f $f[0], $f[1], $f[2]
"  achieved submit rate  {0} jobs/s over {1} s" -f $f[4], $f[3]
"  start delay           p50 {0} s | p95 {1} s | p99 {2} s | max {3} s" -f $f[5], $f[6], $f[7], $f[8]
"  started within 2 s    {0} %" -f $f[9]
"  drain after submit    {0} s  (last job finished - last job submitted)" -f $f[10]
"  processed rate        {0} jobs/s  (attempts finished / first start to last finish)" -f $f[11]
Write-Host "Peak during run (Prometheus)" -ForegroundColor Cyan
"  busy handler slots    {0} of {1}" -f (Get-PromMax "sum(worker_handler_slots_busy)"), (Get-PromMax "sum(worker_handler_slots)")
"  oldest due run        {0} s" -f (Get-PromMax "max(runs_oldest_due_seconds)")
"  queued (in Kafka)     {0}" -f (Get-PromMax "max(runs_backlog{state='queued'})")
"  due (wait for poll)   {0}" -f (Get-PromMax "max(runs_backlog{state='due'})")
"  scheduler batch max   {0}" -f (Get-PromMax "max(scheduler_batch_size_max)")
"  worker DB pool wait   {0} threads waiting for a connection (pool size {1})" -f (Get-PromMax "max(hikaricp_connections_pending{job='worker'})"), (Get-PromMax "max(hikaricp_connections_max{job='worker'})")

if ($HighPct -gt 0) {
    Write-Host "Start delay by priority (exact, first attempts)" -ForegroundColor Cyan
    Invoke-Sql @"
SELECT concat_ws(' ', rpad(CASE r.priority WHEN 0 THEN 'HIGH' WHEN 1 THEN 'NORMAL' ELSE 'LOW' END, 8),
  'n=' || count(*),
  'p50=' || round(percentile_cont(0.50) WITHIN GROUP (ORDER BY d)::numeric, 3) || 's',
  'p95=' || round(percentile_cont(0.95) WITHIN GROUP (ORDER BY d)::numeric, 3) || 's',
  'p99=' || round(percentile_cont(0.99) WITHIN GROUP (ORDER BY d)::numeric, 3) || 's',
  'max=' || round(max(d)::numeric, 3) || 's')
FROM (SELECT r.priority, extract(epoch FROM a.started_at - r.next_attempt_at) AS d
      FROM job j JOIN job_run r ON r.job_id = j.id JOIN job_attempt a ON a.run_id = r.id AND a.attempt_no = 1
      WHERE j.payload->>'loadRun' = '$runId') r
GROUP BY r.priority ORDER BY r.priority
"@ | ForEach-Object { "  $_" }
}

if ($invalid) {
    Write-Host ("INVALID RUN: k6 took {0:N0} s for a {1} s test. The machine paused (sleep?). Discard these numbers." -f $k6Seconds, $Duration) -ForegroundColor Red
}
[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000000', 16))   # ES_CONTINUOUS only: normal sleep rules again

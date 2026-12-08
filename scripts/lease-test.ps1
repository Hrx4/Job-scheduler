# Lease experiment (ADR-009): for one lease / heartbeat setting, measure
#   1. recovery: SIGKILL a worker mid-job, time until attempt 2 starts (runs chaos-kill-worker.ps1), and
#   2. false takeovers: long healthy jobs keep running while a big backlog loads Postgres; any of them that loses
#      its lease (LEASE_EXPIRED / ABANDONED / a second attempt) is a false takeover. The largest gap between two
#      lease renewals is the closest we came to one: margin = lease - max gap.
#
# Needs the stack running:  docker compose --profile apps up -d --build
# Usage:                    powershell -File scripts/lease-test.ps1 -Lease 20 -HeartbeatMs 5000
param(
    [int]$Lease = 30,
    [int]$HeartbeatMs = 10000,
    [int]$Trials = 3,
    [int]$LongJobs = 6,
    [int]$LongJobMs = 60000,
    [int]$Backlog = 30000,
    [string]$BaseUrl = "http://localhost:8080",
    [string]$ApiKey = "dev-key",
    [string]$Prometheus = "http://localhost:9091"
)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; that is not an error
$root = Split-Path $PSScriptRoot -Parent
$compose = @("compose", "-f", "$root/docker-compose.yml", "--profile", "apps")
$headers = @{ "X-API-Key" = $ApiKey }
$runId = "lease$Lease-hb$HeartbeatMs-$(Get-Date -Format HHmmss)"

# Keep Windows awake (see load-test.ps1: Modern Standby ruined a run).
Add-Type -Namespace Win32 -Name Power -MemberDefinition `
    '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000003', 16))

function Invoke-Sql([string]$sql) {
    docker @compose exec -T postgres psql -U jobs -d jobs -At -c $sql
}
function Get-Prom([string]$expr) {
    try {
        $r = Invoke-RestMethod "$Prometheus/api/v1/query?query=$([uri]::EscapeDataString($expr))"
        if ($r.data.result.Count -eq 0) { return "n/a" }
        [math]::Round([double]$r.data.result[0].value[1], 2)
    } catch { "n/a" }
}

Write-Host "== $runId : lease $Lease s, heartbeat $HeartbeatMs ms ==" -ForegroundColor Cyan

# 0. Recreate the workers with this setting (compose reads LEASE_SECONDS / HEARTBEAT_MS, see docker-compose.yml).
$env:LEASE_SECONDS = "$Lease"
$env:HEARTBEAT_MS = "$HeartbeatMs"
docker @compose up -d --scale worker=2 worker 2>&1 | Out-Null
$deadline = (Get-Date).AddSeconds(120)
do {
    Start-Sleep -Seconds 3
    $up = Get-Prom "count(up{job='worker'} == 1)"
} while ("$up" -ne "2" -and (Get-Date) -lt $deadline)
Start-Sleep -Seconds 15   # consumer group rebalance
$cfg = docker @compose exec -T worker printenv JOBS_LEASE_SECONDS JOBS_HEARTBEAT_INTERVAL_MS
Write-Host "  workers up: $up, worker env: $($cfg -join ' / ')"

# 1. Recovery after a crash. The child script inherits LEASE_SECONDS / HEARTBEAT_MS, so its
#    "up --no-recreate" restarts the killed worker with the same setting.
Write-Host "`n-- recovery: $Trials kills --" -ForegroundColor Cyan
& powershell -NoProfile -File "$PSScriptRoot/chaos-kill-worker.ps1" -Trials $Trials -BaseUrl $BaseUrl -ApiKey $ApiKey
Start-Sleep -Seconds 20   # let the group settle after the last restart

# 2. False takeovers under load: start the long jobs, wait until all run, then drop the backlog on Postgres.
Write-Host "`n-- false takeovers: $LongJobs jobs of $LongJobMs ms under a $Backlog-run backlog --" -ForegroundColor Cyan
$stressStart = Get-Date
$body = @{ type = "GENERATE_REPORT"; payload = @{ durationMs = $LongJobMs; loadRun = $runId; long = $true };
           timeoutSeconds = [int]($LongJobMs / 1000 * 3); maxRetries = 3 } | ConvertTo-Json -Compress
for ($i = 0; $i -lt $LongJobs; $i++) {
    Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/jobs" -Headers $headers -ContentType "application/json" -Body $body | Out-Null
}
$deadline = (Get-Date).AddSeconds(60)
do {
    Start-Sleep -Seconds 1
    $running = [int](Invoke-Sql "SELECT count(*) FROM job_run r JOIN job j ON j.id = r.job_id
        WHERE j.payload->>'loadRun' = '$runId' AND r.status = 'RUNNING'")
} while ($running -lt $LongJobs -and (Get-Date) -lt $deadline)
Write-Host "  long jobs running: $running"

Invoke-Sql @"
WITH j AS (
  INSERT INTO job (id, type, payload, status, priority)
  SELECT gen_random_uuid(), 'GENERATE_REPORT', jsonb_build_object('durationMs', 10, 'loadRun', '$runId'), 'ACTIVE', 1
  FROM generate_series(1, $Backlog)
  RETURNING id)
INSERT INTO job_run (id, job_id, due_at, status, next_attempt_at, priority)
SELECT gen_random_uuid(), id, now(), 'PENDING', now(), 1 FROM j
"@ | Out-Null

$deadline = (Get-Date).AddSeconds(900)
do {
    Start-Sleep -Seconds 3
    $open = [int](Invoke-Sql "SELECT count(*) FROM job_run r JOIN job j ON j.id = r.job_id
        WHERE j.payload->>'loadRun' = '$runId' AND r.status NOT IN ('SUCCEEDED','DEAD','CANCELLED')")
} while ($open -gt 0 -and (Get-Date) -lt $deadline)
if ($open -gt 0) { Write-Host "  TIMEOUT: $open runs still open" -ForegroundColor Red }
Start-Sleep -Seconds 20   # two Prometheus scrapes after the last heartbeat
$window = [int]((Get-Date) - $stressStart).TotalSeconds

$f = (Invoke-Sql @"
SELECT concat_ws('|',
  count(DISTINCT r.id) FILTER (WHERE j.payload ? 'long' AND r.status = 'SUCCEEDED'),
  count(*) FILTER (WHERE j.payload ? 'long' AND a.outcome IN ('LEASE_EXPIRED','ABANDONED')),
  count(*) FILTER (WHERE a.attempt_no > 1),
  count(DISTINCT r.id) FILTER (WHERE r.status = 'SUCCEEDED'),
  count(DISTINCT r.id))
FROM job j JOIN job_run r ON r.job_id = j.id LEFT JOIN job_attempt a ON a.run_id = r.id
WHERE j.payload->>'loadRun' = '$runId'
"@) -split '\|'

Write-Host ""
Write-Host "Result $runId" -ForegroundColor Cyan
"  long jobs succeeded       {0} of {1}" -f $f[0], $LongJobs
"  false takeovers           {0}  (long-job attempts LEASE_EXPIRED/ABANDONED; extra attempts overall: {1})" -f $f[1], $f[2]
"  all runs succeeded        {0} of {1}" -f $f[3], $f[4]
"  heartbeat gap max         {0} s  (lease {1} s, so margin {2} s)" -f ($g = Get-Prom "max(max_over_time(job_heartbeat_gap_seconds_max[${window}s]))"), $Lease, $(if ($g -ne 'n/a') { [math]::Round($Lease - $g, 2) } else { 'n/a' })
"  heartbeat gap avg         {0} s" -f (Get-Prom "sum(increase(job_heartbeat_gap_seconds_sum[${window}s])) / sum(increase(job_heartbeat_gap_seconds_count[${window}s]))")
"  heartbeats ok/lost/error  {0} / {1} / {2}" -f (Get-Prom "sum(increase(job_heartbeats_total{result='ok'}[${window}s]))"), (Get-Prom "sum(increase(job_heartbeats_total{result='lost'}[${window}s]))"), (Get-Prom "sum(increase(job_heartbeats_total{result='error'}[${window}s]))")
"  heartbeat writes          {0} per running job per second" -f ([math]::Round(1000 / $HeartbeatMs, 2))

[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000000', 16))

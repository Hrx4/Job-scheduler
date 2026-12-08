# Drain test (ADR-011): how fast do scheduler + N workers clear a backlog?
#
# Unlike load-test.ps1 there is no API and no k6: the backlog is inserted straight into Postgres, all due at once,
# so the whole laptop CPU goes to the parts being measured. Throughput = runs finished / (last finish - first start).
#
# Needs the stack running:  docker compose --profile apps up -d --build
# Usage:                    powershell -File scripts/drain-test.ps1 -Workers 3 [-Jobs 30000] [-JobMs 10]
param(
    [int]$Workers = 2,
    [int]$Jobs = 30000,
    [int]$JobMs = 10,
    [int]$TimeoutSeconds = 600,
    [string]$Prometheus = "http://localhost:9091"
)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; that is not an error
$root = Split-Path $PSScriptRoot -Parent
$compose = @("compose", "-f", "$root/docker-compose.yml", "--profile", "apps")
$runId = "drain-w$Workers-$(Get-Date -Format HHmmss)"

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

Write-Host "== $runId : $Workers workers, $Jobs runs of $JobMs ms ==" -ForegroundColor Cyan

# 1. Scale and wait until every worker is scraped and its consumers own partitions.
docker @compose up -d --no-recreate --scale "worker=$Workers" worker 2>&1 | Out-Null
$deadline = (Get-Date).AddSeconds(120)
do {
    Start-Sleep -Seconds 3
    $up = Get-Prom "count(up{job='worker'} == 1)"
} while ("$up" -ne "$Workers" -and (Get-Date) -lt $deadline)
Start-Sleep -Seconds 15   # consumer group rebalance after scaling
Write-Host "  workers up: $up"

# 2. Kafka view: consumers in the group, and how many got no partition at all (more consumers than partitions).
#    The tool lists partition numbers without topic names, so this counts all three topics together.
$groupLines = docker @compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 `
    --describe --group workers --members 2>$null
$members = @($groupLines | Select-String "^\s*workers\s")
$idle = @($groupLines | Select-String "^\s*workers\s+\S+\s+\S+\s+\S+\s+0\s*$")
Write-Host ("  consumers in group: {0}  (with 0 partitions: {1})" -f $members.Count, $idle.Count)

# 3. Insert the backlog: one job + one due run each, in one transaction, so it all becomes due together.
Invoke-Sql @"
WITH j AS (
  INSERT INTO job (id, type, payload, status, priority)
  SELECT gen_random_uuid(), 'GENERATE_REPORT', jsonb_build_object('durationMs', $JobMs, 'loadRun', '$runId'), 'ACTIVE', 1
  FROM generate_series(1, $Jobs)
  RETURNING id)
INSERT INTO job_run (id, job_id, due_at, status, next_attempt_at, priority)
SELECT gen_random_uuid(), id, now(), 'PENDING', now(), 1 FROM j
"@ | Out-Null
$inserted = Get-Date
Write-Host "  inserted $Jobs runs, waiting for the drain..."

# 4. Wait until every run is finished.
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$peakCpu = 0
do {
    Start-Sleep -Seconds 2
    $cpu = Get-Prom "max(system_cpu_usage{job='worker'})"
    if ($cpu -ne "n/a" -and $cpu -gt $peakCpu) { $peakCpu = $cpu }
    $open = [int](Invoke-Sql "SELECT count(*) FROM job_run r JOIN job j ON j.id = r.job_id
        WHERE j.payload->>'loadRun' = '$runId' AND r.status NOT IN ('SUCCEEDED','DEAD','CANCELLED')")
} while ($open -gt 0 -and (Get-Date) -lt $deadline)
if ($open -gt 0) { Write-Host "  TIMEOUT: $open runs still open" -ForegroundColor Red }
$wall = ((Get-Date) - $inserted).TotalSeconds

# 5. Exact numbers from Postgres; rates over the last minute from Prometheus (the drain is the last minute's work).
$f = (Invoke-Sql @"
SELECT concat_ws('|', count(*) FILTER (WHERE r.status = 'SUCCEEDED'), count(*) FILTER (WHERE a.attempt_no > 1),
  round((count(a.finished_at) / nullif(extract(epoch FROM max(a.finished_at) - min(a.started_at)), 0))::numeric, 0),
  round(extract(epoch FROM max(a.finished_at) - min(a.started_at))::numeric, 1),
  count(DISTINCT a.worker_id))
FROM job j JOIN job_run r ON r.job_id = j.id LEFT JOIN job_attempt a ON a.run_id = r.id
WHERE j.payload->>'loadRun' = '$runId'
"@) -split '\|'

Write-Host ""
Write-Host "Result $runId" -ForegroundColor Cyan
"  succeeded             {0} of {1}  (extra attempts {2})" -f $f[0], $Jobs, $f[1]
"  throughput            {0} runs/s  (drained in {1} s; workers that ran jobs: {2})" -f $f[2], $f[3], $f[4]
"  per worker            {0} runs/s" -f ([math]::Round([double]$f[2] / $Workers, 0))
"  slot hold avg         {0} ms  (job {1} ms + DB work around it)" -f (Get-Prom "1000 * sum(rate(worker_slot_hold_seconds_sum[1m])) / sum(rate(worker_slot_hold_seconds_count[1m]))"), $JobMs
"  claim avg             {0} ms" -f (Get-Prom "1000 * sum(rate(worker_claim_seconds_sum[1m])) / sum(rate(worker_claim_seconds_count[1m]))")
"  slot wait avg NORMAL  {0} ms" -f (Get-Prom "1000 * sum(rate(worker_slot_wait_seconds_sum{priority='NORMAL'}[1m])) / sum(rate(worker_slot_wait_seconds_count{priority='NORMAL'}[1m]))")
"  scheduler queued/s    {0}  (poll avg {1} ms)" -f (Get-Prom "sum(rate(runs_queued_total[1m]))"), (Get-Prom "1000 * sum(rate(scheduler_poll_seconds_sum[1m])) / sum(rate(scheduler_poll_seconds_count[1m]))")
"  peak host CPU         {0} %" -f ([math]::Round($peakCpu * 100, 0))
"  nacks in last minute  {0}" -f (Get-Prom "sum(increase(worker_nacks_total[1m]))")

[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000000', 16))

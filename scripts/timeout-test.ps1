# Timeout experiment (ADR-012): how long do the job types really take, and what happens when one hangs?
#   1. Normal durations: N runs of each type (HTTP_CALLBACK against a local httpbin, never the internet).
#   2. Hangs: a callback whose server never answers in time, a refused connection, a 503, and a report that
#      runs past its job timeout. For each: which limit fired (handler's own vs the job timeout), and when.
# All numbers come from job_attempt in Postgres (exact).
#
# Needs:  docker compose --profile apps up -d --build ; docker compose --profile tools up -d httpbin
# Usage:  powershell -File scripts/timeout-test.ps1 [-PerType 300]
param(
    [int]$PerType = 300
)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; that is not an error
$root = Split-Path $PSScriptRoot -Parent
$compose = @("compose", "-f", "$root/docker-compose.yml", "--profile", "apps", "--profile", "tools")
$runId = "timeout-$(Get-Date -Format HHmmss)"

Add-Type -Namespace Win32 -Name Power -MemberDefinition `
    '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000003', 16))

function Invoke-Sql([string]$sql) {
    docker @compose exec -T postgres psql -U jobs -d jobs -At -c $sql
}
# Insert $count jobs with one due run each. $payload is a jsonb SQL expression; "case" tags the row for the report.
function Add-Jobs([string]$case, [string]$type, [string]$payload, [int]$count, [int]$timeout = 300, [int]$retries = 0) {
    Invoke-Sql @"
WITH j AS (
  INSERT INTO job (id, type, payload, status, priority, timeout_seconds, max_retries)
  SELECT gen_random_uuid(), '$type', $payload || jsonb_build_object('loadRun', '$runId', 'case', '$case'), 'ACTIVE', 1, $timeout, $retries
  FROM generate_series(1, $count)
  RETURNING id)
INSERT INTO job_run (id, job_id, due_at, status, next_attempt_at, priority)
SELECT gen_random_uuid(), id, now(), 'PENDING', now(), 1 FROM j
"@ | Out-Null
}

Write-Host "== $runId ==" -ForegroundColor Cyan
docker @compose up -d httpbin 2>&1 | Out-Null

# 1. Normal durations.
Add-Jobs "email"    "SEND_EMAIL"      "jsonb_build_object('to', 'test@example.com')" $PerType
Add-Jobs "callback" "HTTP_CALLBACK"   "jsonb_build_object('url', 'http://httpbin:8080/status/200')" $PerType
Add-Jobs "report"   "GENERATE_REPORT" "jsonb_build_object('durationMs', 100)" $PerType

# 2. Hangs and failures (3 each, no retries so each case is one attempt).
Add-Jobs "callback-hang-60s" "HTTP_CALLBACK"   "jsonb_build_object('url', 'http://httpbin:8080/delay/60')" 3
Add-Jobs "callback-refused"  "HTTP_CALLBACK"   "jsonb_build_object('url', 'http://httpbin:9/')" 3
Add-Jobs "callback-503"      "HTTP_CALLBACK"   "jsonb_build_object('url', 'http://httpbin:8080/status/503')" 3
Add-Jobs "report-hang-t10"   "GENERATE_REPORT" "jsonb_build_object('durationMs', 600000)" 3 -timeout 10
Add-Jobs "report-hang-t20"   "GENERATE_REPORT" "jsonb_build_object('durationMs', 600000)" 3 -timeout 20
Write-Host "  inserted, waiting..."

$deadline = (Get-Date).AddSeconds(300)
do {
    Start-Sleep -Seconds 3
    $open = [int](Invoke-Sql "SELECT count(*) FROM job_run r JOIN job j ON j.id = r.job_id
        WHERE j.payload->>'loadRun' = '$runId' AND r.status NOT IN ('SUCCEEDED','DEAD','CANCELLED')")
} while ($open -gt 0 -and (Get-Date) -lt $deadline)
if ($open -gt 0) { Write-Host "  TIMEOUT: $open runs still open" -ForegroundColor Red }
Start-Sleep -Seconds 10
$busy = docker @compose exec -T worker sh -c "curl -s localhost:8082/actuator/prometheus | grep '^worker_handler_slots_busy'"

Write-Host ""
Write-Host "Result $runId (seconds, from job_attempt)" -ForegroundColor Cyan
docker @compose exec -T postgres psql -U jobs -d jobs -c @"
SELECT j.payload->>'case' AS "case", j.timeout_seconds AS job_timeout, a.outcome, count(*) n,
  round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM a.finished_at - a.started_at))::numeric, 3) p50,
  round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM a.finished_at - a.started_at))::numeric, 3) p99,
  round(max(extract(epoch FROM a.finished_at - a.started_at))::numeric, 3) max,
  left(min(a.error), 70) AS error
FROM job j JOIN job_run r ON r.job_id = j.id JOIN job_attempt a ON a.run_id = r.id
WHERE j.payload->>'loadRun' = '$runId'
GROUP BY 1, 2, 3 ORDER BY 1, 3
"@
"handler slots busy after the run (one worker): $($busy -join ' ')"

[void][Win32.Power]::SetThreadExecutionState([Convert]::ToUInt32('80000000', 16))

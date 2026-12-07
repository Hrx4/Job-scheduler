// Submit load: POST /api/v1/jobs at a fixed arrival rate.
//
// constant-arrival-rate starts RATE requests per second whether or not earlier ones have returned,
// so a slow API cannot quietly lower the load (a closed loop of N users would). If k6 runs out of
// VUs it reports dropped_iterations: that means the load was NOT delivered and the run is invalid.
//
// Every job is tagged with payload.loadRun so scripts/load-test.ps1 can measure exactly these jobs
// in Postgres afterwards (start delay, drain time). k6 only measures the submit API.
//
// Run through the wrapper: powershell -File scripts/load-test.ps1 -Rate 500
import http from 'k6/http';
import { check } from 'k6';

const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '60s';
const RUN_ID = __ENV.RUN_ID || `load-${RATE}`;
const BASE_URL = __ENV.BASE_URL || 'http://api:8080';
const JOB_MS = Number(__ENV.JOB_MS || 10);
// ADR-010: share of jobs submitted as HIGH priority (rest NORMAL). 0 = all NORMAL.
const HIGH_PCT = Number(__ENV.HIGH_PCT || 0);

export const options = {
  scenarios: {
    submit: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(50, RATE / 2),
      maxVUs: RATE * 4,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const params = { headers: { 'Content-Type': 'application/json', 'X-API-Key': 'dev-key' } };

export default function () {
  const priority = Math.random() * 100 < HIGH_PCT ? 'HIGH' : 'NORMAL';
  const body = JSON.stringify({
    type: 'GENERATE_REPORT', priority, payload: { durationMs: JOB_MS, loadRun: RUN_ID },
  });
  const res = http.post(`${BASE_URL}/api/v1/jobs`, body, params);
  check(res, { 'status 201': (r) => r.status === 201 });
}

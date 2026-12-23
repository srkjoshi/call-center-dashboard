#!/usr/bin/env node
// Scale load test. Fires many concurrent signed runs at the webhook endpoint,
// measures throughput, ack latency and group-commit batching, then verifies
// every run's /api/stats against the answer the vendor simulator expects.
// Node 18+, no dependencies. Reuses simulator/sim.mjs read-only.
//
//   node loadtest/scale.mjs --url http://localhost:8080/webhooks/calls --secret local-dev-secret --runs 500
import { createHmac } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { build, CHECKS } from '../simulator/sim.mjs';

const USAGE = `usage: node loadtest/scale.mjs --url <webhook url> --secret <s> [--runs 500] [--concurrency 64]
       [--rate 0] [--seed 1] [--stats-url <url>] [--metrics-url <url>] [--timeout-ms 3000]
       [--settle-ms 30000] [--checks a,b,c]

  --runs N          runs to send, cycling through the checks (empty_run every 10th run by default)
  --concurrency C   max in-flight POSTs
  --rate R          target total requests/s, 0 = unlimited
  --checks a,b,c    cycle through exactly these checks (default: all; see simulator --list)
Prints a human summary to stderr and a JSON report to stdout.
Exit 0 if every event was delivered and every run's stats are correct, 1 otherwise, 2 on usage error.`;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.now();

class UsageError extends Error {}

// ---- arguments ----

const FLAGS = {
  url: null, secret: null, runs: 500, concurrency: 64, rate: 0, seed: 1, 'stats-url': null,
  'metrics-url': null, 'timeout-ms': 3000, 'settle-ms': 30000, checks: null,
};
const NUMERIC = ['runs', 'concurrency', 'rate', 'seed', 'timeout-ms', 'settle-ms'];

function parseArgs(argv) {
  const a = { ...FLAGS };
  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i];
    if (flag === '--help' || flag === '-h') return { help: true };
    const key = flag.startsWith('--') ? flag.slice(2) : null;
    if (!key || !(key in FLAGS)) throw new UsageError(`unknown argument: ${flag}`);
    const value = argv[++i];
    if (value === undefined || value.startsWith('--')) throw new UsageError(`missing value for ${flag}`);
    a[key] = value;
  }
  if (!a.url || !a.secret) throw new UsageError('--url and --secret are required');
  for (const k of NUMERIC) {
    a[k] = Number(a[k]);
    if (!Number.isInteger(a[k]) || a[k] < 0) throw new UsageError(`--${k} must be a non-negative integer`);
  }
  if (a.runs < 1 || a.concurrency < 1 || a['timeout-ms'] < 1) throw new UsageError('--runs, --concurrency and --timeout-ms must be >= 1');
  try {
    new URL(a.url);
  } catch {
    throw new UsageError(`invalid --url: ${a.url}`);
  }
  if (a.checks !== null) {
    a.checks = a.checks.split(',').filter(Boolean);
    const bad = a.checks.filter((c) => !CHECKS[c]);
    if (!a.checks.length || bad.length) throw new UsageError(`unknown check(s): ${bad.join(',') || '(none given)'}`);
  }
  return {
    url: a.url, secret: a.secret, runs: a.runs, concurrency: a.concurrency, rate: a.rate, seed: a.seed,
    statsUrl: a['stats-url'] ?? new URL('/api/stats', a.url).href,
    metricsUrl: a['metrics-url'] ?? new URL('/metrics', a.url).href,
    timeoutMs: a['timeout-ms'], settleMs: a['settle-ms'], checks: a.checks,
  };
}

// ---- plan generation and interleave ----

// Default rotation: every non-empty check in turn, with empty_run as every 10th run.
function checkFor(i, checks) {
  if (checks) return checks[i % checks.length];
  if (i % 10 === 9) return 'empty_run';
  const names = Object.keys(CHECKS).filter((k) => k !== 'empty_run');
  return names[(i - Math.floor(i / 10)) % names.length];
}

function makeRuns({ runs, seed, checks }, stamp) {
  return Array.from({ length: runs }, (_, i) => {
    const check = checkFor(i, checks);
    const runId = `scale-${check}-${seed}-${stamp}-${i}`;
    const { plan, expected } = build(check, seed + i, runId);
    return { check, runId, plan, expected };
  });
}

// Round-robin: one event from each run that still has events, in turn.
function interleave(runs) {
  const out = [];
  const longest = Math.max(0, ...runs.map((r) => r.plan.length));
  for (let k = 0; k < longest; k++) for (const r of runs) if (k < r.plan.length) out.push(r.plan[k]);
  return out;
}

// ---- pool and token bucket ----

// Token bucket shared by all workers; takes are serialised so they are served in order.
function tokenBucket(rate, burst = Math.max(1, Math.ceil(rate / 20))) {
  if (!rate) return async () => {};
  let tokens = burst;
  let last = now();
  let chain = Promise.resolve();
  const take = async () => {
    for (;;) {
      const t = now();
      tokens = Math.min(burst, tokens + ((t - last) * rate) / 1000);
      last = t;
      if (tokens >= 1) return void tokens--;
      await sleep(((1 - tokens) * 1000) / rate);
    }
  };
  return () => (chain = chain.then(take));
}

async function pool(items, concurrency, worker) {
  let next = 0;
  const lane = async () => {
    while (next < items.length) await worker(items[next++]);
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, lane));
}

// ---- poster with retry (same signing and retry policy as the vendor) ----

function statusKey(s) {
  if (s === 0 || s === 200 || s === 202 || s === 503) return String(s);
  return s >= 400 && s < 500 ? '4xx' : 'other';
}

async function postOnce(cfg, body) {
  const sig = 'sha256=' + createHmac('sha256', cfg.secret).update(body).digest('hex');
  const t = now();
  let status = 0; // timeout or network error
  try {
    const res = await fetch(cfg.url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': sig },
      body,
      signal: AbortSignal.timeout(cfg.timeoutMs),
    });
    status = res.status;
    await res.arrayBuffer();
  } catch {}
  return { status, ms: now() - t };
}

function makeDeliverer(cfg, take, stats) {
  return async (p) => {
    const got = [];
    for (let attempt = 0; attempt < 4; attempt++) {
      await take();
      const { status, ms } = await postOnce(cfg, p.body);
      stats.requests++;
      stats.latencies.push(ms);
      stats.statuses[statusKey(status)] = (stats.statuses[statusKey(status)] ?? 0) + 1;
      if (status >= 200 && status < 300) return;
      got.push(status);
      if (attempt === 3) break;
      stats.retries++;
      await sleep(300 * (attempt + 1));
    }
    stats.problems.push({ got, body: p.body.slice(0, 160) });
  };
}

// ---- percentile and metrics scrape ----

function percentile(sorted, p) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}

function parseBatchMetrics(text) {
  const read = (name) => {
    const m = text.match(new RegExp(`^${name}(?:\\{[^}]*\\})? (\\S+)$`, 'm'));
    return m ? Number(m[1]) : NaN;
  };
  const sum = read('ingest_batch_size_sum');
  const count = read('ingest_batch_size_count');
  return Number.isFinite(sum) && Number.isFinite(count) ? { sum, count } : null;
}

async function scrapeBatches(metricsUrl) {
  try {
    const res = await fetch(metricsUrl, { signal: AbortSignal.timeout(5000) });
    return res.ok ? parseBatchMetrics(await res.text()) : null;
  } catch {
    return null;
  }
}

function batchDelta(before, after) {
  if (!before || !after) return 'n/a';
  const batches = after.count - before.count;
  const events = after.sum - before.sum;
  return { batches, events, avg_batch_size: batches ? Math.round((events / batches) * 10) / 10 : 0 };
}

// ---- verifier ----

async function statsWrong(statsUrl, run) {
  const u = new URL(statsUrl);
  u.searchParams.set('run_id', run.runId);
  let actual = null;
  try {
    const res = await fetch(u, { signal: AbortSignal.timeout(10000) });
    actual = await res.json();
  } catch {}
  const get = (k) => (k.startsWith('agents.') ? actual?.agents?.[k.slice(7)] : actual?.[k]);
  const close = (k, e, a) => typeof a === 'number' && Math.abs(a - e) <= (/seconds|percent/.test(k) ? 0.5 : 0);
  return Object.keys(run.expected)
    .filter((k) => !close(k, run.expected[k], get(k)))
    .map((k) => ({ metric: k, expected: run.expected[k], actual: get(k) ?? null }));
}

// Polls until every run matches or settleMs elapses; returns the runs still wrong.
async function verify(cfg, runs, lastPostAt) {
  let pending = runs;
  let rounds = 0;
  for (;;) {
    rounds++;
    const still = [];
    await pool(pending, 32, async (run) => {
      const wrong = await statsWrong(cfg.statsUrl, run);
      if (wrong.length) still.push({ run, wrong });
    });
    pending = still.map((s) => s.run);
    const elapsed = now() - lastPostAt;
    if (!still.length || elapsed >= cfg.settleMs) return { still, rounds, catchUpMs: still.length ? null : elapsed };
    await sleep(250);
  }
}

// ---- report ----

function buildReport(cfg, runs, events, stats, sendMs, batching, v) {
  const sorted = [...stats.latencies].sort((a, b) => a - b);
  const r1 = (x) => Math.round(x * 10) / 10;
  const correct = runs.length - v.still.length;
  return {
    config: { url: cfg.url, stats_url: cfg.statsUrl, metrics_url: cfg.metricsUrl, runs: cfg.runs, concurrency: cfg.concurrency, rate: cfg.rate, seed: cfg.seed, timeout_ms: cfg.timeoutMs, settle_ms: cfg.settleMs },
    events,
    send_ms: Math.round(sendMs),
    requests: stats.requests,
    req_per_s: r1(stats.requests / (sendMs / 1000)),
    statuses: stats.statuses,
    retries: stats.retries,
    delivery_problems: stats.problems.length,
    delivery_problem_samples: stats.problems.slice(0, 10),
    ack_latency_ms: { p50: r1(percentile(sorted, 50)), p95: r1(percentile(sorted, 95)), p99: r1(percentile(sorted, 99)), max: r1(sorted.at(-1) ?? 0) },
    batching,
    verification: {
      correct, total: runs.length, polls: v.rounds,
      catch_up_ms: v.catchUpMs === null ? null : Math.round(v.catchUpMs),
      mismatches: v.still.slice(0, 10).map((s) => ({ run_id: s.run.runId, check: s.run.check, wrong_metrics: s.wrong })),
    },
    pass: stats.problems.length === 0 && v.still.length === 0,
  };
}

function summarize(r) {
  const b = r.batching === 'n/a' ? 'n/a' : `${r.batching.batches} batches, avg ${r.batching.avg_batch_size} events/batch`;
  const l = r.ack_latency_ms;
  const lines = [
    `runs ${r.config.runs}, events ${r.events}, concurrency ${r.config.concurrency}, rate ${r.config.rate || 'unlimited'}`,
    `sent ${r.requests} requests in ${(r.send_ms / 1000).toFixed(2)} s = ${r.req_per_s} req/s, retries ${r.retries}, delivery problems ${r.delivery_problems}`,
    `statuses ${Object.entries(r.statuses).map(([k, n]) => `${k}:${n}`).join(' ')}`,
    `ack latency ms p50 ${l.p50} p95 ${l.p95} p99 ${l.p99} max ${l.max}`,
    `group commit ${b}`,
    `verified ${r.verification.correct}/${r.verification.total} runs correct, catch-up ${r.verification.catch_up_ms ?? '-'} ms after last POST`,
    ...r.verification.mismatches.map((m) => `  WRONG ${m.run_id}: ${m.wrong_metrics.map((w) => `${w.metric} expected ${w.expected} got ${w.actual}`).join('; ')}`),
    r.pass ? 'PASS' : 'FAIL',
  ];
  console.error(lines.join('\n'));
}

// ---- main ----

async function main(cfg) {
  const runs = makeRuns(cfg, Date.now().toString(36));
  const plan = interleave(runs);
  const stats = { requests: 0, retries: 0, statuses: {}, latencies: [], problems: [] };
  const before = await scrapeBatches(cfg.metricsUrl);
  const t0 = now();
  await pool(plan, cfg.concurrency, makeDeliverer(cfg, tokenBucket(cfg.rate), stats));
  const lastPostAt = now();
  const v = await verify(cfg, runs, lastPostAt);
  const batching = batchDelta(before, await scrapeBatches(cfg.metricsUrl));
  return buildReport(cfg, runs, plan.length, stats, lastPostAt - t0, batching, v);
}

let cfg;
try {
  cfg = parseArgs(process.argv.slice(2));
} catch (e) {
  if (!(e instanceof UsageError)) throw e;
  console.error(`${e.message}\n${USAGE}`);
  process.exit(2);
}
if (cfg.help) {
  console.log(USAGE);
  process.exit(0);
}
const report = await main(cfg);
console.log(JSON.stringify(report, null, 2));
summarize(report);
process.exit(report.pass ? 0 : 1);

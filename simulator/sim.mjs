#!/usr/bin/env node
// Call-event simulator. Plays the telephony vendor: POSTs signed webhooks to
// your endpoint, then checks GET /api/stats against the known answer.
// It runs a list of named checks, each one a small run with its own run_id
// that isolates one behaviour. Node 18+, no dependencies.
//
//   node sim.mjs --url https://your-app/webhooks/calls --secret s3cret --pack clean
//   options: --pack <name>|all   --check <name>   --list
//            --seed 1  --rate 30  --stats-url <url>  --dry-run
import { createHmac } from 'node:crypto';
import { pathToFileURL } from 'node:url';

export const CHECKS = {
  // clean: a well-behaved vendor
  baseline: { pack: 'clean', about: 'Ordered stream, every call completes or is abandoned', calls: 15 },
  open_calls: { pack: 'clean', about: 'Some calls are still waiting or in progress when the run ends', calls: 12, open: true },
  skipped_ringing: { pack: 'clean', about: 'call.ringing is never sent', calls: 10, ringing: 0 },
  agent_statuses: { pack: 'clean', about: 'Agents on break and offline', calls: 8, extraAgents: true },
  empty_run: { pack: 'clean', about: 'Stats for a run with no events', calls: 0 },
  // messy: a normal vendor
  duplicates: { pack: 'messy', about: 'Same event delivered more than once', calls: 15, open: true, dupes: 0.3 },
  out_of_order: { pack: 'messy', about: 'Events arrive out of order, calls and agents', calls: 15, open: true, shuffle: true },
  late_after_end: { pack: 'messy', about: 'call.ringing arrives after the call has ended', calls: 8, lateRinging: true },
  sla_boundary: { pack: 'messy', about: 'Waits of exactly 20.000s and 20.001s', calls: 6, waits: [20000, 20000, 20001, 20001, 19999, 5000] },
  unannounced_agent: { pack: 'messy', about: 'An agent takes calls but never sends a status event', calls: 8, unannounced: true },
};
const PACKS = [...new Set(Object.values(CHECKS).map((c) => c.pack)), 'all'];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const round1 = (x) => Math.round(x * 10) / 10;

function mulberry32(a) {
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Builds the delivery plan and the expected stats for one check.
export function build(name, seed, runId) {
  const o = CHECKS[name];
  const rand = mulberry32(seed);
  const T0 = Date.parse('2026-01-15T23:50:00Z');
  let n = 0;
  const ev = (type, atMs, fields) => ({
    event_id: `${runId}-e${++n}`,
    run_id: runId,
    type,
    occurred_at: new Date(atMs).toISOString(),
    ...fields,
  });
  const events = [];

  const agents = [];
  const setStatus = (a, status, at) => {
    a.status = status;
    if (!a.silent) events.push(ev('agent.status_changed', at, { agent_id: a.id, data: { status, name: a.name } }));
  };
  const newAgent = () => {
    const i = agents.length + 1;
    const a = { id: `${runId}-a${i}`, name: `Agent ${i}`, busyUntil: 0, silent: Boolean(o.unannounced) && i === 1 };
    agents.push(a);
    setStatus(a, 'available', T0 - 60000 + i);
    return a;
  };

  const calls = [];
  for (let i = 0; i < o.calls; i++) {
    const call_id = `${runId}-c${i + 1}`;
    const q = T0 + i * 15000 + Math.floor(rand() * 5000);
    const r = rand();
    const c = { outcome: null, wait: null };
    calls.push(c);
    let from = `+1555010${String(i).padStart(4, '0')}`;
    // The first few outcomes are fixed so every check covers every outcome it needs.
    let forced = o.waits
      ? 'completed'
      : o.open
        ? ['completed', 'abandoned', 'in_progress', 'waiting'][i]
        : ['completed', 'abandoned'][i];
    c.outcome =
      forced ??
      (o.open
        ? r < 0.55 ? 'completed' : r < 0.75 ? 'abandoned' : r < 0.9 ? 'in_progress' : 'waiting'
        : r < 0.7 ? 'completed' : 'abandoned');
    const wait = o.waits ? o.waits[i] : 2000 + Math.floor(rand() * 43000);

    events.push(ev('call.queued', q, { call_id, data: { from, queue: 'support' } }));
    if (c.outcome === 'abandoned') events.push(ev('call.ended', q + wait, { call_id, data: { reason: 'abandoned' } }));
    if (c.outcome === 'completed' || c.outcome === 'in_progress') {
      const at = q + wait;
      c.wait = wait / 1000;
      const a = agents.find((x) => x.busyUntil <= at) ?? newAgent();
      if (rand() < (o.ringing ?? 1)) events.push(ev('call.ringing', at - 1500, { call_id, agent_id: a.id }));
      events.push(ev('call.answered', at, { call_id, agent_id: a.id }));
      setStatus(a, 'on_call', at + 1);
      if (c.outcome === 'completed') {
        const end = at + 30000 + Math.floor(rand() * 120000);
        events.push(ev('call.ended', end, { call_id, data: { reason: 'completed' } }));
        setStatus(a, 'available', end + 1);
        a.busyUntil = end + 1;
      } else a.busyUntil = Infinity;
    }
  }

  if (o.extraAgents) {
    setStatus(newAgent(), 'break', T0 + 30000);
    setStatus(newAgent(), 'offline', T0 + 40000);
  }

  const answered = calls.filter((c) => c.wait !== null);
  let timed = answered;
  const count = (outcome) => calls.filter((c) => c.outcome === outcome).length;
  const offered = answered.length + count('abandoned');
  const agentCount = (status) => agents.filter((a) => !a.silent && a.status === status).length;
  const expected = {
    total_calls: calls.length,
    answered: answered.length,
    abandoned: count('abandoned'),
    in_progress: count('in_progress'),
    waiting: count('waiting'),
    avg_wait_seconds: timed.length ? round1(timed.reduce((s, c) => s + c.wait, 0) / timed.length) : 0,
    sla_percent: offered ? round1((100 * timed.filter((c) => c.wait <= 20).length) / offered) : 0,
    'agents.available': agentCount('available'),
    'agents.on_call': agentCount('on_call'),
    'agents.break': agentCount('break'),
    'agents.offline': agentCount('offline'),
  };

  events.sort((a, b) => (a.occurred_at < b.occurred_at ? -1 : a.occurred_at > b.occurred_at ? 1 : 0));
  if (o.lateRinging) {
    const late = events.filter((e) => e.type === 'call.ringing');
    events.splice(0, events.length, ...events.filter((e) => e.type !== 'call.ringing'), ...late);
  }
  const plan = events.map((e) => ({ body: JSON.stringify(e) }));

  if (o.shuffle)
    for (let i = 0; i < plan.length - 1; i++)
      if (rand() < 0.4) {
        const [x] = plan.splice(i, 1);
        plan.splice(Math.min(plan.length, i + 1 + Math.floor(rand() * 10)), 0, x);
      }
  if (o.dupes)
    for (let i = plan.length - 1; i >= 0; i--)
      if (rand() < o.dupes) plan.splice(Math.min(plan.length, i + 1 + Math.floor(rand() * 6)), 0, { ...plan[i] });
  return { plan, expected };
}

function statusOk(p, s) {
  return s >= 200 && s < 300;
}

async function post(url, secret, p, timeoutMs) {
  let key = secret;
  const sig = 'sha256=' + createHmac('sha256', key).update(p.body).digest('hex');
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': sig },
      body: p.body,
      signal: AbortSignal.timeout(timeoutMs),
    });
    return res.status;
  } catch {
    return 0; // timeout or network error
  }
}

async function deliver(url, secret, p, result, timeoutMs) {
  let statuses = [];
  let wanted = '2xx';
  for (let attempt = 0; attempt < 4; attempt++) {
    statuses = [await post(url, secret, p, timeoutMs)];
    if (statuses.every((s) => statusOk(p, s))) return;
    result.retries++;
    await sleep(300 * (attempt + 1));
  }
  result.delivery_problems.push({ expected_status: wanted, got: statuses, body: p.body.slice(0, 160) });
}

async function statsDiff(statsUrl, runId, expected) {
  const u = new URL(statsUrl);
  u.searchParams.set('run_id', runId);
  let actual = null;
  let error;
  try {
    actual = await (await fetch(u, { signal: AbortSignal.timeout(10000) })).json();
  } catch (e) {
    error = String(e);
  }
  const get = (k) => (k.startsWith('agents.') ? actual?.agents?.[k.slice(7)] : actual?.[k]);
  const close = (k, e, a) => typeof a === 'number' && Math.abs(a - e) <= (/seconds|percent/.test(k) ? 0.5 : 0);
  const wrong = Object.keys(expected)
    .filter((k) => !close(k, expected[k], get(k)))
    .map((k) => ({ metric: k, expected: expected[k], actual: get(k) ?? null }));
  return { wrong, error };
}

function finish(report) {
  report.passed = report.checks.filter((c) => c.pass).length;
  report.total = report.checks.length;
  report.pass = report.passed === report.total;
  return report;
}

const namesFor = (pack, check) => (check ? [check] : Object.keys(CHECKS).filter((k) => pack === 'all' || CHECKS[k].pack === pack));
const seedFor = (seed, name) => seed + Object.keys(CHECKS).indexOf(name);

export async function run({ url, secret, pack = 'clean', check, seed = 1, rate = 30, statsUrl, timeoutMs = 3000, settleMs = 1500 }) {
  statsUrl ??= new URL('/api/stats', url).href;
  const stamp = Date.now().toString(36);
  const report = { seed, stats_url: statsUrl, checks: [] };

  for (const name of namesFor(pack, check)) {
    const runId = `${name}-${seed}-${stamp}`;
    const { plan, expected } = build(name, seedFor(seed, name), runId);
    const result = { check: name, pack: CHECKS[name].pack, about: CHECKS[name].about, run_id: runId, requests: plan.length, retries: 0, delivery_problems: [] };
    for (const p of plan) {
      await deliver(url, secret, p, result, timeoutMs);
      await sleep(1000 / rate);
    }
    await sleep(settleMs); // let asynchronous processing finish
    const { wrong, error } = await statsDiff(statsUrl, runId, expected);
    Object.assign(result, { expected, wrong_metrics: wrong, ...(error && { stats_error: error }) });
    result.pass = result.delivery_problems.length === 0 && wrong.length === 0;
    report.checks.push(result);
  }
  return finish(report);
}

function summary(report) {
  for (const c of report.checks) {
    const why = [
      c.delivery_problems?.length && `${c.delivery_problems.length} unexpected responses`,
      ...(c.wrong_metrics ?? []).map((w) => `${w.metric} expected ${w.expected} got ${w.actual}`),
    ].filter(Boolean);
    console.error(`${c.pass ? 'PASS' : 'FAIL'}  ${c.check.padEnd(22)} ${why.join('; ')}`);
  }
  console.error(`${report.passed} of ${report.total} checks passed`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const argv = process.argv.slice(2);
  const a = {};
  for (let i = 0; i < argv.length; i++)
    if (argv[i].startsWith('--')) a[argv[i].slice(2)] = argv[i + 1] && !argv[i + 1].startsWith('--') ? argv[++i] : true;
  const usage = () => {
    console.error(`usage: node sim.mjs --url <webhook url> --secret <secret> [--pack ${PACKS.join('|')}] [--check <name>] [--seed n] [--rate n] [--stats-url url] [--dry-run] [--list]`);
    process.exit(2);
  };
  const pack = a.pack ?? 'clean';
  const seed = Number(a.seed ?? 1);
  if (!PACKS.includes(pack) || (a.check && !CHECKS[a.check])) usage();

  if (a.list) {
    for (const [k, v] of Object.entries(CHECKS)) console.log(`${v.pack.padEnd(8)} ${k.padEnd(22)} ${v.about}`);
  } else if (a['dry-run']) {
    const out = namesFor(pack, a.check).map((k) => ({ check: k, expected: build(k, seedFor(seed, k), 'dry').expected }));
    console.log(JSON.stringify(out, null, 2));
  } else if (!a.url || !a.secret) {
    usage();
  } else {
    const report = await run({ url: a.url, secret: a.secret, pack, check: a.check, seed, rate: Number(a.rate ?? 30), statsUrl: a['stats-url'] });
    console.log(JSON.stringify(report, null, 2));
    summary(report);
    process.exit(report.pass ? 0 : 1);
  }
}

// Live supervisor dashboard. Every stream connect starts with a full snapshot,
// so the page just re-renders whatever arrives; nothing is merged client-side.
// Vendor data is rendered with textContent only, never as HTML.
'use strict';

const RUNS_POLL_MS = 5000;
const LIVE_WINDOW_MS = 5000; // same window the server uses for snapshot.live
const RESTART_MS = 2000; // matches the stream's retry: 2000
const SLA_MIN_OFFERED = 5;

const state = {
  runs: [],
  runId: null,
  pinned: false, // true once ?run= names the run; otherwise follow the newest
  es: null,
  restartTimer: 0,
  conn: 'connecting', // connecting | open | reconnecting
  snap: null,
  arrivedAt: 0, // performance.now() when snap arrived
  threshold: 80,
};

const $ = (id) => document.getElementById(id);

function el(tag, className, text) {
  const n = document.createElement(tag);
  if (className) n.className = className;
  if (text !== undefined && text !== null) n.textContent = String(text);
  return n;
}

function chip(status) {
  return el('span', 'chip chip-' + status, status.replace(/_/g, ' '));
}

// mm:ss, or h:mm:ss past an hour; '–' when unknown.
function duration(sec) {
  if (sec === null || sec === undefined || !isFinite(sec)) return '–';
  const s = Math.max(0, Math.floor(sec));
  const h = Math.floor(s / 3600);
  const mm = String(Math.floor((s % 3600) / 60)).padStart(2, '0');
  const ss = String(s % 60).padStart(2, '0');
  return h ? h + ':' + mm + ':' + ss : mm + ':' + ss;
}

const secsBetween = (from, to) => (from && to ? (Date.parse(to) - Date.parse(from)) / 1000 : null);

// Seconds the local clock has advanced the run since the snapshot arrived:
// only while the run is live, and never past the live window (the server
// does not push a snapshot when a run goes quiet).
function localAdvance() {
  if (!state.snap || !state.snap.live) return 0;
  return Math.min(performance.now() - state.arrivedAt, LIVE_WINDOW_MS) / 1000;
}

const isLive = () => state.snap && state.snap.live && performance.now() - state.arrivedAt < LIVE_WINDOW_MS;

// ---- rendering ----

function fillRows(tbodyId, items, cols, emptyText, rowClass) {
  const rows = items.map((item) => {
    const tr = el('tr', rowClass ? rowClass(item) : '');
    for (const col of cols) {
      const td = el('td', col.cls ? col.cls(item) : '');
      const v = col.value(item);
      if (v instanceof Node) td.appendChild(v);
      else td.textContent = v;
      tr.appendChild(td);
    }
    return tr;
  });
  if (rows.length === 0) {
    const td = el('td', 'empty', emptyText);
    td.colSpan = cols.length;
    rows.push(el('tr'));
    rows[0].appendChild(td);
  }
  $(tbodyId).replaceChildren(...rows);
}

function renderBadge() {
  const b = $('badge');
  let label = 'Connecting…';
  let cls = 'badge-wait';
  if (!state.runId) [label, cls] = ['No run', 'badge-idle'];
  else if (state.conn === 'reconnecting') [label, cls] = ['Reconnecting…', 'badge-reconnecting'];
  else if (state.conn === 'open' && state.snap) [label, cls] = isLive() ? ['Live', 'badge-live'] : ['Idle', 'badge-idle'];
  b.textContent = label;
  b.className = 'badge ' + cls;
}

function renderStats(st) {
  const set = (id, v) => { $(id).textContent = v; };
  set('k-total', st ? st.total_calls : '–');
  set('k-waiting', st ? st.waiting : '–');
  set('k-in-progress', st ? st.in_progress : '–');
  set('k-answered', st ? st.answered : '–');
  set('k-abandoned', st ? st.abandoned : '–');
  set('k-avg-wait', st ? st.avg_wait_seconds.toFixed(1) + ' s' : '–');
  set('k-sla', st ? st.sla_percent.toFixed(1) + ' %' : '–');

  const offered = st ? st.answered + st.abandoned : 0;
  const alert = !!st && offered >= SLA_MIN_OFFERED && st.sla_percent < state.threshold;
  $('kpi-sla').className = 'kpi' + (offered >= SLA_MIN_OFFERED ? (alert ? ' bad' : ' good') : '');
  $('sla').hidden = !alert;
  if (alert) {
    $('sla').textContent = 'SLA alert: ' + st.sla_percent.toFixed(1) + '% of calls answered within 20 s — below the ' +
      state.threshold + '% target (' + offered + ' calls offered).';
  }
}

function renderAgents(agents, st) {
  const unannounced = agents.filter((a) => a.status === 'unannounced').length;
  const counts = st ? [['available', st.agents.available], ['on_call', st.agents.on_call],
    ['break', st.agents.break], ['offline', st.agents.offline]] : [];
  if (unannounced) counts.push(['unannounced', unannounced]);
  $('agent-counts').replaceChildren(...counts.map(([s, n]) => {
    const c = chip(s);
    c.textContent = n + ' ' + c.textContent;
    return c;
  }));
  fillRows('t-agents', agents, [
    { value: (a) => a.name || a.agent_id },
    { value: (a) => chip(a.status) },
  ], 'No agents seen yet', (a) => (a.status === 'unannounced' ? 'unannounced' : ''));
}

// Waiting and in-progress rows hold ticking timers, so they re-render each second.
function renderTimers() {
  const s = state.snap;
  const adv = localAdvance();
  const waiting = s ? s.waiting : [];
  const inProgress = s ? s.in_progress : [];
  const waitNow = (c) => (c.wait_seconds === null ? null : c.wait_seconds + adv);
  fillRows('t-waiting', waiting, [
    { value: (c) => c.from || 'unknown caller' },
    { value: (c) => c.call_id, cls: () => 'id' },
    { value: (c) => duration(waitNow(c)), cls: (c) => 'num' + (waitNow(c) > 20 ? ' over' : '') },
  ], s ? 'No calls waiting' : 'Waiting for data…');
  fillRows('t-in-progress', inProgress, [
    { value: (c) => c.from || 'unknown caller' },
    { value: (c) => agentName(c.agent_id) },
    { value: (c) => duration(c.wait_seconds), cls: () => 'num' },
    { value: (c) => { const t = secsBetween(c.answered_at, s.run_now); return duration(t === null ? null : t + adv); }, cls: () => 'num' },
  ], s ? 'No calls in progress' : 'Waiting for data…');
  $('c-waiting').textContent = s ? waiting.length : '';
  $('c-in-progress').textContent = s ? inProgress.length : '';
}

function agentName(id) {
  if (!id) return '–';
  const a = state.snap && state.snap.agents.find((x) => x.agent_id === id);
  return a && a.name ? a.name : id;
}

function render() {
  const s = state.snap;
  renderBadge();
  renderStats(s && s.stats);
  renderAgents(s ? s.agents : [], s && s.stats);
  renderTimers();
  fillRows('t-recent', s ? s.recent : [], [
    { value: (c) => c.from || 'unknown caller' },
    { value: (c) => chip(c.status) },
    { value: (c) => agentName(c.agent_id) },
    // Unanswered calls have no answered wait; show how long they waited before ending.
    { value: (c) => duration(c.wait_seconds !== null ? c.wait_seconds : secsBetween(c.queued_at, c.ended_at)), cls: () => 'num' },
  ], s ? 'No calls have ended yet' : 'Waiting for data…');
  $('empty-runs').hidden = state.runs.length > 0 || !!state.runId;
}

// ---- stream ----

// connect opens the stream for state.runId. resume keeps the last snapshot
// on screen (a restart after a failure) instead of clearing it (a new run).
function connect(resume) {
  clearTimeout(state.restartTimer);
  if (state.es) state.es.close();
  state.es = null;
  if (!resume) {
    state.snap = null;
    state.conn = 'connecting';
  }
  render();
  if (!state.runId) return;

  const es = new EventSource('/api/runs/' + encodeURIComponent(state.runId) + '/stream');
  state.es = es;
  es.addEventListener('snapshot', (e) => {
    if (es !== state.es) return;
    try {
      state.snap = JSON.parse(e.data);
    } catch (err) {
      console.warn('dashboard: bad snapshot frame', err);
      return;
    }
    state.arrivedAt = performance.now();
    state.conn = 'open';
    render();
  });
  es.onerror = () => {
    if (es !== state.es) return;
    state.conn = 'reconnecting';
    renderBadge();
    // EventSource gives up for good on a non-200 answer (e.g. 503 while the
    // app starts); start a fresh one ourselves after the usual retry delay.
    if (es.readyState === EventSource.CLOSED) {
      state.restartTimer = setTimeout(() => { if (es === state.es) connect(true); }, RESTART_MS);
    }
  };
}

function selectRun(runId, pin) {
  if (pin) {
    state.pinned = true;
    const url = new URL(location.href);
    url.searchParams.set('run', runId);
    history.replaceState(null, '', url);
  }
  if (runId === state.runId) return;
  state.runId = runId;
  $('run').value = runId;
  connect(false);
}

// ---- run list ----

function renderRunOptions() {
  const sel = $('run');
  const ids = state.runs.map((r) => r.run_id);
  if (state.runId && !ids.includes(state.runId)) ids.push(state.runId);
  const current = Array.from(sel.options, (o) => o.value).join('\n');
  if (current === ids.join('\n')) return; // keep an open dropdown undisturbed
  sel.replaceChildren(...ids.map((id) => {
    const run = state.runs.find((r) => r.run_id === id);
    const started = run && run.first_event_at ? ' · started ' + new Date(run.first_event_at).toLocaleTimeString() : '';
    const opt = el('option', '', id + started);
    opt.value = id;
    return opt;
  }));
  if (state.runId) sel.value = state.runId;
}

async function pollRuns() {
  try {
    const res = await fetch('/api/runs', { cache: 'no-store' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    state.runs = await res.json();
  } catch (err) {
    return; // server unreachable: keep the last list; the badge already says so
  } finally {
    setTimeout(pollRuns, RUNS_POLL_MS);
  }
  renderRunOptions();
  if (!state.pinned && state.runs.length && state.runs[0].run_id !== state.runId) {
    selectRun(state.runs[0].run_id, false); // follow the newest run
  }
  render();
}

async function loadConfig() {
  try {
    const res = await fetch('/api/config', { cache: 'no-store' });
    if (res.ok) state.threshold = (await res.json()).sla_alert_threshold;
  } catch (err) {
    // keep the default threshold
  }
}

function start() {
  const requested = new URLSearchParams(location.search).get('run');
  $('run').addEventListener('change', (e) => selectRun(e.target.value, true));
  setInterval(() => { renderTimers(); renderBadge(); }, 1000);
  loadConfig().then(() => { if (state.snap) render(); });
  if (requested) {
    state.pinned = true;
    selectRun(requested, false);
    renderRunOptions();
  } else {
    render();
  }
  pollRuns();
}

start();

// Per-runtime and per-spawn-location breakdown of a dial9 trace directory:
// busy (poll) time, poll counts, and scheduling delay (Tokio's own per-poll
// wake->poll latency, from the `schedule-latency` feature) percentiles.
//
// usage: node tools/dial9/rt_breakdown.js <trace dir> [--top N] [--every N]
//            [--from-s X --to-s Y] [--long <runtime|*> --long-ms MS] [--toolkit DIR]
//
// The trace parser comes from the dial9 crate that Cargo.lock pins, so it matches the
// recorder. For a trace from another dial9 version, pass that version's
// skills/dial9-toolkit/scripts directory as --toolkit.
'use strict';
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

const args = process.argv.slice(2);
const dir = args[0];
if (!dir || dir.startsWith('--')) fail('usage: node tools/dial9/rt_breakdown.js <trace dir> [options]');
const toolkitArg = args.indexOf('--toolkit');
const toolkit = toolkitArg >= 0 ? path.resolve(args[toolkitArg + 1]) : pinnedToolkit();
const { EVENT_TYPES, parseTrace } = require(path.join(toolkit, 'trace_parser.js'));
const { buildWorkerSpans } = require(path.join(toolkit, 'trace_analysis.js'));
const opt = (k, d) => { const i = args.indexOf(k); return i >= 0 ? Number(args[i + 1]) : d; };
const TOP = opt('--top', 12);
const FROM = opt('--from-s', -Infinity);
const TO = opt('--to-s', Infinity);
const LONG_RT = (() => { const i = args.indexOf('--long'); return i >= 0 ? args[i + 1] : null; })();
const LONG_MS = opt('--long-ms', 50);
const longPolls = [];
const tasks = new Map(); // runtime/task/run -> {loc, rt, id, first, last, busy, delay}

const files = fs.readdirSync(dir).filter(f => /\.bin(\.gz)?$/.test(f))
  .sort((a, b) => segmentIndex(a) - segmentIndex(b));
// --every N analyzes every Nth segment (a rotating trace is one segment per
// rotation period), so a multi-GB trace can be sampled evenly across the run.
const EVERY = opt('--every', 1);
const picked = files.filter((_, i) => i % EVERY === 0);
if (!picked.length) fail(`no .bin or .bin.gz trace segments in ${dir}: pass the <boot id> directory inside DIAL9_TRACE_DIR`);

function pct(sorted, p) {
  if (!sorted.length) return NaN;
  return sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
}
function fmt(ns) {
  if (!Number.isFinite(ns)) return '-';
  if (ns >= 1e6) return (ns / 1e6).toFixed(1) + 'ms';
  return (ns / 1e3).toFixed(1) + 'µs';
}
function shortLoc(l) {
  if (!l) return '<unknown>';
  return l.replace(/^.*\/(\.cargo\/(git\/checkouts|registry\/src)\/[^/]+\/[^/]+\/)/, '$1')
    .replace(/^\.cargo\/(git\/checkouts|registry\/src)\/[^/]+\/[^/]+\//, '');
}

const rt = new Map(); // runtime -> {workers:Set, busy, polls, delays:[], locs: Map}
const w2rt = new Map();
// Spans of consecutive analyzed segments. Skipped or deleted segments split them, so
// the time between two runs counts neither as utilization nor as task lifetime.
const runs = [];
let t0 = null;

(async () => {
  let previous = null;
  let openPolls = []; // PollStart events whose PollEnd is in the next segment
  for (const f of picked) {
    const trace = await parseTrace(fs.readFileSync(path.join(dir, f)));
    if (trace.minTs == null) continue;
    if (t0 == null) t0 = trace.minTs;
    const from = t0 + FROM * 1e9, to = t0 + TO * 1e9;
    if (previous != null && segmentIndex(f) === previous + 1) {
      runs[runs.length - 1].end = Math.max(runs[runs.length - 1].end, trace.maxTs);
    } else {
      runs.push({ start: trace.minTs, end: trace.maxTs });
      openPolls = [];
    }
    previous = segmentIndex(f);
    const run = runs.length;
    for (const [name, ids] of trace.runtimeWorkers) for (const id of ids) w2rt.set(id, name);
    const events = openPolls.concat(trace.events);
    openPolls = unfinishedPolls(events);
    const workerIds = [...new Set(events.filter(e => e.workerId != null).map(e => e.workerId))];
    const { workerSpans } = buildWorkerSpans(events, workerIds, trace.maxTs, trace.blockInPlaceGaps);
    for (const w of workerIds) {
      const name = w2rt.get(w) || '<unmapped>';
      let r = rt.get(name);
      if (!r) { r = { workers: new Set(), busy: 0, polls: 0, delays: [], locs: new Map() }; rt.set(name, r); }
      r.workers.add(w);
      for (const p of workerSpans[w].polls) {
        if (p.end < from || p.start > to) continue;
        const d = p.end - p.start;
        const busy = overlap(p.start, p.end, from, to);
        r.busy += busy; r.polls++;
        const loc = shortLoc(p.spawnLoc);
        let L = r.locs.get(loc);
        if (!L) { L = { busy: 0, polls: 0, maxPoll: 0, delays: [], delaySum: 0 }; r.locs.set(loc, L); }
        L.busy += busy; L.polls++; if (d > L.maxPoll) L.maxPoll = d;
        if ((LONG_RT === name || LONG_RT === '*') && d >= LONG_MS * 1e6) longPolls.push({ ts: (p.start - t0) / 1e9, d, loc: name + ' ' + loc, w, task: p.taskId });
        if (p.taskId) {
          const id = name + '/' + p.taskId;
          const woken = p.start - (p.schedulingDelay || 0);
          const first = Math.max(woken, from), last = Math.min(p.end, to);
          let T = tasks.get(id + '/' + run);
          if (!T) { T = { loc, rt: name, id, first, last, busy: 0, delay: 0 }; tasks.set(id + '/' + run, T); }
          if (first < T.first) T.first = first;
          if (last > T.last) T.last = last;
          T.busy += busy; T.delay += overlap(woken, p.start, from, to);
        }
        if (p.schedulingDelay != null && p.start >= from) { r.delays.push(p.schedulingDelay); L.delays.push(p.schedulingDelay); L.delaySum += p.schedulingDelay; }
      }
    }
  }
  if (t0 == null) fail(`the trace segments in ${dir} hold no events`);
  const lo = Math.max(0, FROM), hi = Math.min((runs[runs.length - 1].end - t0) / 1e9, TO);
  const wall = runs.reduce((sum, r) => sum + overlap(r.start, r.end, t0 + FROM * 1e9, t0 + TO * 1e9), 0);
  console.log(`trace: ${picked.length} of ${files.length} files, window ${lo.toFixed(1)}s..${hi.toFixed(1)}s`);
  console.log('\n== Per runtime ==');
  console.log('runtime'.padEnd(20), 'workers', 'util'.padStart(6), 'polls'.padStart(10), 'sched p50'.padStart(10), 'p99'.padStart(9), 'p99.9'.padStart(9), 'max'.padStart(9), '  >1ms', ' >10ms');
  const rts = [...rt.entries()].sort((a, b) => b[1].busy - a[1].busy);
  for (const [name, r] of rts) {
    const s = Float64Array.from(r.delays).sort();
    const over1 = s.length - lowerBound(s, 1e6), over10 = s.length - lowerBound(s, 1e7);
    console.log(name.padEnd(20), String(r.workers.size).padStart(7), ((100 * r.busy / (wall * r.workers.size)).toFixed(1) + '%').padStart(6),
      String(r.polls).padStart(10), fmt(pct(s, 0.5)).padStart(10), fmt(pct(s, 0.99)).padStart(9), fmt(pct(s, 0.999)).padStart(9), fmt(s[s.length - 1]).padStart(9),
      String(over1).padStart(6), String(over10).padStart(6));
  }
  // Lifetime split per (runtime, location): running / runnable-queued / idle-awaiting.
  const life = new Map();
  for (const T of tasks.values()) {
    const k = T.rt + '\t' + T.loc;
    let A = life.get(k); if (!A) { A = { tasks: new Set(), life: 0, busy: 0, delay: 0 }; life.set(k, A); }
    A.tasks.add(T.id); A.life += T.last - T.first; A.busy += T.busy; A.delay += T.delay;
  }
  console.log('\n== Task lifetime split, top locations by lifetime (first wake..last poll end) ==');
  console.log('runtime'.padEnd(18), 'tasks'.padStart(8), 'lifetime'.padStart(10), 'run%'.padStart(6), 'queued%'.padStart(8), 'idle%'.padStart(6), ' location');
  for (const [k, A] of [...life.entries()].sort((a, b) => b[1].life - a[1].life).slice(0, TOP * 2)) {
    const [r, loc] = k.split('\t');
    const pc = x => (100 * x / A.life).toFixed(1).padStart(6);
    console.log(r.padEnd(18), String(A.tasks.size).padStart(8), fmt(A.life).padStart(10), pc(A.busy), pc(A.delay).padStart(8), pc(A.life - A.busy - A.delay), ' ' + loc);
  }
  if (LONG_RT) {
    console.log(`\n== ${LONG_RT}: polls >= ${LONG_MS}ms ==`);
    for (const l of longPolls.sort((a, b) => a.ts - b.ts)) console.log(l.ts.toFixed(2).padStart(8) + 's', fmt(l.d).padStart(9), 'w' + l.w, 'task ' + l.task, l.loc);
  }
  for (const [name, r] of rts) {
    console.log(`\n== ${name}: top spawn locations by total scheduling delay (time runnable but not running) ==`);
    console.log('busy'.padStart(9), 'polls'.padStart(9), 'max poll'.padStart(9), 'Σdelay'.padStart(9), 'delay p99'.padStart(10), 'p99.9'.padStart(9), ' location');
    const locs = [...r.locs.entries()].sort((a, b) => b[1].delaySum - a[1].delaySum).slice(0, TOP);
    for (const [loc, L] of locs) {
      const s = Float64Array.from(L.delays).sort();
      console.log(fmt(L.busy).padStart(9), String(L.polls).padStart(9), fmt(L.maxPoll).padStart(9), fmt(L.delaySum).padStart(9),
        fmt(pct(s, 0.99)).padStart(10), fmt(pct(s, 0.999)).padStart(9), ' ' + loc);
    }
  }
})();

function fail(message) { console.error(message); process.exit(1); }

function segmentIndex(file) { return Number(file.split('.')[1]); }

function overlap(start, end, from, to) { return Math.max(0, Math.min(end, to) - Math.max(start, from)); }

function unfinishedPolls(events) {
  const last = new Map();
  for (const e of events) {
    if (e.workerId == null || e.eventType > EVENT_TYPES.WorkerUnpark) continue;
    const seen = last.get(e.workerId);
    if (!seen || e.timestamp >= seen.timestamp) last.set(e.workerId, e);
  }
  return [...last.values()].filter(e => e.eventType === EVENT_TYPES.PollStart);
}

function pinnedToolkit() {
  const metadata = execFileSync('cargo', ['metadata', '--locked', '--format-version', '1', '--features', 'spiced/dial9'],
    { cwd: __dirname, maxBuffer: 1 << 30, stdio: ['ignore', 'pipe', 'inherit'] });
  const dial9 = JSON.parse(metadata).packages.find(p => p.name === 'dial9');
  return path.join(path.dirname(dial9.manifest_path), 'skills/dial9-toolkit/scripts');
}

function lowerBound(a, x) { let l = 0, h = a.length; while (l < h) { const m = (l + h) >> 1; if (a[m] < x) l = m + 1; else h = m; } return l; }

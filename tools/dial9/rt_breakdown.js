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
const { parseTrace } = require(path.join(toolkit, 'trace_parser.js'));
const { buildWorkerSpans } = require(path.join(toolkit, 'trace_analysis.js'));
const opt = (k, d) => { const i = args.indexOf(k); return i >= 0 ? Number(args[i + 1]) : d; };
const TOP = opt('--top', 12);
const FROM = opt('--from-s', -Infinity);
const TO = opt('--to-s', Infinity);
const LONG_RT = (() => { const i = args.indexOf('--long'); return i >= 0 ? args[i + 1] : null; })();
const LONG_MS = opt('--long-ms', 50);
const longPolls = [];
const tasks = new Map(); // taskId -> {loc, rt, first, last, busy, delay}

const files = fs.readdirSync(dir).filter(f => /\.bin(\.gz)?$/.test(f))
  .sort((a, b) => Number(a.split('.')[1]) - Number(b.split('.')[1]));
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
let t0 = null, tEnd = 0, covered = 0; // covered: ns of trace time the analyzed segments span

(async () => {
  for (const f of picked) {
    const trace = await parseTrace(fs.readFileSync(path.join(dir, f)));
    if (trace.minTs == null) continue;
    if (t0 == null) t0 = trace.minTs;
    tEnd = Math.max(tEnd, trace.maxTs);
    covered += Math.max(0, Math.min(trace.maxTs, t0 + TO * 1e9) - Math.max(trace.minTs, t0 + Math.max(0, FROM) * 1e9));
    const w2rt = new Map();
    for (const [name, ids] of trace.runtimeWorkers) for (const id of ids) w2rt.set(id, name);
    const workerIds = [...new Set(trace.events.filter(e => e.workerId != null).map(e => e.workerId))];
    const { workerSpans } = buildWorkerSpans(trace.events, workerIds, trace.maxTs, trace.blockInPlaceGaps);
    for (const w of workerIds) {
      const name = w2rt.get(w) || '<unmapped>';
      let r = rt.get(name);
      if (!r) { r = { workers: new Set(), busy: 0, polls: 0, delays: [], locs: new Map() }; rt.set(name, r); }
      r.workers.add(w);
      for (const p of workerSpans[w].polls) {
        const ts = (p.start - t0) / 1e9;
        if (ts < FROM || ts > TO) continue;
        const d = p.end - p.start;
        r.busy += d; r.polls++;
        const loc = shortLoc(p.spawnLoc);
        let L = r.locs.get(loc);
        if (!L) { L = { busy: 0, polls: 0, maxPoll: 0, delays: [], delaySum: 0 }; r.locs.set(loc, L); }
        L.busy += d; L.polls++; if (d > L.maxPoll) L.maxPoll = d;
        if ((LONG_RT === name || LONG_RT === '*') && d >= LONG_MS * 1e6) longPolls.push({ ts, d, loc: name + ' ' + loc, w, task: p.taskId });
        if (p.taskId) {
          const key = name + '/' + p.taskId;
          let T = tasks.get(key);
          const sd = p.schedulingDelay || 0;
          if (!T) { T = { loc, rt: name, first: p.start - sd, last: p.end, busy: 0, delay: 0 }; tasks.set(key, T); }
          if (p.start - sd < T.first) T.first = p.start - sd;
          if (p.end > T.last) T.last = p.end;
          T.busy += d; T.delay += sd;
        }
        if (p.schedulingDelay != null) { r.delays.push(p.schedulingDelay); L.delays.push(p.schedulingDelay); L.delaySum += p.schedulingDelay; }
      }
    }
  }
  if (t0 == null) fail(`the trace segments in ${dir} hold no events`);
  const lo = Math.max(0, FROM), hi = Math.min((tEnd - t0) / 1e9, TO);
  const wall = covered;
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
    let A = life.get(k); if (!A) { A = { tasks: 0, life: 0, busy: 0, delay: 0 }; life.set(k, A); }
    A.tasks++; A.life += T.last - T.first; A.busy += T.busy; A.delay += T.delay;
  }
  console.log('\n== Task lifetime split, top locations by lifetime (first wake..last poll end) ==');
  console.log('runtime'.padEnd(18), 'tasks'.padStart(8), 'lifetime'.padStart(10), 'run%'.padStart(6), 'queued%'.padStart(8), 'idle%'.padStart(6), ' location');
  for (const [k, A] of [...life.entries()].sort((a, b) => b[1].life - a[1].life).slice(0, TOP * 2)) {
    const [r, loc] = k.split('\t');
    const pc = x => (100 * x / A.life).toFixed(1).padStart(6);
    console.log(r.padEnd(18), String(A.tasks).padStart(8), fmt(A.life).padStart(10), pc(A.busy), pc(A.delay).padStart(8), pc(A.life - A.busy - A.delay), ' ' + loc);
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

function pinnedToolkit() {
  const metadata = execFileSync('cargo', ['metadata', '--locked', '--format-version', '1', '--features', 'spiced/dial9'],
    { cwd: __dirname, maxBuffer: 1 << 30, stdio: ['ignore', 'pipe', 'inherit'] });
  const dial9 = JSON.parse(metadata).packages.find(p => p.name === 'dial9');
  return path.join(path.dirname(dial9.manifest_path), 'skills/dial9-toolkit/scripts');
}

function lowerBound(a, x) { let l = 0, h = a.length; while (l < h) { const m = (l + h) >> 1; if (a[m] < x) l = m + 1; else h = m; } return l; }

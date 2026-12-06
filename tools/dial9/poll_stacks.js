// For long polls from one spawn location, report how much of each poll was on-CPU
// (CPU sample density) and the hottest frames inside them. Needs a trace recorded
// with dial9's CPU profiling (Linux).
//
// usage: node poll_stacks.js <trace dir> <spawn-location regex> [--min-ms 300]
//          [--every N] [--from-s X --to-s Y] [--top 25]
// Run from a directory holding dial9's toolkit scripts (trace_parser.js, trace_analysis.js).
'use strict';
const fs = require('fs');
const path = require('path');
const { parseTrace, symbolizeChain } = require('./trace_parser.js');
const { buildWorkerSpans, attachCpuSamples } = require('./trace_analysis.js');

const args = process.argv.slice(2);
const [dir, locPattern] = args;
const opt = (k, d) => { const i = args.indexOf(k); return i >= 0 ? Number(args[i + 1]) : d; };
const MIN_NS = opt('--min-ms', 300) * 1e6;
const EVERY = opt('--every', 1);
const FROM = opt('--from-s', -Infinity);
const TO = opt('--to-s', Infinity);
const TOP = opt('--top', 25);
const locRe = new RegExp(locPattern);

const files = fs.readdirSync(dir).filter(f => /\.bin(\.gz)?$/.test(f))
  .sort((a, b) => Number(a.split('.')[1]) - Number(b.split('.')[1]))
  .filter((_, i) => i % EVERY === 0);

// Frames that say nothing about which code held the worker.
const NOISE = /^(<?tokio::|<?std::|<?core::|<?alloc::|__rust|_start|clone3?$|start_thread|<?futures_util::|<?futures_core::|<?tracing::|<?dial9|0x)/;

let t0 = null;
let polls = 0, pollNs = 0, samples = 0;
const inclusive = new Map(), leaf = new Map();
const perPoll = [];
const allRate = { samples: 0, ns: 0 }; // sample density over every poll, as the on-CPU reference

(async () => {
  for (const f of files) {
    const trace = await parseTrace(fs.readFileSync(path.join(dir, f)));
    if (trace.minTs == null) continue;
    if (t0 == null) t0 = trace.minTs;
    const workerIds = [...new Set(trace.events.filter(e => e.workerId != null).map(e => e.workerId))];
    const { workerSpans } = buildWorkerSpans(trace.events, workerIds, trace.maxTs, trace.blockInPlaceGaps);
    attachCpuSamples(trace.cpuSamples, workerSpans);
    for (const w of workerIds) {
      for (const p of workerSpans[w].polls) {
        const d = p.end - p.start;
        const ts = (p.start - t0) / 1e9;
        if (ts < FROM || ts > TO) continue;
        if (d >= 1e6) { allRate.ns += d; allRate.samples += (p.cpuSamples || []).length; }
        if (d < MIN_NS || !locRe.test(p.spawnLoc || '')) continue;
        const ss = p.cpuSamples || [];
        polls++; pollNs += d; samples += ss.length;
        perPoll.push({ ts, d, n: ss.length, task: p.taskId, w });
        for (const s of ss) {
          const frames = symbolizeChain(s.callchain, trace.callframeSymbols).map(fr => String(fr.symbol));
          const seen = new Set();
          for (const sym of frames) {
            if (NOISE.test(sym) || seen.has(sym)) continue;
            seen.add(sym);
            inclusive.set(sym, (inclusive.get(sym) || 0) + 1);
          }
          const top = frames.find(sym => !NOISE.test(sym));
          if (top) leaf.set(top, (leaf.get(top) || 0) + 1);
        }
      }
    }
  }
  const density = ns => ns > 0 ? (samples / (ns / 1e9)) : 0;
  const refDensity = allRate.ns > 0 ? allRate.samples / (allRate.ns / 1e9) : 0;
  console.log(`${files.length} files; ${polls} polls >= ${MIN_NS / 1e6}ms matching /${locPattern}/, total ${(pollNs / 1e9).toFixed(1)}s`);
  console.log(`CPU samples in them: ${samples} = ${density(pollNs).toFixed(1)}/s of poll time` +
    ` (reference: ${refDensity.toFixed(1)}/s over all polls >= 1ms)`);
  console.log('\nlongest polls:');
  for (const p of perPoll.sort((a, b) => b.d - a.d).slice(0, 10)) {
    console.log(`  ${p.ts.toFixed(1).padStart(8)}s  ${(p.d / 1e6).toFixed(0).padStart(6)}ms  samples=${p.n} (${(p.n / (p.d / 1e9)).toFixed(1)}/s)  task ${p.task} w${p.w}`);
  }
  const show = (title, m) => {
    console.log(`\n${title}:`);
    for (const [sym, n] of [...m.entries()].sort((a, b) => b[1] - a[1]).slice(0, TOP)) {
      console.log(`  ${(100 * n / Math.max(1, samples)).toFixed(1).padStart(5)}%  ${sym.slice(0, 160)}`);
    }
  };
  show('inclusive (share of samples whose stack contains the frame)', inclusive);
  show('leaf-most non-runtime frame', leaf);
})();

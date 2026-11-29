// Seeded signal stress test. Run npm run study:signal -- [seed] from the repository.
// Each independent truck-run contributes one observation to the result table.
import assert from 'node:assert/strict';
import { createTransform } from '../src/transform.mjs';

const seed = Number(process.argv[2] ?? 20261129);
assert(Number.isInteger(seed) && seed >= 0 && seed <= 0xffffffff, 'Supply a 32-bit unsigned seed');
const trials = 100;
const startAt = Date.UTC(2026, 10, 29, 0, 0);
const patterns = [
  { name: 'stable', loss: false },
  { name: 'noisy stable', loss: false },
  { name: 'temporary dip', loss: false },
  { name: 'persistent sender offset', loss: false },
  { name: 'settles at lower plateau', loss: false },
  { name: 'slow continuous decline', loss: true },
  { name: 'faster continuous decline', loss: true },
  { name: 'sparse declining feed', loss: true },
  { name: 'switch-only declining tank', loss: true },
];

function generator(initial) {
  let state = initial >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function median(values) {
  const ordered = [...values].sort((a, b) => a - b);
  const half = Math.floor(ordered.length / 2);
  return (ordered[half] + ordered[Math.floor((ordered.length - 1) / 2)]) / 2;
}

function trial(pattern, runSeed, runId) {
  const random = generator(runSeed);
  const between = (min, max) => min + (max - min) * random();
  const level0 = between(85, 97);
  // Ground truth is the independently specified latent trajectory. Each stable/drop
  // pattern has zero continuous slope, including the one-off move to a lower plateau.
  // These labels describe signal shape; none establish the presence of a mechanical leak.
  const totalFall =
    pattern.name === 'slow continuous decline' ? between(0.55, 1.15) : between(1.15, 2.6);
  const noise = pattern.name === 'noisy stable' ? between(0.55, 0.92) : between(0.06, 0.22);
  const changeAt = Math.floor(between(38, 79));
  const dipDuration = between(7, 15);
  const drop = pattern.name === 'persistent sender offset' ? between(2.7, 3.4) : between(1.25, 1.75);
  const isSwitch = pattern.name === 'switch-only declining tank';
  const thin = pattern.name === 'sparse declining feed';
  const assetId = 'T1';
  const proc = createTransform({ now: () => startAt });
  let seq = 0;
  function accept(type, t, extra = {}) {
    const event = { type, runId, seq, at: startAt + t * 1000, ...extra };
    return proc.process(event, { topic: 'study-raw', partition: 0, offset: String(seq++) });
  }
  accept('start', 0, {
    roster: [{ assetId, sensor: isSwitch ? 'switch' : 'analog', cadenceSeconds: 2 }],
  });
  let reference;
  let single = false;
  const bins = [[], [], [], []];
  for (let t = 0; t < 120; t += 1) {
    if (t % 2 === 0 && (!thin || t % 6 === 0)) {
      let latent = level0 - (pattern.loss ? (totalFall * t) / 118 : 0);
      if (
        t >= changeAt &&
        (pattern.name === 'settles at lower plateau' ||
          (pattern.name === 'temporary dip' && t < changeAt + dipDuration))
      )
        latent -= drop;
      const senderBias = pattern.name === 'persistent sender offset' && t >= changeAt ? -drop : 0;
      const value = Math.round(100 * (latent + senderBias + between(-noise, noise))) / 100;
      const reading = { assetId, rpm: 1300, observed: true, tempC: 85, codes: [] };
      if (isSwitch) reading.lowLevelSwitch = false;
      else {
        reading.levelPct = value;
        reference ??= value;
        // First observed numeric reading is the reference. Once triggered, an alarm stays counted.
        if (Math.round(100 * reference) - Math.round(100 * value) >= 100) single = true;
        bins[Math.floor(t / 30)].push({ t, value: Math.round(value * 100) });
      }
      accept('reading', t, reading);
    }
    if (t > 0 && t % 5 === 0) accept('clock', t);
  }
  accept('clock', 120);
  accept('clock', 125);
  const close = accept('clock', 130).find(
    (e) => e.assetId === assetId && ['inspection', 'coverage'].includes(e.type),
  );
  assert(close, 'Missing production coverage/inspection decision at the common deadline');
  const deployed =
    close.payload.level === 'qualified' ? true : close.payload.level === 'evaluated' ? false : null;
  const complete = bins.every((b) => b.length >= 10 && b.at(-1).t - b[0].t >= 20);
  const endpoint = complete
    ? median(bins[0].map((s) => s.value)) - median(bins[3].map((s) => s.value)) >= 100
    : null;
  return [reference === undefined ? null : single, endpoint, deployed];
}

const results = patterns.map((pattern, i) => {
  const counts = Array.from({ length: 3 }, () => ({ alerts: 0, assessed: 0 }));
  for (let j = 0; j < trials; j++) {
    const runSeed = (seed ^ Math.imul(i * trials + j + 1, 0x9e3779b1)) >>> 0;
    const flags = trial(pattern, runSeed, 'study-' + i + '-' + j);
    flags.forEach((flag, k) => {
      if (flag !== null) counts[k].assessed++;
      if (flag === true) counts[k].alerts++;
    });
  }
  return { ...pattern, counts };
});
console.log(
  'Generated signal study | seed ' +
    seed +
    ' | 100 independent truck-runs per row | +130s decision deadline',
);
console.log(
  'Each cell = alerted / assessable; total truck-runs per row = 100. Decline is synthetic continuous slope.',
);
console.table(
  results.map((r) => ({
    pattern: r.name,
    decline: r.loss,
    single: r.counts[0].alerts + '/' + r.counts[0].assessed,
    firstLastMedians: r.counts[1].alerts + '/' + r.counts[1].assessed,
    deployed: r.counts[2].alerts + '/' + r.counts[2].assessed,
  })),
);
const cohorts = [
  { name: 'No continuous decline', rows: results.filter((r) => !r.loss) },
  { name: 'Dense analog continuous decline', rows: results.slice(5, 7) },
  { name: 'Sparse/switch continuous decline', rows: results.slice(7) },
];
console.table(
  cohorts.flatMap(({ name, rows }) =>
    ['single', 'firstLastMedians', 'deployed'].map((method, k) => {
      const all = rows.length * trials;
      const assessed = rows.reduce((n, row) => n + row.counts[k].assessed, 0);
      const alerts = rows.reduce((n, row) => n + row.counts[k].alerts, 0);
      return { cohort: name, method, all, assessed, abstained: all - assessed, alerts };
    }),
  ),
);

// Matched raw streams isolate the effect of an observed physical low-level switch.
// The same sequence IDs, Kafka positions, processing time, and event time go to an
// independent production transform for each arm. Both streams have no fault code.
function switchTrace(reportLow) {
  const engine = createTransform({ now: () => startAt });
  const output = [];
  let seq = 0;
  function accept(type, second, payload = {}) {
    output.push(
      ...engine.process(
        { type, seq, at: startAt + second * 1000, runId: 'switch-probe', ...payload },
        { offset: String(seq++), partition: 0, topic: 'study-raw' },
      ),
    );
  }
  accept('start', 0, { roster: [{ assetId: 'D09', sensor: 'switch', cadenceSeconds: 2 }] });
  for (let second = 0; second <= 10; second++) {
    if (second % 2 === 0)
      accept('reading', second, {
        assetId: 'D09',
        rpm: 1250,
        observed: true,
        codes: [],
        lowLevelSwitch: reportLow && second >= 4 && second < 8,
      });
    if (second === 5 || second === 10) accept('clock', second);
  }
  accept('end', 10);
  return output;
}
const normalSwitch = switchTrace(false);
const temporaryLowSwitch = switchTrace(true);
const switches = temporaryLowSwitch.filter(event => event.type === 'coolant-switch');
assert.deepEqual(switches.map(event => event.payload.low), [true, false]);
assert.equal(normalSwitch.filter(event => event.type === 'coolant-switch').length, 0);
assert.equal(temporaryLowSwitch.filter(event => ['warning', 'inspection'].includes(event.type)).length, 0);
console.log('Matched D09 replay: one low handoff at +4s, one normal transition at +8s, zero overtemperature codes or analog inspection cases.');

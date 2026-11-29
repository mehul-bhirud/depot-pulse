// Reproduce the offline comparison with npm run study:shadow.
// Labels describe a generated indicated-level trend. They do not encode physical faults.
import assert from 'node:assert/strict';
import { createTransform } from '../src/transform.mjs';

const families = ['steady-decline', 'fast-decline', 'stable', 'shallow', 'plateau', 'transient', 'step'];
const splits = {
  train: [11000, 1400],
  calibration: [23000, 700],
  test: [37000, 1400],
  stress: [51000, 1400],
};
const falseAlertBudget = 0.03;
const binSeconds = 30;
const decisionSecond = 130;

function seededRandom(seed) {
  return () => {
    seed = (seed + 0x6D2B79F5) | 0;
    let mixed = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

function median(values) {
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return (sorted[middle] + sorted[Math.floor((sorted.length - 1) / 2)]) / 2;
}

function simulate(seed, family, stressed) {
  const random = seededRandom(seed);
  const between = (low, high) => low + (high - low) * random();
  const normal = () => Math.sqrt(-2 * Math.log(Math.max(1e-12, random()))) * Math.cos(2 * Math.PI * random());
  const base = between(85, 97);
  const slopes = {
    'steady-decline': between(0.34, 0.49),
    'fast-decline': between(0.5, 0.83),
    shallow: between(0.12, 0.32),
  };
  const amplitude = between(0.7, 1.65);
  const onset = between(0.8, 1.8);
  const stepSize = random() < 0.4 ? between(2.4, 3.5) : between(0.75, 1.75);
  const sigma = stressed ? between(0.12, 0.42) : between(0.03, 0.22);
  const quantum = stressed ? [0.25, 0.5][Math.floor(random() * 2)] : 0.01;
  const correlation = stressed ? between(0.72, 0.97) : between(0, 0.5);
  const quality = random();
  const sparse = quality < 0.08;
  const switchOnly = quality >= 0.08 && quality < 0.12;
  const assetId = 'truck-' + seed;
  const transform = createTransform({ now: () => 0 });
  const bins = [[], [], [], []];
  let sequence = 0;

  function emit(type, second, data) {
    const event = { type, runId: 'run-' + seed, at: second * 1000, seq: sequence++, ...data };
    return transform.process(event, { offset: String(event.seq), partition: 0, topic: 'synthetic-raw' });
  }

  emit('start', 0, { roster: [{ assetId, sensor: switchOnly ? 'switch' : 'analog', cadenceSeconds: 2 }] });
  let noise = normal() * sigma;
  let snapshot;
  for (let second = 0; second <= decisionSecond; second++) {
    if (second < bins.length * binSeconds && second % 2 === 0) {
      // Noiseless medians from the first and fourth bins are 90 seconds apart.
      const time = second / binSeconds;
      const bin = Math.floor(time);
      let decline = 0;
      if (Object.hasOwn(slopes, family)) decline = slopes[family] * time;
      if (family === 'plateau') decline = amplitude * Math.min(1, time / onset);
      if (family === 'transient') decline = amplitude * Math.exp(-Math.pow((time - onset - 0.25) / 0.52, 2));
      if (family === 'step') decline = time >= onset ? stepSize : 0;
      noise = correlation * noise + Math.sqrt(1 - correlation * correlation) * sigma * normal();
      const levelPct = Math.round((base - decline + noise) / quantum) * quantum;
      const missingSample = sparse && bin === 2 && second % 4 === 2;
      if (!missingSample) {
        const reading = switchOnly ? { lowLevelSwitch: false } : { levelPct };
        emit('reading', second, { assetId, observed: true, rpm: 1400, ...reading });
        if (!switchOnly) bins[bin].push(Math.round(levelPct * 100) / 100);
      }
    }
    if (second > 0 && second % 5 === 0) {
      const derived = emit('clock', second, {});
      if (second === decisionSecond) snapshot = derived.find(record => record.assetId === assetId)?.payload;
    }
  }

  assert.ok(snapshot, 'Expected a truck snapshot at the shared decision time');
  const label = family === 'steady-decline' || family === 'fast-decline';
  // Apply the production eligibility gate to every method before comparing alerts.
  if (snapshot.validBins !== bins.length) return { label, features: null };
  const levels = bins.map(median);
  const adjacentDrops = levels.slice(1).map((level, index) => levels[index] - level);
  const pairwiseSlopes = [];
  for (let first = 0; first < levels.length - 1; first++) {
    for (let last = first + 1; last < levels.length; last++) {
      pairwiseSlopes.push((levels[first] - levels[last]) / (last - first));
    }
  }
  const endpointDrop = levels[0] - levels.at(-1);
  const minDrop = Math.min(...adjacentDrops);
  const dropRange = Math.max(...adjacentDrops) - minDrop;
  return {
    label,
    rule: Boolean(snapshot.first),
    features: [endpointDrop, minDrop, dropRange, median(pairwiseSlopes)],
  };
}

function sample(split) {
  const [firstSeed, count] = splits[split];
  return Array.from({ length: count }, (_, index) => {
    const family = families[index % families.length];
    return simulate(firstSeed + index, family, split === 'stress');
  });
}

function trainLogistic(rows) {
  const size = rows.length;
  const columns = rows[0].features.length;
  const means = Array.from({ length: columns }, (_, index) =>
    rows.reduce((sum, row) => sum + row.features[index], 0) / size);
  const scales = means.map((mean, index) => {
    const variance = rows.reduce((sum, row) => sum + (row.features[index] - mean) ** 2, 0) / size;
    return Math.sqrt(variance) || 1;
  });
  const normalize = features => [1, ...features.map((value, index) => (value - means[index]) / scales[index])];
  const inputs = rows.map(row => normalize(row.features));
  const weights = Array(columns + 1).fill(0);

  function score(input) {
    const logit = input.reduce((sum, value, index) => sum + value * weights[index], 0);
    return 1 / (1 + Math.exp(-logit));
  }

  const iterations = 600;
  const learningRate = 0.22;
  const l2Penalty = 0.002;
  for (let iteration = 0; iteration < iterations; iteration++) {
    // The intercept at index 0 is not penalized.
    const gradient = weights.map((weight, index) => index === 0 ? 0 : l2Penalty * weight);
    for (let row = 0; row < size; row++) {
      const error = score(inputs[row]) - Number(rows[row].label);
      for (let index = 0; index < weights.length; index++) {
        gradient[index] += error * inputs[row][index] / size;
      }
    }
    for (let index = 0; index < weights.length; index++) {
      weights[index] -= learningRate * gradient[index];
    }
  }
  return row => score(normalize(row.features));
}

function counts(rows, predict) {
  const totals = { TP: 0, FP: 0, TN: 0, FN: 0, abstainPositive: 0, abstainNegative: 0 };
  for (const row of rows) {
    if (!row.features) {
      totals[row.label ? 'abstainPositive' : 'abstainNegative']++;
    } else if (predict(row)) {
      totals[row.label ? 'TP' : 'FP']++;
    } else {
      totals[row.label ? 'FN' : 'TN']++;
    }
  }
  return totals;
}

function calibrate(rows, score) {
  const eligible = rows.filter(row => row.features);
  const candidates = [Infinity, ...new Set(eligible.map(score))].sort((left, right) => right - left);
  // Maximize recall under the false alert cap. Descending order keeps the strictest tie.
  let bestThreshold = Infinity;
  let bestTruePositives = -1;
  for (const threshold of candidates) {
    const { FP, TN, TP } = counts(eligible, row => score(row) >= threshold);
    if (FP / (FP + TN) <= falseAlertBudget && TP > bestTruePositives) {
      bestTruePositives = TP;
      bestThreshold = threshold;
    }
  }
  return bestThreshold;
}

const train = sample('train');
const calibration = sample('calibration');
const logistic = trainLogistic(train.filter(row => row.features));
const slope = row => row.features[3];
const models = [['production', row => row.rule]];
for (const [name, score] of [['median-pairwise-slope', slope], ['logistic', logistic]]) {
  const threshold = calibrate(calibration, score);
  models.push([name, row => score(row) >= threshold]);
  console.log(JSON.stringify({ name, calibrationThreshold: threshold, calibrationFalseAlertCap: falseAlertBudget }));
}
console.log(JSON.stringify({
  families,
  splits,
  target: 'Latent analogue trajectories with sustained declines >=1 pp across three bin intervals; shallow decline, plateau, transient and steps are controls. No physical failure labels.',
}));

const logisticDecision = models.find(([name]) => name === 'logistic')[1];
const evaluation = [['calibration', calibration], ['test', sample('test')], ['stress', sample('stress')]];
for (const [split, rows] of evaluation) {
  const positives = rows.filter(row => row.label).length;
  for (const [model, predict] of models) {
    const totals = counts(rows, predict);
    const { TP, TN, FP, FN, abstainPositive } = totals;
    assert.equal(Object.values(totals).reduce((sum, value) => sum + value), rows.length);
    console.log(JSON.stringify({
      split,
      model,
      runs: rows.length,
      positives,
      ...totals,
      eligibleFPR: FP / (TN + FP),
      eligibleRecall: TP / (TP + FN),
      overallRecall: TP / (TP + FN + abstainPositive),
    }));
  }

  const disagreements = { trueTrendOnlyRule: 0, trueTrendOnlyModel: 0, controlOnlyRule: 0, controlOnlyModel: 0 };
  for (const row of rows.filter(item => item.features)) {
    if (row.rule === logisticDecision(row)) continue;
    if (row.label) {
      disagreements[row.rule ? 'trueTrendOnlyRule' : 'trueTrendOnlyModel']++;
    } else {
      disagreements[row.rule ? 'controlOnlyRule' : 'controlOnlyModel']++;
    }
  }
  console.log(JSON.stringify({ split, pairedDisagreements: disagreements }));
}

// Both worlds return identical readings and features, even with noiseless observations.
const paired = { features: [1.08, 0.36, 0, 0.36] };
console.log(JSON.stringify({
  identifiability: 'identical indicated trace: falling physical level, or stable physical level + declining sender bias',
  sameLogisticScore: logistic(paired),
  samePairwiseSlope: slope(paired),
}));

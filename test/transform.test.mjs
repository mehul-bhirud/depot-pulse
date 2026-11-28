import assert from 'node:assert/strict';
import test from 'node:test';
import { scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const runId = 'test-cooling';
const topic = 'test-raw';

function run(records = []) {
  const transform = createTransform();
  const output = [];
  let offset = 0;

  function accept(event) {
    const provenance = { offset: String(offset++), partition: 0, topic };
    const emitted = transform.process(event, provenance);
    output.push(...emitted);
    return { provenance, emitted };
  }

  for (const event of records) accept(event);
  return { accept, byType: (type) => output.filter((event) => event.type === type) };
}

function demo(options = {}) {
  return scenario({ runId, startAt, ...options });
}

function firstInspections(output) {
  const found = new Map();
  for (const event of output.byType('inspection')) {
    if (!found.has(event.assetId)) found.set(event.assetId, event);
  }
  return found;
}

function at(seconds) {
  return startAt + seconds * 1000;
}

function inputThrough(seconds) {
  return demo().filter((event) => event.at <= at(seconds));
}

test('the ordered demo only opens C11 and A17 after the fourth bin settles', () => {
  const history = run(inputThrough(129));
  assert.equal(firstInspections(history).size, 0);
  const closingClock = demo().find((event) => event.type === 'clock' && event.at === at(130));
  assert.ok(closingClock, 'scenario must place an advancing clock at second 130');
  const { provenance } = history.accept(closingClock);
  const inspections = firstInspections(history);
  assert.deepEqual([...inspections.keys()].sort(), ['A17', 'C11']);
  for (const item of inspections.values()) {
    assert.equal(item.raw.offset, provenance.offset);
    assert.equal(item.raw.topic, topic);
    assert.equal(item.raw.partition, 0);
  }
});

test('loss of all temperature observations does not change inspection eligibility', () => {
  const complete = firstInspections(run(demo()));
  const missing = firstInspections(run(demo({ omitTemperature: true })));
  assert.deepEqual([...missing.keys()].sort(), [...complete.keys()].sort());
  assert.deepEqual([...complete.keys()].sort(), ['A17', 'C11']);
});

test('a rostered switch-only truck can report the code without RPM or analog level', () => {
  const manifest = demo()[0];
  const history = run([manifest]);
  const original = demo().find((event) => event.type === 'reading' && event.assetId === 'D09');
  assert.ok(original);
  const code = { ...original, codes: ['P0217'] };
  delete code.rpm;
  delete code.levelPct;
  delete code.tempC;
  const { emitted, provenance } = history.accept(code);
  const warning = emitted.find((event) => event.type === 'warning');
  assert.equal(warning?.assetId, 'D09');
  assert.equal(warning?.raw.offset, provenance.offset);
  assert.equal(firstInspections(history).size, 0);
});

test('a late observation cannot revise an already-settled inspection window', () => {
  const history = run(inputThrough(130));
  const original = demo().find((event) => event.type === 'reading' && event.assetId === 'C11');
  const outcome = history.accept({ ...original, seq: 100000, levelPct: 3 });
  assert.deepEqual(outcome.emitted.filter((event) => event.type === 'inspection'), []);
  assert.equal(firstInspections(history).size, 2);
});

test('a late genuine code keeps its original time without moving latest code backward', () => {
  const history = run(inputThrough(165));
  assert.equal(history.byType('warning').at(-1).payload.lastAt, at(164));
  const reading = demo().find((event) => event.type === 'reading' && event.assetId === 'B04');
  const late = { ...reading, seq: 5000, codes: ['P0217'] };
  const output = history.accept(late).emitted;
  const warning = output.find((event) => event.type === 'warning');
  assert.equal(warning.payload.firstAt, late.at);
  assert.equal(warning.payload.lastAt, at(164));
  assert.equal(history.accept(late).emitted.length, 0);
});

test('duplicates do not fabricate sample coverage', () => {
  const history = run([demo()[0]]);
  for (const event of inputThrough(130)) {
    if (event.type === 'clock') history.accept(event);
    if (event.type === 'reading' && event.assetId === 'C11' && (event.at - startAt) % 30000 < 18000) {
      history.accept(event);
      history.accept(event);
    }
  }
  assert.equal(firstInspections(history).size, 0);
});

test('an abrupt boundary step invalidates its bin before the apparent trend can qualify', () => {
  const records = inputThrough(130).map((event) => {
    if (event.type !== 'reading' || event.assetId !== 'C11') return event;
    const relativeSecond = (event.at - startAt) / 1000;
    if (relativeSecond !== 30) return event;
    return { ...event, levelPct: event.levelPct - 3.1 };
  });
  const history = run(records);
  const inspections = firstInspections(history);
  assert.deepEqual([...inspections.keys()], ['A17']);
  const notices = history.byType('notice');
  assert.equal(notices.length, 1);
  assert.equal(notices[0].assetId, 'C11');
  assert.deepEqual(notices[0].payload, { reason: 'Abrupt level change', binStartAt: at(30) });
});

function levelBoundaries(levels) {
  const ordered = [...inputThrough(130).filter((event) => event.type !== 'reading')];
  const template = demo().find((event) => event.type === 'reading' && event.assetId === 'C11');
  let seq = 1000;
  for (const [bin, [left, right]] of levels.entries()) {
    // Twelve observations make the median the midpoint of two published values.
    for (let i = 0; i < 12; i++) {
      ordered.push({ ...template, seq: seq++, at: at(bin * 30 + i * 2), levelPct: i < 6 ? left : right });
    }
  }
  return firstInspections(run(ordered.sort((a, b) => a.at - b.at)));
}

test('median comparisons retain half hundredths at the inclusive step and net thresholds', () => {
  const exact = [[95, 95.01], [94.8, 94.81], [94.41, 94.42], [94, 94.01]];
  const result = levelBoundaries(exact).get('C11');
  assert.equal(result.payload.first.declinePct, 1);
  assert.deepEqual(result.payload.first.bins.map((bin) => bin.levelPct), [95.005, 94.805, 94.415, 94.005]);
  // Step 1 equals 0.195 pp. Display rounding could conceal the insufficient step.
  const insufficient = [[95, 95.01], [94.81, 94.81], [94.41, 94.42], [94, 94.01]];
  assert.equal(levelBoundaries(insufficient).size, 0);
});

test('a cold start with trailing observations refuses to reconstruct the prior run', () => {
  const history = run(demo().filter((event) => event.type !== 'start'));
  assert.equal(firstInspections(history).size, 0);
  assert.equal(history.byType('warning').length, 0);
});

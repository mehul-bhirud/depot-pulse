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

  function accept(event, kafkaTimestamp) {
    const provenance = { offset: String(offset++), partition: 0, topic };
    if (kafkaTimestamp !== undefined) provenance.kafkaTimestamp = kafkaTimestamp;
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

function departureRevision(overrides = {}) {
  return { type: 'schedule', runId, seq: 1000, at: at(150), assetId: 'A17',
    revision: 2, departureAt: at(360), source: 'Simulated dispatch', ...overrides };
}

test('a departure revision emits an inspection with durable provenance and the original proof', () => {
  const history = run(inputThrough(145));
  const before = history.byType('inspection').filter((event) => event.assetId === 'A17').at(-1);
  const saved = structuredClone(before.payload);
  const { emitted, provenance } = history.accept(departureRevision(), at(5));
  assert.equal(emitted.length, 1);
  const [revision] = emitted;
  assert.equal(revision.lane, 'inspection');
  assert.equal(revision.type, 'inspection');
  assert.equal(revision.assetId, 'A17');
  assert.equal(revision.runId, runId);
  assert.equal(revision.at, at(150));
  assert.equal(revision.payload.feed, 'current', 'feed reflects the most recent clock pulse at 145s');
  assert.equal(revision.payload.info.departureAt, at(360));
  assert.deepEqual(revision.payload.first, saved.first);
  assert.deepEqual(revision.payload.latest, saved.latest);
  assert.deepEqual(before.payload, saved);
  assert.deepEqual(revision.payload.scheduleRevision, {
    revision: 2, previousDepartureAt: at(600), departureAt: at(360), revisedAt: at(150),
    source: 'Simulated dispatch', raw: provenance,
  });
  assert.deepEqual(revision.raw, provenance);

  const clock = inputThrough(155).find((event) => event.type === 'clock' && event.at === at(155));
  const later = history.accept(clock).emitted.find((event) => event.assetId === 'A17');
  assert.equal(later.payload.info.departureAt, at(360));
  assert.deepEqual(later.payload.scheduleRevision, revision.payload.scheduleRevision);
  assert.deepEqual(later.payload.first, saved.first);
  assert.deepEqual(later.payload.latest, saved.latest);
});

test('malformed departure revisions leave the prior schedule available for a valid update', () => {
  const history = run(inputThrough(145));
  for (const invalid of [
    { runId: 'other-run' }, { assetId: 'missing' }, { at: -1 }, { at: at(-1) },
    { departureAt: null }, { departureAt: 8_640_000_000_000_001 }, { departureAt: at(360) + 0.5 },
    { revision: '2' }, { revision: 0 }, { revision: Number.MAX_SAFE_INTEGER + 1 },
    { source: '' }, { source: '   ' }, { source: 2 }, { source: 'x'.repeat(81) },
  ]) {
    assert.deepEqual(history.accept(departureRevision(invalid)).emitted, [], JSON.stringify(invalid));
  }
  const [revision] = history.accept(departureRevision()).emitted;
  assert.equal(revision?.payload.scheduleRevision.previousDepartureAt, at(600));
});

test('stale revisions raise one notice per version and duplicate current revisions emit nothing', () => {
  const history = run(inputThrough(150));
  const first = departureRevision();
  assert.equal(history.accept(first).emitted.length, 1);
  assert.deepEqual(history.accept(first).emitted, []);
  assert.deepEqual(history.accept({ ...first, seq: 1001, departureAt: at(710) }).emitted, []);

  const stale = departureRevision({ seq: 1002, revision: 1, departureAt: at(600) });
  const notices = history.accept(stale).emitted;
  assert.equal(notices.length, 1);
  assert.equal(notices[0].type, 'notice');
  assert.deepEqual(notices[0].payload, { reason: 'Stale departure revision' });
  assert.deepEqual(history.accept(stale).emitted, []);
  assert.deepEqual(history.accept({ ...stale, seq: 1003 }).emitted, []);

  const next = departureRevision({ seq: 1004, revision: 4, departureAt: at(390) });
  const [updated] = history.accept(next).emitted;
  assert.equal(updated?.payload.scheduleRevision.previousDepartureAt, at(360));
  assert.equal(updated.payload.info.departureAt, at(390));
  assert.deepEqual(history.accept(stale).emitted, []);
  assert.deepEqual(history.accept(first).emitted, []);
  const missed = departureRevision({ seq: 1005, revision: 3 });
  assert.equal(history.accept(missed).emitted[0]?.type, 'notice');
  assert.deepEqual(history.accept(missed).emitted, []);
});

test('departure revision ordering is independent across assets and runs', () => {
  const history = run(inputThrough(150));
  assert.equal(history.accept(departureRevision()).emitted[0]?.type, 'inspection');
  const otherAsset = departureRevision({ seq: 1001, assetId: 'E03', revision: 1 });
  assert.equal(history.accept(otherAsset).emitted[0]?.type, 'coverage');

  const newRunId = 'next-run';
  const newStartAt = at(160);
  history.accept(demo({ runId: newRunId, startAt: newStartAt })[0]);
  const newRun = departureRevision({ runId: newRunId, at: newStartAt, seq: 1, revision: 1 });
  const [updated] = history.accept(newRun).emitted;
  assert.equal(updated?.type, 'coverage');
  assert.equal(updated.payload.scheduleRevision.previousDepartureAt, newStartAt + 600_000);
});

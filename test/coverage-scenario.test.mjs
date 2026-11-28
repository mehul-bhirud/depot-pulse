import assert from 'node:assert/strict';
import test from 'node:test';
import { scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';

test('coverage check isolates temperature loss, a sender step, a conflicting packet and a switch-only warning', () => {
  const detector = createTransform();
  const startAt = Date.UTC(2026, 10, 28);
  const raw = scenario({ runId: 'coverage-check', startAt, variant: 'coverage-check' });
  const output = raw.flatMap((event, offset) => detector.process(event, { offset }));
  const cases = output.filter(record => record.type === 'inspection');
  assert.deepEqual([...new Set(cases.map(record => record.assetId))], ['C11']);
  assert.equal(cases[0].payload.first.temperature, null);
  assert.ok(output.some(record => record.assetId === 'A17' && record.payload.issue === 'Abrupt level change'));
  assert.ok(output.some(record => record.assetId === 'B04' && record.payload.reason === 'Conflicting observation ID'));
  const warning = output.find(record => record.type === 'warning');
  assert.equal(warning.assetId, 'D09');
  assert.equal(warning.payload.firstAt - startAt, 160_000);
});

test('reschedule keeps handover readings and clocks while injecting two ordered departure events', () => {
  const startAt = Date.UTC(2026, 10, 28);
  const runId = 'reschedule';
  const handover = scenario({ runId, startAt });
  const raw = scenario({ runId, startAt, variant: 'reschedule' });
  const schedules = raw.filter((record) => record.type === 'schedule');
  assert.equal(schedules.length, 2);
  assert.deepEqual(schedules.map(({ seq, ...record }) => record), [
    { type: 'schedule', runId, at: startAt + 145_000, assetId: 'A17', revision: 2,
      departureAt: startAt + 360_000, source: 'Simulated dispatch' },
    { type: 'schedule', runId, at: startAt + 150_000, assetId: 'A17', revision: 1,
      departureAt: startAt + 600_000, source: 'Simulated dispatch' },
  ]);
  for (const record of schedules) {
    const previous = raw[record.seq - 1];
    assert.equal(previous.type, 'clock');
    assert.equal(previous.at, record.at);
  }
  assert.ok(raw.every((record, index) => record.seq === index));
  assert.deepEqual(raw.filter((record) => record.type !== 'schedule').map(({ seq, ...record }) => record),
    handover.map(({ seq, ...record }) => record));
});

test('reschedule moves the departure only after the original qualification and leaves warnings independent', () => {
  const detector = createTransform();
  const startAt = Date.UTC(2026, 10, 28);
  const raw = scenario({ runId: 'reschedule', startAt, variant: 'reschedule' });
  const output = raw.flatMap((event, offset) => detector.process(event, { offset }));
  const cases = output.filter((record) => record.type === 'inspection');
  const first = cases.filter((record) => record.at === startAt + 130_000);
  assert.deepEqual(first.map(({ assetId, payload }) => [assetId, payload.info.departureAt - startAt]), [
    ['C11', 420_000], ['A17', 600_000],
  ]);
  const latest = cases.filter((record) => record.assetId === 'A17').at(-1);
  assert.equal(latest.payload.info.departureAt - startAt, 360_000);
  assert.equal(latest.payload.first.qualifiedAt - startAt, 130_000);
  assert.equal(latest.payload.scheduleRevision.revisedAt - startAt, 145_000);
  assert.deepEqual(output.filter((record) => record.type === 'notice').map((record) => record.payload.reason),
    ['Stale departure revision']);
  const warnings = output.filter((record) => record.type === 'warning');
  assert.deepEqual([...new Set(warnings.map((record) => record.assetId))], ['B04']);
  assert.equal(warnings[0].payload.firstAt - startAt, 160_000);
});

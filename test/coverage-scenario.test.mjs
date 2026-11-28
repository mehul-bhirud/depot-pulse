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

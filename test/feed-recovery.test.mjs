import assert from 'node:assert/strict';
import test from 'node:test';
import { configuredScenario, scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const runId = 'feed-recovery-test';
const at = seconds => startAt + seconds * 1000;
const seconds = timestamp => (timestamp - startAt) / 1000;
const fixture = (variant = 'coverage-recovery') => scenario({ runId, startAt, variant });
const isE03Reading = event => event.type === 'reading' && event.assetId === 'E03';

function replay(input) {
  const transform = createTransform({ now: () => at(900) });
  const output = input.flatMap((event, offset) => transform.process(event, {
    offset, partition: 0, topic: 'recovery-raw', kafkaTimestamp: event.at,
  }));
  const e03 = output.filter(event => event.assetId === 'E03' && event.lane === 'inspection');
  return {
    output,
    e03,
    recovered: e03.filter(event => event.payload.feedRecovery),
    warnings: output.filter(event => event.type === 'warning'),
  };
}

test('coverage-recovery starts silent, confirms three readings, and settles four healthy running bins', () => {
  assert.equal(configuredScenario('coverage-recovery'), 'coverage-recovery');
  const input = fixture();
  const e03Raw = input.filter(isE03Reading);
  assert.deepEqual(e03Raw.slice(0, 3).map(event => seconds(event.at)), [60, 62, 64]);
  const { e03, recovered, warnings } = replay(input);
  assert.equal(e03.find(item => item.at === at(55)).payload.feed, 'silent');
  assert.equal(e03.find(item => item.at === at(60)).payload.feed, 'current');
  assert.equal(e03.find(item => item.at === at(60)).payload.feedRecovery, undefined);
  assert.equal(recovered[0].at, at(65));
  const proof = recovered[0].payload.feedRecovery;
  assert.deepEqual([proof.firstAt, proof.confirmedAt], [at(60), at(64)]);
  assert.deepEqual(input[proof.firstRaw.offset], e03Raw[0]);
  assert.deepEqual(input[proof.confirmedRaw.offset], e03Raw[2]);
  assert.equal(proof.firstRaw.partition, 0);
  assert.equal(proof.confirmedRaw.topic, 'recovery-raw');
  for (const item of recovered) assert.deepEqual(item.payload.feedRecovery, proof);
  assert.equal(e03.at(-1).payload.validBins, 4);
  assert.equal(e03.at(-1).payload.level, 'evaluated');
  assert.ok(e03.every(item => item.type !== 'inspection'));
  assert.equal(warnings[0].assetId, 'B04');
  assert.equal(warnings[0].at, at(160));
});

test('duplicate IDs or timestamps, malformed analog values, and out-of-order readings do not confirm recovery', () => {
  const source = fixture();
  const initial = source.find(item => isE03Reading(item) && item.at === at(60));
  const input = source
    .filter(event => !isE03Reading(event) || event.at <= at(66))
    .map(event => isE03Reading(event) && event.at === at(64) ? { ...event, levelPct: null } : event);
  const firstIndex = input.findIndex(isE03Reading);
  input.splice(firstIndex + 1, 0, { ...initial }, { ...initial, seq: 9000 });
  const secondIndex = input.findIndex(item => isE03Reading(item) && item.at === at(62));
  input.splice(secondIndex + 1, 0, { ...initial, at: at(61), seq: 9001 });
  const { recovered, e03 } = replay(input);
  assert.equal(e03.find(item => item.at === at(65)).payload.feedRecovery, undefined);
  assert.equal(recovered[0].payload.feedRecovery.firstAt, at(60));
  assert.equal(recovered[0].payload.feedRecovery.confirmedAt, at(66));
  assert.equal(input[recovered[0].payload.feedRecovery.firstRaw.offset], initial);
  assert.equal(input[recovered[0].payload.feedRecovery.confirmedRaw.offset].at, at(66));
  const final = e03.at(-1);
  assert.equal(final.payload.feed, 'stale');
  assert.deepEqual(final.payload.feedRecovery, recovered[0].payload.feedRecovery);
});

test('initial valid telemetry under thirty source seconds prevents a later gap becoming a first recovery', () => {
  const input = fixture();
  const reading = input.find(isE03Reading);
  const early = input.findIndex(event => event.at > at(20));
  input.splice(early, 0, { ...reading, at: at(20), seq: 9000 });
  assert.deepEqual(replay(input).recovered, []);
});

test('accepts first valid reading exactly thirty seconds into the source run and requires the full time span', () => {
  const input = fixture().filter(event => !isE03Reading(event));
  const e03 = fixture().find(isE03Reading);
  for (const [index, second] of [30, 31, 33, 34].entries()) {
    const next = input.findIndex(event => event.at >= at(second));
    input.splice(next, 0, { ...e03, at: at(second), seq: 9000 + index });
  }
  const first = replay(input).recovered[0];
  assert.deepEqual([first.payload.feedRecovery.firstAt, first.payload.feedRecovery.confirmedAt], [at(30), at(34)]);
});

test('isolated readings do not stand in for a sustained telemetry return', () => {
  const allowed = [60, 70, 80, 82, 84].map(at);
  const input = fixture().filter(event => !isE03Reading(event) || allowed.includes(event.at));
  const { e03, recovered } = replay(input);
  assert.equal(e03.find(item => item.at === at(80)).payload.feedRecovery, undefined);
  assert.deepEqual([recovered[0].payload.feedRecovery.firstAt, recovered[0].payload.feedRecovery.confirmedAt],
    [at(80), at(84)]);
});

test('legacy variants do not enable feed recovery', () => {
  for (const variant of ['handover', 'coverage-check', 'reschedule', 'bay-conflict']) {
    const input = fixture(variant);
    assert.equal(Object.hasOwn(input[0], 'trackFeedRecovery'), false);
    assert.ok(replay(input).output.every(event => !event.payload.feedRecovery));
  }
});

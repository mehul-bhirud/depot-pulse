import assert from 'node:assert/strict';
import test from 'node:test';
import { configuredScenario, scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const runId = 'bay-demo';
const at = seconds => startAt + seconds * 1000;
const records = (variant = 'bay-conflict') => scenario({ runId, startAt, variant });

function replay(input, now = () => at(1000)) {
  const transform = createTransform({ now });
  const output = input.flatMap((event, offset) => transform.process(event, {
    offset, partition: 0, topic: 'test-raw',
  }));
  return {
    output,
    plans: output.filter(event => event.payload.bayPlan),
    warnings: output.filter(event => event.type === 'warning'),
  };
}

const relativeSecond = time => (time - startAt) / 1000;
const slotView = slots => slots.map(slot => ({
  asset: slot.assetId, bay: slot.bayId, finish: relativeSecond(slot.finishAt), lateMs: slot.lateMs,
}));

test('the bay conflict shows three material checkpoints with same-clock causal records', () => {
  assert.equal(configuredScenario('bay-conflict'), 'bay-conflict');
  const input = records();
  const { output, plans, warnings } = replay(input);
  assert.deepEqual(plans.map(event => relativeSecond(event.at)), [130, 145, 170]);
  const [baseline, conflict, restored] = plans.map(event => event.payload.bayPlan);
  assert.deepEqual([baseline.trigger, conflict.trigger, restored.trigger], ['inspection', 'departure', 'capacity']);
  assert.deepEqual(plans.map(event => event.payload.clockAt), plans.map(event => event.payload.bayPlan.asOf));
  for (const checkpoint of plans) {
    assert.equal(checkpoint.lane, 'inspection');
    assert.equal(checkpoint.type, 'progress');
    assert.equal(input[checkpoint.raw.offset].type, 'clock');
  }
  assert.equal(baseline.checkDurationMs, 150_000);
  assert.deepEqual(slotView(baseline.recommended.slots), [
    { asset: 'C11', bay: 'bay-1', finish: 280, lateMs: 0 },
    { asset: 'A17', bay: 'bay-1', finish: 430, lateMs: 0 },
  ]);
  assert.deepEqual(baseline.recommended, baseline.originalOrder);
  assert.deepEqual(slotView(conflict.recommended.slots), [
    { asset: 'A17', bay: 'bay-1', finish: 295, lateMs: 0 },
    { asset: 'C11', bay: 'bay-1', finish: 445, lateMs: 25_000 },
  ]);
  assert.deepEqual(slotView(conflict.originalOrder.slots), [
    { asset: 'C11', bay: 'bay-1', finish: 295, lateMs: 0 },
    { asset: 'A17', bay: 'bay-1', finish: 445, lateMs: 85_000 },
  ]);
  assert.equal(conflict.recommended.lateCount, 1);
  const revised = conflict.jobs.find(job => job.assetId === 'A17');
  assert.equal(revised.previousDepartureAt, at(600));
  assert.deepEqual(input[revised.scheduleRaw.offset], input.find(event => event.type === 'schedule' && event.revision === 2));
  for (const job of conflict.jobs) assert.deepEqual(job.qualifiedRaw, plans[0].raw);
  assert.equal(restored.capacity.revision, 2);
  assert.equal(input[restored.capacity.raw.offset].type, 'bay-capacity');
  assert.deepEqual(restored.capacity.bays.map(bay => relativeSecond(bay.availableAt)), [0, 170]);
  assert.deepEqual(slotView(restored.recommended.slots), [
    { asset: 'A17', bay: 'bay-1', finish: 320, lateMs: 0 },
    { asset: 'C11', bay: 'bay-2', finish: 320, lateMs: 0 },
  ]);
  assert.equal(restored.originalOrder.lateCount, 0);
  assert.equal(warnings[0].assetId, 'B04');
  assert.equal(warnings[0].at, at(160));
  assert.equal(output.filter(event => event.type === 'notice' && event.payload.reason === 'Stale departure revision').length, 1);
  assert.deepEqual(replay(input, () => at(1100)).plans.map(event => event.payload.bayPlan),
    plans.map(event => event.payload.bayPlan));
});

test('a stale, duplicate or malformed capacity revision cannot replace an accepted snapshot', () => {
  const input = records();
  const rejected = [
    { revision: 1, bays: [] },
    { revision: 2, bays: [] },
    { revision: 3, bays: [{ bayId: 'bay-1', availableAt: Infinity }] },
    { revision: 4, bays: [{ bayId: 'bay-1', availableAt: at(175) }, { bayId: 'bay-1', availableAt: at(180) }] },
  ].map((event, index) => ({ type: 'bay-capacity', runId, seq: 9000 + index, at: at(175), ...event }));
  const tail = input.findIndex(event => event.at >= at(175));
  const result = replay([...input.slice(0, tail), ...rejected, ...input.slice(tail)]);
  assert.deepEqual(result.plans.map(event => event.payload.bayPlan.capacity.revision), [1, 1, 2]);
});

test('comparison keeps original roster order after more than one accepted departure revision', () => {
  const input = records();
  const newRevision = {
    type: 'schedule', runId, assetId: 'A17', revision: 3, source: 'Simulated dispatch',
    seq: 9000, at: at(155), departureAt: at(450),
  };
  const clock = input.findIndex(event => event.type === 'clock' && event.at === at(155));
  input.splice(clock, 0, newRevision);
  const { output, plans } = replay(input);
  const plan = plans.find(item => item.at === at(155)).payload.bayPlan;
  const revised = plan.jobs.find(job => job.assetId === 'A17');
  const inspection = output.find(event => event.assetId === 'A17' && event.type === 'inspection'
    && event.payload.scheduleRevision?.revision === 3);
  assert.equal(plan.trigger, 'departure');
  assert.equal(revised.previousDepartureAt, at(600));
  assert.equal(inspection.payload.scheduleRevision.previousDepartureAt, at(360));
  assert.deepEqual(input[revised.scheduleRaw.offset], newRevision);
  assert.deepEqual(plan.originalOrder.slots.map(slot => slot.assetId), ['C11', 'A17']);
});

test('no capacity event means no forecast; known no bays and a missing deadline remain unscheduled', () => {
  const input = records();
  assert.deepEqual(replay(input.filter(event => event.type !== 'bay-capacity')).plans, []);
  const closed = input.map(event => {
    if (event.type === 'bay-capacity') return { ...event, bays: [] };
    if (event.type === 'start') return { ...event, roster: event.roster.map(asset =>
      asset.assetId === 'C11' ? { ...asset, departureAt: null } : asset) };
    return event;
  });
  const closedPlan = replay(closed).plans[0].payload.bayPlan;
  assert.deepEqual(closedPlan.recommended, { slots: [], unscheduled: ['A17', 'C11'], lateCount: 0 });
  const restored = closed.map(event => event.type === 'bay-capacity' && event.revision === 2
    ? { ...event, bays: [{ bayId: 'released', availableAt: at(210) }] } : event);
  const available = replay(restored).plans.at(-1).payload.bayPlan;
  assert.deepEqual(available.recommended, {
    slots: [{ assetId: 'A17', bayId: 'released', startAt: at(210), finishAt: at(360), lateMs: 0 }],
    unscheduled: ['C11'],
    lateCount: 0,
  });
});

test('a capacity input waits for a source clock, and a clock can independently change projected fit', () => {
  const input = records().map(event => event.type === 'bay-capacity' && event.revision === 2
    ? { ...event, at: at(190), bays: [{ bayId: 'bay-1', availableAt: at(900) }] } : event);
  const result = replay(input);
  assert.deepEqual(result.plans.map(event => relativeSecond(event.at)), [130, 145, 190]);
  assert.equal(result.plans.at(-1).payload.bayPlan.recommended.slots[0].startAt, at(900));
  const timed = records('handover').map(event => event.type === 'start' ? {
    ...event,
    roster: event.roster.map(asset => asset.assetId === 'C11' ? { ...asset, departureAt: at(280) } : asset),
  } : event);
  timed.splice(1, 0, { type: 'bay-capacity', runId, at: at(0), seq: 9000, revision: 1,
    bays: [{ bayId: 'bay-1', availableAt: at(0) }] });
  const clockPlans = replay(timed).plans.map(event => event.payload.bayPlan);
  assert.deepEqual(clockPlans.map(plan => [relativeSecond(plan.asOf), plan.trigger, plan.recommended.lateCount]),
    [[130, 'inspection', 0], [135, 'clock', 1]]);
});

test('legacy source fixtures and transform output do not carry bay plans', () => {
  for (const variant of ['handover', 'coverage-check', 'reschedule']) {
    const input = records(variant);
    assert.equal(input.some(event => event.type === 'bay-capacity'), false);
    assert.deepEqual(replay(input).plans, []);
  }
});
test('future capacity revisions take effect at their own source clocks in accepted revision order', () => {
  const input = records().filter(event => event.type !== 'bay-capacity' || event.revision === 1);
  const capacity = (revision, second, bays) => ({
    type: 'bay-capacity', runId, revision, at: at(second), seq: 9000 + revision, bays,
  });
  const updates = [
    capacity(2, 145, [{ bayId: 'bay-1', availableAt: at(200) }]),
    capacity(3, 170, [{ bayId: 'bay-1', availableAt: at(0) }, { bayId: 'bay-2', availableAt: at(170) }]),
    capacity(2, 150, []),
    capacity(4, 190, []),
    capacity(5, 175, [{ bayId: 'bay-1', availableAt: at(0) }, { bayId: 'bay-2', availableAt: at(170) }]),
  ];
  const insertion = input.findIndex(event => event.type === 'clock' && event.at === at(145));
  input.splice(insertion, 0, ...updates);
  const { plans } = replay(input);
  assert.deepEqual(plans.map(event => [relativeSecond(event.at), event.payload.bayPlan.capacity.revision]),
    [[130, 1], [145, 2], [170, 3], [175, 5]]);
  for (const checkpoint of plans.slice(1)) {
    const cause = checkpoint.payload.bayPlan.capacity;
    assert.equal(input[cause.raw.offset], updates.find(event => event.revision === cause.revision));
  }
  assert.equal(plans[1].payload.bayPlan.recommended.slots[0].startAt, at(200));
  assert.equal(plans[2].payload.bayPlan.recommended.lateCount, 0);
});

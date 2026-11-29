import test from 'node:test';
import assert from 'node:assert/strict';
import { scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';
import { evaluateStaffing, staffingContext } from '../public/staffing-model.js';

const epoch = Date.UTC(2026, 10, 28, 2, 30) + 373;
const at = seconds => epoch + seconds * 1000;
function savedPlans() {
  const transform = createTransform({ now: () => at(500) });
  return scenario({ runId: 'staffing', variant: 'bay-conflict', startAt: epoch })
    .flatMap((event, offset) => transform.process(event, { partition: 0, topic: 'raw', offset }))
    .map(event => event.payload.bayPlan).filter(Boolean);
}

test('actual departure revision produces an inclusive staffing deadline with both jobs waiting', () => {
  const plans = savedPlans();
  const context = staffingContext(plans[1], plans);
  const { deadlineAt, baseline, status } = evaluateStaffing(context);
  assert.equal(status, 'deadline');
  assert.deepEqual(baseline, plans[1].recommended);
  assert.equal(deadlineAt, at(270));
  assert.equal(evaluateStaffing(context, { extraAt: deadlineAt }).scenario.lateCount, 0);
  for (const delta of [1, 1000]) {
    const outcome = evaluateStaffing(context, { extraAt: deadlineAt + delta });
    assert.equal(outcome.scenario.slots.find(slot => slot.assetId === 'C11').lateMs, delta);
  }
  assert.equal(evaluateStaffing(context, { extraAt: at(240) }).scenario.lateCount, 0);
});

test('a hypothetical start locks the actual bay until the check finishes', () => {
  const plans = savedPlans();
  const context = staffingContext(plans[1], plans);
  const candidate = context.starts.find(option => option.assetId === 'C11');
  assert.equal(candidate.suggestedAt, at(130));
  const started = { assetId: 'C11', bayId: candidate.bayId, startAt: candidate.suggestedAt };
  const { deadlineAt, baseline, scenario: whatIf } = evaluateStaffing(context, { started, extraAt: at(240) });
  assert.deepEqual(baseline.slots.map(slot => [slot.assetId, slot.startAt, slot.finishAt, slot.lateMs]), [
    ['C11', at(130), at(280), 0], ['A17', at(280), at(430), 70_000],
  ]);
  assert.equal(deadlineAt, at(210));
  assert.equal(whatIf.slots.find(slot => slot.assetId === 'A17').lateMs, 30_000);
  assert.equal(evaluateStaffing(context, { started, extraAt: at(210) }).scenario.lateCount, 0);
  assert.equal(evaluateStaffing(context, { started, extraAt: at(211) }).scenario.slots[1].lateMs, 1000);
  assert.equal(evaluateStaffing(context, { started: { ...started, startAt: at(129) } }).status, 'invalid-start');
  assert.equal(evaluateStaffing(context, { started: { ...started, startAt: at(145) } }).status, 'invalid-start');
  assert.equal(evaluateStaffing(context, { started: { ...started, bayId: 'future-bay' } }).status, 'invalid-start');
  assert.equal(evaluateStaffing(context, { extraAt: at(144) }).status, 'invalid-eta');
});

test('waiting, full staffing, and archived checkpoints reflect only the selected source time', () => {
  const plans = savedPlans();
  const first = staffingContext(plans[0], plans);
  assert.equal(first.starts.length, 0);
  assert.equal(evaluateStaffing(first).status, 'no-extra-needed');
  const third = staffingContext(plans[2], plans);
  assert.equal(evaluateStaffing(third).status, 'two-bays');
  assert.deepEqual(evaluateStaffing(third).baseline, plans[2].recommended);
  assert.ok(third.starts.some(option => option.bayId === 'bay-1'));
  assert.ok(!third.starts.some(option => option.bayId === 'bay-2'));
  assert.equal(evaluateStaffing(third, { extraAt: at(170) }).status, 'invalid-eta');
  assert.equal(staffingContext(undefined), null);
  assert.equal(evaluateStaffing(null).status, 'unavailable');
});

test('duration, IDs, zero capacity, unknown departures and impossible recovery come from the checkpoint', () => {
  const checkpoint = {
    asOf: at(25), checkDurationMs: 73_125, capacity: { bays: [], revision: 8, updatedAt: at(19) },
    jobs: [{ assetId: 'Truck Z', departureAt: at(154.5) }],
  };
  const context = staffingContext(checkpoint);
  const projection = evaluateStaffing(context, { extraAt: at(81.375) });
  assert.deepEqual(projection.baseline.unscheduled, ['Truck Z']);
  assert.equal(projection.deadlineAt, at(81.375));
  assert.equal(projection.scenario.slots[0].finishAt, at(154.5));
  assert.equal(evaluateStaffing(context, { extraAt: at(82.375) }).scenario.slots[0].lateMs, 1000);
  assert.equal(evaluateStaffing(staffingContext({ ...checkpoint, jobs: [] })).status, 'empty');
  const missing = staffingContext({ ...checkpoint, jobs: [...checkpoint.jobs, { assetId: 'Truck Y', departureAt: null }] });
  assert.equal(evaluateStaffing(missing, { extraAt: at(25) }).status, 'unknown');
  assert.deepEqual(evaluateStaffing(missing, { extraAt: at(25) }).scenario.unscheduled, ['Truck Y']);
  const impossible = staffingContext({ ...checkpoint, jobs: [{ assetId: 'Truck X', departureAt: at(35) }] });
  assert.equal(evaluateStaffing(impossible).status, 'cannot-recover');
});

test('qualification and bay opening bound start times; claim timestamps never establish a start', () => {
  const plan = {
    asOf: at(110), checkDurationMs: 15_000, capacity: { revision: 3, updatedAt: at(90), bays: [{ bayId: 'east', availableAt: at(103) }] },
    jobs: [{ assetId: 'T', departureAt: at(150) }],
  };
  const rows = [{ info: { assetId: 'T' }, first: { qualifiedAt: at(106) }, claimedAt: at(107), owner: 'Someone' }];
  const context = staffingContext(plan, [], rows);
  assert.equal(context.starts[0].earliestAt, at(106));
  assert.equal(context.starts[0].suggestedAt, at(106));
  const assumed = { assetId: 'T', bayId: 'east', startAt: at(105) };
  assert.equal(evaluateStaffing(context, { started: assumed }).status, 'invalid-start');
  assert.equal(evaluateStaffing(context).baseline.slots[0].startAt, at(110));
  const later = staffingContext({ ...plan, asOf: at(125) }, [], rows);
  assert.equal(evaluateStaffing(later, { started: { ...assumed, startAt: at(110) } }).status, 'invalid-start');
  assert.equal(staffingContext(plan, [], [{ ...rows[0], first: { qualifiedAt: at(111) } }]).starts.length, 0);
});

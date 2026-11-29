// Exhaustive two-job reference study. Run npm run study:staffing from the repository.
import assert from 'node:assert/strict';
import { buildBayPlan } from '../src/bay-plan.mjs';
import { scenario } from '../src/scenario.mjs';
import { createTransform } from '../src/transform.mjs';

const epoch = Date.UTC(2026, 10, 28, 2, 30);
const at = seconds => epoch + 1000 * seconds;
const seconds = time => (time - epoch) / 1000;
const transform = createTransform({ now: () => epoch });
const events = scenario({ runId: 'deadline-study', startAt: epoch, variant: 'bay-conflict' });
const plans = events.flatMap((event, offset) => transform.process(event, {
  topic: 'study-raw', partition: 0, offset,
})).map(event => event.payload.bayPlan).filter(Boolean);
const [qualified, revised] = plans;
assert.equal(seconds(qualified.asOf), 130);
assert.equal(seconds(revised.asOf), 145);
assert.equal(revised.capacity.bays.length, 1);
assert.equal(revised.checkDurationMs, 150_000);
const originalBay = revised.capacity.bays[0];
const committed = qualified.recommended.slots[0];
assert.equal(committed.assetId, 'C11');
assert.equal(committed.bayId, originalBay.bayId);
const committedStart = seconds(committed.startAt);
const asOf = seconds(revised.asOf);
const due = Object.fromEntries(revised.jobs.map(job => [job.assetId, seconds(job.departureAt)]));
assert.deepEqual(due, { A17: 360, C11: 420 });

// Adapt the checkpoint jobs back to the production planner's input shape.
// The revised job's timestamp is used only by the planner's future-revision guard.
const assets = new Map(revised.jobs.map(job => [job.assetId, {
  info: { assetId: job.assetId, departureAt: job.departureAt },
  first: { qualifiedRaw: job.qualifiedRaw },
  initialDepartureAt: job.previousDepartureAt ?? job.departureAt,
  scheduleRevision: job.scheduleRaw && { raw: job.scheduleRaw, revisedAt: revised.asOf },
}]));
function production(secondBayAt) {
  const bays = [originalBay];
  if (Number.isFinite(secondBayAt)) bays.push({ bayId: 'study-bay-2', availableAt: at(secondBayAt) });
  return buildBayPlan({ asOf: revised.asOf, capacity: { ...revised.capacity, bays }, assets });
}

// Enumerate both job orders and every allowed bay assignment. For each fixed
// order/assignment, starting as early as capacity permits minimizes lateness.
function bestWaiting(duration, secondBayAt) {
  const initial = [asOf];
  if (Number.isFinite(secondBayAt)) initial.push(Math.max(asOf, secondBayAt));
  let best = Infinity;
  for (const [first, next] of [['A17', 'C11'], ['C11', 'A17']]) {
    for (let firstBay = 0; firstBay < initial.length; firstBay++) {
      const free = [...initial];
      const firstFinish = free[firstBay] + duration;
      free[firstBay] = firstFinish;
      for (const nextBayFree of free) {
        const nextFinish = nextBayFree + duration;
        const worstLate = Math.max(0, firstFinish - due[first], nextFinish - due[next]);
        best = Math.min(best, worstLate);
      }
    }
  }
  return best;
}

// Counterfactual physical state: C11 entered bay 1 at the original recommendation.
// It occupies that bay for the full duration. Only A17 remains available to move.
function workStarted(duration, secondBayAt) {
  const c11Finish = committedStart + duration;
  const available = Math.min(c11Finish, secondBayAt);
  const a17Finish = Math.max(asOf, available) + duration;
  return Math.max(0, c11Finish - due.C11, a17Finish - due.A17);
}

const oneBay = production(Infinity);
assert.equal(oneBay.recommended.slots.find(s => s.assetId === 'C11').lateMs, 25_000);
assert.equal(oneBay.originalOrder.slots.find(s => s.assetId === 'A17').lateMs, 85_000);
assert.equal(workStarted(150, Infinity), 70);
for (const [project, cutoff] of [[bestWaiting, 270], [workStarted, 210]]) {
  assert.equal(project(150, cutoff), 0);
  assert.equal(project(150, cutoff + 1), 1);
}
assert.equal(bestWaiting(137.5, Infinity), 0);
assert.equal(bestWaiting(138, Infinity), 1);
assert.equal(bestWaiting(150, 240), 0);
assert.equal(workStarted(150, 240), 30);

const openings = Array.from({ length: 56 }, (_, i) => asOf + i * 5);
// 145..420 inclusive, plus "no additional bay". The +1s boundaries are
// checked separately above so they do not receive additional weight in the grid.
openings.push(Infinity);
const durations = [120, 135, 150, 165, 180];
const rows = durations.map(duration => {
  const row = { duration, cases: openings.length, waitingFits: 0, committedFits: 0,
    bothFit: 0, bothMiss: 0, optimistic: 0, pessimistic: 0 };
  for (const opening of openings) {
    const waitingLate = bestWaiting(duration, opening);
    if (duration === 150) {
      const result = production(opening).recommended;
      assert.equal(result.unscheduled.length, 0);
      assert.equal(Math.max(...result.slots.map(s => s.lateMs)) / 1000, waitingLate);
    }
    const waitingFits = waitingLate === 0;
    const committedFits = workStarted(duration, opening) === 0;
    row.waitingFits += Number(waitingFits);
    row.committedFits += Number(committedFits);
    if (waitingFits && committedFits) row.bothFit++;
    else if (waitingFits) row.optimistic++;
    else if (committedFits) row.pessimistic++;
    else row.bothMiss++;
  }
  return row;
});
const totals = Object.fromEntries(Object.keys(rows[0]).filter(k => k !== 'duration')
  .map(k => [k, rows.reduce((sum, r) => sum + r[k], 0)]));
assert.equal(totals.cases, totals.bothFit + totals.bothMiss + totals.optimistic + totals.pessimistic);
console.log('Bay-conflict replay at +145s. Durations and second-bay availability are scenario assumptions.');
console.log('Both-waiting, 150s checks: latest additional bay +270s. C11 started at +130s: latest bay +210s.');
console.log('At +271s and +211s respectively, one truck is 1s late.');
console.log('One bay, 150s checks: A17 first = C11 25s late. C11 first at +145s = A17 85s late.');
console.log('If C11 started at +130s, A17 is 70s late on one bay. Both-waiting break-even duration: 137.5s.');
console.log('If backup opens at +240s, both-waiting fits both departures. With C11 underway, A17 is 30s late.');
console.table(rows);
console.log('Grid totals:', totals);
console.log('Grid points are equally counted sensitivity cases. They carry no estimated field probabilities.');

import assert from 'node:assert/strict';
import { mkdtemp, rmdir, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createStore } from '../src/store.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const at = seconds => startAt + seconds * 1000;
const source = offset => ({ topic: 'team-raw', partition: 0, offset: String(offset) });
const delivery = offset => ({ topic: 'team-inspection', partition: 0, offset: String(offset) });
const progress = (second, offset, status = 'running', lane = 'inspection', runId = 'bay-run') => ({
  type: 'progress', lane, index: 5, assetId: null, runId, startAt,
  at: at(second), ruleVersion: 'coolant-decline-v1', raw: source(offset),
  payload: { clockAt: at(second), status, depot: 'Pune depot' },
});
const project = (slots, unscheduled = []) => ({
  slots, unscheduled, lateCount: slots.filter(slot => slot.lateMs > 0).length,
});
const slot = (assetId, bayId, start, finish, lateMs = 0) => ({
  assetId, bayId, startAt: at(start), finishAt: at(finish), lateMs,
});

function checkpoint(second, offset) {
  const updatedDeparture = second >= 145;
  const staffedSecondBay = second >= 155;
  const event = progress(second, offset);
  const originalOrder = staffedSecondBay
    ? project([slot('C11', 'bay-a', second, second + 150), slot('A17', 'bay-b', second, second + 150)])
    : project([slot('C11', 'bay-a', second, second + 150),
      slot('A17', 'bay-a', second + 150, second + 300, updatedDeparture ? 85_000 : 0)]);
  const recommended = updatedDeparture
    ? project([slot('A17', 'bay-a', second, second + 150),
      staffedSecondBay ? slot('C11', 'bay-b', second, second + 150)
        : slot('C11', 'bay-a', second + 150, second + 300, 25_000)])
    : originalOrder;

  return {
    ...event, output: delivery(second),
    payload: {
      ...event.payload,
      bayPlan: {
        asOf: at(second), checkDurationMs: 150_000,
        trigger: staffedSecondBay ? 'capacity' : updatedDeparture ? 'departure' : 'inspection',
        capacity: {
          revision: staffedSecondBay ? 2 : 1, updatedAt: at(staffedSecondBay ? 155 : 0),
          raw: source(staffedSecondBay ? 95 : 1),
          bays: [
            { bayId: 'bay-a', availableAt: at(0) },
            ...(staffedSecondBay ? [{ bayId: 'bay-b', availableAt: at(155) }] : []),
          ],
        },
        jobs: [
          { assetId: 'C11', departureAt: at(420), previousDepartureAt: null,
            qualifiedRaw: source(2), scheduleRaw: null },
          { assetId: 'A17', departureAt: at(updatedDeparture ? 360 : 600),
            previousDepartureAt: updatedDeparture ? at(600) : null,
            qualifiedRaw: source(2), scheduleRaw: updatedDeparture ? source(9) : null },
        ],
        recommended, originalOrder,
      },
    },
  };
}

test('checkpoints replay in numeric raw order after finish or restart without replacing lane progress', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'bay-checkpoint-test-'));
  const databasePath = join(folder, 'board.sqlite');
  t.after(async () => {
    for (const suffix of ['', '-wal', '-shm']) {
      await unlink(databasePath + suffix).catch(error => { if (error.code !== 'ENOENT') throw error; });
    }
    await rmdir(folder);
  });

  const before = checkpoint(130, 2);
  const conflict = checkpoint(145, 10);
  const secondBay = checkpoint(155, 100);
  const finalPulse = progress(190, 101, 'finished');
  const store = createStore(databasePath);
  try {
    store.ingest(finalPulse);
    store.ingest(progress(190, 101, 'finished', 'warning'));
    for (const snapshot of [secondBay, conflict, before]) assert.equal(store.ingest(snapshot), true);
    assert.equal(store.ingest({ ...conflict, output: delivery(200) }), false);
    assert.deepEqual(store.board().bayPlans.map(plan => plan.id), ['2:5', '10:5', '100:5']);
  } finally {
    store.close();
  }

  const reopened = createStore(databasePath);
  try {
    const board = reopened.board('bay-run');
    assert.equal(board.run.state, 'finished');
    assert.deepEqual(board.run.progress.map(row => row.raw.offset), ['101', '101']);
    assert.deepEqual(board.bayPlans.map(plan => plan.recommended.lateCount), [0, 1, 0]);
    assert.deepEqual(board.bayPlans[1], { ...conflict.payload.bayPlan, id: '10:5',
      raw: conflict.raw, output: conflict.output, response: null });

    const past = progress(190, 120, 'finished', 'inspection', 'older-format');
    reopened.ingest(past);
    assert.deepEqual(reopened.board('older-format').bayPlans ?? [], []);
    assert.equal(reopened.board('bay-run').bayPlans.length, 3);
  } finally {
    reopened.close();
  }
});

test('rejects a plan that disagrees with the authoritative inspection clock, receipts, or slot arithmetic', t => {
  const store = createStore(':memory:');
  t.after(() => store.close());
  const invalidCases = [
    event => { event.lane = 'warning'; },
    event => { event.payload.bayPlan.asOf -= 5000; },
    event => { event.payload.bayPlan.capacity.raw.topic = 'another-topic'; },
    event => { event.payload.bayPlan.jobs[0].qualifiedRaw.offset = '11'; },
    event => { event.payload.bayPlan.jobs[1].scheduleRaw.partition = 1; },
    event => { event.payload.bayPlan.recommended.slots[1].lateMs = 1; },
    event => { event.payload.bayPlan.recommended.slots[1].bayId = 'phantom-bay'; },
    event => { event.payload.bayPlan.recommended.slots[1] = slot('C11', 'bay-a', 146, 296); },
    event => { event.payload.bayPlan.originalOrder.lateCount = 0; },
    event => { event.payload.bayPlan.originalOrder.unscheduled = ['C11']; },
  ];
  for (const corrupt of invalidCases) {
    const event = checkpoint(145, 10);
    corrupt(event);
    assert.throws(() => store.ingest(event), { status: 400 });
  }
  assert.equal(store.board().run, null);
});

test('attaches one attributable response to the exact conflicted checkpoint and accepts an identical retry', t => {
  let now = at(200);
  const store = createStore(':memory:', () => now);
  t.after(() => store.close());
  store.ingest(checkpoint(130, 2));
  store.ingest(checkpoint(145, 10));
  store.ingest(checkpoint(155, 100));
  const input = {
    action: 'record-bay-response', actor: '  Ravi ', runId: 'bay-run', planId: '10:5',
    decision: 'Request another staffed bay', reason: '  C11 would finish after departure.  ',
  };
  assert.throws(() => store.act({ ...input, planId: '200:5' }), { status: 404 });
  assert.throws(() => store.act({ ...input, planId: '2:5' }), { status: 409 });
  assert.throws(() => store.act({ ...input, decision: 'Approve departure' }), { status: 400 });

  const response = { actor: 'Ravi', action: input.decision,
    reason: 'C11 would finish after departure.', recordedAt: now };
  assert.deepEqual(store.act(input), response);
  now += 5000;
  assert.deepEqual(store.act(input), response);
  assert.throws(() => store.act({ ...input, actor: 'Lina' }), { status: 409 });
  assert.throws(() => store.act({ ...input, reason: 'A different reason' }), { status: 409 });
  assert.deepEqual(store.board().bayPlans.map(plan => plan.response), [null, response, null]);
});

test('a forecast beyond the sealed inspection lane cannot reopen the run', t => {
  const store = createStore(':memory:');
  t.after(() => store.close());
  store.ingest(progress(190, 101, 'finished'));
  store.ingest(progress(190, 101, 'finished', 'warning'));

  const future = checkpoint(155, 102);
  future.at = at(195);
  future.payload.clockAt = at(195);
  future.payload.bayPlan.asOf = at(195);
  for (const schedule of [future.payload.bayPlan.recommended, future.payload.bayPlan.originalOrder]) {
    for (const interval of schedule.slots) {
      interval.startAt = at(195);
      interval.finishAt = at(345);
    }
  }
  assert.equal(store.ingest(future), false);
  assert.equal(store.board().run.state, 'finished');
  assert.deepEqual(store.board().bayPlans, []);
});

test('local previews preserve missing output receipts and late responses survive reopening', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'bay-response-test-'));
  const databasePath = join(folder, 'board.sqlite');
  t.after(async () => {
    for (const suffix of ['', '-wal', '-shm']) {
      await unlink(databasePath + suffix).catch(error => { if (error.code !== 'ENOENT') throw error; });
    }
    await rmdir(folder);
  });
  const store = createStore(databasePath, () => at(201));
  const conflict = checkpoint(145, '9007199254740993');
  delete conflict.output;
  const input = { action: 'record-bay-response', runId: 'bay-run', planId: '9007199254740993:5',
    actor: 'Mira', decision: 'Hand off capacity conflict', reason: 'Report this\nto the next shift' };
  try {
    assert.equal(store.ingest(conflict), true);
    assert.equal(store.act(input).reason, 'Report this to the next shift');
  } finally {
    store.close();
  }
  const reopened = createStore(databasePath, () => at(206));
  try {
    const [plan] = reopened.board('bay-run').bayPlans;
    assert.equal(plan.id, '9007199254740993:5');
    assert.equal(plan.output, null);
    assert.equal(plan.response.recordedAt, at(201));
    assert.deepEqual(reopened.act(input), plan.response);
  } finally {
    reopened.close();
  }
});

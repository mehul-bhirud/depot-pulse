import assert from 'node:assert/strict';
import test from 'node:test';
import { createStore } from '../src/store.mjs';

const startAt = Date.UTC(2026, 10, 28, 4);
const at = seconds => startAt + seconds * 1000;
const raw = (offset, topic = 'team-raw') => ({ topic, partition: 0, offset: String(offset) });

function recovery({ recoveryFields = {}, clock = 65, latest = 64, offset = 40 } = {}) {
  return {
    type: 'coverage', lane: 'inspection', index: 0, assetId: 'E03', runId: 'feed-recovery',
    at: at(clock), startAt, raw: raw(offset), ruleVersion: 'coolant-decline-v1',
    payload: {
      info: { assetId: 'E03', sensor: 'analog', departureAt: at(540), cadenceSeconds: 2 },
      feed: clock - latest >= 30 ? 'stale' : 'current', lastAt: at(latest),
      feedRecovery: {
        firstAt: at(60), confirmedAt: at(64), firstRaw: raw(30), confirmedRaw: raw(36), ...recoveryFields,
      },
    },
  };
}

test('roster exposes recovery evidence independently from the latest feed state', () => {
  const store = createStore(':memory:', () => at(100));
  try {
    const event = recovery();
    assert.equal(store.ingest(event), true);
    const restored = store.board('feed-recovery').roster[0];
    assert.equal(restored.feed, 'current');
    assert.deepEqual(restored.feedRecovery, event.payload.feedRecovery);
    store.ingest(recovery({ clock: 100, offset: 50 }));
    const nowStale = store.board('feed-recovery').roster[0];
    assert.equal(nowStale.feed, 'stale');
    assert.deepEqual(nowStale.feedRecovery, restored.feedRecovery);
  } finally {
    store.close();
  }
});

test('recovery rejects impossible times and raw positions without accepting a snapshot', () => {
  const store = createStore(':memory:', () => at(100));
  try {
    for (const recoveryFields of [
      { firstAt: at(29) }, { confirmedAt: at(63) }, { confirmedAt: at(66) },
      { firstRaw: raw(30, 'different') }, { confirmedRaw: raw(30) }, { confirmedRaw: raw(40) },
    ]) {
      assert.throws(() => store.ingest(recovery({ recoveryFields })), { status: 400 });
      assert.equal(store.board().run, null);
    }
  } finally {
    store.close();
  }
});

test('the assigned coordinator can verify the return only after current telemetry has confirmed evidence', () => {
  const store = createStore(':memory:', () => at(100));
  try {
    const silent = recovery({ clock: 35, offset: 10 });
    delete silent.payload.feedRecovery;
    Object.assign(silent.payload, { feed: 'silent', lastAt: null });
    store.ingest(silent);
    store.ingest({ ...silent, type: 'progress', assetId: null, index: 5,
      payload: { clockAt: at(35), status: 'running', depot: 'Pune depot' } });
    const work = { runId: 'feed-recovery', assetId: 'E03', actor: 'Mira' };
    store.act({ ...work, action: 'claim-coverage' });
    const verify = { ...work, action: 'finish-coverage', outcome: 'Telemetry return verified' };
    assert.throws(() => store.act(verify), { status: 409 });
    store.ingest(recovery());
    assert.throws(() => store.act({ ...verify, actor: 'Ravi' }), { status: 409 });
    assert.equal(store.act(verify).completedBy, 'Mira');
    store.ingest(recovery({ clock: 100, offset: 50 }));
    assert.equal(store.act(verify).outcome, 'Telemetry return verified');
  } finally {
    store.close();
  }
});

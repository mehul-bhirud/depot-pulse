import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createStore } from '../src/store.mjs';
import { createTransform } from '../src/transform.mjs';

const runId = 'switch-run';
const startAt = 1_000_000;
const assetId = 'D09';
const raw = offset => ({ topic: 'raw', partition: 0, offset: String(offset) });
const output = offset => ({ ...raw(offset), topic: 'warn' });

function source() {
  const transform = createTransform({ now: () => startAt });
  const send = (seq, second, data) => transform.process({ runId, at: startAt + second * 1000, seq, ...data }, raw(seq));
  send(0, 0, { type: 'start', roster: [{ assetId, sensor: 'switch' }, { assetId: 'B04', sensor: 'analog' }] });
  return {
    clock: (seq, second) => send(seq, second, { type: 'clock' }),
    sample: (seq, second, lowLevelSwitch, extra = {}) => send(seq, second,
      { type: 'reading', assetId, observed: true, lowLevelSwitch, ...extra }),
  };
}
const switches = events => events.filter(row => row.type === 'coolant-switch');

test('only fresh, observed booleans on the switch sensor change the handoff', () => {
  const { clock, sample } = source();
  assert.deepEqual(switches(sample(1, 0, false)), []);
  assert.deepEqual(switches(sample(2, 1, 'true')), []);
  assert.deepEqual(switches(sample(3, 2, 1)), []);
  assert.deepEqual(switches(sample(4, 3, true, { observed: false })), []);
  assert.deepEqual(switches(sample(5, 4, true, { assetId: 'B04' })), []);
  const [low] = switches(sample(6, 5, true));
  assert.deepEqual(low.payload, { firstAt: startAt + 5000, firstRaw: raw(6), low: true });
  assert.deepEqual(switches(sample(6, 5, true)), []);
  assert.deepEqual(switches(sample(7, 6, true)), []);
  assert.deepEqual(switches(sample(8, 5, false)), []);
  assert.deepEqual(switches(sample(9, 6, false)), []);
  const [coverage] = clock(10, 40).filter(row => row.assetId === assetId && row.type === 'coverage');
  assert.deepEqual(coverage.payload.switchObservation, { low: true, at: startAt + 6000, raw: raw(7) });
  assert.equal(coverage.payload.feed, 'stale');
  assert.deepEqual(switches(sample(11, 8, false)), []);
  const [normal] = switches(sample(12, 42, false));
  assert.deepEqual(normal.payload, { ...low.payload, low: false });
  assert.equal(normal.at, startAt + 42_000);
  assert.deepEqual(switches(sample(13, 43, false)), []);
  const [again] = switches(sample(14, 44, true));
  assert.equal(again.payload.firstRaw.offset, '14');
});

test('independent switch episode receipts and acknowledgments survive duplicates, reverse delivery and a second low', t => {
  let now = 2300;
  const store = createStore(':memory:', () => now++);
  t.after(() => store.close());
  const { sample } = source();
  const [p0217, low] = sample(1, 1, true, { codes: ['P0217'] });
  const [normal] = switches(sample(3, 3, false));
  const [again] = switches(sample(4, 4, true));
  assert.deepEqual(store.board().switchEpisodes, []);
  assert.equal(store.ingest({ ...normal, output: output(51) }), true);
  const original = store.board().switchEpisodes[0];
  assert.deepEqual(original.normalOutput, output(51));
  assert.equal(original.firstOutput, null);
  assert.equal(original.firstReceivedAt, null);
  assert.equal(store.ingest({ ...normal, output: output(90) }), false);
  const ack = { runId, assetId, episodeId: '1', actor: 'Mira', action: 'acknowledge-switch' };
  const response = store.act(ack);
  assert.deepEqual(store.act(ack), response);
  assert.throws(() => store.act({ ...ack, actor: 'Tara' }), { status: 409 });
  assert.throws(() => store.act({ ...ack, episodeId: '4' }), { status: 404 });
  assert.throws(() => store.act({ ...ack, episodeId: '-1' }), { status: 400 });
  store.ingest({ ...again, output: output(52) });
  store.ingest({ ...p0217, output: output(49) });
  assert.equal(store.ingest({ ...low, output: output(50) }), true);
  assert.equal(store.ingest({ ...low, output: output(93) }), false);
  const current = store.board();
  assert.deepEqual(current.switchEpisodes.map(row => row.episodeId), ['4', '1']);
  const [open, closed] = current.switchEpisodes;
  assert.deepEqual(closed.firstOutput, output(50));
  assert.deepEqual(closed.normalRaw, raw(3));
  assert.equal(closed.normalReceivedAt, original.normalReceivedAt);
  assert.equal(closed.acknowledgedBy, 'Mira');
  assert.equal(open.normalAt, null);
  assert.equal(open.acknowledgedAt, null);
  assert.equal(current.warnings[0].code, 'P0217');
  assert.equal(current.warnings[0].acknowledgedAt, null);
  assert.deepEqual(current.warnings[0].firstOutput, output(49));
  store.act({ runId, assetId, actor: 'Tara', action: 'acknowledge' });
  assert.equal(store.board().warnings[0].acknowledgedBy, 'Tara');
  assert.equal(store.board().switchEpisodes[0].acknowledgedBy, null);
});

test('ingest rejects malformed switch transitions and conflicting receipts', t => {
  const store = createStore(':memory:');
  t.after(() => store.close());
  const { sample } = source();
  const [low] = switches(sample(1, 1, true));
  const [normal] = switches(sample(2, 2, false));
  for (const event of [
    { ...low, payload: { ...low.payload, low: 'true' } },
    { ...normal, payload: { ...normal.payload, firstRaw: normal.raw } },
    { ...normal, at: normal.payload.firstAt },
    { ...low, output: low.raw },
    { ...low, lane: 'inspection' },
  ]) assert.throws(() => store.ingest(event), { status: 400 });
  assert.deepEqual(store.board().switchEpisodes, []);
  store.ingest(normal);
  assert.throws(() => store.ingest({ ...normal, raw: raw(6) }), { status: 409 });
  assert.deepEqual(store.board().switchEpisodes[0].normalRaw, raw(2));
});

test('sealed runs retain valid delayed switch receipts and operator acknowledgments after restart', t => {
  const dir = mkdtempSync(join(tmpdir(), 'depot-switch-'));
  const file = join(dir, 'board.sqlite');
  const { sample, clock } = source();
  const [low] = switches(sample(1, 1, true));
  const [normal] = switches(sample(2, 2, false));
  const end = clock(4, 6).find(row => row.lane === 'warning' && row.type === 'progress');
  let store = createStore(file, () => 1001);
  t.after(() => { store.close(); rmSync(dir, { recursive: true, force: true }); });
  store.ingest({ ...end, payload: { ...end.payload, status: 'finished' } });
  assert.equal(store.ingest({ ...normal, raw: raw(5) }), false);
  assert.equal(store.ingest({ ...normal, at: end.at + 1 }), false);
  assert.equal(store.ingest({ ...normal, output: output(91) }), true);
  store.act({ runId, assetId, episodeId: '1', action: 'acknowledge-switch', actor: 'Mira' });
  store.close();
  store = createStore(file, () => 2001);
  assert.equal(store.ingest({ ...low, output: output(90) }), true);
  const [row] = store.board().switchEpisodes;
  assert.deepEqual([row.acknowledgedBy, row.acknowledgedAt, row.firstReceivedAt, row.normalReceivedAt],
    ['Mira', 1001, 2001, 1001]);
});

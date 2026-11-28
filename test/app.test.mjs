import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rmdir, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { scenario } from '../src/scenario.mjs';
import { createApp } from '../src/server.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const serviceKey = 'test-ingest-token';
const operatorKey = 'test-board-token';
const operatorAuth = `Basic ${Buffer.from(`coordinator:${operatorKey}`).toString('base64')}`;

function outputs(runId, started = startAt) {
  const processor = createTransform();
  return scenario({ runId, startAt: started }).flatMap((event, index) =>
    processor.process(event, { offset: String(index), topic: 'input-telemetry', partition: 0 }));
}

async function openApp(options = {}) {
  const app = createApp({ sinkToken: serviceKey, appToken: operatorKey, ...options });
  app.listen(0, '127.0.0.1');
  await once(app, 'listening');
  const base = `http://127.0.0.1:${app.address().port}`;
  async function request(path, body, auth = operatorAuth) {
    const headers = auth ? { Authorization: auth } : {};
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    return fetch(base + path, { headers, body: body === undefined ? undefined : JSON.stringify(body),
      method: body === undefined ? 'GET' : 'POST' });
  }
  return {
    request,
    async put(event) {
      const response = await request('/api/events', event, `Bearer ${serviceKey}`);
      const body = await response.json();
      assert.equal(response.status, 200, JSON.stringify(body));
      return body.applied;
    },
    async board(runId) {
      const response = await request(runId ? `/api/board?run=${runId}` : '/api/board');
      assert.equal(response.status, 200);
      return response.json();
    },
    action: (runId, assetId, action, actor, details = {}) =>
      request('/api/actions', { runId, assetId, action, actor, ...details }),
    async close() {
      if (app.listening) {
        const closed = once(app, 'close');
        app.close();
        await closed;
      }
    },
  };
}

test('ingestion, ordered inspection claims, warning handoff and findings persist across restart', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'cooling-app-test-'));
  const databasePath = join(folder, 'board.sqlite');
  t.after(async () => {
    for (const path of [databasePath, databasePath + '-wal', databasePath + '-shm']) {
      await unlink(path).catch((error) => { if (error.code !== 'ENOENT') throw error; });
    }
    await rmdir(folder);
  });
  const runId = 'durable-run';
  const app = await openApp({ databasePath });
  try {
    const events = outputs(runId);
    const sample = events[0];
    assert.equal((await app.request('/api/events', sample, operatorAuth)).status, 401);
    assert.equal((await app.request('/api/events', sample, `Bearer ${serviceKey}`)).status, 200);
    assert.equal((await app.request('/api/board', undefined, '')).status, 401);
    assert.equal((await app.request('/api/board', undefined, `Bearer ${serviceKey}`)).status, 401);
    assert.equal((await app.request('/health', undefined, '')).status, 200);
    for (const event of events.slice(1)) await app.put(event);

    const initial = await app.board();
    assert.equal(initial.run.state, 'finished');
    assert.deepEqual(initial.inspections.map((row) => row.info.assetId), ['C11', 'A17']);
    assert.deepEqual(initial.roster.map((row) => row.info.assetId), ['A17', 'B04', 'C11', 'D09', 'E03']);
    assert.equal(initial.roster.find((row) => row.info.assetId === 'E03').feed, 'silent');
    assert.equal(initial.roster.find((row) => row.info.assetId === 'D09').level, 'switch');
    assert.equal(initial.inspections[0].first.declinePct, 1.08);
    assert.deepEqual(initial.inspections[0].first.bins.map((bin) => bin.levelPct), [94.8, 94.44, 94.08, 93.72]);
    assert.equal(initial.inspections[0].first.lastAt, startAt + 118000);
    assert.equal(initial.inspections[0].info.departureAt - initial.inspections[0].first.lastAt, 302000);
    assert.equal(initial.warnings.length, 1);
    assert.equal(initial.warnings[0].assetId, 'B04');
    assert.equal(initial.warnings[0].acknowledgedBy, null);

    const participants = ['Lina', 'Ravi'];
    const claim = await Promise.all(participants.map((actor) => app.action(runId, 'C11', 'claim', actor)));
    assert.deepEqual(claim.map((response) => response.status).sort(), [200, 409]);
    const owner = participants[claim.findIndex((response) => response.status === 200)];
    const other = participants.find((actor) => actor !== owner);
    assert.equal((await app.action(runId, 'A17', 'claim', other)).status, 200);
    assert.equal((await app.action(runId, 'C11', 'finding', other, { finding: 'Inconclusive' })).status, 409);
    assert.equal((await app.action(runId, 'C11', 'finding', owner, { finding: 'Inconclusive' })).status, 200);
    assert.equal((await app.action(runId, 'B04', 'acknowledge', other)).status, 200);

    const olderCoverage = events.find((event) => event.type === 'coverage' && event.assetId === 'C11');
    const lateWarningDuplicate = events.find((event) => event.type === 'warning');
    assert.equal(await app.put(olderCoverage), false);
    assert.equal(await app.put(lateWarningDuplicate), false);
    const final = await app.board();
    assert.equal(final.inspections.find((row) => row.info.assetId === 'C11').finding, 'Inconclusive');
    assert.equal(final.warnings[0].acknowledgedBy, other);
    assert.equal(final.warnings[0].lastAt, startAt + 178000);
  } finally {
    await app.close();
  }

  const reloaded = await openApp({ databasePath });
  try {
    const result = await reloaded.board(runId);
    assert.equal(result.inspections.find((row) => row.info.assetId === 'C11').finding, 'Inconclusive');
    assert.ok(result.inspections.find((row) => row.info.assetId === 'A17').owner);
    assert.ok(result.warnings[0].acknowledgedBy);
  } finally {
    await reloaded.close();
  }
});

test('one stale Kafka output lane makes delivery unconfirmed until advancing progress arrives', async () => {
  let now = startAt;
  const app = await openApp({ now: () => now });
  try {
    const runId = 'interrupted-run';
    const events = outputs(runId);
    for (const event of events.filter((event) => event.at === startAt)) await app.put(event);
    assert.equal((await app.board()).run.state, 'live');
    now += 15_001;
    const inspectionHeartbeat = events.find((event) => event.type === 'progress'
      && event.lane === 'inspection' && event.at > startAt);
    const warningHeartbeat = events.find((event) => event.type === 'progress'
      && event.lane === 'warning' && event.at > startAt);
    await app.put(inspectionHeartbeat);
    assert.equal((await app.board()).run.state, 'delivery unconfirmed');
    await app.put(warningHeartbeat);
    assert.equal((await app.board()).run.state, 'live');
    now += 15_001;
    assert.equal(await app.put(warningHeartbeat), false);
    assert.equal((await app.board()).run.state, 'delivery unconfirmed');

    const newRunId = 'clean-restart';
    const newStart = startAt + 120000;
    for (const event of outputs(newRunId, newStart).filter((event) => event.at === newStart)) await app.put(event);
    assert.equal((await app.board(runId)).run.state, 'interrupted');
    const fresh = await app.board();
    assert.equal(fresh.run.id, newRunId);
    assert.equal(fresh.inspections.length, 0);
    assert.equal(fresh.warnings.length, 0);
  } finally {
    await app.close();
  }
});

test('first and last evidence deliveries keep their own provenance across reordered snapshots and retries', async () => {
  let receivedAt = startAt + 400;
  const processedAt = startAt + 300;
  const runId = 'timing-run';
  const app = await openApp({ now: () => receivedAt });
  const transform = createTransform({ now: () => processedAt });
  const derived = scenario({ runId, startAt }).flatMap((event, offset) =>
    transform.process(event, { offset: String(offset), topic: 'timed-raw', kafkaTimestamp: startAt + offset }))
    .map((event, index) => ({ ...event, output: { topic: `timed-${event.lane}`, partition: 0,
      offset: String(index), kafkaTimestamp: processedAt + 5 } }));
  try {
    const inspections = derived.filter((event) => event.type === 'inspection' && event.assetId === 'C11');
    const initialInspection = inspections[0];
    const lastInspection = inspections.at(-1);
    const warnings = derived.filter((event) => event.type === 'warning');
    const initialWarning = warnings[0];
    const lastWarning = warnings.at(-1);
    for (const event of [lastInspection, lastWarning]) await app.put(event);

    const before = await app.board();
    assert.equal(before.inspections[0].first.receivedAt, null);
    assert.equal(before.warnings[0].firstReceivedAt, null);
    assert.equal(before.warnings[0].lastReceivedAt, receivedAt);
    receivedAt += 20;
    for (const event of [initialWarning, initialInspection]) assert.equal(await app.put(event), false);
    const firstReceivedAt = receivedAt;

    receivedAt += 20;
    for (const event of [initialWarning, lastWarning, initialInspection]) assert.equal(await app.put(event), false);
    const after = await app.board();
    const { first, latest } = after.inspections[0];
    assert.equal(first.receivedAt, firstReceivedAt);
    assert.deepEqual(first.output, initialInspection.output);
    assert.equal(first.qualifiedRaw.kafkaTimestamp, initialInspection.raw.kafkaTimestamp);
    assert.equal(first.processedAt, processedAt);
    assert.equal(first.qualifiedAt, startAt + 130000);
    assert.equal(first.lastSampleRaw.kafkaTimestamp, startAt + Number(first.lastSampleRaw.offset));
    assert.deepEqual(latest, first);
    assert.deepEqual(after.warnings[0].firstOutput, initialWarning.output);
    assert.deepEqual(after.warnings[0].lastOutput, lastWarning.output);
    assert.equal(after.warnings[0].firstReceivedAt, firstReceivedAt);
    assert.equal(after.warnings[0].lastReceivedAt, before.warnings[0].lastReceivedAt);
  } finally {
    await app.close();
  }
});

test('data quality counts persisted notices once by reason and truck', async () => {
  const app = await openApp();
  const transform = createTransform();
  const runId = 'quality-notices';
  const events = scenario({ runId, startAt });
  let offset = 0;
  const process = (event) => transform.process(event, { offset: String(offset++), topic: 'input-telemetry' });
  try {
    for (const output of process(events[0])) await app.put(output);
    assert.deepEqual((await app.board()).run.quality, { total: 0, byReason: {}, byAsset: {} });

    const reading = events.find((event) => event.type === 'reading' && event.assetId === 'C11');
    process(reading);
    const [conflicting] = process({ ...reading, levelPct: reading.levelPct - 1 });
    const settle = events.find((event) => event.type === 'clock' && event.at === startAt + 40000);
    process(settle);
    const [late] = process({ ...reading, seq: events.length + 1 });

    for (const notice of [conflicting, late]) {
      assert.equal(await app.put(notice), true);
      assert.equal(await app.put(notice), false);
    }
    assert.deepEqual((await app.board()).run.quality, {
      total: 2, byReason: { 'Conflicting observation ID': 1, 'Late observation': 1 }, byAsset: { C11: 2 },
    });
  } finally {
    await app.close();
  }
});

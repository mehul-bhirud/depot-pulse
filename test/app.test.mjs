import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rmdir, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { scenario } from '../src/scenario.mjs';
import { createApp } from '../src/server.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const serviceKey = 'test-ingest-token';
const operatorKey = 'test-board-token';
const operatorAuth = `Basic ${Buffer.from(`coordinator:${operatorKey}`).toString('base64')}`;

function outputs(runId, started = startAt, variant = 'handover') {
  const processor = createTransform();
  return scenario({ runId, startAt: started, variant }).flatMap((event, index) =>
    processor.process(event, { offset: String(index), topic: 'input-telemetry', partition: 0 }));
}

async function temporaryDatabase(t) {
  const folder = await mkdtemp(join(tmpdir(), 'cooling-app-test-'));
  const databasePath = join(folder, 'board.sqlite');
  t.after(async () => {
    for (const path of [databasePath, databasePath + '-wal', databasePath + '-shm']) {
      await unlink(path).catch((error) => { if (error.code !== 'ENOENT') throw error; });
    }
    await rmdir(folder);
  });
  return databasePath;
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
  const databasePath = await temporaryDatabase(t);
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

test('schedule provenance comes from the triggering envelope and survives later snapshots and restart', async (t) => {
  const databasePath = await temporaryDatabase(t);
  const legacy = new DatabaseSync(databasePath);
  legacy.exec(`CREATE TABLE evidence_deliveries (
    run TEXT, asset TEXT, lane TEXT, raw_offset INTEGER, received INTEGER NOT NULL, output TEXT,
    PRIMARY KEY (run, asset, lane, raw_offset)
  )`);
  legacy.close();
  const runId = 'dispatch-run';
  const inspections = outputs(runId, startAt, 'reschedule').filter((event) => event.type === 'inspection')
    .map((event, index) => ({ ...event, output: { topic: event.lane, partition: 0, offset: String(index) } }));
  const firstCases = inspections.filter((event) => event.at === startAt + 130_000);
  const a17 = firstCases.find((event) => event.assetId === 'A17');
  const a17At = (seconds) => inspections.filter((event) => event.assetId === 'A17'
    && event.at === startAt + seconds * 1000);
  const triggering = a17At(145).at(-1);
  const [copied] = a17At(150);
  const revision = {
    revision: 2, previousDepartureAt: startAt + 600_000, departureAt: startAt + 360_000,
    revisedAt: startAt + 145_000, source: 'Simulated dispatch', raw: triggering.raw,
  };
  const wrongTopic = { ...copied, raw: { ...revision.raw, topic: 'other-raw' } };
  let now = startAt + 200_000;
  const row = async (app) => (await app.board(runId)).inspections.find((item) => item.info.assetId === 'A17');
  let acceptedAt;
  const app = await openApp({ databasePath, now: () => now });
  try {
    for (const event of firstCases) await app.put(event);
    const initial = await app.board(runId);
    const a17Initial = initial.inspections[1];
    assert.deepEqual(initial.inspections.map((item) => item.info.assetId), ['C11', 'A17']);
    assert.equal(a17Initial.scheduleRevision, undefined);

    await app.put(copied);
    assert.equal((await app.request('/api/events', wrongTopic, `Bearer ${serviceKey}`)).status, 400);
    const pending = await app.board(runId);
    assert.deepEqual(pending.inspections.map((item) => item.info.assetId), ['A17', 'C11']);
    assert.deepEqual(pending.inspections[0].scheduleRevision, { ...revision, output: null, receivedAt: null });
    assert.deepEqual(pending.inspections[0].first, a17Initial.first);
    assert.deepEqual(pending.inspections[0].latest, a17Initial.latest);
    assert.equal((await app.action(runId, 'A17', 'claim', 'Pooja')).status, 200);

    acceptedAt = now += 100;
    assert.equal(await app.put(triggering), false);
    now += 100;
    assert.equal(await app.put({ ...triggering, output: { ...triggering.output, offset: '900' } }), false);
    assert.equal(await app.put(a17), false);
    const accepted = await row(app);
    assert.deepEqual(accepted.scheduleRevision, { ...revision, output: triggering.output, receivedAt: acceptedAt });
    assert.deepEqual(accepted.first, a17Initial.first);
    assert.deepEqual(accepted.latest, a17Initial.latest);
    assert.equal(accepted.owner, 'Pooja');
  } finally {
    await app.close();
  }

  const restarted = await openApp({ databasePath });
  try {
    const persisted = await row(restarted);
    assert.deepEqual(persisted.scheduleRevision, { ...revision, output: triggering.output, receivedAt: acceptedAt });
    assert.equal(persisted.owner, 'Pooja');
  } finally {
    await restarted.close();
  }
});

test('older revision numbers cannot supersede the recorded departure', async () => {
  const runId = 'dispatch-precedence';
  const app = await openApp();
  try {
    const coverage = outputs(runId).find((event) => event.type === 'coverage' && event.assetId === 'A17');
    const schedule = (revision, offset, departureAt) => {
      const raw = { ...coverage.raw, offset };
      return { ...coverage, raw, payload: { ...coverage.payload,
        info: { ...coverage.payload.info, departureAt },
        scheduleRevision: { revision, raw, departureAt, previousDepartureAt: coverage.payload.info.departureAt,
          revisedAt: coverage.at, source: 'Simulated dispatch' } } };
    };
    const accepted = schedule(2, '40', startAt + 360_000);
    const stale = schedule(1, '42', startAt + 420_000);
    await app.put(accepted);
    await app.put(stale);
    const row = (await app.board(runId)).roster[0];
    assert.equal(row.info.departureAt, accepted.payload.info.departureAt);
    assert.deepEqual(row.scheduleRevision.raw, accepted.raw);
    assert.equal(row.scheduleRevision.revision, 2);
  } finally {
    await app.close();
  }
});

test('the legacy evidence writer can insert into a database reopened by the updated app', async (t) => {
  const databasePath = await temporaryDatabase(t);
  const app = await openApp({ databasePath });
  await app.close();

  const legacy = new DatabaseSync(databasePath);
  try {
    const insert = legacy.prepare('INSERT OR IGNORE INTO evidence_deliveries VALUES (?, ?, ?, ?, ?, ?)');
    assert.equal(insert.run('legacy-run', 'A17', 'inspection', 100n, startAt, null).changes, 1);
  } finally {
    legacy.close();
  }
});

test('ingestion rejects malformed revision payloads and disagreement with the effective departure', async () => {
  const runId = 'invalid-dispatch';
  const app = await openApp();
  try {
    const coverage = outputs(runId).find((event) => event.type === 'coverage' && event.assetId === 'A17');
    const valid = {
      revision: 1, previousDepartureAt: null, departureAt: coverage.payload.info.departureAt, revisedAt: coverage.at,
      source: 'Simulated dispatch', raw: coverage.raw,
    };
    for (const scheduleRevision of [null, [], { ...valid, revision: 0 }, { ...valid, source: '  ' },
      { ...valid, revisedAt: startAt - 1 }, { ...valid, revisedAt: startAt + 20 * 60_000 + 1 },
      { ...valid, revisedAt: coverage.at + 1 },
      { ...valid, previousDepartureAt: -1 }, { ...valid, departureAt: valid.departureAt + 1 },
      { ...valid, raw: { ...valid.raw, partition: 1 } }, { ...valid, raw: { ...valid.raw, topic: 'other-raw' } },
      { ...valid, raw: { ...valid.raw, offset: String(BigInt(valid.raw.offset) + 1n) } },
      { ...valid, unexpected: true }]) {
      const response = await app.request('/api/events', { ...coverage, payload: { ...coverage.payload, scheduleRevision } },
        `Bearer ${serviceKey}`);
      assert.equal(response.status, 400, JSON.stringify(scheduleRevision));
    }
    await app.put({ ...coverage, payload: { ...coverage.payload, scheduleRevision: valid } });
    const row = (await app.board(runId)).roster[0];
    assert.deepEqual(row.scheduleRevision, { ...valid, output: null, receivedAt: row.receivedAt });
  } finally {
    await app.close();
  }
});

test('coverage eligibility waits for both the inspection clock and a settled truck snapshot', async () => {
  const runId = 'coverage-lane-skew';
  const events = outputs(runId);
  const later = startAt + 35_000;
  const progress = (lane, at) => events.find((event) => event.type === 'progress' && event.lane === lane && event.at === at);
  const snapshot = (at) => events.find((event) => event.assetId === 'E03' && event.at === at);
  const app = await openApp();
  const row = async () => (await app.board(runId)).roster.find((item) => item.info.assetId === 'E03');
  try {
    await app.put(snapshot(startAt));
    await app.put(progress('inspection', startAt));
    await app.put(progress('warning', later));
    assert.equal((await app.board(runId)).run.clockAt, later);
    assert.equal((await row()).coverageFollowupEligible, false);
    assert.equal((await app.action(runId, 'E03', 'claim-coverage', 'Pooja')).status, 409);

    await app.put(progress('inspection', later));
    assert.equal((await row()).coverageFollowupEligible, false);
    const evidenceAt = startAt + 30_000;
    const evidence = { ...snapshot(evidenceAt), output: { topic: 'inspection', partition: 0, offset: '55' } };
    const dispatchRaw = { ...evidence.raw, offset: String(BigInt(evidence.raw.offset) - 1n) };
    const scheduleRevision = { revision: 1, previousDepartureAt: evidence.payload.info.departureAt + 1,
      departureAt: evidence.payload.info.departureAt, revisedAt: evidenceAt, raw: dispatchRaw, source: 'Simulated dispatch' };
    await app.put({ ...evidence, raw: dispatchRaw, payload: { ...evidence.payload, scheduleRevision } });
    assert.equal((await row()).coverageFollowupEligible, false);
    await app.put(evidence);
    assert.equal((await row()).coverageFollowupEligible, true);
    assert.equal((await app.action(runId, 'E03', 'claim-coverage', 'Pooja')).status, 200);
    assert.deepEqual((await row()).coverageFollowup.evidence,
      { feed: 'silent', sourceClockAt: evidenceAt, raw: evidence.raw, output: evidence.output });
  } finally {
    await app.close();
  }
});

test('coverage assignment uses source-clock eligibility and preserves independent work after feed recovery', async (t) => {
  const databasePath = await temporaryDatabase(t);
  const runId = 'coverage-followup';
  const events = outputs(runId).map((event, index) => ({ ...event,
    output: { topic: event.lane, partition: 0, offset: String(index) } }));
  const silent = events.find((event) => event.at === startAt + 30_000 && event.assetId === 'E03');
  const row = async (app, assetId = 'E03', selectedRun = runId) =>
    (await app.board(selectedRun)).roster.find((item) => item.info.assetId === assetId);
  const outcome = 'Telematics check requested';
  const nowAtClaim = startAt + 3_600_000;
  let now = nowAtClaim;
  let owner;
  let expected;
  const app = await openApp({ databasePath, now: () => now });
  try {
    for (const event of events.filter((item) => item.at < silent.at)) await app.put(event);
    await app.put(silent);
    assert.equal((await row(app)).coverageFollowupEligible, false);
    assert.equal((await row(app)).coverageFollowup, null);
    assert.equal((await app.action(runId, 'E03', 'claim-coverage', 'Pooja')).status, 409);
    for (const event of events.filter((item) => item.at === silent.at)) await app.put(event);
    assert.equal((await row(app)).coverageFollowupEligible, true);
    assert.equal((await row(app, 'D09')).coverageFollowupEligible, false);
    assert.equal((await app.action(runId, 'D09', 'claim-coverage', 'Pooja')).status, 409);
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', 'Pooja', { outcome })).status, 409);

    const actors = ['Pooja', 'Raj'];
    const claims = await Promise.all(actors.map((actor) => app.action(runId, 'E03', 'claim-coverage', actor)));
    assert.deepEqual(claims.map((response) => response.status).sort(), [200, 409]);
    owner = actors[claims.findIndex((response) => response.status === 200)];
    const other = actors.find((actor) => actor !== owner);
    expected = { owner, claimedAt: nowAtClaim, outcome: null, completedAt: null, completedBy: null,
      evidence: { feed: 'silent', sourceClockAt: silent.at, raw: silent.raw, output: silent.output } };

    now += 150;
    const coveredLater = { ...events.find((event) => event.type === 'inspection' && event.assetId === 'A17'),
      assetId: 'E03' };
    coveredLater.payload = { ...coveredLater.payload, feed: 'current',
      info: { ...coveredLater.payload.info, assetId: coveredLater.assetId } };
    await app.put(coveredLater);
    assert.equal((await row(app)).feed, 'current');
    assert.equal((await row(app)).coverageFollowupEligible, false);
    assert.equal((await app.action(runId, 'E03', 'claim-coverage', owner)).status, 200);
    assert.equal((await app.action(runId, 'E03', 'claim', other)).status, 200);
    assert.equal((await app.action(runId, 'E03', 'finding', other, { finding: 'Inconclusive' })).status, 200);
    assert.deepEqual((await row(app)).coverageFollowup, expected);
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', other, { outcome })).status, 409);
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', owner, { outcome: 'Checked' })).status, 400);
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', owner, { outcome })).status, 200);
    expected = { ...expected, outcome, completedAt: now, completedBy: owner };
    now += 150;
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', owner, { outcome })).status, 200);
    assert.equal((await app.action(runId, 'E03', 'finish-coverage', owner, { outcome: 'Unable to verify' })).status, 409);
    assert.deepEqual((await row(app)).coverageFollowup, expected);
    assert.equal((await row(app)).finding, 'Inconclusive');
  } finally {
    await app.close();
  }

  const restarted = await openApp({ databasePath });
  try {
    assert.deepEqual((await row(restarted)).coverageFollowup, expected);
    assert.equal((await row(restarted)).coverageFollowupEligible, false);
    const newRun = 'coverage-followup-next';
    for (const event of outputs(newRun, startAt + 1000).filter((item) => item.at <= startAt + 31_000)) {
      await restarted.put(event);
    }
    assert.equal((await row(restarted, 'E03', newRun)).coverageFollowupEligible, true);
    assert.equal((await row(restarted, 'E03', newRun)).coverageFollowup, null);
  } finally {
    await restarted.close();
  }
});

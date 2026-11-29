import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { verifyLive } from '../scripts/verify-live.mjs';
import { scenario } from '../src/scenario.mjs';
import { createStore } from '../src/store.mjs';
import { createTransform } from '../src/transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const topic = 'demo-team-cooling-raw';
const token = 'test-board-password';
const auth = 'Basic ' + Buffer.from(`judge:${token}`).toString('base64');

function fixtureBoard(id, { variant = 'handover', throughSeconds = Infinity } = {}) {
  const transformer = createTransform();
  const store = createStore(':memory:', () => startAt + Math.min(191_000, throughSeconds * 1000));
  const positions = { inspection: 0, warning: 0 };
  try {
    for (const [offset, event] of scenario({ runId: id, startAt, variant }).entries()) {
      if (event.at > startAt + throughSeconds * 1000) break;
      for (const result of transformer.process(event, { offset: String(offset), topic })) {
        store.ingest({ ...result,
          output: { topic: `demo-team-cooling-${result.lane}`, partition: 0, offset: String(positions[result.lane]++) },
        });
      }
    }
    return store.board(id);
  } finally {
    store.close();
  }
}

function rescheduled(id, throughSeconds) {
  return fixtureBoard(id, { variant: 'reschedule', throughSeconds });
}

function bayForecastBoard(id, throughSeconds) {
  return fixtureBoard(id, { variant: 'bay-conflict', throughSeconds });
}

async function endpoint(t, reply) {
  const calls = [];
  const server = createServer((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    calls.push({ path: url.pathname, id: url.searchParams.get('run'), method: request.method, auth: request.headers.authorization });
    const [status, payload] = reply(calls.at(-1), calls.length);
    response.writeHead(status, { 'Content-Type': 'application/json' });
    response.end(JSON.stringify(payload));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())));
  return { calls, env: {
    BOARD_URL: `http://127.0.0.1:${server.address().port}`, APP_TOKEN: token,
    VERIFY_TIMEOUT_SECONDS: '2', VERIFY_POLL_MS: '50', VERIFY_RAW_TOPIC: topic,
  } };
}

test('verifies the exact deployed fixture and reports timing, coverage and original provenance', async t => {
  const board = fixtureBoard('fresh-explicit');
  const { calls, env } = await endpoint(t, () => [200, board]);
  const messages = [];
  const proof = await verifyLive([board.run.id], env, message => messages.push(message));
  assert.equal(proof.id, board.run.id);
  assert.deepEqual(proof.closing, board.inspections[0].first.qualifiedRaw);
  assert.deepEqual(proof.warningRaw, board.warnings[0].firstRaw);
  assert.deepEqual(calls, [{ path: '/api/board', id: board.run.id, method: 'GET', auth }]);
  assert.match(messages.join('\n'), /C11 → A17 at 130 event-seconds/);
  assert.match(messages.join('\n'), /B04 P0217 at 160 event-seconds/);
  assert.doesNotMatch(messages.join('\n'), new RegExp(token));
});

test('verifies a finished reschedule run without implying the live transition was observed', async t => {
  const board = rescheduled('known-reschedule');
  const { calls, env } = await endpoint(t, () => [200, board]);
  const messages = [];
  const proof = await verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: 'reschedule' }, message => messages.push(message));
  assert.equal(proof.id, board.run.id);
  assert.deepEqual(proof.revision, board.inspections[0].scheduleRevision);
  assert.equal(proof.observedTransition, false);
  assert.equal(calls.length, 1);
  const report = messages.join('\n');
  assert.match(report, /C11 and A17 qualified at 130 event-seconds/);
  assert.match(report, /A17 revision 2 at 145 event-seconds moved departure from \+600s to \+360s/);
  assert.ok(report.includes(`Simulated dispatch revision used raw ${proof.revision.raw.topic}/0 at offset ${proof.revision.raw.offset} and derived ${proof.revision.output.topic}/0 at offset ${proof.revision.output.offset}.`));
  assert.match(report, /Board recorded one stale departure revision/);
  assert.match(report, /Final departure order A17 → C11/);
  assert.match(report, /Live queue transition was not observed/);
  assert.match(report, /B04 P0217 at 160 event-seconds/);
  assert.match(report, /Both delivery lanes finished/);
  assert.doesNotMatch(report, new RegExp(token));
});

test('verifies the archived bay forecasts and reports the two projections at the same source time', async t => {
  const board = bayForecastBoard('bay-finished');
  const { env } = await endpoint(t, () => [200, board]);
  const messages = [];
  const proof = await verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: 'bay-conflict' },
    message => messages.push(message));
  assert.equal(proof.id, board.run.id);
  assert.deepEqual(proof.bayPlans, board.bayPlans);
  assert.deepEqual(proof.switchEpisode, board.switchEpisodes[0]);
  assert.deepEqual(proof.observedBayCheckpoints, []);
  const report = messages.join('\n');
  assert.match(report, /130.+0 projected misses/);
  assert.match(report, /145.+C11.+25s.+A17.+85s/);
  assert.match(report, /170.+0 projected misses/);
  assert.match(report, /archived forecasts verified/);
  assert.match(report, /D09 low switch \+72s: raw .* offset \d+; warning .* offset \d+/);
  assert.match(report, /D09 switch normal \+112s: raw .* offset \d+; warning .* offset \d+/);
  const dispatch = board.inspections.find(row => row.info.assetId === 'A17').scheduleRevision.raw;
  const capacity = board.bayPlans[2].capacity.raw;
  assert.ok(report.includes(`A17 departure input: ${dispatch.topic}/0 offset ${dispatch.offset}.`));
  assert.ok(report.includes(`Second staffed bay input: ${capacity.topic}/0 offset ${capacity.offset}.`));
  assert.match(report, /B04 P0217 at 160 event-seconds/);
});

test('requires both D09 transitions on the warning topic, with an explicit historical bay mode', async t => {
  const board = bayForecastBoard('switch-check');
  const { env } = await endpoint(t, () => [200, board]);
  const verify = (scenario = 'bay-conflict') => verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: scenario }, () => {});
  const [episode] = board.switchEpisodes;
  episode.normalOutput.topic = 'other';
  await assert.rejects(verify(), /D09 normal switch delivery must cite/);
  episode.normalOutput = episode.firstOutput;
  await assert.rejects(verify(), /two transitions in Kafka order/);
  delete board.switchEpisodes;
  await assert.rejects(verify(), /one D09 coolant switch episode/);
  const legacy = await verify('bay-conflict-legacy');
  assert.equal(legacy.switchEpisode, undefined);
  assert.equal(legacy.bayPlans.length, 3);
});

test('records only those bay forecasts that were the latest checkpoint during a live poll', async t => {
  const baseline = fixtureBoard('old-handover');
  const id = 'bay-fresh';
  const first = bayForecastBoard(id, 140);
  const reopen = bayForecastBoard(id, 175);
  const finished = bayForecastBoard(id);
  const { env } = await endpoint(t, (_, count) => [200, [baseline, first, reopen, finished][count - 1]]);
  const proof = await verifyLive([], { ...env, VERIFY_SCENARIO: 'bay-conflict' }, () => {});
  assert.deepEqual(proof.observedBayCheckpoints, [130, 170]);
});

test('rejects a bay forecast replaced under the same checkpoint while live', async t => {
  const id = 'bay-replaced';
  const live = bayForecastBoard(id, 135);
  const changed = bayForecastBoard(id, 140);
  live.bayPlans[0].jobs[0].departureAt += 1000;
  const finished = bayForecastBoard(id);
  const { env } = await endpoint(t, (_, count) => [200, [live, changed, finished][count - 1]]);
  await assert.rejects(verifyLive([id], { ...env, VERIFY_SCENARIO: 'bay-conflict' }, () => {}),
    /A witnessed bay forecast changed while live/);
});

test('rejects bay forecasts with incorrect estimates or invalid Kafka lineage', async t => {
  const cases = [
    ['missing conflict', plans => plans.splice(1, 1), /three bay forecast checkpoints/],
    ['incorrect projection', plans => { plans[1].originalOrder.slots[1].lateMs = 84_000; }, /85s late/],
    ['duplicate raw and ID', plans => { plans[1].raw = plans[0].raw; plans[1].id = plans[0].id; }, /bay forecast raw positions/],
    ['overwritten qualification', plans => { plans[2].jobs[1].qualifiedRaw = plans[1].raw; }, /original qualification/],
    ['wrong output partition', plans => { plans[2].output.partition = 1; }, /bay forecast delivery must cite/],
    ['second job in same bay', plans => { plans[2].recommended.slots[1].bayId = 'bay-1'; }, /two distinct staffed bays/],
  ];
  for (const [name, mutate, message] of cases) {
    await t.test(name, async t => {
      const board = bayForecastBoard('bay-invalid');
      mutate(board.bayPlans);
      const { env } = await endpoint(t, () => [200, board]);
      await assert.rejects(verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: 'bay-conflict' }, () => {}), message);
    });
  }
});

test('observes the fresh unclaimed queue change and checks original Kafka positions', async t => {
  const before = rescheduled('fresh-reschedule', 140);
  const after = rescheduled(before.run.id);
  const old = fixtureBoard('old-handover');
  const { calls, env } = await endpoint(t, (request, count) => {
    if (!request.id) return [200, count === 1 ? old : before];
    return [200, count === 3 ? rescheduled(before.run.id, 150) : after];
  });
  const messages = [];
  const proof = await verifyLive([], { ...env, VERIFY_SCENARIO: 'reschedule' }, message => messages.push(message));
  assert.equal(proof.id, before.run.id);
  assert.equal(proof.observedTransition, true);
  assert.deepEqual(calls.map(call => call.id), [null, null, before.run.id, before.run.id]);
  assert.match(messages.join('\n'), /Observed the unclaimed queue change from C11 → A17 to A17 → C11/);
});

test('fails immediately when the fresh run first appears already finished', async t => {
  const old = fixtureBoard('old-handover');
  const finished = rescheduled('already-finished');
  const { calls, env } = await endpoint(t, (request, count) => {
    if (request.id) return [503, {}];
    return [200, count === 1 ? old : finished];
  });
  const messages = [];
  await assert.rejects(verifyLive([], { ...env, VERIFY_SCENARIO: 'reschedule' }, message => messages.push(message)),
    /Finished run already-finished lacked an observed unclaimed C11-first queue before the schedule revision/);
  assert.deepEqual(calls.map(call => call.id), [null, null]);
  assert.doesNotMatch(messages.join('\n'), /Verified Kafka-backed run/);
});

test('requires the fresh A17-first queue to be observed before completion', async t => {
  const old = fixtureBoard('old-handover');
  const before = rescheduled('skipped-live-after', 140);
  const finished = rescheduled(before.run.id);
  const { calls, env } = await endpoint(t, (request, count) => {
    if (request.id) return [200, finished];
    return [200, count === 1 ? old : before];
  });
  await assert.rejects(verifyLive([], { ...env, VERIFY_SCENARIO: 'reschedule' }, () => {}),
    /lacked an observed unclaimed A17-first queue after the schedule revision/);
  assert.deepEqual(calls.map(call => call.id), [null, null, before.run.id]);
});

test('requires the fresh A17-first queue to be observed while both cases are unclaimed', async t => {
  const old = fixtureBoard('old-handover');
  const before = rescheduled('claimed-after', 140);
  const live = rescheduled(before.run.id, 150);
  const finished = rescheduled(before.run.id);
  for (const board of [live, finished]) {
    board.inspections[1].owner = 'Crew';
  }
  const { env } = await endpoint(t, (request, count) => {
    if (request.id) return [200, count === 3 ? live : finished];
    return [200, count === 1 ? old : before];
  });
  await assert.rejects(verifyLive([], { ...env, VERIFY_SCENARIO: 'reschedule' }, () => {}),
    /lacked an observed unclaimed A17-first queue after the schedule revision/);
});

test('rejects original qualification Kafka positions that change after the revision', async t => {
  for (const receipt of ['qualifiedRaw', 'output']) {
    await t.test(receipt, async t => {
      const before = rescheduled('changed-qualification', 140);
      const finished = rescheduled(before.run.id);
      const original = before.inspections[1].first[receipt];
      original.offset = String(BigInt(original.offset) + 2n);
      const { env } = await endpoint(t, (_, count) => [200, count === 1 ? before : finished]);
      await assert.rejects(verifyLive([before.run.id], { ...env, VERIFY_SCENARIO: 'reschedule' }, () => {}),
        /Original qualification Kafka positions changed after the A17 schedule revision/);
    });
  }
});

test('requires separate Kafka receipts for the accepted revision', async t => {
  const cases = [
    ['raw', 'qualifiedRaw', /schedule revision must follow qualification/],
    ['output', 'output', /schedule revision requires its own delivery/],
    ['output', null, /schedule revision delivery receipt must cite/],
  ];
  for (const [revisionField, firstField, expected] of cases) {
    await t.test(`${revisionField} with ${firstField ?? 'missing receipt'}`, async t => {
      const board = rescheduled('invalid-revision-receipt');
      const a17 = board.inspections[0];
      a17.scheduleRevision[revisionField] = firstField ? a17.first[firstField] : null;
      const { env } = await endpoint(t, () => [200, board]);
      await assert.rejects(verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: 'reschedule' }, () => {}), expected);
    });
  }
});

test('requires exactly one stale departure revision notice in the reschedule fixture', async t => {
  for (const count of [undefined, 2]) {
    await t.test(`notice count ${count}`, async t => {
      const board = rescheduled('unexpected-stale-revision-count');
      board.run.quality.byReason['Stale departure revision'] = count;
      const { env } = await endpoint(t, () => [200, board]);
      await assert.rejects(verifyLive([board.run.id], { ...env, VERIFY_SCENARIO: 'reschedule' }, () => {}),
        /Expected the board to record exactly one stale departure revision notice/);
    });
  }
});

test('snapshots old runs, ignores preview IDs and follows only a fresh hosted run', async t => {
  const board = fixtureBoard('fresh-after-snapshot');
  const old = fixtureBoard('old-finished');
  const local = { id: 'local-preview', start_at: startAt + 1000 };
  const { calls, env } = await endpoint(t, (request, count) => {
    if (request.id === board.run.id) return [200, board];
    if (count === 1) return [200, old];
    if (count === 2) return [200, { ...old, runs: [local, ...old.runs] }];
    return [200, { ...board, runs: [...board.runs, local, ...old.runs] }];
  });
  const messages = [];
  const proof = await verifyLive([], env, message => messages.push(message));
  assert.equal(proof.id, board.run.id);
  assert.equal(calls.at(-1).id, board.run.id);
  assert.ok(calls.slice(0, -1).every(call => call.id === null));
  assert.match(messages[0], /snapshot captured/);
  assert.doesNotMatch(messages.join('\n'), /local-preview|old-finished/);
});

test('rejects preview IDs and a finished board missing original evidence', async t => {
  await assert.rejects(verifyLive(['local-preview'], {}, () => {}), /Local trial run IDs/);
  const board = fixtureBoard('missing-original');
  board.inspections[0].first.qualifiedRaw = null;
  const { env } = await endpoint(t, () => [200, board]);
  await assert.rejects(verifyLive([board.run.id], env, () => {}), /first inspection decision must cite/);
});

test('refuses to certify a finished lane without a derived Kafka receipt', async t => {
  const board = fixtureBoard('missing-derived');
  board.run.progress.find(item => item.lane === 'warning').output = null;
  const { env } = await endpoint(t, () => [200, board]);
  await assert.rejects(verifyLive([board.run.id], env, () => {}), /warning delivery receipt must cite/);
});

test('checks authentication without printing credentials or server response bodies', async t => {
  const { calls, env } = await endpoint(t, () => [401, { error: `echoed secret ${token}` }]);
  await assert.rejects(verifyLive(['denied'], env, () => {}), error => {
    assert.match(error.message, /authentication failed \(HTTP 401\)/);
    assert.doesNotMatch(error.message, new RegExp(token));
    return true;
  });
  assert.equal(calls.length, 1);
});

test('reports an unmet deadline with the last observed state', async t => {
  const board = fixtureBoard('unfinished');
  board.run.state = 'delivery unconfirmed';
  board.run.progress = board.run.progress.filter(item => item.lane === 'inspection');
  const { env } = await endpoint(t, () => [200, board]);
  await assert.rejects(verifyLive([board.run.id], { ...env, VERIFY_TIMEOUT_SECONDS: '1' }, () => {}),
    /timed out after 1 seconds.*unconfirmed delivery.*inspection/);
});

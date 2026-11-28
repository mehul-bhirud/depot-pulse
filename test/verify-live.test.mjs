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

function completed(id) {
  const transformer = createTransform();
  const store = createStore(':memory:', () => startAt + 191_000);
  const positions = { inspection: 0, warning: 0 };
  try {
    for (const [offset, event] of scenario({ runId: id, startAt }).entries()) {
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
  const board = completed('fresh-explicit');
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

test('snapshots old runs, ignores preview IDs and follows only a fresh hosted run', async t => {
  const board = completed('fresh-after-snapshot');
  const old = completed('old-finished');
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
  const board = completed('missing-original');
  board.inspections[0].first.qualifiedRaw = null;
  const { env } = await endpoint(t, () => [200, board]);
  await assert.rejects(verifyLive([board.run.id], env, () => {}), /first inspection decision must cite/);
});

test('refuses to certify a finished lane without a derived Kafka receipt', async t => {
  const board = completed('missing-derived');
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
  const board = completed('unfinished');
  board.run.state = 'delivery unconfirmed';
  board.run.progress = board.run.progress.filter(item => item.lane === 'inspection');
  const { env } = await endpoint(t, () => [200, board]);
  await assert.rejects(verifyLive([board.run.id], { ...env, VERIFY_TIMEOUT_SECONDS: '1' }, () => {}),
    /timed out after 1 seconds.*unconfirmed delivery.*inspection/);
});

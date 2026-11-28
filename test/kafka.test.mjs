import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createApp } from '../src/server.mjs';

const broker = process.env.COOLING_TEST_KAFKA;

async function waitFor(callback, deadline = Date.now() + 20000) {
  while (Date.now() < deadline) {
    const value = await callback();
    if (value) return value;
    await delay(100);
  }
  throw new Error('Timed out waiting for the local Kafka smoke test');
}

test('two-partition Kafka topics isolate the live pipeline on partition zero', {
  skip: broker ? false : 'Set COOLING_TEST_KAFKA to a disposable loopback Kafka endpoint',
  timeout: 60000,
}, async () => {
  assert.match(broker, /^(127\.0\.0\.1|localhost):\d+$/, 'Integration test only accepts a loopback Kafka endpoint');
  const { default: { Kafka, logLevel } } = await import('kafkajs');
  const { runPipeline } = await import('../src/pipeline.mjs');
  const token = randomUUID();
  const prefix = `cooling-test-${randomUUID().slice(0, 8)}`;
  const env = {
    RAW_TOPIC: `${prefix}-raw`, INSPECTION_TOPIC: `${prefix}-inspection`, WARNING_TOPIC: `${prefix}-warning`,
    KAFKA_BROKERS: broker, SINK_TOKEN: token, TRANSFORM_GROUP: `${prefix}-transform`, SINK_GROUP: `${prefix}-sink`,
    INPUT_ONCE: 'true', PACE_MS: '5', KAFKA_CLIENT_ID: prefix,
  };
  const topics = [env.RAW_TOPIC, env.INSPECTION_TOPIC, env.WARNING_TOPIC];
  const groups = [env.TRANSFORM_GROUP, env.SINK_GROUP];
  const kafka = new Kafka({ clientId: prefix, brokers: [broker], logLevel: logLevel.ERROR });
  const admin = kafka.admin();
  const decoyCounts = new Map([[env.RAW_TOPIC, 3], [env.INSPECTION_TOPIC, 1], [env.WARNING_TOPIC, 1]]);
  const app = createApp({ sinkToken: token });
  const controllers = [new AbortController(), new AbortController()];
  const tasks = [];
  let pipelineError;
  try {
    await admin.connect();
    await admin.createTopics({
      topics: topics.map((topic) => ({ topic, numPartitions: 2, replicationFactor: 1 })),
      waitForLeaders: true,
    });
    app.listen(0, '127.0.0.1');
    await once(app, 'listening');
    const base = `http://127.0.0.1:${app.address().port}`;
    env.APP_INGEST_URL = base + '/api/events';
    for (const [index, role] of ['transform', 'sink'].entries()) {
      tasks.push(runPipeline(role, env, controllers[index].signal).catch((error) => { pipelineError = error; }));
    }
    await waitFor(async () => {
      if (pipelineError) throw pipelineError;
      const result = await admin.describeGroups(groups);
      return result.groups.every((group) => group.state === 'Stable' && group.members.length === 1);
    });

    const straySource = 'unused-source-partition';
    const strayOutput = 'unused-output-partition';
    const strayAt = Date.now();
    const secondary = (value) => ({ partition: 1, value: JSON.stringify(value) });
    const writer = kafka.producer({ allowAutoTopicCreation: false });
    await writer.connect();
    try {
      await writer.sendBatch({ acks: -1, topicMessages: [
        { topic: env.RAW_TOPIC, messages: [
          secondary({ type: 'start', runId: straySource, seq: 0, at: strayAt,
            roster: [{ assetId: 'OUTSIDE', sensor: 'switch', cadenceSeconds: 2 }] }),
          secondary({ type: 'reading', runId: straySource, seq: 1, at: strayAt, assetId: 'OUTSIDE', codes: ['P0217'] }),
          secondary({ type: 'end', runId: straySource, seq: 2, at: strayAt }),
        ] },
        ...['inspection', 'warning'].map((lane, index) => ({
          topic: lane === 'inspection' ? env.INSPECTION_TOPIC : env.WARNING_TOPIC,
          messages: [secondary({
            lane, type: 'progress', runId: strayOutput, at: strayAt, startAt: strayAt, assetId: null, index,
            ruleVersion: 'coolant-decline-v1', raw: { topic: env.RAW_TOPIC, partition: 0, offset: '9000' },
            payload: { status: 'finished', clockAt: strayAt, depot: 'Secondary partition fixture' },
          })],
        })),
      ] });
    } finally {
      await writer.disconnect();
    }
    await waitFor(async () => {
      if (pipelineError) throw pipelineError;
      const committed = await Promise.all([
        admin.fetchOffsets({ groupId: env.TRANSFORM_GROUP, topics: [env.RAW_TOPIC] }),
        admin.fetchOffsets({ groupId: env.SINK_GROUP, topics: [env.INSPECTION_TOPIC, env.WARNING_TOPIC] }),
      ]);
      return committed.flat().length === topics.length && committed.flat().every(({ topic, partitions }) =>
        partitions.some(({ partition, offset }) => partition === 1 && offset === String(decoyCounts.get(topic))));
    });
    const before = await fetch(base + '/api/board');
    assert.equal(before.status, 200);
    assert.deepEqual((await before.json()).runs, [], 'secondary partition fixtures must never reach the board');

    await runPipeline('input', env);
    const board = await waitFor(async () => {
      if (pipelineError) throw pipelineError;
      const response = await fetch(base + '/api/board');
      assert.equal(response.status, 200);
      const projection = await response.json();
      return projection.run?.state === 'finished' ? projection : null;
    });
    assert.deepEqual(board.inspections.map((row) => row.info.assetId), ['C11', 'A17']);
    assert.equal(board.inspections[0].first.declinePct, 1.08);
    assert.equal(board.inspections[0].first.qualifiedAt - board.run.startAt, 130000);
    assert.equal(board.warnings.length, 1);
    assert.equal(board.warnings[0].assetId, 'B04');
    assert.equal(board.warnings[0].firstAt - board.run.startAt, 160000);
    const firstInspection = board.inspections[0].first;
    const firstWarning = board.warnings[0];
    assert.equal(firstInspection.output.topic, env.INSPECTION_TOPIC);
    assert.equal(firstWarning.firstOutput.topic, env.WARNING_TOPIC);
    assert.equal(firstInspection.output.partition, 0);
    assert.equal(firstWarning.firstOutput.partition, 0);
    assert.equal(typeof firstInspection.firstSampleRaw.kafkaTimestamp, 'number');
    for (const [source, processedAt, output, receivedAt, eventAt] of [
      [firstInspection.qualifiedRaw, firstInspection.processedAt, firstInspection.output,
        firstInspection.receivedAt, firstInspection.qualifiedAt],
      [firstWarning.firstRaw, firstWarning.firstProcessedAt, firstWarning.firstOutput,
        firstWarning.firstReceivedAt, firstWarning.firstAt],
    ]) {
      assert.ok(source.kafkaTimestamp >= board.run.startAt);
      assert.ok(processedAt >= source.kafkaTimestamp);
      assert.ok(output.kafkaTimestamp >= processedAt);
      assert.ok(receivedAt >= output.kafkaTimestamp);
      assert.ok(source.kafkaTimestamp < eventAt, 'accelerated simulation must preserve separate Kafka wall and event times');
    }
    for (const lane of board.run.progress) {
      assert.equal(typeof lane.raw.kafkaTimestamp, 'number');
      assert.equal(typeof lane.output.kafkaTimestamp, 'number');
      assert.ok(lane.receivedAt >= lane.processedAt);
    }
    for (const raw of [board.inspections[0].raw, board.warnings[0].firstRaw]) {
      assert.equal(raw.topic, env.RAW_TOPIC);
      assert.equal(raw.partition, 0);
      assert.match(raw.offset, /^\d+$/);
    }
    for (const topic of topics) {
      const offsets = await admin.fetchTopicOffsets(topic);
      const byPartition = new Map(offsets.map(({ partition, high }) => [partition, high]));
      assert.equal(byPartition.size, 2);
      assert.ok(BigInt(byPartition.get(0)) > 0n, `${topic} should contain live Kafka records in partition zero`);
      assert.equal(byPartition.get(1), String(decoyCounts.get(topic)), `${topic} should contain only fixtures in partition one`);
    }
    const action = await fetch(base + '/api/actions', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ runId: board.run.id, assetId: 'C11', action: 'claim', actor: 'Courier' }),
    });
    assert.equal(action.status, 200);

    await runPipeline('input', { ...env, SCENARIO: 'coverage-check' });
    const coverage = await waitFor(async () => {
      if (pipelineError) throw pipelineError;
      const response = await fetch(base + '/api/board');
      assert.equal(response.status, 200);
      const projection = await response.json();
      return projection.run?.id !== board.run.id && projection.run?.state === 'finished' ? projection : null;
    });
    assert.deepEqual(coverage.inspections.map((row) => row.info.assetId), ['C11']);
    assert.equal(coverage.inspections[0].first.temperature, null);
    assert.equal(coverage.warnings[0].assetId, 'D09');
    assert.equal(coverage.roster.find((row) => row.info.assetId === 'D09').level, 'switch');
    assert.deepEqual(coverage.run.quality, {
      total: 2, byReason: { 'Abrupt level change': 1, 'Conflicting observation ID': 1 }, byAsset: { A17: 1, B04: 1 },
    });
    assert.deepEqual(coverage.runs.map(({ id }) => id), [coverage.run.id, board.run.id]);
  } finally {
    controllers.forEach((controller) => controller.abort());
    await Promise.allSettled(tasks);
    if (app.listening) {
      const closed = once(app, 'close');
      app.close();
      await closed;
    }
    await admin.disconnect();
  }
});

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { verifyLive } from '../scripts/verify-live.mjs';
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

async function readKafkaReceipts(kafka, groupId, positions) {
  const key = ({ topic, partition, offset }) => `${topic}/${partition}/${offset}`;
  const remaining = new Set(positions.map(key));
  const receipts = new Map();
  const reader = kafka.consumer({ groupId });
  try {
    await reader.connect();
    await reader.subscribe({ topics: [...new Set(positions.map(position => position.topic))], fromBeginning: true });
    await reader.run({ autoCommit: false, eachMessage: async ({ topic, partition, message }) => {
      const identity = key({ topic, partition, offset: message.offset });
      if (remaining.delete(identity)) receipts.set(identity, JSON.parse(message.value.toString()));
    } });
    await waitFor(() => remaining.size === 0);
    return position => receipts.get(key(position));
  } finally {
    await reader.disconnect();
  }
}

test('two-partition Kafka topics isolate the live pipeline on partition zero', {
  skip: broker ? false : 'Set COOLING_TEST_KAFKA to a disposable loopback Kafka endpoint',
  timeout: 60000,
}, async t => {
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

    await runPipeline('input', { ...env, SCENARIO: 'bay-conflict' });
    const planner = await waitFor(async () => {
      if (pipelineError) throw pipelineError;
      const response = await fetch(base + '/api/board');
      assert.equal(response.status, 200);
      const projection = await response.json();
      return projection.run?.id !== coverage.run.id && projection.run?.state === 'finished' ? projection : null;
    });
    const proof = await verifyLive([planner.run.id], {
      BOARD_URL: base, APP_TOKEN: token, VERIFY_RAW_TOPIC: env.RAW_TOPIC, VERIFY_SCENARIO: 'bay-conflict',
    }, () => {});
    assert.deepEqual(proof.bayPlans, planner.bayPlans);
    const switchEpisode = proof.switchEpisode;
    const bayPositions = planner.bayPlans.flatMap(plan => [
      plan.raw, plan.output, plan.capacity.raw, ...plan.jobs.map(job => job.scheduleRaw).filter(Boolean),
    ]);
    const receipt = await readKafkaReceipts(kafka, `${prefix}-audit`, [
      ...bayPositions, switchEpisode.firstRaw, switchEpisode.normalRaw, switchEpisode.firstOutput, switchEpisode.normalOutput,
    ]);
    for (const [low, raw, output] of [
      [true, switchEpisode.firstRaw, switchEpisode.firstOutput],
      [false, switchEpisode.normalRaw, switchEpisode.normalOutput],
    ]) {
      const sample = receipt(raw);
      const transition = receipt(output);
      assert.equal(sample.runId, planner.run.id);
      assert.equal(sample.assetId, 'D09');
      assert.equal(sample.type, 'reading');
      assert.equal(sample.observed, true);
      assert.equal(sample.lowLevelSwitch, low);
      assert.equal(transition.type, 'coolant-switch');
      assert.equal(transition.payload.low, low);
      assert.deepEqual(transition.raw, raw);
      assert.deepEqual(transition.payload.firstRaw, switchEpisode.firstRaw);
    }
    for (const { id, raw, output, response, ...payload } of planner.bayPlans) {
      assert.equal(receipt(raw).type, 'clock');
      assert.equal(receipt(raw).runId, planner.run.id);
      assert.equal(receipt(raw).at, payload.asOf);
      const derived = receipt(output);
      assert.equal(derived.type, 'progress');
      assert.equal(derived.lane, 'inspection');
      assert.equal(derived.runId, planner.run.id);
      assert.deepEqual(derived.raw, raw);
      assert.equal(id, `${raw.offset}:${derived.index}`);
      assert.deepEqual(derived.payload.bayPlan, payload);
      const capacity = receipt(payload.capacity.raw);
      assert.equal(capacity.type, 'bay-capacity');
      assert.equal(capacity.runId, planner.run.id);
      assert.equal(capacity.at, payload.capacity.updatedAt);
      assert.equal(capacity.revision, payload.capacity.revision);
      assert.deepEqual(capacity.bays, payload.capacity.bays);
      for (const job of payload.jobs.filter(job => job.scheduleRaw)) {
        const update = receipt(job.scheduleRaw);
        assert.equal(update.type, 'schedule');
        assert.equal(update.runId, planner.run.id);
        assert.equal(update.assetId, job.assetId);
        assert.equal(update.departureAt, job.departureAt);
      }
      const seconds = (payload.asOf - planner.run.startAt) / 1000;
      const misses = payload.recommended.lateCount;
      t.diagnostic(`+${seconds}s forecast ${raw.topic}/0@${raw.offset} → ${output.topic}/0@${output.offset}; projected deadline misses = ${misses}.`);
    }

    const recoveryActor = 'Recovery operator';
    const recoveryRow = board => board.roster.find(row => row.info.assetId === 'E03');
    const getRecoveryBoard = async () => {
      if (pipelineError) throw pipelineError;
      const response = await fetch(base + '/api/board');
      assert.equal(response.status, 200);
      const current = await response.json();
      return current.run?.id !== planner.run.id ? current : null;
    };
    const postCoverage = async (runId, action, extra) => {
      const response = await fetch(base + '/api/actions', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ runId, assetId: 'E03', action, actor: recoveryActor, ...extra }),
      });
      assert.equal(response.status, 200);
    };
    const claimAndObserveRecovery = async () => {
      const silent = await waitFor(async () => {
        const current = await getRecoveryBoard();
        return current && recoveryRow(current)?.coverageFollowupEligible ? current : null;
      });
      assert.equal(recoveryRow(silent).feed, 'silent');
      assert.ok(silent.run.clockAt - silent.run.startAt < 60_000);
      await postCoverage(silent.run.id, 'claim-coverage');
      const returned = await waitFor(async () => {
        const current = await getRecoveryBoard();
        return current && recoveryRow(current)?.feedRecovery ? current : null;
      });
      const e03 = recoveryRow(returned);
      assert.equal(returned.run.id, silent.run.id);
      assert.equal(e03.feed, 'current');
      assert.equal(e03.level, 'collecting');
      assert.equal(e03.validBins, 0);
      assert.equal(e03.coverageFollowup.owner, recoveryActor);
      assert.equal(e03.coverageFollowup.outcome, null);
    };
    await Promise.all([
      runPipeline('input', { ...env, SCENARIO: 'coverage-recovery', PACE_MS: '45' }, controllers[0].signal),
      claimAndObserveRecovery(),
    ]);
    const recovery = await waitFor(async () => {
      const current = await getRecoveryBoard();
      return current?.run?.state === 'finished' ? current : null;
    });
    const e03 = recoveryRow(recovery);
    assert.equal(e03.feed, 'current');
    assert.equal(e03.validBins, 4);
    assert.equal(e03.level, 'evaluated');
    assert.equal(e03.coverageFollowup.owner, recoveryActor);
    assert.equal(e03.coverageFollowup.outcome, null);
    assert.deepEqual(recovery.warnings.map(row => [row.assetId, row.code, row.firstAt - recovery.run.startAt]),
      board.warnings.map(row => [row.assetId, row.code, row.firstAt - board.run.startAt]));
    const { firstAt, confirmedAt, firstRaw, confirmedRaw } = e03.feedRecovery;
    assert.equal(firstAt - recovery.run.startAt, 60_000);
    assert.equal(confirmedAt - recovery.run.startAt, 64_000);
    const recoveryReceipt = await readKafkaReceipts(kafka, `${prefix}-recovery-audit`, [firstRaw, confirmedRaw]);
    for (const [position, at] of [[firstRaw, firstAt], [confirmedRaw, confirmedAt]]) {
      const input = recoveryReceipt(position);
      assert.equal(input.type, 'reading');
      assert.equal(input.runId, recovery.run.id);
      assert.equal(input.assetId, 'E03');
      assert.equal(input.at, at);
      assert.equal(input.observed, true);
      assert.equal(typeof input.levelPct, 'number');
    }
    await postCoverage(recovery.run.id, 'finish-coverage', { outcome: 'Telemetry return verified' });
    const closed = await getRecoveryBoard();
    assert.deepEqual(recoveryRow(closed).feedRecovery, e03.feedRecovery);
    assert.equal(recoveryRow(closed).coverageFollowup.outcome, 'Telemetry return verified');
    t.diagnostic(`E03 first fresh reading ${firstRaw.topic}/0@${firstRaw.offset} at +60s; confirmed @${confirmedRaw.offset} at +64s. Four bins settled and the operator closed the follow-up explicitly.`);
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

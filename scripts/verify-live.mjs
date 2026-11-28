import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const lanes = ['inspection', 'warning'];
const expectedTrucks = ['A17', 'B04', 'C11', 'D09', 'E03'];
const expectedCases = ['C11', 'A17'];
const runIdPattern = /^[\w.-]{1,80}$/;
const topicPattern = /^[\w.-]{1,249}$/;

const usage = [
  'Usage: node scripts/verify-live.mjs [run-id]',
  'Set BOARD_URL to the hosted board origin and APP_TOKEN to the board password.',
  'Optional: BOARD_USERNAME, VERIFY_TIMEOUT_SECONDS (300), VERIFY_POLL_MS (2000), VERIFY_RAW_TOPIC.',
  'Set VERIFY_SCENARIO=reschedule to verify the departure revision scenario. The default is handover.',
  'Without a run ID, start the input deployment after this verifier asks for a fresh run.',
].join('\n');

function requireCheck(condition, message) {
  if (!condition) throw new Error(message);
}

function integer(value, fallback, min, max, name) {
  const number = value === undefined ? fallback : Number(value);
  requireCheck(Number.isSafeInteger(number) && number >= min && number <= max,
    `${name} must be an integer from ${min} to ${max}`);
  return number;
}

function settings(args, env) {
  requireCheck(args.length <= 1 && (!args[0] || runIdPattern.test(args[0])),
    'Pass at most one valid board run ID');
  requireCheck(!args[0]?.startsWith('local-'), 'Local trial run IDs cannot verify a hosted run');
  requireCheck(Boolean(env.BOARD_URL && env.APP_TOKEN), 'Set BOARD_URL and APP_TOKEN first');
  let origin;
  try {
    origin = new URL(env.BOARD_URL);
  } catch {
    throw new Error('BOARD_URL must be a valid board origin');
  }
  const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(origin.hostname);
  requireCheck(origin.protocol === 'https:' || (origin.protocol === 'http:' && loopback),
    'BOARD_URL requires HTTPS outside loopback');
  requireCheck(!origin.username && !origin.password && !origin.search && !origin.hash && origin.pathname === '/',
    'BOARD_URL must be an origin without credentials, path, query or fragment');
  const username = env.BOARD_USERNAME ?? 'judge';
  requireCheck(username.length > 0 && !username.includes(':'), 'BOARD_USERNAME must be nonempty and contain no colon');
  requireCheck(!env.VERIFY_RAW_TOPIC || topicPattern.test(env.VERIFY_RAW_TOPIC),
    'VERIFY_RAW_TOPIC must be a valid Kafka topic name');
  const scenario = env.VERIFY_SCENARIO ?? 'handover';
  requireCheck(['handover', 'reschedule'].includes(scenario), 'VERIFY_SCENARIO must be handover or reschedule');
  return {
    origin, runId: args[0], rawTopic: env.VERIFY_RAW_TOPIC, scenario,
    timeoutMs: integer(env.VERIFY_TIMEOUT_SECONDS, 300, 1, 1800, 'VERIFY_TIMEOUT_SECONDS') * 1000,
    pollMs: integer(env.VERIFY_POLL_MS, 2000, 50, 30000, 'VERIFY_POLL_MS'),
    auth: 'Basic ' + Buffer.from(`${username}:${env.APP_TOKEN}`).toString('base64'),
  };
}

function runId(value) {
  return typeof value === 'string' && runIdPattern.test(value) && !value.startsWith('local-');
}

function offset(value, message) {
  requireCheck(typeof value === 'string' && /^(0|[1-9]\d{0,18})$/.test(value), message);
  return BigInt(value);
}

function kafkaPosition(record, topic, description) {
  requireCheck(record && typeof record.topic === 'string' && topicPattern.test(record.topic)
    && record.topic !== 'local-replay' && record.partition === 0 && (!topic || record.topic === topic),
  `${description} must cite the Kafka topic and partition 0`);
  return offset(record.offset, `${description} requires a valid Kafka offset`);
}

function qualificationPositions(rows, startAt, rawTopic) {
  return expectedCases.map(name => {
    const evidence = rows.get(name).first;
    requireCheck(evidence?.qualifiedAt === startAt + 130_000,
      `${name} did not retain its original 130-second inspection decision`);
    const raw = kafkaPosition(evidence.qualifiedRaw, rawTopic, `${name} original inspection decision`);
    const output = kafkaPosition(evidence.output, undefined, `${name} original inspection delivery receipt`);
    return [startAt, evidence.qualifiedRaw.topic, raw, evidence.output.topic, output];
  });
}

function observeReschedule(board, observation, rawTopic) {
  const { run, inspections } = board;
  if (!Number.isSafeInteger(run.startAt) || !Array.isArray(inspections) || inspections.length !== 2) return;
  const rows = new Map(inspections.map(row => [row?.info?.assetId, row]));
  const a17 = rows.get('A17');
  const c11 = rows.get('C11');
  if (!a17 || !c11 || c11.info.departureAt !== run.startAt + 420_000) return;
  if (!inspections.every(row => row.first?.qualifiedRaw && row.first?.output)) return;

  const queueIsUnclaimed = inspections.every(row => !row.owner && !row.finding);
  if (!observation.before && run.state !== 'finished' && queueIsUnclaimed && inspections[0] === c11
    && a17.info.departureAt === run.startAt + 600_000 && a17.scheduleRevision == null) {
    observation.before = qualificationPositions(rows, run.startAt, rawTopic);
  }
  if (observation.before && a17.info.departureAt === run.startAt + 360_000 && a17.scheduleRevision?.revision === 2) {
    requireCheck(isDeepStrictEqual(qualificationPositions(rows, run.startAt, rawTopic), observation.before),
      'Original qualification Kafka positions changed after the A17 schedule revision');
    if (run.state !== 'finished' && queueIsUnclaimed && inspections[0] === a17) observation.after = true;
  }
}

function requireFreshReschedule(runId, observation) {
  requireCheck(observation.before,
    `Finished run ${runId} lacked an observed unclaimed C11-first queue before the schedule revision. Start a fresh reschedule run with time to observe both orders.`);
  requireCheck(observation.after,
    `Finished run ${runId} lacked an observed unclaimed A17-first queue after the schedule revision and before completion.`);
}

function verifyFinishedBoard(board, { scenario, rawTopic }) {
  const { run, roster, inspections, warnings } = board;
  requireCheck(runId(run?.id) && run.state === 'finished'
    && Number.isSafeInteger(run.startAt) && Number.isSafeInteger(run.clockAt), 'Expected a finished Kafka-backed run');
  requireCheck(Array.isArray(run.progress) && run.progress.length === lanes.length,
    'Expected one finished progress record for each delivery lane');
  const finishedPositions = new Map();
  for (const lane of lanes) {
    const progress = run.progress.find(item => item?.lane === lane);
    requireCheck(progress?.status === 'finished' && Number.isSafeInteger(progress.receivedAt)
      && progress.clockAt === run.clockAt && run.clockAt - run.startAt >= 160_000,
    `${lane} lane did not deliver the finished run clock and receipt time`);
    finishedPositions.set(lane, kafkaPosition(progress.output, undefined, `${lane} delivery receipt`));
  }

  requireCheck(Array.isArray(roster) && roster.map(row => row?.info?.assetId).sort().join(',') === expectedTrucks.join(','),
    'Expected all five scheduled trucks in the roster');
  const byTruck = new Map(roster.map(row => [row.info.assetId, row]));
  requireCheck(byTruck.get('D09').level === 'switch', 'D09 did not retain switch-only level coverage');
  requireCheck(byTruck.get('E03').feed === 'silent' && byTruck.get('E03').lastAt === null,
    'E03 did not retain silent roster coverage');
  requireCheck(byTruck.get('B04').level === 'evaluated', 'B04 should be evaluated without a sustained level decline');
  requireCheck(expectedCases.every(truck => byTruck.get(truck).level === 'qualified'),
    'C11 and A17 should be the two level-qualified roster entries');

  requireCheck(Array.isArray(inspections) && inspections.length === 2
    && inspections.map(row => row?.info?.assetId).sort().join(',') === 'A17,C11',
  'Expected exactly two inspection cases for C11 and A17');
  const expectedOrder = scenario === 'reschedule' ? ['A17', 'C11'] : expectedCases;
  const orderDescription = expectedOrder.join(' before ');
  const departureOrder = [...inspections].sort((a, b) => a.info.departureAt - b.info.departureAt);
  requireCheck(departureOrder.every((row, index) => row.info.assetId === expectedOrder[index]
    && Number.isSafeInteger(row.info.departureAt)), `Expected departure priority ${orderDescription}`);
  if (inspections.every(row => !row.owner && !row.finding)) {
    requireCheck(inspections.every((row, index) => row.info.assetId === expectedOrder[index]),
      `Unassigned inspection queue did not rank ${orderDescription}`);
  }
  const expectedMedians = [94.8, 94.44, 94.08, 93.72];
  const closing = inspections.find(row => row.info.assetId === 'C11').first?.qualifiedRaw;
  const closingOffset = kafkaPosition(closing, rawTopic, 'C11 first inspection decision');
  const topic = closing.topic;
  const inspectionTopic = run.progress.find(item => item.lane === 'inspection').output.topic;
  const warningTopic = run.progress.find(item => item.lane === 'warning').output.topic;
  requireCheck(inspectionTopic !== topic && warningTopic !== topic, 'Delivery lanes must cite derived topics distinct from raw input');
  const inspectionPositions = new Set();
  for (const row of departureOrder) {
    const name = row.info.assetId;
    const evidence = row.first;
    requireCheck(evidence?.qualifiedAt - run.startAt === 130_000 && evidence.lastAt - run.startAt === 118_000
      && evidence.declinePct === 1.08 && Array.isArray(evidence.bins) && evidence.bins.length === 4,
    `${name} did not retain the expected first 130-second inspection decision`);
    requireCheck(kafkaPosition(evidence.qualifiedRaw, topic, `${name} inspection decision`) === closingOffset,
      `${name} did not cite the same closing pulse`);
    const delivered = kafkaPosition(evidence.output, inspectionTopic, `${name} first inspection delivery receipt`);
    requireCheck(delivered < finishedPositions.get('inspection') && !inspectionPositions.has(delivered),
      `${name} must cite its own inspection delivery before the finished clock`);
    inspectionPositions.add(delivered);
    let previous = -1n;
    for (const [index, bin] of evidence.bins.entries()) {
      requireCheck(bin.startAt === run.startAt + index * 30_000 && bin.levelPct === expectedMedians[index]
        && bin.count === 15 && Array.isArray(bin.offsets) && bin.offsets.length === bin.count,
      `${name} bin ${index + 1} did not retain the expected sample count, median and provenance`);
      for (const value of bin.offsets) {
        const sampleOffset = offset(value, `${name} bin ${index + 1} contains an invalid sample offset`);
        requireCheck(sampleOffset > previous && sampleOffset < closingOffset,
          `${name} sample offsets must advance before the closing pulse`);
        previous = sampleOffset;
      }
    }
  }

  requireCheck(Array.isArray(warnings) && warnings.length === 1, 'Expected one reported-code handoff');
  const warning = warnings[0];
  requireCheck(warning?.assetId === 'B04' && warning.code === 'P0217' && warning.firstAt - run.startAt === 160_000,
    'Expected B04 to first report P0217 at 160 event-seconds');
  const warningOffset = kafkaPosition(warning.firstRaw, topic, 'B04 first warning report');
  requireCheck(warningOffset > closingOffset, 'B04 first warning should follow the inspection closing pulse');
  const delivered = kafkaPosition(warning.firstOutput, warningTopic, 'B04 first warning delivery receipt');
  requireCheck(delivered < finishedPositions.get('warning'), 'B04 delivery must precede the finished warning clock');

  let revisionProof;
  if (scenario === 'reschedule') {
    const [a17, c11] = departureOrder;
    const revision = a17.scheduleRevision;
    requireCheck(revision?.revision === 2 && revision.revisedAt === run.startAt + 145_000
      && revision.previousDepartureAt === run.startAt + 600_000 && revision.departureAt === run.startAt + 360_000
      && a17.info.departureAt === revision.departureAt && c11.info.departureAt === run.startAt + 420_000
      && byTruck.get('A17').info.departureAt === revision.departureAt
      && roster.every(row => row.info.assetId === 'A17' || row.scheduleRevision == null),
    'Expected only A17 revision 2 at 145 event-seconds to move departure from +600s to +360s');
    requireCheck(revision.source === 'Simulated dispatch' && Number.isSafeInteger(revision.receivedAt)
      && revision.receivedAt >= 0, 'A17 schedule revision requires its source and receipt time');
    const revisionOffset = kafkaPosition(revision.raw, topic, 'A17 schedule revision source');
    requireCheck(revisionOffset > closingOffset && revisionOffset < warningOffset,
      'A17 schedule revision must follow qualification and precede the B04 report in raw input');
    const revisionDelivery = kafkaPosition(revision.output, inspectionTopic, 'A17 schedule revision delivery receipt');
    requireCheck([...inspectionPositions].every(position => position < revisionDelivery)
      && revisionDelivery < finishedPositions.get('inspection'),
    'A17 schedule revision requires its own delivery after both qualifications and before the finished inspection clock');
    requireCheck(run.quality?.byReason?.['Stale departure revision'] === 1,
      'Expected the board to record exactly one stale departure revision notice');
    revisionProof = { revision };
  }
  return {
    id: run.id, closing, warningRaw: warning.firstRaw, inspectionTopic, warningTopic,
    elapsed: (run.clockAt - run.startAt) / 1000,
    ...revisionProof,
  };
}

async function readBoard(config, id, remaining) {
  const url = new URL('/api/board', config.origin);
  if (id) url.searchParams.set('run', id);
  let response;
  try {
    response = await fetch(url, {
      headers: { Authorization: config.auth, Accept: 'application/json' },
      redirect: 'manual',
      signal: AbortSignal.timeout(Math.max(1, Math.min(5000, Math.ceil(remaining)))),
    });
  } catch {
    return { retry: 'could not reach the board API within the request deadline' };
  }
  if (response.status === 401 || response.status === 403) {
    await response.body?.cancel();
    throw new Error(`Board authentication failed (HTTP ${response.status}). Check the APP_TOKEN and board origin.`);
  }
  if (response.status === 408 || response.status === 429 || response.status >= 500) {
    await response.body?.cancel();
    return { retry: `board API returned HTTP ${response.status}` };
  }
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`Board API returned HTTP ${response.status}. Check the board origin and /api/board path.`);
  }
  let board;
  try {
    board = await response.json();
  } catch {
    throw new Error('Board API did not return valid JSON');
  }
  requireCheck(board && Array.isArray(board.runs) && (board.run === null || typeof board.run === 'object'),
    'Board API response did not include run state and run history');
  return { board };
}

export async function verifyLive(args = process.argv.slice(2), env = process.env, log = console.log) {
  if (args.length === 1 && ['--help', '-h'].includes(args[0])) {
    log(usage);
    return;
  }
  const config = settings(args, env);
  const deadline = performance.now() + config.timeoutMs;
  let target = config.runId;
  let snapshot;
  const reschedule = config.scenario === 'reschedule' ? {} : null;
  let last = 'awaiting the board API';
  if (target) log(`Waiting for Kafka-backed run ${target} to finish.`);
  while (performance.now() < deadline) {
    const { board, retry } = await readBoard(config, target, deadline - performance.now());
    if (retry) {
      last = retry;
    } else if (target) {
      const run = board.run;
      if (!run) {
        last = `run ${target} has not appeared`;
      } else {
        requireCheck(run.id === target, 'Board API returned a different run from the one requested');
        requireCheck(run.state !== 'interrupted', `Run ${target} was interrupted. Start a new source run and verify its ID.`);
        if (run.state === 'finished') {
          const result = verifyFinishedBoard(board, config);
          if (reschedule) {
            observeReschedule(board, reschedule, config.rawTopic);
            if (!config.runId) requireFreshReschedule(target, reschedule);
            result.observedTransition = Boolean(reschedule.after);
            const { source, raw, output } = result.revision;
            log(`Verified Kafka-backed run ${result.id}. C11 and A17 qualified at 130 event-seconds.`);
            log('A17 revision 2 at 145 event-seconds moved departure from +600s to +360s.');
            log(`${source} revision used raw ${raw.topic}/0 at offset ${raw.offset} and derived ${output.topic}/0 at offset ${output.offset}.`);
            log('Board recorded one stale departure revision.');
            log('Final departure order A17 → C11.');
            log(result.observedTransition
              ? 'Observed the unclaimed queue change from C11 → A17 to A17 → C11 with the same first qualification Kafka positions.'
              : 'Live queue transition was not observed.');
          } else {
            log(`Verified Kafka-backed run ${result.id}. Inspection order C11 → A17 at 130 event-seconds.`);
          }
          log(`Inspection closing pulse: ${result.closing.topic}/0 at offset ${result.closing.offset}.`);
          log(`B04 P0217 at 160 event-seconds: ${result.warningRaw.topic}/0 at offset ${result.warningRaw.offset}.`);
          log(`Derived inspection and warning topics: ${result.inspectionTopic}, ${result.warningTopic}.`);
          log(`Five rostered trucks, two inspections, one warning, switch-only D09 and silent E03. Both delivery lanes finished at ${result.elapsed} event-seconds.`);
          return result;
        }
        if (reschedule) observeReschedule(board, reschedule, config.rawTopic);
        if (run.state === 'delivery unconfirmed') {
          const present = lanes.filter(lane => run.progress?.some(item => item?.lane === lane));
          last = `run ${target} has unconfirmed delivery; observed lane receipts: ${present.join(', ') || 'none'}`;
        } else {
          last = `run ${target} is still waiting for finished delivery on both lanes`;
        }
      }
    } else if (!snapshot) {
      snapshot = new Set(board.runs.map(item => item?.id).filter(runId));
      if (runId(board.run?.id)) snapshot.add(board.run.id);
      log('Board snapshot captured. Start the Condense input to create a fresh run.');
      last = 'no new Kafka-backed run has appeared since the snapshot';
    } else {
      target = board.runs.find(item => runId(item?.id) && !snapshot.has(item.id))?.id;
      if (!target && runId(board.run?.id) && !snapshot.has(board.run.id)) target = board.run.id;
      if (target) {
        if (reschedule && board.run?.id === target) {
          if (board.run.state === 'finished') requireFreshReschedule(target, reschedule);
          observeReschedule(board, reschedule, config.rawTopic);
        }
        log(`Observed fresh run ${target}. Waiting for both delivery lanes to finish.`);
        last = `run ${target} still needs verification`;
        continue;
      }
      last = 'no new Kafka-backed run has appeared since the snapshot';
    }
    const remaining = deadline - performance.now();
    if (remaining > 0) await delay(Math.min(config.pollMs, remaining));
  }
  throw new Error(`Verification timed out after ${config.timeoutMs / 1000} seconds. Last check: ${last}.`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    await verifyLive();
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}

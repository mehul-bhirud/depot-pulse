import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const lanes = ['inspection', 'warning'];
const expectedTrucks = ['A17', 'B04', 'C11', 'D09', 'E03'];
const expectedCases = ['C11', 'A17'];
const runIdPattern = /^[\w.-]{1,80}$/;
const topicPattern = /^[\w.-]{1,249}$/;

const usage = [
  'Usage: node scripts/verify-live.mjs [run-id]',
  'Set BOARD_URL to the hosted board origin and APP_TOKEN to the board password.',
  'Optional: BOARD_USERNAME, VERIFY_TIMEOUT_SECONDS (300), VERIFY_POLL_MS (2000), VERIFY_RAW_TOPIC.',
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
  return {
    origin, runId: args[0], rawTopic: env.VERIFY_RAW_TOPIC,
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

function verifyFinishedBoard(board, rawTopic) {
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
  const departureOrder = [...inspections].sort((a, b) => a.info.departureAt - b.info.departureAt);
  requireCheck(departureOrder.every((row, index) => row.info.assetId === expectedCases[index]
    && Number.isSafeInteger(row.info.departureAt)), 'Expected departure priority C11 before A17');
  if (inspections.every(row => !row.owner && !row.finding)) {
    requireCheck(inspections.every((row, index) => row.info.assetId === expectedCases[index]),
      'Unassigned inspection queue did not rank C11 before A17');
  }
  const expectedMedians = [94.8, 94.44, 94.08, 93.72];
  const closing = departureOrder[0].first?.qualifiedRaw;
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
  return {
    id: run.id, closing, warningRaw: warning.firstRaw, inspectionTopic, warningTopic,
    elapsed: (run.clockAt - run.startAt) / 1000,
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
        if (run.state === 'finished') {
          const result = verifyFinishedBoard(board, config.rawTopic);
          log(`Verified Kafka-backed run ${result.id}. Inspection order C11 → A17 at 130 event-seconds.`);
          log(`Inspection closing pulse: ${result.closing.topic}/0 at offset ${result.closing.offset}.`);
          log(`B04 P0217 at 160 event-seconds: ${result.warningRaw.topic}/0 at offset ${result.warningRaw.offset}.`);
          log(`Derived inspection and warning topics: ${result.inspectionTopic}, ${result.warningTopic}.`);
          log(`Five rostered trucks, two inspections, one warning, switch-only D09 and silent E03. Both delivery lanes finished at ${result.elapsed} event-seconds.`);
          return result;
        }
        requireCheck(run.state !== 'interrupted', `Run ${target} was interrupted. Start a new source run and verify its ID.`);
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

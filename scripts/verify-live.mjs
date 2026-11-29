import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const lanes = ['inspection', 'warning'];
const expectedTrucks = ['A17', 'B04', 'C11', 'D09', 'E03'];
const expectedCases = ['C11', 'A17'];
const runIdPattern = /^[\w.-]{1,80}$/;
const topicPattern = /^[\w.-]{1,249}$/;
const bayCheckDurationMs = 150_000;
const bayCheckpoints = [[130, 'inspection'], [145, 'departure'], [170, 'capacity']];

const usage = [
  'Usage: node scripts/verify-live.mjs [run-id]',
  'Set BOARD_URL to the hosted board origin and APP_TOKEN to the board password.',
  'Optional: BOARD_USERNAME, VERIFY_TIMEOUT_SECONDS (300), VERIFY_POLL_MS (2000), VERIFY_RAW_TOPIC.',
  'Set VERIFY_SCENARIO=reschedule for departure revisions or bay-conflict for inspection bay forecasts. The default is handover.',
  'bay-conflict also verifies the D09 switch handoff. Use bay-conflict-legacy for archived runs made before switch handoffs.',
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
  requireCheck(['handover', 'reschedule', 'bay-conflict', 'bay-conflict-legacy'].includes(scenario),
    'VERIFY_SCENARIO must be handover, reschedule, bay-conflict or bay-conflict-legacy');
  return {
    origin, runId: args[0], rawTopic: env.VERIFY_RAW_TOPIC,
    scenario: scenario === 'bay-conflict-legacy' ? 'bay-conflict' : scenario,
    verifySwitch: scenario === 'bay-conflict',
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

function samePosition(actual, expected) {
  return actual?.topic === expected.topic && actual.partition === expected.partition && actual.offset === expected.offset;
}

function verifyBaySchedule(schedule, expectedSlots, startAt, plan, description) {
  const lateCount = expectedSlots.filter(([, , late]) => late > 0).length;
  requireCheck(schedule?.lateCount === lateCount && Array.isArray(schedule.unscheduled) && schedule.unscheduled.length === 0
    && Array.isArray(schedule.slots) && schedule.slots.length === expectedSlots.length,
  `Expected ${description} to schedule both checks, with ${lateCount} projected misses`);
  for (const [index, [assetId, begin, late]] of expectedSlots.entries()) {
    const slot = schedule.slots[index];
    const bay = plan.capacity.bays.find(bay => bay.bayId === slot?.bayId);
    const start = startAt + begin * 1000;
    requireCheck(bay?.availableAt <= start && slot.assetId === assetId && slot.startAt === start
      && slot.finishAt === start + bayCheckDurationMs && slot.lateMs === late * 1000,
    `Expected ${description} to project ${assetId} at +${begin}s and ${late}s late`);
  }
  if (expectedSlots[0][1] === expectedSlots[1][1]) {
    requireCheck(schedule.slots[0].bayId !== schedule.slots[1].bayId,
      `Expected ${description} to use two distinct staffed bays`);
  }
}

function verifyBayPlans(board, proof) {
  const { bayPlans, run, inspections } = board;
  const startAt = run.startAt;
  requireCheck(Array.isArray(bayPlans) && bayPlans.length === bayCheckpoints.length,
    'Expected three bay forecast checkpoints at 130, 145 and 170 event-seconds');
  const [first, conflict, restored] = bayPlans;
  const rawTopic = proof.closing.topic;
  const inspectionTopic = proof.inspectionTopic;
  const rawPositions = [];
  const outputPositions = [];
  for (const [index, [seconds, trigger]] of bayCheckpoints.entries()) {
    const plan = bayPlans[index];
    requireCheck(plan?.asOf === startAt + seconds * 1000 && plan.trigger === trigger
      && plan.checkDurationMs === bayCheckDurationMs, `Expected the +${seconds}s ${trigger} bay forecast with a 150s duration`);
    rawPositions.push(kafkaPosition(plan.raw, rawTopic, 'bay forecast raw record'));
    requireCheck(typeof plan.id === 'string' && /^\d+:\d+$/.test(plan.id) && plan.id.startsWith(`${plan.raw.offset}:`),
      'Expected the bay forecast ID to cite its raw position');
    outputPositions.push(kafkaPosition(plan.output, inspectionTopic, 'bay forecast delivery'));
    requireCheck(Array.isArray(plan.jobs) && plan.jobs.length === inspections.length,
      'Expected each bay forecast to retain the two inspection jobs');
    for (const row of inspections) {
      const assetId = row.info.assetId;
      const job = plan.jobs.find(job => job?.assetId === assetId);
      const revised = index > 0 && assetId === 'A17';
      const departureAt = index === 0 && assetId === 'A17' ? proof.revision.previousDepartureAt : row.info.departureAt;
      requireCheck(job?.departureAt === departureAt
        && (revised ? job.previousDepartureAt === proof.revision.previousDepartureAt && samePosition(job.scheduleRaw, proof.revision.raw)
          : job.previousDepartureAt == null && job.scheduleRaw == null),
      `Expected the ${assetId} bay job to cite its effective departure`);
      requireCheck(samePosition(job.qualifiedRaw, row.first.qualifiedRaw),
        `Expected the ${assetId} bay job to cite its original qualification`);
    }
    const reopened = index === 2;
    const capacity = plan.capacity;
    const bayCount = reopened ? 2 : 1;
    requireCheck(capacity?.revision === bayCount && capacity.updatedAt === (reopened ? plan.asOf : startAt)
      && Array.isArray(capacity.bays) && capacity.bays.length === bayCount
      && capacity.bays.some(bay => bay?.bayId === 'bay-1' && bay.availableAt === startAt)
      && (!reopened || capacity.bays.some(bay => bay?.bayId === 'bay-2' && bay.availableAt === plan.asOf)),
    `Expected ${bayCount} staffed bay(s) at +${seconds}s`);
    requireCheck(kafkaPosition(capacity.raw, rawTopic, 'staffed bay capacity source') < rawPositions[index],
      'Expected the staffed bay capacity to precede its forecast clock');
  }
  const revisionOffset = offset(proof.revision.raw.offset, 'Invalid departure revision offset');
  const reopenedOffset = offset(restored.capacity.raw.offset, 'Invalid restored capacity offset');
  const warningOffset = offset(proof.warningRaw.offset, 'Invalid B04 raw offset');
  requireCheck(samePosition(first.raw, proof.closing) && samePosition(first.capacity.raw, conflict.capacity.raw)
    && rawPositions[0] < revisionOffset && revisionOffset < rawPositions[1]
    && rawPositions[1] < warningOffset && warningOffset < reopenedOffset && reopenedOffset < rawPositions[2],
  'Expected the bay forecast raw positions to follow qualification, dispatch revision and restored capacity in order');
  const revisionOutput = offset(proof.revision.output.offset, 'Invalid derived departure revision offset');
  const finishedOutput = run.progress.find(lane => lane.lane === 'inspection').output;
  requireCheck(inspections.every(row => offset(row.first.output.offset, 'Invalid first inspection output offset') < outputPositions[0])
    && outputPositions[0] < revisionOutput && revisionOutput < outputPositions[1] && outputPositions[1] < outputPositions[2]
    && outputPositions[2] < offset(finishedOutput.offset, 'Invalid finished inspection output offset'),
  'Expected each bay forecast to have a distinct, ordered derived Kafka receipt');
  for (const key of ['recommended', 'originalOrder']) {
    verifyBaySchedule(first[key], [['C11', 130, 0], ['A17', 280, 0]], startAt, first, 'the original timetable');
  }
  verifyBaySchedule(conflict.recommended, [['A17', 145, 0], ['C11', 295, 25]], startAt, conflict, 'A17 first');
  verifyBaySchedule(conflict.originalOrder, [['C11', 145, 0], ['A17', 295, 85]], startAt, conflict, 'C11 first');
  verifyBaySchedule(restored.recommended, [['A17', 170, 0], ['C11', 170, 0]], startAt, restored, 'the reopened bay forecast');
  verifyBaySchedule(restored.originalOrder, [['C11', 170, 0], ['A17', 170, 0]], startAt, restored, 'the reopened bay with original order');
  return bayPlans;
}

function observeBayPlan(board, observation) {
  const plan = Array.isArray(board.bayPlans) ? board.bayPlans.at(-1) : null;
  if (board.run.state === 'live' && plan?.id) {
    const { response, ...forecast } = plan;
    const witnessed = observation.get(plan.id);
    if (witnessed) {
      requireCheck(isDeepStrictEqual(forecast, witnessed), 'A witnessed bay forecast changed while live');
    } else {
      observation.set(plan.id, forecast);
    }
  }
}

function verifyFinishedBoard(board, { scenario, rawTopic, verifySwitch }) {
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
  const expectedOrder = scenario !== 'handover' ? ['A17', 'C11'] : expectedCases;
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

  let switchEpisode;
  if (verifySwitch) {
    requireCheck(board.switchEpisodes?.length === 1 && board.switchEpisodes[0]?.assetId === 'D09',
      'Expected one D09 coolant switch episode');
    switchEpisode = board.switchEpisodes[0];
    const { firstAt, normalAt, firstRaw, normalRaw, firstOutput, normalOutput } = switchEpisode;
    requireCheck(firstAt === run.startAt + 72_000 && normalAt === run.startAt + 112_000
      && [switchEpisode.firstReceivedAt, switchEpisode.normalReceivedAt].every(value => Number.isSafeInteger(value) && value >= 0),
    'Expected D09 low at +72s and normal at +112s with both delivery receipt times');
    const lowRaw = kafkaPosition(firstRaw, topic, 'D09 low switch source');
    const clearRaw = kafkaPosition(normalRaw, topic, 'D09 normal switch source');
    const lowOutput = kafkaPosition(firstOutput, warningTopic, 'D09 low switch delivery');
    const clearOutput = kafkaPosition(normalOutput, warningTopic, 'D09 normal switch delivery');
    requireCheck(switchEpisode.episodeId === firstRaw.offset && lowRaw < clearRaw && clearRaw < closingOffset
      && lowOutput < clearOutput && clearOutput < delivered, 'D09 switch receipts must preserve the two transitions in Kafka order');
    const sample = byTruck.get('D09').switchObservation;
    requireCheck(sample?.low === false && sample.at >= normalAt && sample.at <= run.clockAt
      && kafkaPosition(sample.raw, topic, 'D09 final switch sample') >= clearRaw,
    'Expected a subsequent D09 normal switch sample in the roster');
  }

  let revisionProof;
  if (scenario !== 'handover') {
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
    ...revisionProof, ...(switchEpisode && { switchEpisode }),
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
  const liveBayPlans = config.scenario === 'bay-conflict' ? new Map() : null;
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
          } else if (liveBayPlans) {
            result.bayPlans = verifyBayPlans(board, result);
            result.observedBayCheckpoints = result.bayPlans.filter(({ response, ...plan }) => {
              const witnessed = liveBayPlans.get(plan.id);
              if (witnessed) requireCheck(isDeepStrictEqual(plan, witnessed), 'A witnessed bay forecast changed in the archive');
              return witnessed;
            }).map(plan => (plan.asOf - run.startAt) / 1000);
            log(`Verified Kafka-backed run ${result.id}. C11 and A17 qualified at 130 event-seconds.`);
            if (result.switchEpisode) {
              const { firstRaw, firstOutput, normalRaw, normalOutput } = result.switchEpisode;
              log(`D09 low switch +72s: raw ${firstRaw.topic}/0 offset ${firstRaw.offset}; warning ${firstOutput.topic}/0 offset ${firstOutput.offset}.`);
              log(`D09 switch normal +112s: raw ${normalRaw.topic}/0 offset ${normalRaw.offset}; warning ${normalOutput.topic}/0 offset ${normalOutput.offset}.`);
            }
            log('+130s with one staffed bay: 0 projected misses.');
            log('+145s after the departure moved: A17 first puts C11 25s late; C11 first puts A17 85s late.');
            log('+170s after the second staffed bay became available: 0 projected misses.');
            for (const plan of result.bayPlans) {
              log(`Bay forecast +${(plan.asOf - run.startAt) / 1000}s: raw ${plan.raw.topic}/0 offset ${plan.raw.offset}; derived ${plan.output.topic}/0 offset ${plan.output.offset}.`);
            }
            const dispatch = result.revision.raw;
            const restoredCapacity = result.bayPlans.at(-1).capacity.raw;
            log(`A17 departure input: ${dispatch.topic}/0 offset ${dispatch.offset}.`);
            log(`Second staffed bay input: ${restoredCapacity.topic}/0 offset ${restoredCapacity.offset}.`);
            log(result.observedBayCheckpoints.length
              ? `Verified all archived forecasts. Observed as the active live forecast: ${result.observedBayCheckpoints.join(', ')} event-seconds.`
              : 'All archived forecasts verified. The verifier did not observe the checkpoints live.');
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
        if (liveBayPlans) observeBayPlan(board, liveBayPlans);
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
        if (liveBayPlans && board.run?.id === target) observeBayPlan(board, liveBayPlans);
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

import { DatabaseSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export const findings = ['Physical concern observed', 'Sensor/service explanation', 'No issue found', 'Inconclusive'];
const verifiedRecovery = 'Telemetry return verified';
const coverageOutcomes = ['Telematics check requested', 'Manual inspection requested', 'Unable to verify', verifiedRecovery];
const COVERAGE_GRACE_MS = 30_000;
const MAX_RUN_MS = 20 * 60_000;
const MAX_KAFKA_OFFSET = 9_223_372_036_854_775_807n;
const BAY_CHECK_MS = 150_000;
const bayTriggers = ['inspection', 'departure', 'capacity', 'clock'];
const bayDecisions = ['Request another staffed bay', 'Ask dispatch to review departure', 'Hand off capacity conflict'];
const validId = value => typeof value === 'string' && /^[\w.-]{1,80}$/.test(value);
const validTime = value => Number.isSafeInteger(value) && value >= 0 && value <= 8_640_000_000_000_000;
const lanes = ['inspection', 'warning'];
const receiptKey = (asset, lane, rawOffset) => `${asset}/${lane}/${rawOffset}`;

function validRecord(record) {
  return typeof record?.offset === 'string' && /^(0|[1-9]\d{0,18})$/.test(record.offset)
    && BigInt(record.offset) <= MAX_KAFKA_OFFSET
    && Number.isSafeInteger(record.partition) && record.partition >= 0
    && typeof record.topic === 'string' && !!record.topic
    && (record.kafkaTimestamp == null || validTime(record.kafkaTimestamp));
}

function sameRecordLocation(first, second) {
  return first.topic === second.topic && first.partition === second.partition && first.offset === second.offset;
}

function validSwitchEvent({ at, startAt, raw, output, payload }) {
  const { firstAt, firstRaw, low } = payload;
  if (typeof low !== 'boolean' || !validTime(firstAt) || firstAt < startAt || at - startAt > MAX_RUN_MS
    || !validRecord(firstRaw) || firstRaw.topic !== raw.topic || firstRaw.partition !== raw.partition
    || (output && (output.partition !== 0 || output.topic === raw.topic))) return false;
  return low ? firstAt === at && sameRecordLocation(raw, firstRaw)
    : firstAt < at && BigInt(firstRaw.offset) < BigInt(raw.offset);
}

function validScheduleRevision(event) {
  const { startAt, type, payload, raw, at } = event;
  const revision = payload.scheduleRevision;
  return ['coverage', 'inspection'].includes(type)
    && revision && typeof revision === 'object' && !Array.isArray(revision)
    && Object.keys(revision).length === 6
    && Number.isSafeInteger(revision.revision) && revision.revision > 0
    && (revision.previousDepartureAt === null || validTime(revision.previousDepartureAt))
    && validTime(revision.departureAt) && revision.departureAt === payload.info.departureAt
    && validTime(revision.revisedAt) && revision.revisedAt >= startAt && revision.revisedAt - startAt <= MAX_RUN_MS
    && typeof revision.source === 'string' && revision.source.trim().length > 0 && revision.source.length <= 80
    && validRecord(revision.raw) && revision.raw.topic === raw.topic && revision.raw.partition === raw.partition
    && BigInt(revision.raw.offset) <= BigInt(raw.offset)
    && Object.keys(revision.raw).every(key => ['topic', 'partition', 'offset', 'kafkaTimestamp'].includes(key))
    && (!sameRecordLocation(revision.raw, raw) || revision.revisedAt === at);
}

function validFeedRecovery({ type, startAt, raw, payload }) {
  const { firstAt, confirmedAt, firstRaw, confirmedRaw } = payload.feedRecovery ?? {};
  return ['coverage', 'inspection'].includes(type)
    && validTime(firstAt) && firstAt - startAt >= COVERAGE_GRACE_MS
    && validTime(confirmedAt) && confirmedAt - firstAt >= 4000 && confirmedAt - startAt <= MAX_RUN_MS
    && validTime(payload.lastAt) && payload.lastAt >= confirmedAt
    && [firstRaw, confirmedRaw].every(record => validRecord(record)
      && record.topic === raw.topic && record.partition === raw.partition)
    && BigInt(firstRaw.offset) < BigInt(confirmedRaw.offset) && BigInt(confirmedRaw.offset) < BigInt(raw.offset);
}

function validBaySchedule(schedule, jobs, bays, asOf) {
  if (!Array.isArray(schedule?.slots) || !Array.isArray(schedule.unscheduled)
    || schedule.slots.length + schedule.unscheduled.length !== jobs.size) return false;

  const assigned = new Set();
  const intervals = new Map();
  let lateCount = 0;
  for (const slot of schedule.slots) {
    const job = jobs.get(slot?.assetId);
    const availableAt = bays.get(slot?.bayId);
    if (job?.departureAt == null || availableAt === undefined || assigned.has(slot.assetId)
      || !validTime(slot.startAt) || !validTime(slot.finishAt) || slot.startAt < Math.max(asOf, availableAt)
      || slot.finishAt - slot.startAt !== BAY_CHECK_MS
      || slot.lateMs !== Math.max(0, slot.finishAt - job.departureAt)) return false;
    assigned.add(slot.assetId);
    if (slot.lateMs > 0) lateCount++;
    if (!intervals.has(slot.bayId)) intervals.set(slot.bayId, []);
    intervals.get(slot.bayId).push(slot);
  }
  if (lateCount !== schedule.lateCount) return false;
  for (const assetId of schedule.unscheduled) {
    if (!jobs.has(assetId) || assigned.has(assetId)) return false;
    assigned.add(assetId);
  }
  for (const slots of intervals.values()) {
    slots.sort((a, b) => a.startAt - b.startAt);
    if (slots.some((slot, index) => index > 0 && slots[index - 1].finishAt > slot.startAt)) return false;
  }
  return true;
}

function validBayPlan(event) {
  const { at, lane, output, payload, raw, startAt, type } = event;
  const plan = payload.bayPlan;
  if (type !== 'progress' || lane !== 'inspection' || !plan || Array.isArray(plan)
    || plan.asOf !== at || plan.asOf !== payload.clockAt || at - startAt > MAX_RUN_MS
    || plan.checkDurationMs !== BAY_CHECK_MS || !bayTriggers.includes(plan.trigger)
    || (output && (output.partition !== 0 || output.topic === raw.topic))) return false;

  const { capacity, jobs } = plan;
  const withinRaw = receipt => validRecord(receipt) && receipt.topic === raw.topic
    && receipt.partition === raw.partition && BigInt(receipt.offset) <= BigInt(raw.offset);
  if (!Number.isSafeInteger(capacity?.revision) || capacity.revision <= 0
    || !validTime(capacity.updatedAt) || capacity.updatedAt < startAt || capacity.updatedAt > at
    || !withinRaw(capacity.raw) || !Array.isArray(capacity.bays) || capacity.bays.length > 2
    || !Array.isArray(jobs) || jobs.length > 30) return false;

  const bays = new Map();
  for (const bay of capacity.bays) {
    if (!validId(bay?.bayId) || bays.has(bay.bayId) || !validTime(bay.availableAt)) return false;
    bays.set(bay.bayId, bay.availableAt);
  }
  const byAsset = new Map();
  for (const job of jobs) {
    if (!validId(job?.assetId) || byAsset.has(job.assetId)
      || (job.departureAt !== null && !validTime(job.departureAt))
      || (job.previousDepartureAt !== null && !validTime(job.previousDepartureAt))
      || !withinRaw(job.qualifiedRaw) || (job.scheduleRaw !== null && !withinRaw(job.scheduleRaw))) return false;
    byAsset.set(job.assetId, job);
  }
  return validBaySchedule(plan.recommended, byAsset, bays, at)
    && validBaySchedule(plan.originalOrder, byAsset, bays, at);
}

function hasBayConflict(plan) {
  const { recommended, jobs } = plan;
  const unscheduled = new Set(recommended.unscheduled);
  return recommended.lateCount > 0 || jobs.some(job => job.departureAt != null && unscheduled.has(job.assetId));
}

function viewBayResponse(row) {
  return row?.actor == null ? null
    : { actor: row.actor, action: row.decision, reason: row.reason, recordedAt: row.recorded_at };
}

export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function validateEvent(event) {
  const typeLane = { roster: 'inspection', coverage: 'inspection', inspection: 'inspection',
    notice: 'inspection', warning: 'warning', 'coolant-switch': 'warning', progress: event?.lane };
  if (!event || !validId(event.runId) || !lanes.includes(event.lane)
    || !Object.hasOwn(typeLane, event.type) || typeLane[event.type] !== event.lane
    || (event.type === 'progress' ? event.assetId != null : !validId(event.assetId))
    || !validTime(event.at) || !validTime(event.startAt) || event.at < event.startAt
    || !Number.isSafeInteger(event.index) || event.index < 0 || event.index > 1000
    || !validRecord(event.raw) || event.raw.partition !== 0
    || (event.output != null && !validRecord(event.output))
    || (event.processedAt != null && !validTime(event.processedAt))
    || !validId(event.ruleVersion)
    || !event.payload || typeof event.payload !== 'object' || Array.isArray(event.payload)) {
    throw new HttpError(400, 'Invalid derived event');
  }
  const { type, payload } = event;
  if (type === 'progress' && (!['running', 'finished'].includes(payload.status)
    || !validTime(payload.clockAt) || typeof payload.depot !== 'string')) {
    throw new HttpError(400, 'Invalid progress');
  }
  if (type === 'warning' && (payload.code !== 'P0217' || !validTime(payload.firstAt)
    || !validTime(payload.lastAt) || payload.lastAt < payload.firstAt)) {
    throw new HttpError(400, 'Invalid warning');
  }
  if (type === 'coolant-switch' && !validSwitchEvent(event)) throw new HttpError(400, 'Invalid coolant switch event');
  if (Object.hasOwn(payload, 'switchObservation')) {
    const sample = payload.switchObservation;
    if (!['roster', 'coverage', 'inspection'].includes(type) || payload.info?.sensor !== 'switch'
      || typeof sample?.low !== 'boolean' || !validTime(sample.at) || sample.at < event.startAt
      || sample.at - event.startAt > MAX_RUN_MS || !validTime(payload.lastAt) || sample.at > payload.lastAt
      || !validRecord(sample.raw) || sample.raw.topic !== event.raw.topic || sample.raw.partition !== event.raw.partition
      || BigInt(sample.raw.offset) > BigInt(event.raw.offset)) throw new HttpError(400, 'Invalid coolant switch sample');
  }
  if (type === 'notice' && payload.reason != null
    && (typeof payload.reason !== 'string' || !payload.reason.trim() || payload.reason.length > 160)) {
    throw new HttpError(400, 'Invalid data quality notice');
  }
  if (['roster', 'coverage', 'inspection'].includes(type) && (payload.info?.assetId !== event.assetId
    || !['analog', 'switch'].includes(payload.info?.sensor)
    || (payload.info.departureAt !== null && !validTime(payload.info.departureAt))
    || (type === 'inspection' && (!payload.first || !payload.latest)))) {
    throw new HttpError(400, 'Invalid inspection snapshot');
  }
  if (Object.hasOwn(payload, 'bayPlan') && !validBayPlan(event)) {
    throw new HttpError(400, 'Invalid bay plan checkpoint');
  }
  if (Object.hasOwn(payload, 'scheduleRevision') && !validScheduleRevision(event)) {
    throw new HttpError(400, 'Invalid schedule revision');
  }
  if (Object.hasOwn(payload, 'feedRecovery') && !validFeedRecovery(event)) {
    throw new HttpError(400, 'Invalid feed recovery evidence');
  }
}

function carriesNewEvidence(event) {
  const { type, payload, raw } = event;
  if (type === 'inspection') {
    return [payload.first.qualifiedRaw?.offset, payload.latest.qualifiedRaw?.offset].includes(raw.offset);
  }
  if (type === 'warning') {
    return [payload.firstRaw?.offset, payload.lastRaw?.offset].includes(raw.offset);
  }
  return false;
}

function sourceClockAt(startAt, progress) {
  return Math.max(startAt, ...progress.map(item => item.clockAt));
}

function coverageFollowupEligible(snapshot, inspectionClockAt, startAt) {
  const { payload, raw, at } = snapshot;
  if (payload.feed !== 'silent' || at - startAt < COVERAGE_GRACE_MS || at > inspectionClockAt) return false;
  // Dispatch snapshots have the dispatch event time but use the transform's prior coverage clock.
  return !payload.scheduleRevision || !sameRecordLocation(payload.scheduleRevision.raw, raw);
}

function viewCoverageFollowup(row) {
  if (!row) return null;
  return { owner: row.owner, claimedAt: row.claimed_at, outcome: row.outcome,
    completedAt: row.completed_at, completedBy: row.completed_by, evidence: JSON.parse(row.evidence) };
}

function dataQuality(store, runId) {
  const notices = store.prepare(`
    SELECT asset, reason, COUNT(*) AS count FROM notices WHERE run = ? GROUP BY asset, reason
  `).all(runId);
  const byReason = new Map();
  const byAsset = new Map();
  let total = 0;
  for (const { asset, reason, count } of notices) {
    total += count;
    byReason.set(reason, (byReason.get(reason) ?? 0) + count);
    byAsset.set(asset, (byAsset.get(asset) ?? 0) + count);
  }
  return { total, byReason: Object.fromEntries(byReason), byAsset: Object.fromEntries(byAsset) };
}

function project(store, now, runId) {
  const runs = store.prepare('SELECT id, start_at FROM runs ORDER BY start_at DESC, id DESC').all();
  const run = runId === undefined ? runs[0] : runs.find(item => item.id === runId);
  if (!run) return { run: null, runs, inspections: [], warnings: [], switchEpisodes: [], roster: [], bayPlans: [] };
  const switchEpisodes = store.prepare(`SELECT asset AS assetId, episode AS episodeId,
      first_at AS firstAt, first_raw AS firstRaw, first_output AS firstOutput, first_received AS firstReceivedAt,
      normal_at AS normalAt, normal_raw AS normalRaw, normal_output AS normalOutput, normal_received AS normalReceivedAt,
      ack_by AS acknowledgedBy, ack_at AS acknowledgedAt FROM switch_episodes
    WHERE run = ? ORDER BY ack_at IS NOT NULL, first_at DESC, asset, episode`).all(run.id).map(row => ({
    ...row, firstRaw: JSON.parse(row.firstRaw), firstOutput: JSON.parse(row.firstOutput),
    normalRaw: JSON.parse(row.normalRaw), normalOutput: JSON.parse(row.normalOutput),
  }));
  const bayPlans = store.prepare(`
    SELECT CAST(plan.raw_offset AS TEXT) AS offset, plan.sub_index, plan.body, plan.raw, plan.output,
      response.actor, response.decision, response.reason, response.recorded_at
    FROM bay_plan_checkpoints AS plan
    LEFT JOIN bay_plan_responses AS response USING (run, raw_offset, sub_index)
    WHERE plan.run = ? ORDER BY plan.raw_offset, plan.sub_index
  `).all(run.id).map(row => ({
    ...JSON.parse(row.body), id: row.offset + ':' + row.sub_index, raw: JSON.parse(row.raw),
    output: row.output === null ? null : JSON.parse(row.output), response: viewBayResponse(row),
  }));
  const records = store.prepare('SELECT asset, lane, kind, body, received FROM projection WHERE run = ?').all(run.id);
  const actions = new Map(store.prepare('SELECT * FROM actions WHERE run = ?').all(run.id).map(row => [row.asset, row]));
  const followups = new Map(store.prepare('SELECT * FROM coverage_followups WHERE run = ?').all(run.id)
    .map(row => [row.asset, viewCoverageFollowup(row)]));
  const deliveries = store.prepare(`
    SELECT asset, lane, CAST(raw_offset AS TEXT) AS raw_offset, received, output
    FROM evidence_deliveries WHERE run = ?
  `).all(run.id);
  const receipts = new Map(deliveries.map(({ asset, lane, raw_offset, received, output }) => [
    receiptKey(asset, lane, raw_offset), { receivedAt: received, output: output === null ? null : JSON.parse(output) },
  ]));
  const revisionDeliveries = store.prepare(`
    SELECT asset, body, received, output FROM schedule_revision_deliveries WHERE run = ?
    ORDER BY revision DESC, raw_offset, raw_topic, raw_partition
  `).all(run.id);
  const revisions = new Map();
  for (const { asset, body, received, output } of revisionDeliveries) {
    if (!revisions.has(asset)) {
      revisions.set(asset, { ...JSON.parse(body), receivedAt: received, output: output === null ? null : JSON.parse(output) });
    }
  }
  const receipt = (asset, lane, raw) => receipts.get(receiptKey(asset, lane, raw?.offset))
    ?? { receivedAt: null, output: null };
  const evidence = (asset, window) => window && { ...window, ...receipt(asset, 'inspection', window.qualifiedRaw) };
  const progress = records.filter(row => row.kind === 'progress').map(row => {
    const { payload, raw, output, processedAt } = JSON.parse(row.body);
    return { ...payload, lane: row.lane, raw, output: output ?? null, processedAt: processedAt ?? null, receivedAt: row.received };
  });
  const clockAt = sourceClockAt(run.start_at, progress);
  const inspectionClockAt = progress.find(item => item.lane === 'inspection')?.clockAt ?? run.start_at;
  const complete = lanes.every(lane => progress.some(item => item.lane === lane && item.status === 'finished'));
  const state = complete ? 'finished' : runs[0].id !== run.id ? 'interrupted'
    : lanes.every(lane => progress.some(item => item.lane === lane && now - item.receivedAt <= 15_000))
      ? 'live' : 'delivery unconfirmed';
  const roster = records.filter(record => record.asset && record.lane === 'inspection').map(record => {
    const snapshot = JSON.parse(record.body);
    const { payload, raw, output, processedAt, ruleVersion } = snapshot;
    const action = actions.get(record.asset);
    const followup = followups.get(record.asset) ?? null;
    const recorded = revisions.get(record.asset);
    const announced = payload.scheduleRevision;
    const scheduleRevision = recorded && (!announced || recorded.revision >= announced.revision) ? recorded
      : announced && { ...announced, output: null, receivedAt: null };
    return { ...payload,
      ...(scheduleRevision && { scheduleRevision, info: { ...payload.info, departureAt: scheduleRevision.departureAt } }),
      first: evidence(record.asset, payload.first), latest: evidence(record.asset, payload.latest),
      raw, output: output ?? null, processedAt: processedAt ?? null, receivedAt: record.received,
      ruleVersion, owner: action?.owner ?? null, claimedAt: action?.claimed_at ?? null,
      finding: action?.finding ?? null, findingBy: action?.finding_by ?? null, foundAt: action?.found_at ?? null,
      coverageFollowupEligible: !followup && coverageFollowupEligible(snapshot, inspectionClockAt, run.start_at),
      coverageFollowup: followup };
  }).sort((a, b) => a.info.assetId.localeCompare(b.info.assetId));
  const rank = row => row.info.departureAt === null ? 1 : row.info.departureAt <= clockAt ? 2 : 0;
  const inspections = roster.filter(row => row.first).sort((a, b) =>
    Number(Boolean(a.finding)) - Number(Boolean(b.finding))
    || Number(Boolean(a.owner)) - Number(Boolean(b.owner)) || rank(a) - rank(b)
    || (a.info.departureAt ?? 0) - (b.info.departureAt ?? 0)
    || a.first.qualifiedAt - b.first.qualifiedAt || a.info.assetId.localeCompare(b.info.assetId));
  const warnings = records.filter(record => record.kind === 'warning').map(record => {
    const event = JSON.parse(record.body);
    const action = actions.get(record.asset);
    const first = receipt(record.asset, 'warning', event.payload.firstRaw);
    const last = receipt(record.asset, 'warning', event.payload.lastRaw);
    return { assetId: record.asset, ...event.payload, raw: event.raw, output: event.output ?? null,
      processedAt: event.processedAt ?? null, receivedAt: record.received,
      firstReceivedAt: first.receivedAt, lastReceivedAt: last.receivedAt, firstOutput: first.output, lastOutput: last.output,
      acknowledgedBy: action?.ack_by ?? null,
      acknowledgedAt: action?.ack_at ?? null };
  }).sort((a, b) => Number(Boolean(a.acknowledgedAt)) - Number(Boolean(b.acknowledgedAt)) || b.lastAt - a.lastAt);
  return {
    run: { id: run.id, startAt: run.start_at, clockAt, state, progress,
      depot: progress[0]?.depot ?? 'Fleet depot', quality: dataQuality(store, run.id) },
    runs, inspections, warnings, switchEpisodes, roster, bayPlans,
  };
}

export function createStore(databasePath, now = Date.now) {
  if (databasePath !== ':memory:') mkdirSync(dirname(databasePath), { recursive: true });
  const db = new DatabaseSync(databasePath);
  db.exec(`
    PRAGMA journal_mode=WAL;
    PRAGMA busy_timeout=5000;
    CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, start_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS projection (
      run TEXT, asset TEXT, lane TEXT, kind TEXT NOT NULL, raw_offset INTEGER NOT NULL,
      sub_index INTEGER NOT NULL, body TEXT NOT NULL, received INTEGER NOT NULL,
      PRIMARY KEY (run, asset, lane)
    );
    CREATE TABLE IF NOT EXISTS notices (
      run TEXT, asset TEXT, raw_offset INTEGER, sub_index INTEGER, reason TEXT,
      PRIMARY KEY (run, asset, raw_offset, sub_index)
    );
    CREATE TABLE IF NOT EXISTS switch_episodes (
      run TEXT NOT NULL, asset TEXT NOT NULL, episode TEXT NOT NULL, first_at INTEGER NOT NULL, first_raw TEXT NOT NULL,
      first_output TEXT, first_received INTEGER, normal_at INTEGER, normal_raw TEXT, normal_output TEXT,
      normal_received INTEGER, ack_by TEXT, ack_at INTEGER, PRIMARY KEY (run, asset, episode)
    );
    CREATE TABLE IF NOT EXISTS evidence_deliveries (
      run TEXT, asset TEXT, lane TEXT, raw_offset INTEGER, received INTEGER NOT NULL, output TEXT,
      PRIMARY KEY (run, asset, lane, raw_offset)
    );
    CREATE TABLE IF NOT EXISTS schedule_revision_deliveries (
      run TEXT, asset TEXT, raw_topic TEXT, raw_partition INTEGER, raw_offset INTEGER,
      revision INTEGER NOT NULL, body TEXT NOT NULL, received INTEGER NOT NULL, output TEXT,
      PRIMARY KEY (run, asset, raw_topic, raw_partition, raw_offset)
    );
    CREATE TABLE IF NOT EXISTS actions (
      run TEXT, asset TEXT, owner TEXT, claimed_at INTEGER, finding TEXT, finding_by TEXT,
      found_at INTEGER, ack_by TEXT, ack_at INTEGER, PRIMARY KEY (run, asset)
    );
    CREATE TABLE IF NOT EXISTS bay_plan_checkpoints (
      run TEXT NOT NULL, raw_offset INTEGER NOT NULL, sub_index INTEGER NOT NULL,
      body TEXT NOT NULL, raw TEXT NOT NULL, output TEXT,
      PRIMARY KEY (run, raw_offset, sub_index)
    );
    CREATE TABLE IF NOT EXISTS bay_plan_responses (
      run TEXT NOT NULL, raw_offset INTEGER NOT NULL, sub_index INTEGER NOT NULL,
      actor TEXT NOT NULL, decision TEXT NOT NULL, reason TEXT NOT NULL, recorded_at INTEGER NOT NULL,
      PRIMARY KEY (run, raw_offset, sub_index)
    );
    CREATE TABLE IF NOT EXISTS coverage_followups (
      run TEXT, asset TEXT, owner TEXT NOT NULL, claimed_at INTEGER NOT NULL, outcome TEXT,
      completed_at INTEGER, completed_by TEXT, evidence TEXT NOT NULL, PRIMARY KEY (run, asset)
    );
  `);
  const putRun = db.prepare('INSERT OR IGNORE INTO runs VALUES (?, ?)');
  const putProjection = db.prepare(`
    INSERT INTO projection VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT (run, asset, lane) DO UPDATE SET kind=excluded.kind, raw_offset=excluded.raw_offset,
      sub_index=excluded.sub_index, body=excluded.body, received=excluded.received
    WHERE excluded.raw_offset > projection.raw_offset
      OR (excluded.raw_offset = projection.raw_offset AND excluded.sub_index > projection.sub_index)
  `);
  const putNotice = db.prepare('INSERT OR IGNORE INTO notices VALUES (?, ?, ?, ?, ?)');
  const putReceipt = db.prepare(`INSERT OR IGNORE INTO evidence_deliveries
    (run, asset, lane, raw_offset, received, output) VALUES (?, ?, ?, ?, ?, ?)`);
  const putRevisionReceipt = db.prepare(`INSERT OR IGNORE INTO schedule_revision_deliveries
    (run, asset, raw_topic, raw_partition, raw_offset, revision, body, received, output)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const putBayPlan = db.prepare(`INSERT OR IGNORE INTO bay_plan_checkpoints
    (run, raw_offset, sub_index, body, raw, output) VALUES (?, ?, ?, ?, ?, ?)`);
  const getBayPlan = db.prepare(`SELECT body FROM bay_plan_checkpoints
    WHERE run = ? AND raw_offset = ? AND sub_index = ?`);
  const getBayResponse = db.prepare(`SELECT actor, decision, reason, recorded_at FROM bay_plan_responses
    WHERE run = ? AND raw_offset = ? AND sub_index = ?`);
  const putBayResponse = db.prepare(`INSERT INTO bay_plan_responses
    (run, raw_offset, sub_index, actor, decision, reason, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?)`);
  const getRun = db.prepare('SELECT start_at FROM runs WHERE id = ?');
  const putSwitchEpisode = db.prepare(`INSERT OR IGNORE INTO switch_episodes
    (run, asset, episode, first_at, first_raw) VALUES (?, ?, ?, ?, ?)`);
  const getSwitchEpisode = db.prepare(`SELECT first_at, first_raw, normal_at, normal_raw, ack_at, ack_by FROM switch_episodes
    WHERE run=? AND asset=? AND episode=?`);
  const putSwitchLow = db.prepare(`UPDATE switch_episodes SET first_output=?, first_received=?
    WHERE run=? AND asset=? AND episode=? AND first_received IS NULL`);
  const putSwitchNormal = db.prepare(`UPDATE switch_episodes SET normal_at=?, normal_raw=?, normal_output=?, normal_received=?
    WHERE run=? AND asset=? AND episode=? AND normal_received IS NULL`);
  const ackSwitch = db.prepare('UPDATE switch_episodes SET ack_by=?, ack_at=? WHERE run=? AND asset=? AND episode=? AND ack_at IS NULL');
  const getAction = db.prepare('SELECT * FROM actions WHERE run = ? AND asset = ?');
  const getProjection = db.prepare('SELECT kind, body FROM projection WHERE run = ? AND asset = ? AND lane = ?');
  const getInspectionClock = db.prepare(`SELECT json_extract(body, '$.payload.clockAt') AS clockAt
    FROM projection WHERE run = ? AND asset = '' AND lane = 'inspection' AND kind = 'progress'`);
  const getFollowup = db.prepare('SELECT * FROM coverage_followups WHERE run = ? AND asset = ?');
  const claimFollowup = db.prepare(`INSERT INTO coverage_followups (run, asset, owner, claimed_at, evidence)
    VALUES (?, ?, ?, ?, ?)`);
  const finishFollowup = db.prepare(`UPDATE coverage_followups SET outcome=?, completed_by=?, completed_at=?
    WHERE run=? AND asset=? AND owner=? AND outcome IS NULL`);
  const ensureAction = db.prepare('INSERT OR IGNORE INTO actions (run, asset) VALUES (?, ?)');
  const claim = db.prepare('UPDATE actions SET owner=?, claimed_at=? WHERE run=? AND asset=? AND owner IS NULL');
  const finish = db.prepare(`UPDATE actions SET finding=?, finding_by=?, found_at=?
    WHERE run=? AND asset=? AND owner=? AND finding IS NULL`);
  const acknowledge = db.prepare('UPDATE actions SET ack_by=?, ack_at=? WHERE run=? AND asset=? AND ack_at IS NULL');

  function transaction(callback) {
    db.exec('BEGIN IMMEDIATE');
    try {
      const result = callback();
      db.exec('COMMIT');
      return result;
    } catch (error) {
      db.exec('ROLLBACK');
      throw error;
    }
  }
  function recordBayResponse(input, actor) {
    const { planId, runId, decision } = input;
    const reason = typeof input.reason === 'string' ? input.reason.replace(/[\r\n\t]+/g, ' ').trim() : '';
    const position = typeof planId === 'string' && /^(0|[1-9]\d{0,18}):(0|[1-9]\d{0,3})$/.exec(planId);
    if (!validId(runId) || !actor || actor.length > 60 || !position || BigInt(position[1]) > MAX_KAFKA_OFFSET
      || Number(position[2]) > 1000 || !bayDecisions.includes(decision) || !reason || reason.length > 240) {
      throw new HttpError(400, 'Invalid bay response');
    }
    const key = [runId, BigInt(position[1]), Number(position[2])];
    return transaction(() => {
      const checkpoint = getBayPlan.get(...key);
      if (!checkpoint) throw new HttpError(404, 'Bay plan checkpoint unavailable');
      if (!hasBayConflict(JSON.parse(checkpoint.body))) throw new HttpError(409, 'Checkpoint has no capacity conflict');
      const existing = viewBayResponse(getBayResponse.get(...key));
      if (existing) {
        if (existing.actor === actor && existing.action === decision && existing.reason === reason) return existing;
        throw new HttpError(409, 'This capacity conflict already has a response');
      }
      const recordedAt = now();
      putBayResponse.run(...key, actor, decision, reason, recordedAt);
      return { actor, action: decision, reason, recordedAt };
    });
  }

  return {
    ingest(event) {
      validateEvent(event);
      const receivedAt = now();
      return transaction(() => {
        putRun.run(event.runId, event.startAt);
        if (getRun.get(event.runId).start_at !== event.startAt) throw new HttpError(409, 'Run start conflicts');
        const offset = BigInt(event.raw.offset);
        if (event.type === 'notice') {
          return Number(putNotice.run(event.runId, event.assetId, offset, event.index, event.payload.reason ?? 'Data issue').changes) > 0;
        }
        const revision = event.payload.scheduleRevision;
        const output = event.output ? JSON.stringify(event.output) : null;
        if (event.type === 'coolant-switch') {
          const lane = getProjection.get(event.runId, '', 'warning');
          if (lane) {
            const progress = JSON.parse(lane.body);
            if (progress.raw.topic !== event.raw.topic || (progress.payload.status === 'finished'
              && (event.at > progress.payload.clockAt || offset >= BigInt(progress.raw.offset)))) return false;
          }
          const { firstAt, firstRaw, low } = event.payload;
          const key = [event.runId, event.assetId, firstRaw.offset];
          putSwitchEpisode.run(...key, firstAt, JSON.stringify(firstRaw));
          const row = getSwitchEpisode.get(...key);
          if (row.first_at !== firstAt || !sameRecordLocation(JSON.parse(row.first_raw), firstRaw)
            || (!low && row.normal_at !== null && (row.normal_at !== event.at
              || !sameRecordLocation(JSON.parse(row.normal_raw), event.raw)))) {
            throw new HttpError(409, 'Switch episode evidence conflicts');
          }
          return low ? putSwitchLow.run(output, receivedAt, ...key).changes > 0
            : putSwitchNormal.run(event.at, JSON.stringify(event.raw), output, receivedAt, ...key).changes > 0;
        }
        if (revision && sameRecordLocation(revision.raw, event.raw)) {
          putRevisionReceipt.run(event.runId, event.assetId, event.raw.topic, event.raw.partition, offset,
            revision.revision, JSON.stringify({ ...revision, raw: event.raw }), receivedAt, output);
        }
        if (carriesNewEvidence(event)) {
          putReceipt.run(event.runId, event.assetId, event.lane, offset, receivedAt, output);
        }
        const plan = event.payload.bayPlan;
        let checkpointAdded = false;
        if (plan) {
          const prior = getProjection.get(event.runId, '', 'inspection');
          if (prior) {
            const progress = JSON.parse(prior.body);
            if (progress.raw.topic !== event.raw.topic) return false;
            if (progress.payload.status === 'finished' && (event.at > progress.at
              || offset > BigInt(progress.raw.offset)
              || (offset === BigInt(progress.raw.offset) && event.index >= progress.index
                && (event.index > progress.index || event.payload.status !== 'finished')))) return false;
          }
          checkpointAdded = putBayPlan.run(event.runId, offset, event.index, JSON.stringify(plan),
            JSON.stringify(event.raw), output).changes > 0;
        }
        const projectionChanged = putProjection.run(event.runId, event.assetId ?? '', event.lane, event.type,
          offset, event.index, JSON.stringify(event), receivedAt).changes > 0;
        return projectionChanged || checkpointAdded;
      });
    },
    board(runId) { return project(db, now(), runId); },
    act(input) {
      const { runId, assetId, action, finding, outcome } = input ?? {};
      const actor = typeof input?.actor === 'string' ? input.actor.trim() : '';
      if (action === 'record-bay-response') return recordBayResponse(input, actor);
      if (!validId(runId) || !validId(assetId) || !actor || actor.length > 60
        || !['claim', 'finding', 'acknowledge', 'acknowledge-switch', 'claim-coverage', 'finish-coverage'].includes(action)
        || (action === 'finding' && !findings.includes(finding))
        || (action === 'finish-coverage' && !coverageOutcomes.includes(outcome))) throw new HttpError(400, 'Invalid action');
      return transaction(() => {
        if (action === 'acknowledge-switch') {
          if (typeof input.episodeId !== 'string' || !/^(0|[1-9]\d{0,18})$/.test(input.episodeId)
            || BigInt(input.episodeId) > MAX_KAFKA_OFFSET) throw new HttpError(400, 'Invalid switch episode ID');
          const key = [runId, assetId, input.episodeId];
          const row = getSwitchEpisode.get(...key);
          if (!row) throw new HttpError(404, 'Switch episode unavailable');
          if (row.ack_by !== null && row.ack_by !== actor) throw new HttpError(409, 'Switch handoff already acknowledged');
          if (row.ack_at !== null) return { acknowledgedBy: row.ack_by, acknowledgedAt: row.ack_at };
          const acknowledgedAt = now();
          ackSwitch.run(actor, acknowledgedAt, ...key);
          return { acknowledgedBy: actor, acknowledgedAt };
        }
        const lane = action === 'acknowledge' ? 'warning' : 'inspection';
        const projection = getProjection.get(runId, assetId, lane);
        if (action === 'claim-coverage' || action === 'finish-coverage') {
          if (!projection) throw new HttpError(404, 'Case unavailable');
          const existing = getFollowup.get(runId, assetId);
          if (action === 'claim-coverage') {
            if (existing?.owner === actor) return viewCoverageFollowup(existing);
            if (existing) throw new HttpError(409, `Already claimed by ${existing.owner}`);
            const snapshot = JSON.parse(projection.body);
            const startAt = getRun.get(runId).start_at;
            const inspectionClockAt = getInspectionClock.get(runId)?.clockAt ?? startAt;
            if (!coverageFollowupEligible(snapshot, inspectionClockAt, startAt)) {
              throw new HttpError(409, 'Coverage follow-up unavailable');
            }
            const { payload, raw, output, at } = snapshot;
            const evidence = { feed: payload.feed, sourceClockAt: at, raw, output: output ?? null };
            claimFollowup.run(runId, assetId, actor, now(), JSON.stringify(evidence));
          } else if (!(existing?.outcome === outcome && existing.completed_by === actor)) {
            if (outcome === verifiedRecovery) {
              const { payload } = JSON.parse(projection.body);
              if (!payload.feedRecovery || payload.feed !== 'current') {
                throw new HttpError(409, 'Confirmed recovery and a current feed are required');
              }
            }
            if (!finishFollowup.run(outcome, actor, now(), runId, assetId, actor).changes) {
              throw new HttpError(409, 'Only the owner can record one coverage outcome');
            }
          }
          return viewCoverageFollowup(getFollowup.get(runId, assetId));
        }
        if (projection?.kind !== lane) throw new HttpError(404, 'Case unavailable');
        ensureAction.run(runId, assetId);
        const existing = getAction.get(runId, assetId);
        if (action === 'acknowledge') acknowledge.run(actor, now(), runId, assetId);
        if (action === 'claim' && existing.owner !== actor && !claim.run(actor, now(), runId, assetId).changes) {
          throw new HttpError(409, `Already claimed by ${existing.owner}`);
        }
        if (action === 'finding' && !(existing.finding === finding && existing.finding_by === actor)
          && !finish.run(finding, actor, now(), runId, assetId, actor).changes) {
          throw new HttpError(409, 'Only the owner can record one finding');
        }
        return getAction.get(runId, assetId);
      });
    },
    close() { db.close(); },
  };
}

import { DatabaseSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export const findings = ['Physical concern observed', 'Sensor/service explanation', 'No issue found', 'Inconclusive'];
const validId = value => typeof value === 'string' && /^[\w.-]{1,80}$/.test(value);
const validTime = value => Number.isSafeInteger(value) && value >= 0 && value <= 8_640_000_000_000_000;
const lanes = ['inspection', 'warning'];
const receiptKey = (asset, lane, rawOffset) => `${asset}/${lane}/${rawOffset}`;

function validRecord(record) {
  return typeof record?.offset === 'string' && /^(0|[1-9]\d{0,18})$/.test(record.offset)
    && BigInt(record.offset) <= 9_223_372_036_854_775_807n
    && Number.isSafeInteger(record.partition) && record.partition >= 0
    && typeof record.topic === 'string' && !!record.topic
    && (record.kafkaTimestamp == null || validTime(record.kafkaTimestamp));
}

export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function validateEvent(event) {
  const typeLane = { roster: 'inspection', coverage: 'inspection', inspection: 'inspection',
    notice: 'inspection', warning: 'warning', progress: event?.lane };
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
  if (!run) return { run: null, runs, inspections: [], warnings: [], roster: [] };
  const records = store.prepare('SELECT asset, lane, kind, body, received FROM projection WHERE run = ?').all(run.id);
  const actions = new Map(store.prepare('SELECT * FROM actions WHERE run = ?').all(run.id).map(row => [row.asset, row]));
  const deliveries = store.prepare(`
    SELECT asset, lane, CAST(raw_offset AS TEXT) AS raw_offset, received, output
    FROM evidence_deliveries WHERE run = ?
  `).all(run.id);
  const receipts = new Map(deliveries.map(({ asset, lane, raw_offset, received, output }) => [
    receiptKey(asset, lane, raw_offset), { receivedAt: received, output: output === null ? null : JSON.parse(output) },
  ]));
  const receipt = (asset, lane, raw) => receipts.get(receiptKey(asset, lane, raw?.offset))
    ?? { receivedAt: null, output: null };
  const evidence = (asset, window) => window && { ...window, ...receipt(asset, 'inspection', window.qualifiedRaw) };
  const progress = records.filter(row => row.kind === 'progress').map(row => {
    const { payload, raw, output, processedAt } = JSON.parse(row.body);
    return { ...payload, lane: row.lane, raw, output: output ?? null, processedAt: processedAt ?? null, receivedAt: row.received };
  });
  const clockAt = progress.length ? Math.max(...progress.map(item => item.clockAt)) : run.start_at;
  const complete = lanes.every(lane => progress.some(item => item.lane === lane && item.status === 'finished'));
  const state = complete ? 'finished' : runs[0].id !== run.id ? 'interrupted'
    : lanes.every(lane => progress.some(item => item.lane === lane && now - item.receivedAt <= 15_000))
      ? 'live' : 'delivery unconfirmed';
  const roster = records.filter(record => record.asset && record.lane === 'inspection').map(record => {
    const { payload, raw, output, processedAt, ruleVersion } = JSON.parse(record.body);
    const action = actions.get(record.asset);
    return { ...payload, first: evidence(record.asset, payload.first), latest: evidence(record.asset, payload.latest),
      raw, output: output ?? null, processedAt: processedAt ?? null, receivedAt: record.received,
      ruleVersion, owner: action?.owner ?? null, claimedAt: action?.claimed_at ?? null,
      finding: action?.finding ?? null, findingBy: action?.finding_by ?? null, foundAt: action?.found_at ?? null };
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
    runs, inspections, warnings, roster,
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
    CREATE TABLE IF NOT EXISTS evidence_deliveries (
      run TEXT, asset TEXT, lane TEXT, raw_offset INTEGER, received INTEGER NOT NULL, output TEXT,
      PRIMARY KEY (run, asset, lane, raw_offset)
    );
    CREATE TABLE IF NOT EXISTS actions (
      run TEXT, asset TEXT, owner TEXT, claimed_at INTEGER, finding TEXT, finding_by TEXT,
      found_at INTEGER, ack_by TEXT, ack_at INTEGER, PRIMARY KEY (run, asset)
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
  const putReceipt = db.prepare('INSERT OR IGNORE INTO evidence_deliveries VALUES (?, ?, ?, ?, ?, ?)');
  const getRun = db.prepare('SELECT start_at FROM runs WHERE id = ?');
  const getAction = db.prepare('SELECT * FROM actions WHERE run = ? AND asset = ?');
  const getProjection = db.prepare('SELECT kind FROM projection WHERE run = ? AND asset = ? AND lane = ?');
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
        if (carriesNewEvidence(event)) {
          putReceipt.run(event.runId, event.assetId, event.lane, offset, receivedAt,
            event.output ? JSON.stringify(event.output) : null);
        }
        return Number(putProjection.run(event.runId, event.assetId ?? '', event.lane, event.type,
          offset, event.index, JSON.stringify(event), receivedAt).changes) > 0;
      });
    },
    board(runId) { return project(db, now(), runId); },
    act(input) {
      const { runId, assetId, action, finding } = input ?? {};
      const actor = typeof input?.actor === 'string' ? input.actor.trim() : '';
      if (!validId(runId) || !validId(assetId) || !actor || actor.length > 60
        || !['claim', 'finding', 'acknowledge'].includes(action)
        || (action === 'finding' && !findings.includes(finding))) throw new HttpError(400, 'Invalid action');
      return transaction(() => {
        const lane = action === 'acknowledge' ? 'warning' : 'inspection';
        if (getProjection.get(runId, assetId, lane)?.kind !== lane) throw new HttpError(404, 'Case unavailable');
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

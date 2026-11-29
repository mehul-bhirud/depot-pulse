import { buildBayPlan, readBayCapacity } from './bay-plan.mjs';

export const RULE_VERSION = 'coolant-decline-v1';
const BIN_MS = 30_000;
const SETTLE_MS = 10_000;
const MAX_RUN_MS = 20 * 60_000;
const MAX_PENDING_CAPACITY = MAX_RUN_MS / 5_000;
const FEED_SILENCE_MS = 30_000;
const RECOVERY_OBSERVATION_COUNT = 3;
const RECOVERY_SPAN_MS = 4_000;
const MAX_RECOVERY_GAP_MS = 6_000;
const ABRUPT_CHANGE = 'Abrupt level change';
const id = value => typeof value === 'string' && /^[\w.-]{1,80}$/.test(value);
const time = value => Number.isSafeInteger(value) && value >= 0 && value <= 8_640_000_000_000_000;
const finite = (value, min, max) => Number.isFinite(value) && value >= min && value <= max;
const lanes = ['inspection', 'warning'];

function medianDouble(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted[middle] + sorted[sorted.length % 2 ? middle : middle - 1];
}

function enough(samples) {
  return samples.length >= 10 && samples.at(-1).at - samples[0].at >= 20_000;
}

function windowEvidence(bins, qualifiedAt, qualifiedRaw, processedAt) {
  const declines = bins.slice(1).map((bin, index) => bins[index].level - bin.level);
  const total = bins[0].level - bins.at(-1).level;
  if (declines.some(delta => delta < 40) || total < 200) return null;
  const temperatures = bins.map(bin => bin.tempC);
  let temperature = null;
  if (temperatures.every(Number.isFinite)) {
    const change = temperatures.at(-1) - temperatures[0];
    temperature = {
      label: change >= 1 ? 'Net warming' : change <= -1 ? 'Net cooling' : 'Little net change',
      changeC: change, minC: Math.min(...bins.map(bin => bin.minC)), maxC: Math.max(...bins.map(bin => bin.maxC)),
    };
  }
  return {
    qualifiedAt, qualifiedRaw, processedAt, lastAt: bins.at(-1).lastAt, declinePct: total / 200, temperature,
    firstSampleRaw: bins[0].firstRaw, lastSampleRaw: bins.at(-1).lastRaw,
    bins: bins.map(({ startAt, count, level, tempC, offsets }) => ({
      startAt, count, levelPct: level / 200, tempC, offsets,
    })),
  };
}

function settle(asset, bucket, startAt, clockAt, raw, processedAt) {
  const samples = [...(bucket?.samples ?? [])].sort((a, b) => a.at - b.at);
  let previous = asset.previous;
  let jump = false;
  for (const sample of samples) {
    if (previous && sample.at - previous.at <= 6000 && Math.abs(sample.level - previous.level) > 200) jump = true;
    previous = sample;
  }
  asset.previous = samples.at(-1) ?? null;
  if (bucket?.conflict || jump || !enough(samples)) {
    asset.bins = [];
    asset.issue = bucket?.conflict ? 'Conflicting observations'
      : jump ? ABRUPT_CHANGE : 'Insufficient running samples';
    return;
  }
  const thermal = [...(bucket?.thermal ?? [])].sort((a, b) => a.at - b.at);
  const thermalCovered = enough(thermal);
  asset.issue = null;
  asset.bins.push({
    startAt, count: samples.length, lastAt: samples.at(-1).at,
    firstRaw: samples[0].raw, lastRaw: samples.at(-1).raw,
    level: medianDouble(samples.map(sample => sample.level)),
    tempC: thermalCovered ? medianDouble(thermal.map(sample => sample.temp)) / 200 : null,
    minC: thermalCovered ? Math.min(...thermal.map(sample => sample.temp)) / 100 : null,
    maxC: thermalCovered ? Math.max(...thermal.map(sample => sample.temp)) / 100 : null,
    offsets: samples.map(sample => sample.raw.offset),
  });
  if (asset.bins.length > 4) asset.bins.shift();
  if (asset.bins.length !== 4) return;
  const result = windowEvidence(asset.bins, clockAt, raw, processedAt);
  if (!result) return;
  asset.first ??= result;
  asset.latest = result;
}

function assetState(info, trackFeedRecovery) {
  return {
    info, initialDepartureAt: info.departureAt, open: new Map(), bins: [], previous: null, lastAt: null, lastCodeAt: null,
    first: null, latest: null, warning: null, issue: null, switchObservation: null, switchEpisode: null,
    scheduleRevision: null, seenRevisions: new Set(),
    recoveryProbe: trackFeedRecovery && info.sensor === 'analog'
      ? { firstAt: null, firstRaw: null, lastAt: -1, lastSeq: -1, count: 0 } : null,
    feedRecovery: null,
  };
}

function observeFeedRecovery(asset, event, raw, startAt) {
  const probe = asset.recoveryProbe;
  if (!probe || event.at <= probe.lastAt || event.seq <= probe.lastSeq) return;
  if (event.at - startAt < FEED_SILENCE_MS) {
    asset.recoveryProbe = null;
    return;
  }
  if (probe.firstAt === null || event.at - probe.lastAt > MAX_RECOVERY_GAP_MS) {
    probe.firstAt = event.at;
    probe.firstRaw = raw;
    probe.count = 0;
  }
  probe.lastAt = event.at;
  probe.lastSeq = event.seq;
  probe.count++;
  if (probe.count >= RECOVERY_OBSERVATION_COUNT && event.at - probe.firstAt >= RECOVERY_SPAN_MS) {
    asset.feedRecovery = { firstAt: probe.firstAt, confirmedAt: event.at, firstRaw: probe.firstRaw, confirmedRaw: raw };
    asset.recoveryProbe = null;
  }
}

function coverage(asset, clockAt) {
  const { sensor, cadenceSeconds } = asset.info;
  const feed = asset.lastAt === null ? 'silent' : clockAt - asset.lastAt >= FEED_SILENCE_MS ? 'stale' : 'current';
  const level = sensor !== 'analog' ? 'switch'
    : cadenceSeconds !== 2 ? 'unsupported'
      : asset.first ? 'qualified' : asset.bins.length === 4 ? 'evaluated' : 'collecting';
  return { info: asset.info, feed, level, lastAt: asset.lastAt, lastCodeAt: asset.lastCodeAt,
    validBins: asset.bins.length, issue: asset.issue, first: asset.first, latest: asset.latest,
    ...(asset.switchObservation ? { switchObservation: asset.switchObservation } : {}),
    ...(asset.scheduleRevision ? { scheduleRevision: asset.scheduleRevision } : {}),
    ...(asset.feedRecovery && asset.feedRecovery.confirmedAt <= clockAt ? { feedRecovery: asset.feedRecovery } : {}) };
}

function planAtSourceClock(active) {
  const ready = active.pendingCapacity.findLastIndex(snapshot => snapshot.updatedAt <= active.clockAt);
  if (ready >= 0) {
    active.capacity = active.pendingCapacity[ready];
    active.pendingCapacity.splice(0, ready + 1);
  }
  const plan = buildBayPlan({
    asOf: active.clockAt, capacity: active.capacity, assets: active.assets, previousPlan: active.lastBayPlan,
  });
  if (plan) active.lastBayPlan = plan;
  return plan;
}

export function createTransform({ now = Date.now } = {}) {
  let active;
  const runs = new Set();
  return {
    process(event, { offset, partition = 0, topic = 'raw', kafkaTimestamp }) {
      const derived = [];
      if (!event || !id(event.runId) || !time(event.at) || !Number.isSafeInteger(event.seq) || event.seq < 0
        || partition !== 0 || !/^\d+$/.test(String(offset))) return derived;
      const raw = { offset: String(offset), partition, topic };
      if (time(kafkaTimestamp)) raw.kafkaTimestamp = kafkaTimestamp;
      const processedAt = now();
      const emit = (lane, type, assetId, payload) => {
        derived.push({
          lane, type, assetId, payload, raw, at: event.at, processedAt, runId: event.runId,
          index: derived.length, ruleVersion: RULE_VERSION, startAt: active.startAt,
        });
      };
      const progress = (status, bayPlan) => {
        for (const lane of lanes) {
          emit(lane, 'progress', null, { status, clockAt: active.clockAt, depot: active.depot,
            ...(lane === 'inspection' && bayPlan ? { bayPlan } : {}) });
        }
      };
      if (event.type === 'start') {
        if (event.seq !== 0 || runs.has(event.runId) || (active && event.at <= active.startAt)
          || !Array.isArray(event.roster) || event.roster.length < 1 || event.roster.length > 30) return derived;
        const assets = new Map();
        for (const row of event.roster) {
          if (!row || !id(row.assetId) || assets.has(row.assetId) || !['analog', 'switch'].includes(row.sensor)
            || (row.departureAt != null && !time(row.departureAt))) return derived;
          assets.set(row.assetId, assetState({
            assetId: row.assetId, sensor: row.sensor, departureAt: row.departureAt ?? null,
            cadenceSeconds: Number.isFinite(row.cadenceSeconds) ? row.cadenceSeconds : null,
          }, event.trackFeedRecovery === true));
        }
        active = {
          id: event.runId, startAt: event.at, clockAt: event.at, assets, settled: -1,
          depot: typeof event.depot === 'string' ? event.depot.slice(0, 80) : 'Fleet depot',
          seen: new Map(), ended: false, capacity: null, pendingCapacity: [], lastBayPlan: null,
        };
        runs.add(active.id);
        if (runs.size > 50) runs.delete(runs.values().next().value);
        for (const [assetId, asset] of assets) emit('inspection', 'roster', assetId, coverage(asset, event.at));
        progress('running');
        return derived;
      }
      if (!active || active.id !== event.runId || active.ended || event.at < active.startAt
        || event.at - active.startAt > MAX_RUN_MS) return derived;
      if (event.type === 'clock' || event.type === 'end') {
        if (event.at < active.clockAt || (event.at === active.clockAt && event.type === 'clock')) return derived;
        active.clockAt = event.at;
        const settled = Math.floor((event.at - active.startAt - SETTLE_MS) / BIN_MS) - 1;
        while (active.settled < settled) {
          const bin = ++active.settled;
          const binStartAt = active.startAt + bin * BIN_MS;
          for (const [assetId, asset] of active.assets) {
            settle(asset, asset.open.get(bin), binStartAt, active.clockAt, raw, processedAt);
            if (asset.issue === ABRUPT_CHANGE) emit('inspection', 'notice', assetId, { reason: ABRUPT_CHANGE, binStartAt });
            asset.open.delete(bin);
          }
        }
        for (const [assetId, asset] of active.assets) {
          emit('inspection', asset.first ? 'inspection' : 'coverage', assetId, coverage(asset, event.at));
        }
        active.ended = event.type === 'end';
        const plan = event.type === 'clock' ? planAtSourceClock(active) : undefined;
        progress(active.ended ? 'finished' : 'running', plan);
        return derived;
      }
      if (event.type === 'bay-capacity') {
        const snapshot = readBayCapacity(event, raw);
        const pending = active.pendingCapacity;
        const latestRevision = pending.at(-1)?.revision ?? active.capacity?.revision ?? 0;
        if (!snapshot || snapshot.revision <= latestRevision) return derived;
        // A newer revision supersedes earlier ones with the same or a later effective time.
        const replaceAt = pending.findIndex(candidate => candidate.updatedAt >= snapshot.updatedAt);
        if (replaceAt >= 0) pending.splice(replaceAt, pending.length - replaceAt, snapshot);
        else if (pending.length < MAX_PENDING_CAPACITY) pending.push(snapshot);
        return derived;
      }
      const asset = active.assets.get(event.assetId);
      if (!asset) return derived;
      if (event.type === 'schedule') {
        const { revision, departureAt, source } = event;
        if (!Number.isSafeInteger(revision) || revision <= 0 || !time(departureAt)
          || typeof source !== 'string' || !source.trim() || source.length > 80
          || asset.seenRevisions.has(revision)) return derived;
        asset.seenRevisions.add(revision);
        if (revision < (asset.scheduleRevision?.revision ?? 0)) {
          emit('inspection', 'notice', event.assetId, { reason: 'Stale departure revision' });
          return derived;
        }
        asset.scheduleRevision = { revision, previousDepartureAt: asset.info.departureAt,
          departureAt, revisedAt: event.at, source, raw };
        asset.info = { ...asset.info, departureAt };
        emit('inspection', asset.first ? 'inspection' : 'coverage', event.assetId, coverage(asset, active.clockAt));
        return derived;
      }
      if (event.type !== 'reading' || event.at > active.clockAt + 10_000) return derived;
      const bin = Math.floor((event.at - active.startAt) / BIN_MS);
      const previous = active.seen.get(event.seq);
      const signature = JSON.stringify([event.at, event.assetId, event.levelPct, event.rpm, event.tempC,
        event.codes, event.observed, event.lowLevelSwitch]);
      function getBucket(target, number) {
        if (!target.open.has(number)) target.open.set(number, { samples: [], thermal: [], times: new Set() });
        return target.open.get(number);
      }
      if (previous) {
        if (signature !== previous.signature) {
          if (bin > active.settled) getBucket(asset, bin).conflict = true;
          if (previous.bin > active.settled) getBucket(previous.asset, previous.bin).conflict = true;
          emit('inspection', 'notice', event.assetId, { reason: 'Conflicting observation ID' });
        }
        return derived;
      }
      if (active.seen.size >= 30_000) throw new Error('Run exceeded the supported observation count');
      active.seen.set(event.seq, { signature, asset, bin });
      asset.lastAt = Math.max(asset.lastAt ?? event.at, event.at);
      if (Array.isArray(event.codes) && event.codes.every(code => typeof code === 'string')) {
        asset.lastCodeAt = Math.max(asset.lastCodeAt ?? event.at, event.at);
        if (event.codes.includes('P0217')) {
          const warning = asset.warning ?? { code: 'P0217', firstAt: event.at, lastAt: event.at, firstRaw: raw,
            lastRaw: raw, firstProcessedAt: processedAt, lastProcessedAt: processedAt };
          if (event.at < warning.firstAt) Object.assign(warning, { firstAt: event.at, firstRaw: raw, firstProcessedAt: processedAt });
          if (event.at > warning.lastAt) Object.assign(warning, { lastAt: event.at, lastRaw: raw, lastProcessedAt: processedAt });
          asset.warning = warning;
          emit('warning', 'warning', event.assetId, { ...warning });
        }
      }
      if (bin <= active.settled) {
        emit('inspection', 'notice', event.assetId, { reason: 'Late observation' });
        return derived;
      }
      if (asset.info.sensor === 'switch' && event.observed === true && typeof event.lowLevelSwitch === 'boolean'
        && event.at > (asset.switchObservation?.at ?? -1) && active.clockAt - event.at < FEED_SILENCE_MS) {
        const low = event.lowLevelSwitch;
        const wasLow = asset.switchObservation?.low === true;
        asset.switchObservation = { low, at: event.at, raw };
        if (low !== wasLow) {
          if (low) asset.switchEpisode = { firstAt: event.at, firstRaw: raw };
          emit('warning', 'coolant-switch', event.assetId, { ...asset.switchEpisode, low });
          if (!low) asset.switchEpisode = null;
        }
      }
      if (asset.info.sensor !== 'analog' || asset.info.cadenceSeconds !== 2
        || event.observed !== true || !finite(event.rpm, 600, 3500)) return derived;
      const bucket = getBucket(asset, bin);
      if (bucket.times.has(event.at)) {
        bucket.conflict = true;
        return derived;
      }
      bucket.times.add(event.at);
      if (finite(event.levelPct, 0, 100)) {
        bucket.samples.push({ at: event.at, level: Math.round(event.levelPct * 100), raw });
        observeFeedRecovery(asset, event, raw, active.startAt);
      }
      if (finite(event.tempC, -40, 130)) bucket.thermal.push({ at: event.at, temp: Math.round(event.tempC * 100) });
      return derived;
    },
  };
}

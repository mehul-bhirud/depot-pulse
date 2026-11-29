// Used by the Kafka transform and by the browser to replay the same dispatch rule.
const MAX_TIMESTAMP = 8_640_000_000_000_000;
const validTime = value => Number.isSafeInteger(value) && value >= 0 && value <= MAX_TIMESTAMP;
const byId = (a, b) => a < b ? -1 : a > b ? 1 : 0;

export function allocateWaiting(asOf, bays, jobs, durationMs, dueForOrdering = job => job.departureAt) {
  const free = bays.map(({ bayId, availableAt }) => ({ bayId, availableAt: Math.max(asOf, availableAt) }));
  const order = [...jobs].sort((a, b) =>
    (dueForOrdering(a) ?? Infinity) - (dueForOrdering(b) ?? Infinity) || byId(a.assetId, b.assetId));
  const slots = [];
  const unscheduled = [];
  for (const job of order) {
    const bay = free.reduce((best, current) => !best || current.availableAt < best.availableAt ? current : best, null);
    if (job.departureAt == null || !bay || bay.availableAt > MAX_TIMESTAMP - durationMs) {
      unscheduled.push(job.assetId);
      continue;
    }
    const startAt = bay.availableAt;
    const finishAt = startAt + durationMs;
    slots.push({ assetId: job.assetId, bayId: bay.bayId, startAt, finishAt, lateMs: Math.max(0, finishAt - job.departureAt) });
    bay.availableAt = finishAt;
  }
  return { slots, unscheduled: unscheduled.sort(byId), lateCount: slots.filter(slot => slot.lateMs > 0).length };
}

function knownBaySince(bay, capacity, history) {
  let revision = capacity.revision;
  let since = Math.max(capacity.updatedAt, bay.availableAt);
  for (const prior of history.toReversed()) {
    const snapshot = prior.capacity;
    if (snapshot.revision === revision) continue;
    if (snapshot.revision !== revision - 1 || !snapshot.bays.some(item =>
      item.bayId === bay.bayId && item.availableAt === bay.availableAt)) break;
    since = Math.max(snapshot.updatedAt, bay.availableAt);
    revision = snapshot.revision;
  }
  return since;
}

export function staffingContext(plan, plans = [], inspections = []) {
  if (!validTime(plan?.asOf) || !validTime(plan.checkDurationMs) || plan.checkDurationMs === 0
    || !Array.isArray(plan.jobs) || !Array.isArray(plan.capacity?.bays) || plan.capacity.bays.length > 2
    || !validTime(plan.capacity.updatedAt) || plan.capacity.updatedAt > plan.asOf
    || !plan.capacity.bays.every(bay => bay?.bayId && validTime(bay.availableAt))
    || !plan.jobs.every(job => job?.assetId && (job.departureAt === null || validTime(job.departureAt)))) return null;
  const index = plans.findIndex(item => item === plan || (plan.id != null && item.id === plan.id));
  const history = (index < 0 ? plans : plans.slice(0, index)).filter(item => item.asOf < plan.asOf);
  const starts = [];
  const durationMs = plan.checkDurationMs;
  for (const job of plan.jobs) {
    const inspection = inspections.find(row => row.info?.assetId === job.assetId);
    // A known qualifying timestamp is the lower bound. Older stored runs may only
    // prove the inspection was already qualified at an earlier forecast checkpoint.
    const qualifiedAt = inspection?.first?.qualifiedAt ?? history.find(item =>
      item.jobs.some(prior => prior.assetId === job.assetId))?.asOf;
    if (!validTime(qualifiedAt)) continue;
    for (const bay of plan.capacity.bays) {
      const earliestAt = Math.max(qualifiedAt, knownBaySince(bay, plan.capacity, history), plan.asOf - durationMs + 1);
      const latestAt = Math.min(plan.asOf - 1, MAX_TIMESTAMP - durationMs);
      if (earliestAt > latestAt) continue;
      const prior = history.toReversed().flatMap(item => item.recommended?.slots ?? []).find(slot =>
        slot.assetId === job.assetId && slot.bayId === bay.bayId && slot.startAt >= earliestAt && slot.startAt <= latestAt);
      starts.push({ assetId: job.assetId, bayId: bay.bayId, earliestAt, latestAt, suggestedAt: prior?.startAt ?? earliestAt });
    }
  }
  return { asOf: plan.asOf, durationMs, jobs: plan.jobs, bays: plan.capacity.bays, starts };
}

function schedule(context, started, extraAt) {
  const { asOf, bays, jobs, durationMs } = context;
  const finishAt = started && started.startAt + durationMs;
  const available = bays.map(bay => started?.bayId === bay.bayId ? { ...bay, availableAt: finishAt } : bay);
  // Recorded IDs use only word characters, dots and hyphens. The display label
  // below is distinct, and appending the bay gives recorded bays priority on ties.
  if (extraAt != null) available.push({ bayId: 'Additional bay', availableAt: extraAt });
  const result = allocateWaiting(asOf, available, jobs.filter(job => job.assetId !== started?.assetId), durationMs);
  if (started) {
    const { departureAt } = jobs.find(job => job.assetId === started.assetId);
    const lateMs = departureAt == null ? null : Math.max(0, finishAt - departureAt);
    result.slots.unshift({ ...started, finishAt, lateMs });
    if (lateMs > 0) result.lateCount++;
  }
  return result;
}

const fits = forecast => forecast.lateCount === 0 && forecast.unscheduled.length === 0;

export function evaluateStaffing(context, { started = null, extraAt = null } = {}) {
  if (!context) return { status: 'unavailable' };
  const { asOf, jobs, bays, starts } = context;
  if (started && (!validTime(started.startAt) || !starts.some(option => option.assetId === started.assetId
    && option.bayId === started.bayId && option.earliestAt <= started.startAt && started.startAt <= option.latestAt))) {
    return { status: 'invalid-start' };
  }
  if (extraAt !== null && (!validTime(extraAt) || extraAt < asOf || bays.length >= 2)) return { status: 'invalid-eta' };
  const baseline = schedule(context, started, null);
  const scenario = extraAt === null ? baseline : schedule(context, started, extraAt);
  let status;
  let deadlineAt = null;
  if (!jobs.length) status = 'empty';
  else if (jobs.some(job => job.departureAt == null)) status = 'unknown';
  else if (bays.length === 2) status = 'two-bays';
  else if (fits(baseline)) status = 'no-extra-needed';
  else if (!fits(schedule(context, started, asOf))) status = 'cannot-recover';
  else {
    // With fixed-duration checks in a fixed departure order, delaying a bay
    // cannot advance any finish. Search integer source milliseconds inclusively.
    let low = asOf;
    let high = jobs.reduce((latest, job) => Math.max(latest, job.departureAt), asOf);
    while (high > low) {
      const middle = low + Math.ceil((high - low) / 2);
      if (fits(schedule(context, started, middle))) low = middle;
      else high = middle - 1;
    }
    deadlineAt = low;
    status = 'deadline';
  }
  return { status, baseline, scenario, deadlineAt };
}

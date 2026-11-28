const CHECK_DURATION_MS = 150_000;
const MAX_TIMESTAMP = 8_640_000_000_000_000;
const bayIdValid = value => typeof value === 'string' && /^[\w.-]{1,80}$/.test(value);
const timeValid = value => Number.isSafeInteger(value) && value >= 0 && value <= MAX_TIMESTAMP;
const byId = (left, right) => left < right ? -1 : left > right ? 1 : 0;

export function readBayCapacity({ revision, at, bays }, raw) {
  if (!Number.isSafeInteger(revision) || revision < 1 || !Array.isArray(bays) || bays.length > 2
    || !bays.every(bay => bay && bayIdValid(bay.bayId) && timeValid(bay.availableAt))
    || new Set(bays.map(bay => bay.bayId)).size !== bays.length) return null;
  return {
    revision, updatedAt: at, raw,
    bays: bays.map(({ bayId, availableAt }) => ({ bayId, availableAt })).sort((a, b) => byId(a.bayId, b.bayId)),
  };
}

function allocate(asOf, bays, jobs, dueForOrdering) {
  const free = bays.map(({ bayId, availableAt }) => ({ bayId, startAt: Math.max(asOf, availableAt) }));
  const order = [...jobs].sort((a, b) =>
    (dueForOrdering(a) ?? Number.MAX_SAFE_INTEGER) - (dueForOrdering(b) ?? Number.MAX_SAFE_INTEGER)
    || byId(a.assetId, b.assetId));
  const slots = [];
  const unscheduled = [];
  for (const job of order) {
    const bay = free.reduce((best, candidate) => candidate.startAt < (best?.startAt ?? Infinity) ? candidate : best, null);
    if (job.departureAt === null || !bay || bay.startAt > MAX_TIMESTAMP - CHECK_DURATION_MS) {
      unscheduled.push(job.assetId);
      continue;
    }
    const { bayId, startAt } = bay;
    const finishAt = startAt + CHECK_DURATION_MS;
    slots.push({ assetId: job.assetId, bayId, startAt, finishAt, lateMs: Math.max(0, finishAt - job.departureAt) });
    bay.startAt = finishAt;
  }
  return { slots, unscheduled: unscheduled.sort(byId), lateCount: slots.filter(slot => slot.lateMs > 0).length };
}

function sameLayout(left, right) {
  return left.unscheduled.length === right.unscheduled.length
    && left.unscheduled.every((assetId, index) => assetId === right.unscheduled[index])
    && left.slots.length === right.slots.length
    && left.slots.every((slot, index) => {
      const other = right.slots[index];
      return slot.assetId === other.assetId && slot.bayId === other.bayId && (slot.lateMs > 0) === (other.lateMs > 0);
    });
}

export function buildBayPlan({ asOf, capacity, assets, previousPlan }) {
  if (!capacity) return undefined;
  const qualified = [...assets.values()].filter(asset => asset.first);
  if (!qualified.length || qualified.some(asset => asset.scheduleRevision?.revisedAt > asOf)) return undefined;
  const jobs = qualified.map(({ info, first, scheduleRevision, initialDepartureAt }) => ({
    assetId: info.assetId, departureAt: info.departureAt,
    previousDepartureAt: scheduleRevision ? initialDepartureAt : null,
    qualifiedRaw: first.qualifiedRaw, scheduleRaw: scheduleRevision?.raw ?? null,
  })).sort((a, b) => byId(a.assetId, b.assetId));
  let trigger = 'clock';
  if (!previousPlan || jobs.length !== previousPlan.jobs.length
    || jobs.some((job, index) => job.assetId !== previousPlan.jobs[index].assetId)) {
    trigger = 'inspection';
  } else if (capacity.revision !== previousPlan.capacity.revision) {
    trigger = 'capacity';
  } else if (jobs.some((job, index) => job.scheduleRaw?.offset !== previousPlan.jobs[index].scheduleRaw?.offset)) {
    trigger = 'departure';
  }
  const recommended = allocate(asOf, capacity.bays, jobs, job => job.departureAt);
  const originalOrder = allocate(asOf, capacity.bays, jobs,
    job => job.scheduleRaw ? job.previousDepartureAt : job.departureAt);
  if (trigger === 'clock'
    && sameLayout(recommended, previousPlan.recommended) && sameLayout(originalOrder, previousPlan.originalOrder)) return undefined;
  return { asOf, checkDurationMs: CHECK_DURATION_MS, trigger, capacity, jobs, recommended, originalOrder };
}

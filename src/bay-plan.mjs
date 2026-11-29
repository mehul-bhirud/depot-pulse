import { allocateWaiting } from '../public/staffing-model.js';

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
  const recommended = allocateWaiting(asOf, capacity.bays, jobs, CHECK_DURATION_MS);
  const originalOrder = allocateWaiting(asOf, capacity.bays, jobs, CHECK_DURATION_MS,
    job => job.scheduleRaw ? job.previousDepartureAt : job.departureAt);
  if (trigger === 'clock'
    && sameLayout(recommended, previousPlan.recommended) && sameLayout(originalOrder, previousPlan.originalOrder)) return undefined;
  return { asOf, checkDurationMs: CHECK_DURATION_MS, trigger, capacity, jobs, recommended, originalOrder };
}

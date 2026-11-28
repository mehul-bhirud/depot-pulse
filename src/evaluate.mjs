import { scenario } from './scenario.mjs';
import { createTransform } from './transform.mjs';

const startAt = Date.UTC(2026, 10, 28, 2, 30);
const cutoff = startAt + 130_000;
const fixtures = [
  { name: 'Inbound handover', variant: 'handover', actionable: ['C11', 'A17'] },
  { name: 'Identical telemetry, different inspection findings', variant: 'handover', actionable: ['A17'] },
  { name: 'Steady fleet', variant: 'steady', actionable: [] },
  { name: 'Decline with temperature unavailable', variant: 'handover', omitTemperature: true, actionable: ['C11'] },
  { name: 'Switch-only truck with a physical issue', variant: 'steady', actionable: ['D09'] },
];

const results = [];
for (const [index, fixture] of fixtures.entries()) {
  const detector = createTransform();
  const latest = new Map();
  const codes = new Set();
  let roster = [];
  const raw = scenario({ ...fixture, runId: `evaluation-${index}`, startAt });
  for (const [offset, event] of raw.entries()) {
    if (event.at > cutoff) break;
    if (event.type === 'start') roster = event.roster;
    for (const derived of detector.process(event, { offset })) {
      if (['roster', 'coverage', 'inspection'].includes(derived.type)) latest.set(derived.assetId, derived.payload);
      if (derived.type === 'warning') codes.add(derived.assetId);
    }
  }
  const sorted = [...roster].sort((a, b) => a.departureAt - b.departureAt || a.assetId.localeCompare(b.assetId));
  const declines = sorted.filter(row => latest.get(row.assetId)?.first);
  const gated = declines.filter(row => {
    const temperatures = latest.get(row.assetId).first.bins.map(bin => bin.tempC);
    return temperatures.every(Number.isFinite) && Math.min(...temperatures) >= 80
      && Math.max(...temperatures) - Math.min(...temperatures) <= 3;
  });
  const policies = {
    'Level decline': declines,
    'Old thermal gate': gated,
    'Earliest departure': sorted.slice(0, 1),
    'Code only': sorted.filter(row => codes.has(row.assetId)),
  };
  for (const [policy, candidates] of Object.entries(policies)) {
    const candidateIds = new Set(candidates.map(row => row.assetId));
    const first = candidates[0]?.assetId ?? '';
    results.push({
      fixture: fixture.name, policy, first: first || '—', usefulFirst: first ? fixture.actionable.includes(first) : '—',
      raised: candidates.length, missed: fixture.actionable.filter(id => !candidateIds.has(id)).length,
      unnecessary: [...candidateIds].filter(id => !fixture.actionable.includes(id)).length,
      eligibleAnalog: [...latest.values()].filter(row => row.validBins === 4).length, roster: roster.length,
    });
  }
}
console.log('Developer-authored synthetic examples at 130 event-seconds. Counts are not field performance.');
console.table(results);

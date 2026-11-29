export function configuredScenario(variant = 'handover') {
  if (!['handover', 'coverage-check', 'reschedule', 'bay-conflict', 'coverage-recovery'].includes(variant)) {
    throw new Error('SCENARIO must be handover, coverage-check, reschedule, bay-conflict or coverage-recovery');
  }
  return variant;
}

export function scenario({
  runId, startAt, durationSeconds = 180, omitTemperature = false,
  variant = 'handover',
}) {
  const roster = [
    { assetId: 'C11', minutes: 7, sensor: 'analog' },
    { assetId: 'A17', minutes: 10, sensor: 'analog' },
    { assetId: 'B04', minutes: 6, sensor: 'analog' },
    { assetId: 'D09', minutes: 8, sensor: 'switch' },
    { assetId: 'E03', minutes: 9, sensor: 'analog' },
  ].map(({ assetId, minutes, sensor }) => ({
    assetId, sensor, cadenceSeconds: 2, departureAt: startAt + minutes * 60_000,
  }));
  const events = [];
  const coverageCheck = variant === 'coverage-check';
  const bayConflict = variant === 'bay-conflict';
  const coverageRecovery = variant === 'coverage-recovery';
  const push = (type, second, data = {}) => events.push({
    type, runId, at: startAt + second * 1000, seq: events.length, ...data,
  });
  push('start', 0, { roster, depot: 'Pune depot', ...(coverageRecovery ? { trackFeedRecovery: true } : {}) });
  const firstBay = { bayId: 'bay-1', availableAt: startAt };
  if (bayConflict) push('bay-capacity', 0, { revision: 1, bays: [firstBay] });
  for (let second = 0; second < durationSeconds; second++) {
    if (second % 2 === 0) {
      const bin = Math.min(3, Math.floor(second / 30));
      for (const assetId of ['C11', 'A17', 'B04', 'D09']) {
        const analog = assetId !== 'D09';
        const decline = ['C11', 'A17'].includes(assetId) && variant !== 'steady';
        const inboundEnded = ['C11', 'A17'].includes(assetId) && second >= 120;
        if (inboundEnded) continue;
        const temperature = { C11: 82 + bin * 4, A17: 88 + bin / 3, B04: 88 + bin * 4, D09: 89 };
        const level = decline ? 94.8 - bin * .36 : 95 - bin * .04;
        const steppedLevel = coverageCheck && assetId === 'A17' && second >= 60 ? level - 3 : level;
        const codeAsset = coverageCheck ? 'D09' : 'B04';
        push('reading', second, {
          assetId, rpm: 1250, observed: true,
          ...(analog ? { levelPct: Number(steppedLevel.toFixed(2)) }
            : { lowLevelSwitch: bayConflict && second >= 72 && second < 112 }),
          ...(!omitTemperature && !(coverageCheck && assetId === 'C11')
            ? { tempC: Number(temperature[assetId].toFixed(2)) } : {}),
          codes: assetId === codeAsset && second >= 160 ? ['P0217'] : [],
        });
        if (coverageCheck && assetId === 'B04' && second === 132) {
          // A source sends two values with one observation identity.
          events.push({ ...events.at(-1), levelPct: 88 });
        }
      }
      if (coverageRecovery && second >= 60) {
        push('reading', second, {
          assetId: 'E03', rpm: 1250, observed: true, levelPct: 95, codes: [],
          ...(!omitTemperature ? { tempC: 88 } : {}),
        });
      }
    }
    const pulse = second > 0 && second % 5 === 0;
    if (pulse && !bayConflict) push('clock', second);
    if ((variant === 'reschedule' || bayConflict) && (second === 145 || second === 150)) {
      push('schedule', second, {
        assetId: 'A17', revision: second === 145 ? 2 : 1,
        departureAt: startAt + (second === 145 ? 360_000 : 600_000), source: 'Simulated dispatch',
      });
    }
    if (bayConflict && second === 170) {
      push('bay-capacity', second, {
        revision: 2, bays: [firstBay, { bayId: 'bay-2', availableAt: startAt + second * 1000 }],
      });
    }
    if (pulse && bayConflict) push('clock', second);
  }
  // Give the last complete bin its ordinary settlement allowance.
  const lastClock = Math.max(durationSeconds, Math.floor(durationSeconds / 30) * 30 + 10);
  push('clock', lastClock);
  push('end', lastClock);
  return events;
}

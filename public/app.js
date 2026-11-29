import { renderYard } from './yard.js';
import { renderStaffing } from './staffing.js';

const el = id => document.getElementById(id);
const escapeHtml = value => String(value ?? '').replace(/[&<>"']/g, char => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
})[char]);
const formatter = new Intl.DateTimeFormat('en-IN', { timeZone: 'Asia/Kolkata',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
const clock = value => value == null ? '—' : formatter.format(value);
const number = value => Number(value).toLocaleString('en-IN', { maximumFractionDigits: 3 });
const age = (later, earlier, scheduled = false) => {
  if (earlier == null || later == null) return '—';
  if (scheduled && later < earlier) return 'after scheduled time';
  const seconds = Math.max(0, Math.floor((later - earlier) / 1000));
  if (seconds >= 3600) return `${Math.floor(seconds / 3600)}h ${Math.floor(seconds / 60) % 60}m ${seconds % 60}s`;
  return seconds >= 60 ? `${Math.floor(seconds / 60)}m ${seconds % 60}s` : `${seconds}s`;
};
const coverageNames = {
  switch: 'Low/normal switch only', unsupported: 'Unsupported cadence', qualified: 'Sustained decline',
  evaluated: 'No qualifying trend observed', collecting: 'Collecting running samples',
};
const findingTypes = ['Physical concern observed', 'Sensor/service explanation', 'No issue found', 'Inconclusive'];
const coverageOutcomes = ['Telematics check requested', 'Manual inspection requested', 'Unable to verify'];
const bayResponses = ['Request another staffed bay', 'Ask dispatch to review departure', 'Hand off capacity conflict'];
const bayTriggers = { inspection: 'Inspections qualified', departure: 'Departure revised', capacity: 'Staffed bays updated', clock: 'Time constraint changed' };
let selected = '';
let selectedRun = '';
let pendingTruck = '';
let pendingRun = '';
let evidenceView = 'first';
let activeBin = null;
let rosterFilter = 'all';
let selectedBayPlan = '';
let bayRun = '';
let pendingBayPlan = '';
let board;
let loadNumber = 0;
let working = false;
let viewChanging = false;
const priorMarkup = new WeakMap();

function updateHtml(id, html) {
  const container = el(id);
  if (priorMarkup.get(container) === html) return false;
  const focused = document.activeElement;
  const focusKey = container.contains(focused) && focused.dataset.focusKey;
  const scrollLeft = container.querySelector(':scope > .table-scroll')?.scrollLeft;
  container.innerHTML = html;
  priorMarkup.set(container, html);
  if (scrollLeft) {
    const viewport = container.querySelector(':scope > .table-scroll');
    if (viewport) viewport.scrollLeft = scrollLeft;
  }
  if (focusKey) {
    [...container.querySelectorAll('[data-focus-key]')].find(control => control.dataset.focusKey === focusKey)
      ?.focus({ preventScroll: true });
  }
  return true;
}

function updateText(id, value) {
  const element = el(id);
  if (element.textContent !== String(value)) element.textContent = value;
}

function feedback(message) {
  el('feedback').textContent = message;
  el('feedback').hidden = !message;
}

function table(headers, rows) {
  return `<div class="table-scroll"><table><thead><tr>${headers.map(header =>
    `<th scope="col">${escapeHtml(header)}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table></div>`;
}

function departureAxis(run, inspections) {
  const scheduled = inspections.map(row => row.info.departureAt).filter(Number.isFinite);
  if (!scheduled.length) return undefined;
  const minute = 60_000;
  const latest = Math.max(run.clockAt, ...scheduled);
  const end = Math.max(run.startAt + 10 * minute, Math.ceil(latest / minute) * minute);
  return { start: run.startAt, end, source: run.clockAt };
}

function departure(row, axis) {
  const at = row.info.departureAt;
  if (!Number.isFinite(at)) return 'Unknown';
  const { start, end, source } = axis;
  const elapsed = at <= source;
  const position = value => `${Math.max(0, Math.min(100, (value - start) / (end - start) * 100)).toFixed(2)}%`;
  const revision = row.scheduleRevision;
  return `${clock(at)}${elapsed ? '<small>Scheduled time passed · departure unconfirmed</small>'
    : `<small>In ${age(at, source)}</small>`}
    ${revision ? `<small class="revised-time">Was ${scheduledTime(revision.previousDepartureAt)}</small>` : ''}
    <span class="departure-track${elapsed ? ' is-elapsed' : ''}" aria-hidden="true"
      data-source-position="${position(source)}" data-scheduled-position="${position(at)}"></span>`;
}

function selectInspection(runId, assetId) {
  if (runId === selectedRun && assetId === selected) return;
  selectedRun = runId;
  selected = assetId;
  evidenceView = 'first';
  activeBin = null;
}

function nextInspection() {
  return board.inspections.find(row => !row.finding && !row.owner && row.info.departureAt > board.run?.clockAt);
}

function jumpTo(id) {
  const heading = el(id);
  heading.focus({ preventScroll: true });
  heading.scrollIntoView({ block: 'start',
    behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'instant' : 'smooth' });
}

function provenance(raw) {
  return raw?.topic ? `${raw.topic} / ${raw.partition} / ${raw.offset}` : 'Unavailable';
}

function offsetBounds(offsets) {
  if (!offsets.length) return '—';
  const ordered = [...offsets].sort((a, b) => a.length - b.length || a.localeCompare(b));
  return ordered.length === 1 ? escapeHtml(ordered[0]) : `${escapeHtml(ordered[0])}…${escapeHtml(ordered.at(-1))}`;
}

function wallDelay(source, received) {
  if (!Number.isFinite(source) || !Number.isFinite(received)) return 'Unavailable';
  const elapsed = received - source;
  if (elapsed < 0) return 'Clock alignment unavailable';
  if (elapsed >= 3_600_000) return `${Math.floor(elapsed / 3_600_000)}h ${Math.floor(elapsed / 60_000) % 60}m`;
  if (elapsed >= 60_000) return age(received, source);
  return elapsed < 1000 ? `${elapsed} ms` : `${(elapsed / 1000).toFixed(2)} s`;
}

function reportTimestamp(value) {
  return Number.isFinite(value) ? `${clock(value)} IST (${new Date(value).toISOString()})` : 'Unavailable';
}

function scheduledTime(value) {
  return Number.isFinite(value) ? `${clock(value)} IST` : 'unscheduled';
}

function revisionLeadTime(departureAt, revisedAt) {
  if (!Number.isFinite(departureAt) || !Number.isFinite(revisedAt)) return '';
  const label = departureAt <= revisedAt ? 'due by update' : `${age(departureAt, revisedAt)} left at update`;
  return ` · ${label}`;
}

function bayPlanSummary({ slots = [], lateCount, unscheduled }) {
  const gaps = [lateCount ? `${lateCount} projected late` : '',
    unscheduled.length ? `${unscheduled.length} unscheduled` : ''].filter(Boolean);
  return gaps.join(' · ') || (slots.length ? 'All checks fit' : 'No waiting checks');
}

function bayOrderDetail(plan, comparison, title, endAt) {
  const position = at => Math.max(0, Math.min(100, (at - plan.asOf) / (endAt - plan.asOf) * 100)).toFixed(2);
  const jobs = new Map(plan.jobs.map(job => [job.assetId, job]));
  return `<section class="bay-order"><div class="bay-order-title"><h3>${title}</h3>
    <span>${bayPlanSummary(comparison)}</span></div>
    <ol class="bay-slots">${comparison.slots.map(({ assetId, bayId, startAt, finishAt, lateMs }) => {
    const { departureAt } = jobs.get(assetId);
    return `<li class="bay-slot${lateMs ? ' bay-slot-late' : ''}">
      <div class="bay-slot-head"><strong>${escapeHtml(assetId)}</strong>
        <span>${escapeHtml(bayId)} · ${clock(startAt)}–${clock(finishAt)}</span>
        <strong>${lateMs ? `${age(lateMs, 0)} late` : 'Fits'}</strong></div>
      <div class="bay-track" aria-hidden="true" data-start="${position(startAt)}" data-end="${position(finishAt)}"
        data-departure="${position(departureAt)}"><span></span></div>
      <div class="bay-departure">Scheduled departure ${clock(departureAt)} IST</div></li>`;
  }).join('')}</ol>
    ${comparison.unscheduled.length ? `<p class="bay-unscheduled">${comparison.unscheduled.map(id =>
    `${escapeHtml(id)} · ${jobs.get(id).departureAt == null ? 'departure unknown' : 'no staffed slot'}`).join(' / ')}</p>` : ''}</section>`;
}

function renderBayForecast(run, plans = []) {
  const panel = el('bay-forecast');
  panel.hidden = !plans.length;
  if (bayRun !== (run?.id ?? '')) {
    bayRun = run?.id ?? '';
    selectedBayPlan = '';
  }
  if (!plans.length) {
    renderStaffing(el('staffing'), { run, plan: null, plans, inspections: board.inspections });
    return;
  }
  if (pendingBayPlan) {
    selectedBayPlan = plans.some(plan => plan.id === pendingBayPlan) ? pendingBayPlan : '';
    pendingBayPlan = '';
  }
  const latest = plans.at(-1);
  const plan = plans.find(item => item.id === selectedBayPlan) ?? latest;
  renderStaffing(el('staffing'), { run, plan, plans, inspections: board.inspections });
  const { asOf, capacity, recommended, originalOrder, response } = plan;
  updateText('bay-status', bayPlanSummary(recommended));
  el('bay-status').classList.toggle('bay-at-risk', Boolean(recommended.lateCount || recommended.unscheduled.length));
  updateHtml('bay-checkpoints', `<button class="bay-live" type="button" data-bay-plan="" data-focus-key="bay-follow"
    aria-pressed="${!selectedBayPlan}">Follow latest</button>${plans.map(item =>
    `<button type="button" data-bay-plan="${escapeHtml(item.id)}" data-focus-key="bay-${escapeHtml(item.id)}"
      aria-pressed="${selectedBayPlan === item.id}"><time>+${age(item.asOf, run.startAt)}</time>
      <span>${escapeHtml(bayTriggers[item.trigger])}</span><small>${bayPlanSummary(item.recommended)}</small></button>`).join('')}`);
  const previousSlot = new Map(originalOrder.slots.map(slot => [slot.assetId, slot.lateMs]));
  const compare = recommended.slots.some(slot => slot.lateMs !== previousSlot.get(slot.assetId));
  const endAt = Math.max(asOf + 1, ...plan.jobs.map(job => job.departureAt ?? asOf),
    ...recommended.slots.map(slot => slot.finishAt), ...originalOrder.slots.map(slot => slot.finishAt));
  const content = el('bay-content');
  const draft = content.querySelector('[data-bay-response]');
  const draftValues = draft?.dataset.bayResponse === plan.id ? new FormData(draft) : null;
  const traceOpen = content.querySelector('details')?.open && content.dataset.checkpoint === plan.id;
  const canRespond = recommended.lateCount || recommended.unscheduled.some(id =>
    plan.jobs.find(job => job.assetId === id).departureAt != null);
  const changed = updateHtml('bay-content', `<div class="bay-brief">
    <div><strong>${selectedBayPlan ? 'Replay checkpoint' : 'Latest forecast'} · +${age(asOf, run.startAt)}</strong>
    <small>${capacity.bays.length} staffed ${capacity.bays.length === 1 ? 'bay' : 'bays'} · ${age(plan.checkDurationMs, 0)} per simulated check · assumes work has not started</small></div>
    <p><i aria-hidden="true"></i> Scheduled departure</p></div>
    <div class="bay-orders${compare ? ' bay-comparison' : ''}">
      ${bayOrderDetail(plan, recommended, 'Current departure order', endAt)}
      ${compare ? bayOrderDetail(plan, originalOrder, 'Original departure order · same conditions', endAt) : ''}</div>
    ${response ? `<div class="bay-response"><strong>${escapeHtml(response.action)}</strong>
      <span>${escapeHtml(response.actor)} · ${clock(response.recordedAt)} IST</span>
      <p>${escapeHtml(response.reason)}</p></div>` : canRespond ? `<form class="bay-response"
      data-bay-response="${escapeHtml(plan.id)}">
        <label>Coordinator response <select name="decision" required data-focus-key="bay-decision">
          <option value="">Select an action</option>${bayResponses.map(action => `<option>${action}</option>`).join('')}</select></label>
        <label class="bay-reason">Reason <input name="reason" required maxlength="240" data-focus-key="bay-reason"></label>
        <button type="submit" data-focus-key="bay-save">Record response</button></form>` : ''}
    <details class="provenance bay-receipts"><summary>Forecast records</summary><dl>
      <dt>Staffed bay update · revision ${capacity.revision}</dt><dd>${escapeHtml(provenance(capacity.raw))}</dd>
      <dt>Source clock</dt><dd>${escapeHtml(provenance(plan.raw))}</dd>
      <dt>Derived forecast</dt><dd>${escapeHtml(provenance(plan.output))}</dd>
      ${plan.jobs.filter(job => job.scheduleRaw).map(job => `<dt>${escapeHtml(job.assetId)} dispatch revision</dt>
        <dd>${escapeHtml(provenance(job.scheduleRaw))}</dd>`).join('')}</dl></details>`);
  if (!changed) return;
  content.dataset.checkpoint = plan.id;
  if (draftValues) {
    const form = content.querySelector('[data-bay-response]');
    if (form) {
      form.elements.decision.value = draftValues.get('decision');
      form.elements.reason.value = draftValues.get('reason');
    }
  }
  if (traceOpen) content.querySelector('details').open = true;
  for (const track of content.querySelectorAll('.bay-track')) {
    track.style.setProperty('--bay-start', `${track.dataset.start}%`);
    track.style.setProperty('--bay-end', `${track.dataset.end}%`);
    track.style.setProperty('--bay-departure', `${track.dataset.departure}%`);
  }
}

function downloadHandoff() {
  if (!board?.run) return;
  const { run, inspections, warnings, roster } = board;
  // Keep names as single lines because the report may be handed to another person.
  const line = value => String(value ?? '').replace(/[\r\n\t]/g, ' ');
  const inspectionLines = inspections.flatMap(item => {
    const { first, scheduleRevision: revision } = item;
    return [
      `- ${item.info.assetId} · departure ${reportTimestamp(item.info.departureAt)} · latest decline ${number(item.latest.declinePct)} pp · reading ${reportTimestamp(item.latest.lastAt)} · ${item.owner ? `owner ${line(item.owner)}` : 'unassigned'}${item.finding ? ` · ${line(item.finding)} recorded by ${line(item.findingBy)} at ${reportTimestamp(item.foundAt)}` : ''}`,
      `  First qualifying window · ${reportTimestamp(first.qualifiedAt)} · decline ${number(first.declinePct)} pp · rule ${line(item.ruleVersion)}`,
      ...first.bins.map(bin => `  ${reportTimestamp(bin.startAt)} · median ${number(bin.levelPct)}% · ${number(bin.count)} samples · offsets ${offsetBounds(bin.offsets)}`),
      `  Inspection receipt · raw ${line(provenance(first.qualifiedRaw))} · derived ${line(provenance(first.output))} · received ${reportTimestamp(first.receivedAt)}`,
      ...(revision ? [
        `  Departure updated · ${scheduledTime(revision.previousDepartureAt)} → ${scheduledTime(revision.departureAt)} · ${line(revision.source)} at ${reportTimestamp(revision.revisedAt)}`,
        `  Revision receipt · raw ${line(provenance(revision.raw))} · derived ${line(provenance(revision.output))} · received ${reportTimestamp(revision.receivedAt)}`,
      ] : []),
    ];
  });
  const followupLines = roster.filter(item => item.coverageFollowup).flatMap(item => {
    const { owner, claimedAt, outcome, completedAt, completedBy, evidence } = item.coverageFollowup;
    return [
      `- ${item.info.assetId} · ${line(owner)} claimed ${reportTimestamp(claimedAt)} · ${outcome ? `${line(outcome)} by ${line(completedBy)} at ${reportTimestamp(completedAt)}` : 'open'}`,
      `  No vehicle data at ${reportTimestamp(evidence.sourceClockAt)} source time · raw ${line(provenance(evidence.raw))} · derived ${line(provenance(evidence.output))}`,
    ];
  });
  const forecastLines = (board.bayPlans ?? []).flatMap(plan => [
    `- ${reportTimestamp(plan.asOf)} · ${line(bayTriggers[plan.trigger])} · ${bayPlanSummary(plan.recommended)}`,
    `  ${plan.capacity.bays.length} staffed bays · ${age(plan.checkDurationMs, 0)} per simulated check`,
    ...[plan.recommended, plan.originalOrder].map((order, index) =>
      `  ${index ? 'Original' : 'Current'} departure order · ${order.slots.map(slot =>
        `${line(slot.assetId)} ${clock(slot.finishAt)} IST (${slot.lateMs ? `${age(slot.lateMs, 0)} late` : 'fits'})`).join(', ')} · ${bayPlanSummary(order)}`),
    `  Capacity raw ${line(provenance(plan.capacity.raw))} · clock raw ${line(provenance(plan.raw))} · derived ${line(provenance(plan.output))}`,
    ...(plan.response ? [`  ${line(plan.response.action)} · ${line(plan.response.actor)} at ${reportTimestamp(plan.response.recordedAt)} · ${line(plan.response.reason)}`] : []),
  ]);
  const recoveryLines = roster.filter(item => item.feedRecovery).map(({ info, feedRecovery }) =>
    `- ${info.assetId} · First fresh reading ${reportTimestamp(feedRecovery.firstAt)} · confirmed ${reportTimestamp(feedRecovery.confirmedAt)} · first raw ${line(provenance(feedRecovery.firstRaw))} · confirmation raw ${line(provenance(feedRecovery.confirmedRaw))}`);
  const sections = [
    'Cooling inspection handoff · Simulated', `${line(run.depot)} · Run ${line(run.id)}`,
    `Source clock ${reportTimestamp(run.clockAt)} · ${line(run.state)}`, '',
    'Reported overtemperature',
    ...(warnings.length ? warnings.map(item => `- ${item.assetId} · ${item.code} · first ${reportTimestamp(item.firstAt)} · latest ${reportTimestamp(item.lastAt)} · ${item.acknowledgedBy ? `acknowledged by ${line(item.acknowledgedBy)}` : 'awaiting acknowledgment'} · ${provenance(item.firstRaw)}`) : ['- No code received']),
    ...((board.switchEpisodes ?? []).length ? ['', 'Low coolant switch handoffs',
      ...board.switchEpisodes.flatMap(item => [
        `- ${line(item.assetId)} · low reported ${reportTimestamp(item.firstAt)} · ${item.normalAt == null ? 'awaiting normal reading' : 'normal reported ' + reportTimestamp(item.normalAt)} · ${item.acknowledgedBy ? 'acknowledged by ' + line(item.acknowledgedBy) : 'awaiting acknowledgment'}`,
        `  Low · raw ${line(provenance(item.firstRaw))} · derived ${line(provenance(item.firstOutput))}`,
        ...(item.normalAt == null ? [] : [`  Normal · raw ${line(provenance(item.normalRaw))} · derived ${line(provenance(item.normalOutput))}`]),
      ])] : []),
    '', 'Inspection cases',
    ...(inspectionLines.length ? inspectionLines : ['- No inspection cases']),
    '', 'Roster coverage',
    ...roster.map(item => `- ${item.info.assetId} · ${coverageNames[item.level]} · feed ${item.feed} · last observed ${reportTimestamp(item.lastAt)}`),
    ...(followupLines.length ? ['', 'Coverage follow-ups', ...followupLines] : []),
    ...(recoveryLines.length ? ['', 'Telemetry recovery evidence', ...recoveryLines] : []),
    ...(forecastLines.length ? ['', 'Simulated inspection bay forecasts', ...forecastLines] : []),
    ...(run.quality?.total ? ['', 'Flagged source records', ...Object.entries(run.quality.byReason)
    .map(([reason, count]) => `- ${line(reason)} · ${count}`)] : []),
    '', 'Continue the fleet’s routine pre-trip procedures.',
  ];
  const url = URL.createObjectURL(new Blob([sections.join('\n') + '\n'], { type: 'text/plain;charset=utf-8' }));
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = `cooling-handoff-${run.id}.txt`;
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(url), 2000);
  feedback('Shift handoff downloaded.');
}

function linkBoard() {
  if (!board?.run) return;
  const url = new URL(location.href);
  url.searchParams.set('run', board.run.id);
  if (selected) url.searchParams.set('truck', selected);
  else url.searchParams.delete('truck');
  if (selectedBayPlan) url.searchParams.set('plan', selectedBayPlan);
  else url.searchParams.delete('plan');
  url.hash = '';
  if (!navigator.clipboard) return feedback(url.href);
  navigator.clipboard.writeText(url.href).then(
    () => feedback('Run link copied. Anyone opening it still needs board access.'),
    () => feedback(url.href),
  );
}

function drawEvidence(canvas, bins, binStart) {
  const context = canvas.getContext('2d');
  const width = canvas.clientWidth;
  if (!context || width < 100 || !bins.length) return;
  const height = canvas.clientHeight;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  context.scale(ratio, ratio);
  const left = 51;
  const right = width - 13;
  const top = 15;
  const bottom = height - 12;
  const values = bins.map(bin => bin.levelPct);
  const min = Math.max(0, Math.floor((Math.min(...values) - 0.1) * 2) / 2);
  const max = Math.min(100, Math.ceil((Math.max(...values) + 0.1) * 2) / 2);
  const x = index => left + (right - left) * (index + .5) / bins.length;
  const y = value => bottom - (bottom - top) * (value - min) / (max - min);
  context.font = '11px system-ui, sans-serif';
  context.lineWidth = 1;
  context.strokeStyle = '#b7c8be';
  context.fillStyle = '#405952';
  context.textAlign = 'right';
  for (const level of [max, (min + max) / 2, min]) {
    const heightAtLevel = y(level);
    context.beginPath();
    context.moveTo(left, heightAtLevel);
    context.lineTo(right, heightAtLevel);
    context.stroke();
    context.fillText(`${number(level)}%`, left - 7, heightAtLevel + 4);
  }
  const active = bins.findIndex(bin => bin.startAt === binStart);
  if (active !== -1) {
    context.beginPath();
    context.moveTo(x(active), top);
    context.lineTo(x(active), bottom);
    context.strokeStyle = '#7caaa4';
    context.setLineDash([3, 4]);
    context.stroke();
    context.setLineDash([]);
  }
  context.beginPath();
  values.forEach((value, index) => index === 0 ? context.moveTo(x(index), y(value)) : context.lineTo(x(index), y(value)));
  context.lineWidth = 2.5;
  context.strokeStyle = '#0a6e69';
  context.stroke();
  context.fillStyle = '#0a6e69';
  values.forEach((value, index) => {
    context.beginPath();
    context.arc(x(index), y(value), 4.5, 0, 2 * Math.PI);
    context.fill();
  });
  if (active !== -1) {
    context.beginPath();
    context.arc(x(active), y(values[active]), 7, 0, 2 * Math.PI);
    context.fillStyle = '#fff';
    context.fill();
    context.lineWidth = 2.5;
    context.stroke();
    context.beginPath();
    context.arc(x(active), y(values[active]), 2.5, 0, 2 * Math.PI);
    context.fillStyle = '#0a6e69';
    context.fill();
  }
}

let chart;
const chartObserver = new ResizeObserver(() => {
  if (chart?.canvas.isConnected) drawEvidence(chart.canvas, chart.bins, activeBin);
});

function render() {
  const { run, runs, warnings, inspections, roster } = board;
  renderBayForecast(run, board.bayPlans);
  const filter = el('run-select');
  const choose = filter.value;
  updateHtml('run-select', '<option value="">Latest</option>' + runs.map(item =>
    `<option value="${escapeHtml(item.id)}">${clock(item.start_at)} · ${escapeHtml(item.id.slice(0, 14))}</option>`).join(''));
  filter.value = pendingRun && runs.some(item => item.id === pendingRun) ? pendingRun : choose;
  pendingRun = '';
  updateText('depot', run?.depot ?? 'Fleet depot');
  const status = run ? { live: 'Live', finished: 'Finished', interrupted: 'Interrupted',
    'delivery unconfirmed': 'Delivery unconfirmed' }[run.state] : 'Awaiting input';
  updateText('status', run?.id.startsWith('local-') ? `Local trial · ${status}` : status);
  el('status').dataset.state = run?.state ?? '';
  updateText('source-clock', run ? `${clock(run.clockAt)} IST` : '—');
  updateText('source-elapsed', age(run?.clockAt, run?.startAt));
  updateText('run-meta', !run ? 'Awaiting a simulation run'
    : run.id.length > 24 ? `${run.id.slice(0, 12)}…${run.id.slice(-8)}` : run.id);
  el('run-meta').title = run?.id ?? '';
  const pendingWarnings = warnings.filter(item => item.acknowledgedAt == null).length;
  const episodes = board.switchEpisodes ?? [];
  const pendingSwitches = episodes.filter(item => item.acknowledgedAt == null).length;
  const open = inspections.filter(item => !item.finding);
  const current = roster.filter(item => item.feed === 'current').length;
  const next = nextInspection();
  el('summary').hidden = !run;
  el('next-card').hidden = !run;
  el('export').hidden = !run;
  el('delivery-panel').hidden = !run;
  updateText('next-value', next?.info.assetId ?? '—');
  updateText('next-note', next
    ? `Departs ${clock(next.info.departureAt)} IST · ${age(next.info.departureAt, run.clockAt)} remaining`
    : 'No unassigned upcoming case');
  updateText('next-cta-label', next ? 'Open evidence' : 'Review queue');
  el('next-change').hidden = !next?.scheduleRevision;
  updateText('next-change', next?.scheduleRevision
    ? `Departure updated · was ${scheduledTime(next.scheduleRevision.previousDepartureAt)}` : '');
  updateText('inspections-value', open.length);
  updateText('inspections-note', `${open.filter(item => item.owner).length} assigned`);
  updateText('warnings-value', pendingWarnings + pendingSwitches);
  updateText('warnings-note', episodes.length
    ? `${pendingWarnings} overtemperature · ${pendingSwitches} low switch`
    : `${warnings.length - pendingWarnings} acknowledged`);
  updateText('feeds-value', `${current}/${roster.length}`);
  updateText('feeds-note', `${roster.filter(item => item.feed === 'silent').length} silent · ${roster.filter(item => item.feed === 'stale').length} stale`);
  el('warnings-card').classList.toggle('urgent', pendingWarnings + pendingSwitches > 0);
  const warningTarget = pendingSwitches && !pendingWarnings ? 'switch-title' : 'warnings-title';
  el('warnings-card').dataset.jump = warningTarget;
  el('warnings-card').hash = warningTarget;

  const quality = run?.quality;
  const deliveryRows = run?.progress.length ? table(['Output', 'Source clock · IST', 'Received · IST', 'Topic / partition / offset'],
    run.progress.map(item => `<tr><td><strong>${item.lane === 'warning' ? 'Warnings' : 'Inspections'}</strong></td>
      <td data-label="Source clock · IST">${clock(item.clockAt)}</td><td data-label="Received · IST">${clock(item.receivedAt)}</td>
      <td data-label="Topic / partition / offset" class="offset">${escapeHtml(provenance(item.output))}</td></tr>`))
    : '<p class="empty">Awaiting delivery from both outputs.</p>';
  const qualityText = quality?.total ? `<p class="quality">${number(quality.total)} flagged source records · ${Object.entries(quality.byReason)
    .map(([reason, count]) => `${escapeHtml(reason)} ×${number(count)}`).join(' · ')}</p>` : '';
  updateHtml('delivery', deliveryRows + qualityText);
  updateText('warning-count', pendingWarnings);
  updateText('case-count', open.length);
  updateText('roster-count', roster.length);
  if (pendingTruck && inspections.some(row => row.info.assetId === pendingTruck)) {
    selectInspection(run.id, pendingTruck);
    pendingTruck = '';
  }
  if (selectedRun !== (run?.id ?? '') || !inspections.some(row => row.info.assetId === selected)) {
    selectInspection(run?.id ?? '', inspections[0]?.info.assetId ?? '');
  }
  renderYard(el('yard-view'), board, {
    selectedAsset: selected, historical: Boolean(run && run.state === 'finished'),
    onSelect(assetId) {
      if (!viewChanging && inspections.some(row => row.info.assetId === assetId)) {
        selectInspection(run.id, assetId);
        render();
      }
    },
  });
  renderSwitchHandoffs(episodes, pendingSwitches);

  updateHtml('warnings', warnings.length ? warnings.map(row =>
    `<article class="warning"><div><strong>${escapeHtml(row.assetId)}</strong> · <code>${escapeHtml(row.code)}</code>
      <small>Observed ${clock(row.firstAt)}–${clock(row.lastAt)} IST · ${age(run.clockAt, row.lastAt)} source age</small>
      <small class="offset">First raw offset ${escapeHtml(row.firstRaw?.offset ?? row.raw.offset)}${row.firstOutput
    ? ` · First derived offset ${escapeHtml(row.firstOutput.offset)}` : ''}
        · Kafka to board ${wallDelay(row.firstRaw?.kafkaTimestamp, row.firstReceivedAt)}</small></div>
      ${row.acknowledgedBy ? `<span class="chip">Acknowledged by ${escapeHtml(row.acknowledgedBy)}</span>`
    : `<button type="button" data-action="acknowledge" data-asset="${escapeHtml(row.assetId)}"
        data-focus-key="${escapeHtml(run.id)}/${escapeHtml(row.assetId)}">Acknowledge</button>`}</article>`).join('')
    : '<p class="empty">No overtemperature code received in this run.</p>');

  const axis = departureAxis(run, inspections);
  const axisHeading = axis ? `<div class="departure-axis">
    <span class="departure-range">${clock(axis.start)}–${clock(axis.end)} IST</span>
    <span class="departure-legend"><span class="legend-source">Source clock</span>
      <span class="legend-scheduled">Scheduled departure</span></span></div>` : '';
  const queueChanged = updateHtml('inspections', inspections.length
    ? axisHeading + table(['Truck', 'Departure · IST', 'Indicated decline', 'Status'],
    inspections.map(row => `<tr class="${selected === row.info.assetId ? 'selected' : ''}">
      <td><button type="button" class="vehicle" data-select="${escapeHtml(row.info.assetId)}"
        data-focus-key="${escapeHtml(run.id)}/${escapeHtml(row.info.assetId)}"
        aria-pressed="${selected === row.info.assetId}">${escapeHtml(row.info.assetId)}</button></td>
      <td class="departure-cell">${departure(row, axis)}</td><td>${number(row.latest.declinePct)} pp
        <small>${escapeHtml(row.latest.temperature?.label ?? 'Temperature context unavailable')}</small></td>
      <td>${row.finding ? 'Finding recorded' : row.owner ? escapeHtml(row.owner) : 'Unassigned'}</td></tr>`))
    : '<p class="empty">No truck has met the sustained-decline rule.</p>');
  if (queueChanged) {
    for (const track of el('inspections').querySelectorAll('.departure-track')) {
      track.style.setProperty('--source-position', track.dataset.sourcePosition);
      track.style.setProperty('--scheduled-position', track.dataset.scheduledPosition);
    }
  }

  el('roster-filters').hidden = !roster.length;
  for (const button of el('roster-filters').querySelectorAll('[data-roster-filter]')) {
    button.setAttribute('aria-pressed', String(button.dataset.rosterFilter === rosterFilter));
  }
  const shownRoster = rosterFilter === 'gaps'
    ? roster.filter(row => row.feed === 'stale' || row.feed === 'silent') : roster;
  updateHtml('roster', shownRoster.length ? table(['Truck', 'Feed', 'Level evidence'], shownRoster.map(row =>
    `<tr><td><strong>${escapeHtml(row.info.assetId)}</strong></td>
       <td class="chip ${row.feed !== 'current' ? 'attention' : ''}">${{ silent: 'No vehicle data', stale: 'Stale', current: 'Current' }[row.feed]}
         <small>${row.lastAt == null ? 'Awaiting first reading' : `Last seen ${clock(row.lastAt)} IST`}</small>
         ${row.feedRecovery ? `<small class="feed-recovery">${row.feed === 'current' ? 'Telemetry returned' : 'Earlier recovery'} · ${clock(row.feedRecovery.confirmedAt)} IST</small>` : ''}</td>
       <td>${escapeHtml(coverageNames[row.level])}${row.switchObservation
    ? `<small>Last switch reading · ${row.switchObservation.low ? 'Low' : 'Normal'} at ${clock(row.switchObservation.at)} IST</small>` : ''}${quality?.byAsset?.[row.info.assetId] > 0
    ? `<small>${number(quality.byAsset[row.info.assetId])} flagged records</small>` : ''}${row.level === 'collecting'
    ? `<small>${row.validBins}/4 bins${row.issue ? ` · ${escapeHtml(row.issue)}` : ''}</small>` : ''}</td></tr>`))
    : `<p class="empty">${roster.length ? 'No stale or silent feeds at the source clock.' : 'Awaiting the run roster.'}</p>`);

  renderCoverageFollowups(roster, run);
  renderDetail(inspections.find(row => row.info.assetId === selected));
}

function renderSwitchHandoffs(episodes, pending) {
  el('switch-handoffs').hidden = !episodes.length;
  updateText('switch-count', pending);
  const opened = new Set([...el('switch-episodes').querySelectorAll('details[open]')].map(node => node.dataset.episode));
  const changed = updateHtml('switch-episodes', episodes.map(row => {
    const id = escapeHtml(row.episodeId);
    const normal = row.normalAt != null;
    return `<article class="warning switch-episode"><div><strong>${escapeHtml(row.assetId)}</strong> · Low level reported
      <small>Switch went low at ${clock(row.firstAt)} IST · ${normal ? 'Normal reported at ' + clock(row.normalAt) + ' IST' : 'Awaiting a normal reading'}</small>
      <details class="provenance" data-episode="${id}"><summary>Switch records</summary><dl>
        <dt>Low · raw → derived</dt><dd>${escapeHtml(provenance(row.firstRaw))} → ${escapeHtml(provenance(row.firstOutput))}</dd>
        ${normal ? `<dt>Normal · raw → derived</dt><dd>${escapeHtml(provenance(row.normalRaw))} → ${escapeHtml(provenance(row.normalOutput))}</dd>` : ''}
      </dl></details></div>
      ${row.acknowledgedAt != null ? `<span class="chip">Acknowledged by ${escapeHtml(row.acknowledgedBy)}</span>`
        : `<button type="button" data-action="acknowledge-switch" data-asset="${escapeHtml(row.assetId)}" data-episode="${id}" data-focus-key="switch-${id}">Acknowledge switch</button>`}</article>`;
  }).join(''));
  if (changed) for (const node of el('switch-episodes').querySelectorAll('details')) node.open = opened.has(node.dataset.episode);
}

function renderCoverageFollowups(roster, run) {
  const rows = roster.filter(row => row.coverageFollowupEligible || row.coverageFollowup);
  el('coverage-followup-panel').hidden = !rows.length;
  const list = el('coverage-followups');
  const drafts = new Map([...list.querySelectorAll('select')].map(control => [control.dataset.focusKey, control.value]));
  const actor = el('actor').value.trim();
  const html = rows.map(row => {
    const asset = escapeHtml(row.info.assetId);
    const key = `${escapeHtml(run.id)}/${asset}/coverage`;
    const followup = row.coverageFollowup;
    const recoveryCurrent = row.feed === 'current' && row.feedRecovery;
    const outcomes = recoveryCurrent ? [...coverageOutcomes, 'Telemetry return verified'] : coverageOutcomes;
    const label = followup?.outcome
      ? `${escapeHtml(followup.outcome)} · ${escapeHtml(followup.completedBy)}`
      : followup ? `Assigned to ${escapeHtml(followup.owner)}` : 'No vehicle data after the first 30 seconds';
    const action = !followup
      ? `<button type="button" data-action="claim-coverage" data-asset="${asset}" data-focus-key="${key}/claim">Claim follow-up</button>`
      : !followup.outcome && actor === followup.owner
        ? `<form data-coverage-followup data-asset="${asset}">
          <label>Outcome <select name="outcome" data-focus-key="${key}/outcome" required><option value="">Select an outcome</option>
          ${outcomes.map(outcome => `<option>${outcome}</option>`).join('')}</select></label>
          <button type="submit" data-focus-key="${key}/finish">Close follow-up</button></form>` : '';
    return `<article class="coverage-followup"><div><strong>${asset}</strong>
      <small>${label}</small>${followup ? `<small>No vehicle data at ${clock(followup.evidence.sourceClockAt)} IST source time</small>` : ''}
      ${row.feedRecovery && !followup?.outcome ? `<small class="feed-recovery">${recoveryCurrent ? 'Telemetry returned' : 'Earlier telemetry recovery'} at ${clock(row.feedRecovery.confirmedAt)} IST · coordinator review open</small>` : ''}
      </div>${action}</article>`;
  }).join('');
  if (updateHtml('coverage-followups', html)) {
    for (const control of list.querySelectorAll('select')) {
      if (drafts.has(control.dataset.focusKey)) control.value = drafts.get(control.dataset.focusKey);
    }
  }
}

function renderDetail(detail) {
  if (!detail) {
    chartObserver.disconnect();
    chart = undefined;
    updateHtml('detail', '<p class="empty">Select a qualifying truck to inspect the readings and record a finding.</p>');
    return;
  }
  const { latest, first, owner, finding, findingBy, ruleVersion } = detail;
  const hasLaterWindow = first.qualifiedRaw?.offset !== latest.qualifiedRaw?.offset;
  if (!hasLaterWindow) evidenceView = 'first';
  const shown = evidenceView === 'latest' ? latest : first;
  const previousBin = activeBin;
  if (!shown.bins.some(bin => bin.startAt === activeBin)) activeBin = null;
  const asset = escapeHtml(selected);
  updateHtml('detail', `<div class="detail-body" data-run="${escapeHtml(selectedRun)}" data-asset="${asset}">
    <div class="detail-title"><div><strong>${asset}</strong><p>Indicated decline · cause unknown</p></div>
      <span id="evidence-decline"></span></div>
    <div class="evidence-age"><span>Last qualifying reading <strong id="evidence-reading"></strong></span>
      <span>Age at departure <strong id="evidence-age"></strong></span></div>
    <section class="departure-revision" id="departure-revision" aria-label="Departure update" hidden></section>
    <div class="window-control" id="evidence-window" role="group" aria-label="Evidence window" hidden>
      <button type="button" data-evidence="first" aria-pressed="true">First qualifying</button>
      <button type="button" data-evidence="latest" aria-pressed="false">Latest qualifying</button></div>
    <div class="chart"><span>Median indicated level</span><canvas id="level-chart" aria-hidden="true"></canvas>
      <div class="chart-bins" id="chart-bins" role="group" aria-label="Select an evidence bin"></div>
      <span class="chart-selection" id="chart-selection" aria-live="polite"></span></div>
    <dl class="evidence-route" aria-label="Evidence delivery">
      <div class="evidence-stop"><dt>Raw closing offset</dt><dd id="route-raw">—</dd></div>
      <div class="evidence-stop"><dt>Derived inspection offset</dt><dd id="route-derived">—</dd></div>
      <div class="evidence-stop"><dt>Board receipt</dt><dd id="route-receipt">—</dd></div>
    </dl>
    <div id="evidence-bins"></div>
    <p class="measurement" id="evidence-temperature"></p>
    <div class="case-action" id="case-action"></div>
    <details class="provenance" id="trace"><summary>Decision trace</summary><dl id="trace-fields"></dl></details>
    </div>`);
  updateText('evidence-decline', `−${number(shown.declinePct)} pp`);
  updateText('evidence-reading', `${clock(shown.lastAt)} IST`);
  updateText('evidence-age', age(detail.info.departureAt, shown.lastAt, true));
  const revision = detail.scheduleRevision;
  el('departure-revision').hidden = !revision;
  updateHtml('departure-revision', revision ? `
    <div class="revision-heading"><strong>Departure updated</strong>
      <small>${escapeHtml(revision.source)} · ${clock(revision.revisedAt)} IST</small></div>
    <div class="revision-times"><span>Was <strong>${scheduledTime(revision.previousDepartureAt)}</strong>${revisionLeadTime(revision.previousDepartureAt, revision.revisedAt)}</span>
      <span>Now <strong>${scheduledTime(revision.departureAt)}</strong>${revisionLeadTime(revision.departureAt, revision.revisedAt)}</span></div>
    <dl class="revision-records"><dt>Raw schedule record</dt><dd>${escapeHtml(provenance(revision.raw))}</dd>
      <dt>Derived update</dt><dd>${escapeHtml(provenance(revision.output))}</dd></dl>` : '');
  updateText('route-raw', shown.qualifiedRaw?.offset ?? '—');
  updateText('route-derived', shown.output?.offset ?? '—');
  updateText('route-receipt', shown.receivedAt == null ? '—' : `${clock(shown.receivedAt)} IST`);
  el('evidence-window').hidden = !hasLaterWindow;
  for (const button of el('evidence-window').querySelectorAll('button')) {
    button.setAttribute('aria-pressed', String(evidenceView === button.dataset.evidence));
  }
  const chartBinsChanged = updateHtml('chart-bins', shown.bins.map((bin, index) =>
    `<button type="button" class="bin-point" data-bin="${escapeHtml(bin.startAt)}" data-focus-key="${escapeHtml(bin.startAt)}"
      aria-label="Bin ${index + 1}, ${clock(bin.startAt)} IST" aria-pressed="false">Bin ${index + 1}</button>`).join(''));
  const evidence = table(['Bin · IST', 'Level median', 'Samples', 'Coolant °C'], shown.bins.map(bin =>
    `<tr data-bin-row="${escapeHtml(bin.startAt)}"><td>${clock(bin.startAt)}</td>
      <td>${number(bin.levelPct)}%</td>
      <td>${number(bin.count)}</td><td>${bin.tempC === null ? '—' : number(bin.tempC)}</td></tr>`));
  const binsChanged = updateHtml('evidence-bins', evidence);
  updateText('evidence-temperature', shown.temperature
    ? `${shown.temperature.label} · coolant range ${number(shown.temperature.minC)}–${number(shown.temperature.maxC)}°C`
    : 'Temperature context unavailable');

  const actor = el('actor').value.trim();
  const ownership = finding ? `<p><strong>${escapeHtml(finding)}</strong> · ${escapeHtml(findingBy)}</p>`
    : owner ? `<p>Claimed by <strong>${escapeHtml(owner)}</strong></p>`
    : `<p><button type="button" data-action="claim" data-asset="${asset}">Claim inspection</button></p>`;
  const form = !finding && owner && owner === actor ? `<form id="finding-form" data-asset="${asset}">
    <label>Finding <select name="finding" required><option value="">Select a finding</option>${findingTypes
    .map(value => `<option>${escapeHtml(value)}</option>`).join('')}</select></label>
    <button type="submit">Record finding</button></form>` : '';
  updateHtml('case-action', ownership + form);
  updateHtml('trace-fields', `<dt>Decision event time</dt><dd>${clock(shown.qualifiedAt)} IST</dd>
      <dt>Raw closing record</dt><dd>${escapeHtml(provenance(shown.qualifiedRaw))}</dd>
      <dt>Sample offset bounds</dt><dd>${shown.bins.map(bin => offsetBounds(bin.offsets)).join(', ')}</dd>
      <dt>Derived Kafka record</dt><dd>${escapeHtml(provenance(shown.output))}</dd>
      <dt>Raw Kafka wall time</dt><dd>${shown.qualifiedRaw?.kafkaTimestamp == null ? 'Unavailable' : `${clock(shown.qualifiedRaw.kafkaTimestamp)} IST`}</dd>
      <dt>Transform wall time</dt><dd>${shown.processedAt == null ? 'Unavailable' : `${clock(shown.processedAt)} IST`}</dd>
      <dt>Derived Kafka wall time</dt><dd>${shown.output?.kafkaTimestamp == null ? 'Unavailable' : `${clock(shown.output.kafkaTimestamp)} IST`}</dd>
      <dt>Board receipt</dt><dd>${shown.receivedAt == null ? 'Unavailable' : `${clock(shown.receivedAt)} IST`}</dd>
      <dt>Kafka to board</dt><dd>${wallDelay(shown.qualifiedRaw?.kafkaTimestamp, shown.receivedAt)}</dd>
      <dt>Rule</dt><dd>${escapeHtml(ruleVersion)}</dd>`);
  const canvas = el('level-chart');
  if (chart?.canvas !== canvas) {
    chartObserver.disconnect();
    chart = { canvas, bins: shown.bins };
    chartObserver.observe(canvas);
  }
  if (binsChanged || chartBinsChanged || previousBin !== activeBin) {
    chart.bins = shown.bins;
    renderBinSelection();
  }
}

function renderBinSelection() {
  const index = chart.bins.findIndex(bin => bin.startAt === activeBin);
  for (const button of el('chart-bins').querySelectorAll('[data-bin]')) {
    button.setAttribute('aria-pressed', String(Number(button.dataset.bin) === activeBin));
  }
  for (const row of el('evidence-bins').querySelectorAll('[data-bin-row]')) {
    row.classList.toggle('is-active', Number(row.dataset.binRow) === activeBin);
  }
  const bin = chart.bins[index];
  updateText('chart-selection', bin ? `Bin ${index + 1} · ${number(bin.levelPct)}% median · ${number(bin.count)} samples` : '');
  drawEvidence(chart.canvas, chart.bins, activeBin);
}

async function refresh() {
  const attempt = ++loadNumber;
  const run = pendingRun || el('run-select').value;
  try {
    const response = await fetch(run ? `/api/board?run=${encodeURIComponent(run)}` : '/api/board', { signal: AbortSignal.timeout(4500) });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    if (attempt !== loadNumber) return;
    board = data;
    viewChanging = false;
    render();
  } catch {
    if (attempt === loadNumber) {
      el('status').textContent = 'Board connection lost';
      el('status').dataset.state = 'delivery unconfirmed';
    }
  }
}

async function act(action, assetId, result) {
  if (!board?.run || working || viewChanging) return;
  const actor = el('actor').value.trim();
  if (!actor) {
    feedback('Enter your display name to record the handoff.');
    el('actor').focus();
    return;
  }
  working = true;
  feedback('');
  try {
    const payload = { runId: board.run.id, assetId, action, actor };
    if (action === 'finding') payload.finding = result;
    if (action === 'acknowledge-switch') payload.episodeId = result;
    if (action === 'finish-coverage') payload.outcome = result;
    if (action === 'record-bay-response') {
      delete payload.assetId;
      Object.assign(payload, { planId: assetId, decision: result.get('decision'), reason: result.get('reason') });
    }
    const response = await fetch('/api/actions', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(4500),
      body: JSON.stringify(payload),
    });
    if (!response.ok) throw new Error((await response.json()).error);
    feedback({ claim: `Inspection claimed for ${assetId}.`,
      acknowledge: `Warning acknowledged for ${assetId}.`, finding: `Finding recorded for ${assetId}.`,
      'acknowledge-switch': `Low coolant switch handoff acknowledged for ${assetId}.`,
      'claim-coverage': `Coverage follow-up claimed for ${assetId}.`,
      'finish-coverage': `Coverage follow-up closed for ${assetId}.`,
      'record-bay-response': 'Response recorded against this forecast.' }[action]);
  } catch (error) {
    feedback(error.message || 'Could not record the action.');
  } finally {
    await refresh();
    working = false;
  }
}

el('actor').value = localStorage.getItem('cooling-actor') ?? '';
const query = new URLSearchParams(location.search);
pendingRun = query.get('run') ?? '';
pendingTruck = query.get('truck') ?? '';
pendingBayPlan = query.get('plan') ?? '';
el('actor').addEventListener('input', () => {
  localStorage.setItem('cooling-actor', el('actor').value);
  if (board) render();
});
el('run-select').addEventListener('change', () => {
  viewChanging = true;
  pendingTruck = '';
  pendingBayPlan = '';
  feedback('');
  refresh();
});
el('export').addEventListener('click', downloadHandoff);
el('share').addEventListener('click', linkBoard);
document.addEventListener('click', event => {
  const anchor = event.target.closest('a[data-jump]');
  if (anchor && event.button === 0 && !event.altKey && !event.ctrlKey && !event.metaKey && !event.shiftKey) {
    event.preventDefault();
    const next = anchor.id === 'next-card' && !viewChanging && board?.run && nextInspection();
    if (next) {
      selectInspection(board.run.id, next.info.assetId);
      render();
      jumpTo('detail-title');
    } else {
      jumpTo(anchor.dataset.jump);
    }
    return;
  }

  const button = event.target.closest('button');
  if (!button) return;
  if (Object.hasOwn(button.dataset, 'bayPlan') && board?.run && !viewChanging) {
    selectedBayPlan = button.dataset.bayPlan;
    renderBayForecast(board.run, board.bayPlans);
    return;
  }
  if (button.dataset.rosterFilter && board) {
    rosterFilter = button.dataset.rosterFilter;
    render();
  }
  if (button.dataset.select && board?.run && !viewChanging) {
    selectInspection(board.run.id, button.dataset.select);
    render();
    if (matchMedia('(max-width: 980px)').matches) jumpTo('detail-title');
    else el('inspections').querySelector('[data-select][aria-pressed="true"]')?.focus({ preventScroll: true });
  }
  if (button.dataset.evidence && board?.run && !viewChanging) {
    evidenceView = button.dataset.evidence;
    renderDetail(board.inspections.find(row => row.info.assetId === selected));
  }
  if (button.dataset.bin && chart && !viewChanging) {
    const startAt = Number(button.dataset.bin);
    activeBin = activeBin === startAt ? null : startAt;
    renderBinSelection();
  }
  if (button.dataset.action) act(button.dataset.action, button.dataset.asset, button.dataset.episode);
});
el('bay-content').addEventListener('focusin', event => {
  const form = event.target.closest('[data-bay-response]');
  if (form) selectedBayPlan = form.dataset.bayResponse;
});
document.addEventListener('submit', event => {
  const form = event.target;
  if (form.id === 'finding-form') {
    event.preventDefault();
    act('finding', form.dataset.asset, new FormData(form).get('finding'));
  } else if (form.hasAttribute('data-coverage-followup')) {
    event.preventDefault();
    act('finish-coverage', form.dataset.asset, new FormData(form).get('outcome'));
  } else if (form.hasAttribute('data-bay-response')) {
    event.preventDefault();
    act('record-bay-response', form.dataset.bayResponse, new FormData(form));
  }
});

async function poll() {
  await refresh();
  setTimeout(poll, 2000);
}
await poll();

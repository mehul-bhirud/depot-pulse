import { evaluateStaffing, staffingContext } from './staffing-model.js';

const views = new WeakMap();
const sourceClock = new Intl.DateTimeFormat('en-GB', {
  timeZone: 'Asia/Kolkata', hour: '2-digit', minute: '2-digit', second: '2-digit',
});

function duration(ms) {
  const minutes = Math.floor(ms / 60000);
  const seconds = ms % 60000 / 1000;
  return minutes ? `${minutes}m${seconds ? ` ${seconds}s` : ''}` : `${seconds}s`;
}

function moment(at, epoch) {
  const millis = at % 1000;
  const precise = sourceClock.format(at) + (millis ? `.${String(millis).padStart(3, '0')}` : '');
  return `+${duration(at - epoch)} · ${precise} IST`;
}

function verdict(slot, job) {
  if (job.departureAt == null) return 'Departure unknown';
  if (!slot) return 'No staffed slot';
  return slot.lateMs ? `${duration(slot.lateMs)} late` : 'Fits';
}

const labels = {
  empty: 'No qualified checks at this checkpoint',
  unknown: 'A departure time is missing',
  'two-bays': 'Two bays already recorded',
  'no-extra-needed': 'Recorded capacity covers every check',
  'cannot-recover': 'Opening a bay now is too late',
  deadline: 'Latest time to staff the additional bay',
};

function buildPanel(container, run, context) {
  container.classList.add('staffing-panel');
  container.innerHTML = `<div class="staffing-head"><h3>Staffing what-if</h3><span data-checkpoint></span></div>
    <div class="staffing-controls">
      <div><label>Work at checkpoint <select data-work></select></label>
        <label data-start-wrap>Assumed start · seconds before checkpoint
          <input data-start type="number" inputmode="decimal" step="0.001" required></label>
        <small data-start-note></small></div>
      <div data-eta-wrap><label>Additional bay · seconds after checkpoint
          <input data-eta type="number" inputmode="decimal" min="0" step="0.001" required></label>
        <small data-eta-clock></small>
        <div class="staffing-presets" data-presets><button type="button" data-cutoff>At deadline</button>
        <button type="button" data-after>1 s later</button></div></div>
    </div>
    <div class="staffing-outcome" role="status"><span data-caption></span><strong data-deadline></strong><span data-detail></span></div>
    <div data-table></div>`;
  const get = name => container.querySelector(`[data-${name}]`);
  const { asOf, bays, durationMs } = context;
  const epoch = run.startAt;
  get('checkpoint').textContent = `Checkpoint ${moment(asOf, epoch)}`;
  const work = get('work');
  work.add(new Option('Assume all checks are waiting', ''));
  for (const [index, candidate] of context.starts.entries()) {
    work.add(new Option(`Assume ${candidate.assetId} started in ${candidate.bayId}`, String(index)));
  }
  const eta = get('eta');
  // Offer the next whole source minute at least one minute after this checkpoint.
  const defaultAt = epoch + Math.ceil((asOf - epoch + 60000) / 60000) * 60000;
  eta.value = String((defaultAt - asOf) / 1000);
  get('eta-wrap').hidden = bays.length >= 2 || !context.jobs.length;
  const start = get('start');
  let deadlineAt = null;

  function setWork() {
    const candidate = work.value === '' ? null : context.starts[Number(work.value)];
    get('start-wrap').hidden = !candidate;
    if (candidate) {
      start.min = String((asOf - candidate.latestAt) / 1000);
      start.max = String((asOf - candidate.earliestAt) / 1000);
      start.value = String((asOf - candidate.suggestedAt) / 1000);
    }
    update();
  }

  function setEta(at) {
    eta.value = String((at - asOf) / 1000);
    update();
  }

  function update() {
    const candidate = work.value === '' ? null : context.starts[Number(work.value)];
    const startAt = asOf - Math.round(start.valueAsNumber * 1000);
    const started = candidate && { assetId: candidate.assetId, bayId: candidate.bayId, startAt };
    const extraAt = get('eta-wrap').hidden ? null : asOf + Math.round(eta.valueAsNumber * 1000);
    const invalidStart = candidate && !start.validity.valid;
    const invalidEta = extraAt != null && !eta.validity.valid;
    const result = evaluateStaffing(context, { started, extraAt });
    start.setAttribute('aria-invalid', String(Boolean(invalidStart || result.status === 'invalid-start')));
    eta.setAttribute('aria-invalid', String(Boolean(invalidEta || result.status === 'invalid-eta')));
    const invalid = invalidStart || invalidEta || !result.baseline;
    get('start-note').textContent = candidate
      ? `Choose ${start.min}–${start.max} s before this checkpoint. A started check holds its bay for ${duration(durationMs)}.`
      : `Each check takes ${duration(durationMs)}. Work starts are hypothetical.`;
    get('eta-clock').textContent = !get('eta-wrap').hidden && Number.isSafeInteger(extraAt) &&
      extraAt >= asOf && extraAt <= 8_640_000_000_000_000 ? moment(extraAt, epoch) : '';
    get('presets').hidden = invalid || result.deadlineAt == null;
    deadlineAt = invalid ? null : result.deadlineAt;
    get('table').replaceChildren();
    get('caption').textContent = invalid ? 'Check the assumption' : labels[result.status];
    const headline = get('deadline');
    const detail = get('detail');
    headline.textContent = '';
    detail.textContent = '';
    container.dataset.staffingOutcome = invalid ? 'invalid' : result.status;
    if (invalid) {
      detail.textContent = invalidStart || result.status === 'invalid-start'
        ? 'Enter a start inside the valid interval so the truck is qualified, the bay is available, and the check is still underway.'
        : 'Enter a valid additional bay arrival in seconds from this checkpoint.';
      return;
    }
    if (deadlineAt != null) {
      headline.textContent = moment(deadlineAt, epoch);
      detail.textContent = `${duration(deadlineAt - asOf)} from checkpoint · ${result.scenario.lateCount
        ? `${result.scenario.lateCount} late at the selected arrival` : 'All checks fit at the selected arrival'}`;
    } else {
      const explanation = {
        unknown: 'A full-roster staffing deadline needs a scheduled departure for every check.',
        'two-bays': 'Both recorded bays are included in the forecast. This depot model supports two staffed bays.',
        'no-extra-needed': 'The selected work assumption fits the departures using recorded capacity alone.',
        'cannot-recover': 'Even an additional bay at this checkpoint leaves at least one check behind its departure.',
      };
      detail.textContent = explanation[result.status] ?? '';
    }
    if (context.jobs.length) renderTable(get('table'), context.jobs, result, extraAt != null);
  }

  work.addEventListener('change', setWork);
  start.addEventListener('input', update);
  eta.addEventListener('input', update);
  get('cutoff').addEventListener('click', () => { if (deadlineAt !== null) setEta(deadlineAt); });
  get('after').addEventListener('click', () => { if (deadlineAt !== null) setEta(deadlineAt + 1000); });
  setWork();
}

function renderTable(parent, jobs, { baseline, scenario }, withExtra) {
  const table = document.createElement('table');
  table.className = 'staffing-results';
  table.setAttribute('aria-label', 'Projected inspection finishes for this staffing assumption');
  const header = table.createTHead().insertRow();
  const columns = withExtra ? ['Truck', 'Recorded capacity', 'With additional bay'] : ['Truck', 'Recorded capacity'];
  for (const column of columns) {
    const cell = document.createElement('th');
    cell.scope = 'col';
    cell.textContent = column;
    header.append(cell);
  }
  const body = table.createTBody();
  const byDeparture = [...jobs].sort((a, b) => (a.departureAt ?? Infinity) - (b.departureAt ?? Infinity));
  for (const job of byDeparture) {
    const row = body.insertRow();
    const id = document.createElement('th');
    id.scope = 'row';
    id.textContent = job.assetId;
    row.append(id);
    for (const forecast of withExtra ? [baseline, scenario] : [baseline]) {
      const slot = forecast.slots.find(item => item.assetId === job.assetId);
      const cell = row.insertCell();
      const strong = document.createElement('strong');
      strong.textContent = verdict(slot, job);
      cell.append(strong);
      if (job.departureAt != null && (!slot || slot.lateMs > 0)) cell.className = 'staffing-late';
      if (slot) {
        const time = document.createElement('small');
        time.textContent = `${slot.bayId} · ${sourceClock.format(slot.finishAt)} IST`;
        cell.append(time);
      }
    }
  }
  parent.append(table);
}

export function renderStaffing(container, { run, plan, plans = [], inspections = [] }) {
  if (!container) return;
  const context = staffingContext(plan, plans, inspections);
  container.hidden = !run || !context;
  if (container.hidden) {
    views.delete(container);
    container.replaceChildren();
    return;
  }
  const key = JSON.stringify([run.id, run.startAt, plan.id, context]);
  if (views.get(container) === key) return;
  buildPanel(container, run, context);
  views.set(container, key);
}

globalThis.DepotStaffing = { renderStaffing };

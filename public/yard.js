const instances = new WeakMap();
const clock = new Intl.DateTimeFormat('en-GB', { timeZone: 'Asia/Kolkata', hourCycle: 'h23',
  hour: '2-digit', minute: '2-digit', second: '2-digit' });
const feedLabels = { current: 'Current feed', stale: 'Stale feed', silent: 'No readings' };
const levelLabels = { qualified: 'Sustained decline', evaluated: 'No qualifying decline',
  collecting: 'Collecting samples', switch: 'Low/normal switch', unsupported: 'Unsupported cadence' };
const recordedStates = { finished: 'Finished run', interrupted: 'Interrupted run',
  'delivery unconfirmed': 'Delivery unconfirmed' };
const formatTime = at => Number.isFinite(at) ? clock.format(at) : '—';
const escape = value => String(value ?? '').replace(/[&<>"']/g, char => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
})[char]);

function truckButton(id, zone, label, selected, { feed, note, tone = '' } = {}) {
  const name = note ? `${id}, ${label}, ${note}` : `${id}, ${label}`;
  return `<button type="button" class="yard-truck ${tone}" data-yard-asset="${escape(id)}"
    data-yard-zone="${zone}" aria-pressed="${id === selected}" aria-label="${escape(name)}">
    ${feed ? `<i aria-hidden="true" class="yard-rig"><i class="yard-led ${feed}"></i></i>` : ''}<b>${escape(id)}</b>
    <span>${escape(note || label)}</span></button>`;
}

function fleetStrip(roster, selected, archived) {
  if (!roster.length) return `<p class="yard-empty">${archived ? 'No roster delivered' : 'Awaiting roster delivery'}</p>`;
  return roster.map(({ info, feed }) => `<div class="yard-stall">
    ${truckButton(info.assetId, 'roster', feedLabels[feed] || 'Feed unknown', selected,
    { feed: Object.hasOwn(feedLabels, feed) ? feed : 'unknown' })}</div>`).join('');
}

function inspectionStrip(inspections, selected) {
  const open = inspections.filter(row => !row.finding);
  return open.length ? open.map(row => truckButton(row.info.assetId, 'inspection', 'Inspection',
    selected, { note: row.owner ? 'Assigned' : 'Open' })).join('')
    : '<p class="yard-empty">No open inspections</p>';
}

function warningStrip(warnings, pendingSwitches, selected) {
  const codes = warnings.map(row => truckButton(row.assetId, 'warning', 'Warning handoff', selected,
    { note: `${row.code}${row.acknowledgedAt != null ? ' · Ack.' : ''}`, tone: 'yard-warn' }));
  const switches = [...pendingSwitches].map(([id, count]) => truckButton(id, 'switch', 'Switch handoff', selected,
    { note: count === 1 ? 'Switch handoff' : `${count} switch handoffs`, tone: 'yard-warn' }));
  return [...codes, ...switches].join('') || '<p class="yard-empty">No warning handoffs</p>';
}

function forecastStrip(plan, selected, archived) {
  if (!plan) return `<p class="yard-empty">${archived ? 'No capacity forecast recorded' : 'Awaiting capacity forecast'}</p>`;
  const bays = plan.capacity.bays.map(bay => {
    const slots = plan.recommended.slots.filter(slot => slot.bayId === bay.bayId);
    const jobs = slots.map(slot => truckButton(slot.assetId, 'bay', 'Forecast inspection', selected,
      { note: `${formatTime(slot.startAt)}${slot.lateMs ? ' · late' : ''}` })).join('');
    return `<div class="yard-bay"><div class="yard-bay-status"><strong>${escape(bay.bayId)}</strong>
      <span>Staffed</span></div><div class="yard-bay-slots">${jobs || '<span>No planned checks</span>'}</div></div>`;
  });
  if (bays.length < 2) bays.push(`<div class="yard-bay yard-bay-unstaffed"><div class="yard-bay-status">
    <strong>${bays.length ? 'Additional capacity' : 'Recorded capacity'}</strong>
    <span>${bays.length ? 'No other staffed bay' : 'No staffed bays'}</span></div></div>`);
  for (const id of plan.recommended.unscheduled) {
    bays.push(truckButton(id, 'bay', 'No forecast slot', selected, { note: 'Unscheduled' }));
  }
  return bays.join('');
}

function truckDetails(assetId, board, plan, pendingSwitches) {
  const row = board.roster.find(truck => truck.info.assetId === assetId);
  const warning = board.warnings.find(item => item.assetId === assetId);
  const switchRecorded = board.switchEpisodes.some(item => item.assetId === assetId);
  const inspection = board.inspections.find(item => item.info.assetId === assetId);
  const slot = plan?.recommended.slots.find(item => item.assetId === assetId);
  const low = row?.switchObservation;
  const evidence = low ? `${low.low ? 'Low' : 'Normal'} switch at ${formatTime(low.at)}`
    : row?.feed === 'silent' ? 'Awaiting first reading' : levelLabels[row?.level];
  const entries = [
    ['Last reading', Number.isFinite(row?.lastAt) ? `${formatTime(row.lastAt)} IST` : 'None received'],
    ['Level evidence', evidence || 'Awaiting evidence'],
    ['Departure', Number.isFinite(row?.info.departureAt) ? `${formatTime(row.info.departureAt)} IST` : 'Unknown'],
  ];
  if (warning) entries.push(['Code handoff', `${warning.code} · ${warning.acknowledgedAt != null ? 'acknowledged' : 'pending'}`]);
  if (switchRecorded) entries.push(['Switch handoffs', pendingSwitches.has(assetId)
    ? `${pendingSwitches.get(assetId)} pending` : 'Acknowledged']);
  if (slot) entries.push(['Forecast slot', `${slot.bayId} · ${formatTime(slot.startAt)} IST`]);
  if (!slot && plan?.recommended.unscheduled.includes(assetId)) entries.push(['Forecast slot', 'Unscheduled']);
  const links = [];
  if (inspection) links.push('<a href="#detail-title">Inspection evidence <b aria-hidden="true">↗</b></a>');
  if (warning) links.push('<a href="#warnings-title">Warning handoff <b aria-hidden="true">↗</b></a>');
  if (switchRecorded) links.push('<a href="#switch-title">Switch handoff <b aria-hidden="true">↗</b></a>');
  if (!links.length) links.push('<a href="#coverage-title">Roster coverage <b aria-hidden="true">↗</b></a>');
  return `<h3 class="yard-file-title">Truck detail</h3><div class="yard-ticket-title">
    <strong>${escape(assetId)}</strong><span>${escape(feedLabels[row?.feed] || 'Feed unknown')}</span></div>
    <dl>${entries.map(([key, value]) => `<div><dt>${key}</dt><dd>${escape(value)}</dd></div>`).join('')}</dl>
    <nav aria-label="Truck evidence">${links.join('')}</nav>`;
}

const shell = `<header class="yard-head">
  <div><h2>Depot operations map</h2><p data-part="caption"></p></div>
  <div class="yard-clock"><i aria-hidden="true"></i><strong data-part="mode"></strong><time data-part="clock"></time></div>
  </header><div class="yard-layout">
    <div class="yard-drawing" role="group" aria-label="Depot workstations and planned assignments">
      <section class="yard-radio" aria-label="Truck feeds"><h3>Fleet roster</h3><div class="yard-markers" data-part="fleet"></div></section>
      <div class="yard-drive" aria-hidden="true"><i></i></div>
      <div class="yard-branches">
        <section class="yard-workstation"><h3>Inspection queue</h3><div class="yard-markers" data-part="inspections"></div></section>
        <section class="yard-workstation yard-handoff"><h3>Warning handoffs</h3><div class="yard-markers" data-part="warnings"></div></section>
      </div>
      <section class="yard-apron"><h3>Bay forecast <small data-part="forecast-time"></small></h3><div class="yard-allocations" data-part="forecast"></div></section>
    </div><aside class="yard-ticket" aria-label="Selected truck" data-part="ticket"></aside>
  </div>`;

function initialize(root) {
  root.classList.add('yard-map');
  root.setAttribute('aria-label', 'Depot operations map');
  root.innerHTML = shell;
  const parts = Object.fromEntries([...root.querySelectorAll('[data-part]')].map(node => [node.dataset.part, node]));
  const state = { parts, markup: {}, lastReadings: new Map(), selected: '', lastExternal: '', runId: '', board: null, options: {} };
  root.addEventListener('click', event => {
    const button = event.target.closest('button[data-yard-asset]');
    if (!button || !root.contains(button)) return;
    state.selected = button.dataset.yardAsset;
    const selected = state.selected;
    renderYard(root, state.board, state.options);
    state.options.onSelect?.(selected);
  });
  instances.set(root, state);
  return state;
}

// Source clocks can tick without changing any marker. Preserve the actual DOM nodes and keyboard focus.
function paint(state, part, markup) {
  if (state.markup[part] === markup) return;
  state.markup[part] = markup;
  const section = state.parts[part];
  const focused = section.ownerDocument.activeElement;
  const asset = section.contains(focused) ? focused?.dataset.yardAsset : null;
  const href = section.contains(focused) ? focused?.getAttribute('href') : null;
  section.innerHTML = markup;
  if (asset || href) {
    const replacement = [...section.querySelectorAll('button, a')].find(node => asset
      ? node.dataset.yardAsset === asset : node.getAttribute('href') === href);
    replacement?.focus({ preventScroll: true });
  }
}

export function renderYard(root, board, options = {}) {
  const state = instances.get(root) || initialize(root);
  const { run, roster = [], inspections = [], warnings = [], bayPlans = [], switchEpisodes = [] } = board ?? {};
  state.board = board;
  state.options = options;
  root.hidden = !run;
  if (!run) {
    state.runId = null;
    return;
  }
  const plan = bayPlans.at(-1);
  const pendingSwitches = new Map();
  for (const { assetId, acknowledgedAt } of switchEpisodes) {
    if (acknowledgedAt == null) pendingSwitches.set(assetId, (pendingSwitches.get(assetId) || 0) + 1);
  }
  const available = new Set([...roster.map(row => row.info.assetId), ...warnings.map(row => row.assetId),
    ...pendingSwitches.keys(), ...inspections.map(row => row.info.assetId), ...(plan?.jobs.map(job => job.assetId) || [])]);
  const external = options.selectedAsset || '';
  const changedRun = state.runId !== run.id;
  if (changedRun || state.lastExternal !== external) {
    if (available.has(external) || changedRun) state.selected = external;
  }
  if (!available.has(state.selected)) state.selected = available.values().next().value || '';
  state.runId = run.id;
  state.lastExternal = external;
  const sourceLive = run.state === 'live' && !options.historical;
  const archived = run.state === 'finished' || run.state === 'interrupted';
  root.dataset.yardLive = String(sourceLive);
  state.parts.caption.textContent = `${run.depot || 'Depot'} · Workflow schematic · GPS unavailable`;
  state.parts.mode.textContent = sourceLive ? 'Live source' : recordedStates[run.state] || 'Recorded run';
  state.parts.clock.textContent = `${formatTime(run.clockAt)} IST`;
  state.parts['forecast-time'].textContent = plan ? `as of ${formatTime(plan.asOf)} IST` : '';
  paint(state, 'fleet', fleetStrip(roster, state.selected, archived));
  const readings = new Map(roster.map(item => [item.info.assetId, item.lastAt]));
  if (sourceLive && !changedRun && !matchMedia('(prefers-reduced-motion: reduce)').matches) {
    for (const button of state.parts.fleet.querySelectorAll('button[data-yard-asset]')) {
      const id = button.dataset.yardAsset;
      const at = readings.get(id);
      if (Number.isFinite(at) && at > (state.lastReadings.get(id) ?? -1)) {
        button.querySelector('.yard-led')?.animate([{ boxShadow: '0 0 0 4px #a7eec5' },
          { boxShadow: '0 0 0 0 transparent' }], { duration: 600 });
      }
    }
  }
  state.lastReadings = readings;
  paint(state, 'inspections', inspectionStrip(inspections, state.selected));
  paint(state, 'warnings', warningStrip(warnings, pendingSwitches, state.selected));
  paint(state, 'forecast', forecastStrip(plan, state.selected, archived));
  paint(state, 'ticket', state.selected ? truckDetails(state.selected, { roster, inspections, warnings, switchEpisodes }, plan, pendingSwitches)
    : `<h3 class="yard-file-title">Truck detail</h3><p>${archived ? 'No truck records delivered.' : 'Awaiting the first truck record.'}</p>`);
}

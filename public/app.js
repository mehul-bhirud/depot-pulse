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
  return seconds >= 60 ? `${Math.floor(seconds / 60)}m ${seconds % 60}s` : `${seconds}s`;
};
const coverageNames = {
  switch: 'Low/normal switch only', unsupported: 'Unsupported cadence', qualified: 'Sustained decline',
  evaluated: 'No qualifying trend observed', collecting: 'Collecting running samples',
};
const findingTypes = ['Physical concern observed', 'Sensor/service explanation', 'No issue found', 'Inconclusive'];
let selected = '';
let pendingTruck = '';
let pendingRun = '';
let evidenceView = 'first';
let board;
let loadNumber = 0;
let working = false;
let viewChanging = false;
const priorMarkup = new Map();

function updateHtml(id, html) {
  if (priorMarkup.get(id) === html) return;
  el(id).innerHTML = html;
  priorMarkup.set(id, html);
}

function feedback(message) {
  el('feedback').textContent = message;
  el('feedback').hidden = !message;
}

function table(headers, rows) {
  return `<div class="table-scroll"><table><thead><tr>${headers.map(header =>
    `<th scope="col">${escapeHtml(header)}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table></div>`;
}

function departure(row, now) {
  const at = row.info.departureAt;
  if (at == null) return 'Unknown';
  return `${clock(at)}${at <= now ? '<small>Scheduled time passed · departure unconfirmed</small>'
    : `<small>In ${age(at, now)}</small>`}`;
}

function summaryCard(label, value, detail, accent = '') {
  return `<div class="summary-card ${accent}"><span>${label}</span>
    <strong>${escapeHtml(value)}</strong><small>${escapeHtml(detail)}</small></div>`;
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

function downloadHandoff() {
  if (!board?.run) return;
  const { run, inspections, warnings, roster } = board;
  // Keep names as single lines because the report may be handed to another person.
  const line = value => String(value ?? '').replace(/[\r\n\t]/g, ' ');
  const sections = [
    'Cooling inspection handoff · Simulated', `${line(run.depot)} · Run ${line(run.id)}`,
    `Source clock ${reportTimestamp(run.clockAt)} · ${line(run.state)}`, '',
    'Reported overtemperature',
    ...(warnings.length ? warnings.map(item => `- ${item.assetId} · ${item.code} · first ${reportTimestamp(item.firstAt)} · latest ${reportTimestamp(item.lastAt)} · ${item.acknowledgedBy ? `acknowledged by ${line(item.acknowledgedBy)}` : 'awaiting acknowledgment'} · ${provenance(item.firstRaw)}`) : ['- No code received']),
    '', 'Inspection cases',
    ...(inspections.length ? inspections.map(item => `- ${item.info.assetId} · departure ${reportTimestamp(item.info.departureAt)} · ${item.latest.declinePct} pp decline · evidence ${reportTimestamp(item.latest.lastAt)} · ${item.owner ? `owner ${line(item.owner)}` : 'unassigned'}${item.finding ? ` · ${line(item.finding)} recorded by ${line(item.findingBy)} at ${reportTimestamp(item.foundAt)}` : ''} · ${provenance(item.first.qualifiedRaw)}`) : ['- No inspection cases']),
    '', 'Roster coverage',
    ...roster.map(item => `- ${item.info.assetId} · ${coverageNames[item.level]} · feed ${item.feed} · last observed ${reportTimestamp(item.lastAt)}`),
    ...(run.quality?.total ? ['', 'Flagged source observations', ...Object.entries(run.quality.byReason)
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
  if (!navigator.clipboard) return feedback(url.href);
  navigator.clipboard.writeText(url.href).then(
    () => feedback('Run link copied. Anyone opening it still needs board access.'),
    () => feedback(url.href),
  );
}

function drawEvidence(canvas, bins) {
  const context = canvas.getContext('2d');
  const width = canvas.clientWidth;
  if (!context || width < 100) return;
  const height = canvas.clientHeight;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  context.scale(ratio, ratio);
  const left = 51;
  const right = width - 13;
  const top = 15;
  const bottom = height - 29;
  const values = bins.map(bin => bin.levelPct);
  const min = Math.max(0, Math.floor((Math.min(...values) - 0.1) * 2) / 2);
  const max = Math.min(100, Math.ceil((Math.max(...values) + 0.1) * 2) / 2);
  const x = index => left + (right - left) * (index + .5) / bins.length;
  const y = value => bottom - (bottom - top) * (value - min) / (max - min);
  context.font = '11px system-ui, sans-serif';
  context.lineWidth = 1;
  context.strokeStyle = '#dce6ec';
  context.fillStyle = '#496476';
  context.textAlign = 'right';
  for (const level of [max, (min + max) / 2, min]) {
    const heightAtLevel = y(level);
    context.beginPath();
    context.moveTo(left, heightAtLevel);
    context.lineTo(right, heightAtLevel);
    context.stroke();
    context.fillText(`${number(level)}%`, left - 7, heightAtLevel + 4);
  }
  context.textAlign = 'center';
  bins.forEach((bin, index) => context.fillText(`Bin ${index + 1}`, x(index), bottom + 19));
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
}

let chart;
const chartObserver = new ResizeObserver(() => {
  if (chart?.canvas.isConnected) drawEvidence(chart.canvas, chart.bins);
});

function render() {
  const { run, runs, warnings, inspections, roster } = board;
  const filter = el('run-select');
  const choose = filter.value;
  updateHtml('run-select', '<option value="">Latest</option>' + runs.map(item =>
    `<option value="${escapeHtml(item.id)}">${clock(item.start_at)} · ${escapeHtml(item.id.slice(0, 14))}</option>`).join(''));
  filter.value = pendingRun && runs.some(item => item.id === pendingRun) ? pendingRun : choose;
  pendingRun = '';
  el('depot').textContent = run?.depot ?? 'Fleet depot';
  const status = run ? { live: 'Live', finished: 'Finished', interrupted: 'Interrupted',
    'delivery unconfirmed': 'Delivery unconfirmed' }[run.state] : 'Awaiting input';
  el('status').textContent = run?.id.startsWith('local-') ? `Local trial · ${status}` : status;
  el('status').dataset.state = run?.state ?? '';
  el('run-meta').textContent = run
    ? `${run.id} · ${clock(run.clockAt)} IST source clock` : 'Awaiting a simulation run';
  const pendingWarnings = warnings.filter(item => item.acknowledgedAt == null).length;
  const open = inspections.filter(item => !item.finding);
  const current = roster.filter(item => item.feed === 'current').length;
  const next = open.find(item => !item.owner && item.info.departureAt > (run?.clockAt ?? Infinity));
  el('summary').hidden = !run;
  el('export').hidden = !run;
  el('delivery-panel').hidden = !run;
  updateHtml('summary', [
    summaryCard('Next inspection', next?.info.assetId ?? '—',
      next ? `Departs ${clock(next.info.departureAt)} IST` : 'No unassigned upcoming case', 'priority'),
    summaryCard('Open inspections', open.length, `${open.filter(item => item.owner).length} assigned`),
    summaryCard('Warnings to hand off', pendingWarnings, `${warnings.length - pendingWarnings} acknowledged`, pendingWarnings ? 'urgent' : ''),
    summaryCard('Current feeds at source clock', `${current}/${roster.length}`,
      `${roster.filter(item => item.feed === 'silent').length} silent · ${roster.filter(item => item.feed === 'stale').length} stale`),
  ].join(''));
  const quality = run?.quality;
  const deliveryRows = run?.progress.length ? table(['Output', 'Source clock · IST', 'Received · IST', 'Topic / partition / offset'],
    run.progress.map(item => `<tr><td><strong>${item.lane === 'warning' ? 'Warnings' : 'Inspections'}</strong></td>
      <td data-label="Source clock · IST">${clock(item.clockAt)}</td><td data-label="Received · IST">${clock(item.receivedAt)}</td>
      <td data-label="Topic / partition / offset" class="offset">${escapeHtml(provenance(item.output))}</td></tr>`))
    : '<p class="empty">Awaiting delivery from both outputs.</p>';
  const qualityText = quality?.total ? `<p class="quality">${number(quality.total)} flagged source observations · ${Object.entries(quality.byReason)
    .map(([reason, count]) => `${escapeHtml(reason)} ×${number(count)}`).join(' · ')}</p>` : '';
  updateHtml('delivery', deliveryRows + qualityText);
  el('warning-count').textContent = pendingWarnings;
  el('case-count').textContent = open.length;
  el('roster-count').textContent = roster.length;
  if (pendingTruck && inspections.some(row => row.info.assetId === pendingTruck)) {
    selected = pendingTruck;
    pendingTruck = '';
  }
  if (!inspections.some(row => row.info.assetId === selected)) selected = inspections[0]?.info.assetId ?? '';

  updateHtml('warnings', warnings.length ? warnings.map(row =>
    `<article class="warning"><div><strong>${escapeHtml(row.assetId)}</strong> · <code>${escapeHtml(row.code)}</code>
      <small>Observed ${clock(row.firstAt)}–${clock(row.lastAt)} IST · ${age(run.clockAt, row.lastAt)} source age</small>
      <small class="offset">First raw offset ${escapeHtml(row.firstRaw?.offset ?? row.raw.offset)}${row.firstOutput
    ? ` · First derived offset ${escapeHtml(row.firstOutput.offset)}` : ''}
        · Kafka to board ${wallDelay(row.firstRaw?.kafkaTimestamp, row.firstReceivedAt)}</small></div>
      ${row.acknowledgedBy ? `<span class="chip">Acknowledged by ${escapeHtml(row.acknowledgedBy)}</span>`
    : `<button type="button" data-action="acknowledge" data-asset="${escapeHtml(row.assetId)}">Acknowledge</button>`}</article>`).join('')
    : '<p class="empty">No overtemperature code received in this run.</p>');

  updateHtml('inspections', inspections.length ? table(['Truck', 'Departure · IST', 'Indicated decline', 'Status'],
    inspections.map(row => `<tr class="${selected === row.info.assetId ? 'selected' : ''}">
      <td><button type="button" class="vehicle" data-select="${escapeHtml(row.info.assetId)}"
        aria-pressed="${selected === row.info.assetId}">${escapeHtml(row.info.assetId)}</button></td>
      <td>${departure(row, run.clockAt)}</td><td>${number(row.latest.declinePct)} pp
        <small>${escapeHtml(row.latest.temperature?.label ?? 'Temperature context unavailable')}</small></td>
      <td>${row.finding ? 'Finding recorded' : row.owner ? escapeHtml(row.owner) : 'Unassigned'}</td></tr>`))
    : '<p class="empty">No truck has met the sustained-decline rule.</p>');

  updateHtml('roster', roster.length ? table(['Truck', 'Feed', 'Level evidence'], roster.map(row =>
    `<tr><td><strong>${escapeHtml(row.info.assetId)}</strong></td>
       <td class="chip ${row.feed !== 'current' ? 'attention' : ''}">${{ silent: 'No vehicle data', stale: 'Stale', current: 'Current' }[row.feed]}
         <small>${row.lastAt == null ? 'Awaiting first reading' : `Last seen ${clock(row.lastAt)} IST`}</small></td>
       <td>${escapeHtml(coverageNames[row.level])}${quality?.byAsset?.[row.info.assetId] > 0
    ? `<small>${number(quality.byAsset[row.info.assetId])} flagged observations</small>` : ''}${row.level === 'collecting'
    ? `<small>${row.validBins}/4 bins${row.issue ? ` · ${escapeHtml(row.issue)}` : ''}</small>` : ''}</td></tr>`))
    : '<p class="empty">Awaiting the run roster.</p>');

  const detail = inspections.find(row => row.info.assetId === selected);
  if (!detail) {
    chartObserver.disconnect();
    chart = undefined;
    updateHtml('detail', '<p class="empty">Select a qualifying truck to inspect the readings and record a finding.</p>');
    return;
  }
  const { latest, first, owner, finding, findingBy, ruleVersion } = detail;
  const shown = evidenceView === 'latest' ? latest : first;
  const evidence = table(['Bin · IST', 'Level median', 'Samples', 'Coolant °C'], shown.bins.map(bin =>
    `<tr><td>${clock(bin.startAt)}</td><td>${number(bin.levelPct)}%</td>
      <td>${number(bin.count)}</td><td>${bin.tempC === null ? '—' : number(bin.tempC)}</td></tr>`));
  const actor = el('actor').value.trim();
  const ownership = finding ? `<p><strong>${escapeHtml(finding)}</strong> · ${escapeHtml(findingBy)}</p>`
    : owner ? `<p>Claimed by <strong>${escapeHtml(owner)}</strong></p>`
    : `<p><button type="button" data-action="claim" data-asset="${escapeHtml(selected)}">Claim inspection</button></p>`;
  const form = !finding && owner && owner === actor ? `<form id="finding-form" data-asset="${escapeHtml(selected)}">
    <label>Finding <select name="finding" required><option value="">Select a finding</option>${findingTypes
    .map(value => `<option>${escapeHtml(value)}</option>`).join('')}</select></label>
    <button type="submit">Record finding</button></form>` : '';
  const savedFinding = document.querySelector('#finding-form select')?.value;
  const savedAsset = el('finding-form')?.dataset.asset;
  const wasTraceOpen = el('trace')?.open ?? false;
  const traceAsset = el('trace')?.dataset.asset;
  const hasLaterWindow = first.qualifiedRaw?.offset !== latest.qualifiedRaw?.offset;
  updateHtml('detail', `<div class="detail-body">
    <div class="detail-title"><div><strong>${escapeHtml(selected)}</strong><p>Indicated decline · cause unknown</p></div>
      <span>−${number(shown.declinePct)} pp</span></div>
    <div class="evidence-age"><span>Last qualifying reading <strong>${clock(shown.lastAt)} IST</strong></span>
      <span>Age at departure <strong>${age(detail.info.departureAt, shown.lastAt, true)}</strong></span></div>
    ${hasLaterWindow ? `<div class="window-control" aria-label="Evidence window">
      <button type="button" data-evidence="first" aria-pressed="${evidenceView === 'first'}">First qualifying</button>
      <button type="button" data-evidence="latest" aria-pressed="${evidenceView === 'latest'}">Latest qualifying</button></div>` : ''}
    <div class="chart"><span>Median indicated level</span><canvas id="level-chart" aria-hidden="true"></canvas></div>
    ${evidence}
    <p class="measurement">${shown.temperature ? `${escapeHtml(shown.temperature.label)} · coolant range ${number(shown.temperature.minC)}–${number(shown.temperature.maxC)}°C`
    : 'Temperature context unavailable'}</p>
    <div class="case-action">${ownership}${form}</div>
    <details class="provenance" id="trace" data-asset="${escapeHtml(selected)}">
      <summary>Decision trace</summary>
      <dl><dt>Decision event time</dt><dd>${clock(shown.qualifiedAt)} IST</dd>
      <dt>Raw closing record</dt><dd>${escapeHtml(provenance(shown.qualifiedRaw))}</dd>
      <dt>Sample offset bounds</dt><dd>${shown.bins.map(bin => offsetBounds(bin.offsets)).join(', ')}</dd>
      <dt>Derived Kafka record</dt><dd>${escapeHtml(provenance(shown.output))}</dd>
      <dt>Raw Kafka wall time</dt><dd>${shown.qualifiedRaw?.kafkaTimestamp == null ? 'Unavailable' : `${clock(shown.qualifiedRaw.kafkaTimestamp)} IST`}</dd>
      <dt>Transform wall time</dt><dd>${shown.processedAt == null ? 'Unavailable' : `${clock(shown.processedAt)} IST`}</dd>
      <dt>Derived Kafka wall time</dt><dd>${shown.output?.kafkaTimestamp == null ? 'Unavailable' : `${clock(shown.output.kafkaTimestamp)} IST`}</dd>
      <dt>Board receipt</dt><dd>${shown.receivedAt == null ? 'Unavailable' : `${clock(shown.receivedAt)} IST`}</dd>
      <dt>Kafka to board</dt><dd>${wallDelay(shown.qualifiedRaw?.kafkaTimestamp, shown.receivedAt)}</dd>
      <dt>Rule</dt><dd>${escapeHtml(ruleVersion)}</dd></dl>
    </details>
    </div>`);
  if (wasTraceOpen && traceAsset === selected) el('trace').open = true;
  const canvas = el('level-chart');
  if (chart?.canvas !== canvas) {
    chartObserver.disconnect();
    chart = { canvas, bins: shown.bins };
    chartObserver.observe(canvas);
    drawEvidence(canvas, shown.bins);
  }
  if (savedAsset === selected && savedFinding && document.querySelector('#finding-form select')) {
    document.querySelector('#finding-form select').value = savedFinding;
  }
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

async function act(action, assetId, finding) {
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
    const response = await fetch('/api/actions', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(4500),
      body: JSON.stringify({ runId: board.run.id, assetId, action, actor, finding }),
    });
    if (!response.ok) throw new Error((await response.json()).error);
    feedback({ claim: `Inspection claimed for ${assetId}.`,
      acknowledge: `Warning acknowledged for ${assetId}.`, finding: `Finding recorded for ${assetId}.` }[action]);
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
el('actor').addEventListener('input', () => {
  localStorage.setItem('cooling-actor', el('actor').value);
  if (board) render();
});
el('run-select').addEventListener('change', () => {
  viewChanging = true;
  selected = '';
  pendingTruck = '';
  evidenceView = 'first';
  feedback('');
  refresh();
});
el('export').addEventListener('click', downloadHandoff);
el('share').addEventListener('click', linkBoard);
document.addEventListener('click', event => {
  const button = event.target.closest('button');
  if (!button) return;
  if (button.dataset.select && board) {
    selected = button.dataset.select;
    evidenceView = 'first';
    render();
    if (matchMedia('(max-width: 820px)').matches) el('detail-title').focus();
    else document.querySelector('[data-select][aria-pressed="true"]')?.focus();
  }
  if (button.dataset.evidence && board) {
    evidenceView = button.dataset.evidence;
    render();
    document.querySelector('[data-evidence][aria-pressed="true"]')?.focus();
  }
  if (button.dataset.action) act(button.dataset.action, button.dataset.asset);
});
document.addEventListener('submit', event => {
  if (event.target.id !== 'finding-form') return;
  event.preventDefault();
  act('finding', event.target.dataset.asset, new FormData(event.target).get('finding'));
});

async function poll() {
  await refresh();
  setTimeout(poll, 2000);
}
await poll();

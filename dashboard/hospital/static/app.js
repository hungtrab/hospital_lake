let status = null, refreshing = false;
const numberFormat = new Intl.NumberFormat(NUMBER_LOCALE);
const number = n => numberFormat.format(Number(n));
function showStatus(data) {
  status = data.simulation;
  const today = new Intl.DateTimeFormat('sv-SE', {timeZone: 'Asia/Ho_Chi_Minh'}).format(new Date());
  const plan = status.days.find(day => day.day === today);
  const pilot = plan && today < status.start_date;
  $('sim-state').textContent = status.enabled ? t(pilot ? 'index.simPilot' : 'index.simOn') : t('index.simPaused');
  $('sim-dot').classList.toggle('on', Boolean(status.enabled));
  const details = [t('index.simAverage', {n: number(status.visits)}), t('index.simSent', {n: number(status.sent_events)})];
  if (status.profile === 'bach-mai-v1' && status.version >= 5) details.push(t('index.simWeekend'));
  if (pilot) details.unshift(t('index.simPilotVisits', {n: number(plan.visits)}));
  $('sim-detail').textContent = details.join(' · ');
  $('toggle').disabled = false;
  $('toggle').textContent = t(status.enabled ? 'index.pause' : 'index.enable');
  if (data.producer_error) {
    $('notice').textContent = serverText(data.producer_error);
    $('notice').className = 'notice error';
  }
}
function showOverview(data) {
  $('arrivals').textContent = number(data.today.arrivals);
  $('outpatients').textContent = number(data.today.outpatients);
  $('current').textContent = data.state ? number(data.state.current_patients) : '—';
  $('admissions').textContent = number(data.today.admissions);
  $('discharges').textContent = number(data.today.discharges);
  $('icu').textContent = data.state ? number(data.state.icu_occupancy) : '—';
  $('business-date').textContent = data.date.split('-').reverse().join('/');
  $('labs').textContent = number(data.today.labs);
  $('abnormal').textContent = number(data.today.abnormal_labs);
  $('departments').replaceChildren();
  if (!data.departments.length) empty($('departments'), t('index.noInpatients'));
  for (const row of data.departments) {
    const node = el('div', undefined, 'department-row');
    node.append(el('span', departments[row.department] || term(row.department)),
                el('strong', t('index.patientsCount', {n: number(row.patients)})));
    $('departments').append(node);
  }
  $('updated').textContent = t('index.updatedAt', {time: dateTime(data.queried_at)});
  api('surgeries').then(showSurgeries).catch(() => {});
  // Next speed layer update (/api/freshness); the page itself reloads every 20 s.
  api('freshness').then(fresh => {
    const speed = fresh.items.find(item => item.key === 'speed');
    if (!speed || !speed.next) return;
    const due = new Date(speed.next) <= new Date(fresh.now);
    $('updated').textContent = due ? t('index.updatedDue', {time: dateTime(data.queried_at)})
      : t('index.updatedNext', {time: dateTime(data.queried_at), next: dateTime(speed.next)});
  }).catch(() => {});
}
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  const results = await Promise.allSettled(['status', 'overview'].map(path => api(path)));
  let error = false;
  const show = [showStatus, showOverview];
  results.forEach((r, i) => {
    if (r.status === 'rejected') { error = true; return; }
    show[i](r.value);
  });
  $('notice').className = 'notice' + (error ? ' error' : '');
  $('notice').textContent = t(error ? 'index.sourcesDown' : 'index.sourcesOk');
  if (results[0].status === 'fulfilled' && results[0].value.producer_error) {
    $('notice').textContent = serverText(results[0].value.producer_error);
    $('notice').className = 'notice error';
  }
  refreshing = false;
}
$('toggle').addEventListener('click', async () => {
  if (!status) return;
  $('toggle').disabled = true;
  try { await api('simulation', {method: 'POST', body: JSON.stringify({enabled: !status.enabled})}); await refresh(); }
  catch (e) { $('notice').className = 'notice error'; $('notice').textContent = e.message; }
  finally { $('toggle').disabled = false; }
});
function clock() {
  $('clock').textContent = new Date().toLocaleString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh', dateStyle: 'full', timeStyle: 'short'});
}
clock(); setInterval(clock, 30000);
refresh(); setInterval(() => { if (!document.hidden) refresh(); }, 20000);

function showSurgeries(data) {
  // Overdue: no completion one hour past the planned end; shown with a warning.
  const running = data.items.filter(item => item.status === 'in_progress' || item.status === 'overdue');
  const late = data.items.filter(item => item.status === 'overdue').length;
  $('surgery-summary').textContent = t('index.surgerySummary', {now: running.length - late, done: data.items.length - running.length})
    + (late ? ' · ' + t('index.surgeryOverdue', {n: late}) : '');
  const body = $('surgeries');
  body.replaceChildren();
  if (!running.length) {
    const row = el('tr'); const cell = el('td', t('index.surgeryNone'), 'muted'); cell.colSpan = 4; row.append(cell);
    body.append(row); return;
  }
  for (const item of running) {
    const end = item.planned_minutes ? new Date(new Date(item.started).getTime() + item.planned_minutes * 60000).toISOString() : null;
    const row = el('tr');
    const planned = el('td', dateTime(end));
    if (item.status === 'overdue') planned.append(' ', el('span', t('index.surgeryLate'), 'badge'));
    row.append(el('td', item.operating_room || '—'), el('td', item.patient_id), el('td', dateTime(item.started)), planned);
    body.append(row);
  }
}

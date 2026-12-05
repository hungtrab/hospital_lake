const visitStates = ['discharged', 'inpatient', 'completed', 'consulting', 'waiting'];
const stateName = key => t('state.' + key);
let status = null, refreshing = false;
const numberFormat = new Intl.NumberFormat(NUMBER_LOCALE);
const number = n => numberFormat.format(Number(n));
function empty(node, text, columns) {
  node.replaceChildren();
  if (columns) { const tr = el('tr'); const td = el('td', text); td.colSpan = columns; tr.append(td); node.append(tr); }
  else node.append(el('p', text, 'muted'));
}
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
  $('icu-capacity').textContent = data.state ? t('index.icuBeds', {n: number(data.state.total_icu_beds)}) : t('index.icuNone');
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
}
function showHistory(data) {
  $('history').replaceChildren();
  if (!data.length) empty($('history'), t('index.noHistory'));
  const max = Math.max(1, ...data.flatMap(r => [r.admissions, r.discharges]));
  for (const row of data.slice().reverse()) {
    const node = el('div', undefined, 'history-row'), bars = el('div', undefined, 'bars');
    for (const [key, cls] of [['admissions', 'bar'], ['discharges', 'bar out']]) {
      const bar = el('div', undefined, cls);
      bar.style.width = (100 * row[key] / max) + '%';
      bars.append(bar);
    }
    node.append(el('span', row.date.slice(5).split('-').reverse().join('/')), bars,
                el('strong', number(row.admissions) + ' / ' + number(row.discharges)));
    $('history').append(node);
  }
}
function showWeekly(data) {
  $('weekly').replaceChildren();
  if (!data.length) empty($('weekly'), t('index.weekShort'), 4);
  for (const row of data) {
    const tr = el('tr');
    const change = row.change_pct === null ? '—' : (row.change_pct > 0 ? '+' : '') + number(row.change_pct) + '%';
    tr.append(el('td', departments[row.department] || term(row.department)), el('td', number(row.previous_admissions), 'num'),
              el('td', number(row.current_admissions), 'num'), el('td', change, 'num'));
    $('weekly').append(tr);
  }
}
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  const results = await Promise.allSettled(['status', 'overview', 'history', 'weekly'].map(path => api(path)));
  let error = false;
  const show = [showStatus, showOverview, showHistory, showWeekly];
  results.forEach((r, i) => {
    if (r.status === 'rejected') { error = true; if (i === 3) empty($('weekly'), t('index.weekNotReady'), 4); return; }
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

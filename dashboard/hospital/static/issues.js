// Needs attention: quarantined data a person must fix, one line per problem and value (/api/data-issues).
let issueData = null;

function renderIssues() {
  if (!issueData) return;
  const kind = $('issue-category').value, recentOnly = $('issue-recent').checked;
  const groups = issueData.groups.filter(g => (!kind || g.category === kind) && (!recentOnly || g.recent));
  const rows = groups.map(g => {
    const tr = el('tr');
    const problem = el('td');
    const chip = el('span', undefined, 'chip ' + (g.category === 'logic' ? 'y' : 'r'));
    chip.append(icon(g.category === 'logic' ? 'clock' : 'alert'));
    problem.className = 'issue-cell';
    problem.append(chip, el('strong', t('issues.code.' + g.error_code)));
    if (g.recent) problem.append(' ', el('span', t('issues.new'), 'badge'));
    // Logic problems are one line per code; the value cell shows one affected record.
    const value = el('td', g.category === 'logic' ? t('issues.example', {id: g.example || '—'})
      : g.value == null || g.value === '' ? t('issues.blank') : g.value, 'code');
    const where = el('td', t('issues.source.' + g.source) + ' · ' + t('issues.entity.' + g.entity));
    const count = el('td', Number(g.rows).toLocaleString(NUMBER_LOCALE), 'num');
    tr.append(problem, value, where, count, el('td', dateTime(g.last_seen)),
      el('td', t('issues.todo.' + g.category)));
    return tr;
  });
  if (rows.length) $('issue-rows').replaceChildren(...rows);
  else empty($('issue-rows'), t(issueData.groups.length ? 'issues.noneFiltered' : 'issues.none'), 6);
}

async function loadIssues() {
  try {
    issueData = await api('data-issues');
    const fmt = n => Number(n).toLocaleString(NUMBER_LOCALE);
    $('issues-summary').textContent = t('issues.summary', {groups: fmt(issueData.total_groups),
      rows: fmt(issueData.total_rows), recent: fmt(issueData.recent_groups)})
      + (issueData.shown < issueData.total_groups ? ' ' + t('issues.shown', {n: fmt(issueData.shown)}) : '')
      + (issueData.unavailable.length ? ' ' + t('issues.unavailable') : '');
    $('issues-note').textContent = t('issues.asOf', {time: dateTime(issueData.queried_at)});
    renderIssues();
  } catch (err) { empty($('issue-rows'), err.message, 6); }
}
$('issue-filters').addEventListener('change', renderIssues);
loadIssues();
setInterval(() => { if (!document.hidden) loadIssues(); }, 60000);

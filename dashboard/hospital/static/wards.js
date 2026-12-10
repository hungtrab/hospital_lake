// Bed board: rooms and beds of the simulated hospital with the patients in them (/api/rooms).
let roomData = null;

function renderRooms() {
  if (!roomData) return;
  const wing = $('ward-wing').value, freeOnly = $('ward-free').checked;
  const rooms = roomData.rooms.filter(r => (!wing || r.wing === wing) && (!freeOnly || (r.capacity != null && r.patients.length < r.capacity)));
  const wings = {};
  for (const r of roomData.rooms) {
    if (r.capacity == null) continue;
    const w = wings[r.wing] ||= {cap: 0, occ: 0};
    w.cap += r.capacity; w.occ += Math.min(r.patients.length, r.capacity);
  }
  $('ward-summary').replaceChildren(...Object.entries(wings).filter(([w]) => !wing || w === wing).map(([w, v]) => {
    const card = el('article');
    card.append(el('strong', term(w)), el('span', t('wards.summary', {occ: v.occ, cap: v.cap, free: v.cap - v.occ}), 'muted small'));
    const bar = el('div', undefined, 'bar'), fill = el('i');
    fill.style.width = (v.cap ? 100 * v.occ / v.cap : 0) + '%';
    if (v.occ >= v.cap) fill.className = 'full';
    bar.append(fill); card.append(bar); return card;
  }));
  const cards = rooms.map(r => {
    const card = el('article', undefined, 'room' + (r.capacity != null && r.patients.length >= r.capacity ? ' full' : ''));
    const head = el('header');
    head.append(el('span', `${r.id} · ${term(r.name)}`),
      el('span', r.capacity == null ? t('wards.inRoom', {n: r.patients.length}) : t('wards.occupied', {n: r.patients.length, c: r.capacity}), 'muted small'));
    const list = el('ul');
    for (const p of r.patients) {
      const li = el('li'), b = el('button', p.full_name || p.patient);
      b.onclick = () => timeline(p.encounter);
      li.append(b, el('small', [p.bed ? t('wards.bed', {bed: p.bed}) : null, term(p.status), term(p.specialty), p.doctor,
        p.since ? t('wards.since', {time: dateTime(p.since)}) : null].filter(Boolean).join(' · ')));
      list.append(li);
    }
    if (!r.patients.length) list.append(el('li', t('wards.empty'), 'free'));
    card.append(head, list); return card;
  });
  if (cards.length) $('rooms').replaceChildren(...cards); else empty($('rooms'), t('wards.none'));
}

async function loadRooms() {
  try {
    roomData = await api('rooms');
    const select = $('ward-wing'), current = select.value;
    const wings = [...new Set(roomData.rooms.map(r => r.wing))];
    select.replaceChildren(new Option(t('wards.all'), ''), ...wings.map(w => new Option(term(w), w)));
    select.value = current || (select.dataset.ready ? '' : 'Hồi sức tích cực');
    select.dataset.ready = '1';
    $('wards-note').textContent = t('wards.asOf', {time: dateTime(roomData.as_of)});
    renderRooms();
  } catch (err) { empty($('rooms'), err.message); }
}
$('ward-filters').addEventListener('change', renderRooms);
loadRooms();
setInterval(() => { if (!document.hidden) loadRooms(); }, 30000);

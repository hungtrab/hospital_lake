// Bed board: one card per area with a square per bed, then the rooms of the chosen area (/api/rooms).
let roomData = null, wardWing = null;

function renderRooms() {
  if (!roomData) return;
  const freeOnly = $('ward-free').checked;
  const wings = {};
  for (const r of roomData.rooms) {
    if (r.capacity == null) continue;
    const w = wings[r.wing] ||= {cap: 0, occ: 0};
    w.cap += r.capacity; w.occ += Math.min(r.patients.length, r.capacity);
  }
  if (!wardWing || !wings[wardWing]) wardWing = wings['Hồi sức tích cực'] ? 'Hồi sức tích cực' : Object.keys(wings)[0];
  $('ward-summary').replaceChildren(...Object.entries(wings).map(([w, v]) => {
    const card = el('button', undefined, 'wing'); card.type = 'button';
    card.setAttribute('aria-pressed', String(w === wardWing));
    const head = el('header');
    head.append(el('strong', term(w)), el('span', t('wards.summary', {occ: v.occ, cap: v.cap, free: v.cap - v.occ}), 'muted'));
    const beds = el('div', undefined, 'beds');
    for (let i = 0; i < v.cap; i++) beds.append(el('i', undefined, i < v.occ ? 'o' : ''));
    card.append(head, beds);
    card.onclick = () => { wardWing = w; renderRooms(); };
    return card;
  }));
  const rooms = roomData.rooms.filter(r => r.wing === wardWing && (!freeOnly || (r.capacity != null && r.patients.length < r.capacity)));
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
    $('wards-note').textContent = t('wards.asOf', {time: dateTime(roomData.as_of)});
    renderRooms();
  } catch (err) { empty($('rooms'), err.message); }
}
$('ward-filters').addEventListener('change', renderRooms);
let roomsLoaded = false;
function roomsWhenShown(tab) { if (tab === 'beds' && !roomsLoaded) { roomsLoaded = true; loadRooms(); } }
document.addEventListener('tabchange', e => roomsWhenShown(e.detail));
roomsWhenShown(activeTab());
setInterval(() => { if (!document.hidden && activeTab() === 'beds') loadRooms(); }, 30000);

// Shell of every page: navigation, the strip with the events of the last ten minutes, and small helpers.
import {icon} from './icons.js';
import {L, LANG, LOCALE, switchLanguage} from './lang.js';
import {OUTCOME, REASON, SEX, TONE} from './words.js';

const PAGES = [['index.html', 'grid', L('Overview', 'Tổng quan')], ['live.html', 'zap', L('Live', 'Trực tiếp')], ['flow.html', 'route', L('Data flow', 'Đường dữ liệu')],
  ['quality.html', 'alert', L('Bad data', 'Dữ liệu lỗi')], ['history.html', 'chart', L('History', 'Lịch sử')], ['data.html', 'code', L('Data', 'Dữ liệu')], ['model.html', 'spark', L('Prediction', 'Dự đoán')]];
export const $ = id => document.getElementById(id);
export const num = value => Math.round(value).toLocaleString(LOCALE);
export const percent = (part, whole = 1, digits = 1) => whole ? (100 * part / whole).toLocaleString(LOCALE, {maximumFractionDigits: digits, minimumFractionDigits: digits}) + '%' : '–';
export const day = text => text ? text.slice(0, 10).split('-').reverse().join('/') : '–';
export const longDay = text => text ? new Date(text.slice(0, 10) + 'T00:00:00Z').toLocaleDateString(LOCALE, {day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC'}) : '–';
export const utc = text => new Date(text.replace(' ', 'T').replace(/Z?$/, 'Z'));
export const clock = date => date.toLocaleTimeString(LOCALE, {hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false, timeZone: 'Asia/Ho_Chi_Minh'});

/** An element. Text always goes in as text, never as markup. */
export function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    if (name.startsWith('on')) node.addEventListener(name.slice(2), value);
    else if (value !== false && value != null) node.setAttribute(name, value === true ? '' : value);
  }
  node.append(...children.flat().filter(child => child != null && child !== false));
  return node;
}

export async function get(path, options) {
  const response = await fetch(path, options);
  if (!response.ok) throw Object.assign(new Error(L('No data right now. Trying again.', 'Chưa lấy được dữ liệu. Đang thử lại.')), {status: response.status});
  return response.json();
}

/** The cards with the main figures: [[icon, tone, value, name, note]]. Tones: t teal, b blue, y amber, r red. */
export const figures = (id, list) => $(id).replaceChildren(...list.map(([sign, tone, value, name, note]) => el('div', {class: 'card kpi'},
  el('span', {class: `chip ${tone}`}, icon(sign)), el('div', {}, el('b', {}, value), el('span', {}, name), note && el('small', {}, note)))));
export const person = r => [SEX[r.sex], r.age != null && L(`${r.age}`, `${r.age} tuổi`)].filter(Boolean).join(', ') || '–';

const SMALL = new Set(['de', 'da', 'do', 'das', 'dos', 'e', 'em', 'com', 'ou', 'a', 'o']), WHOLE = {hosp: 'Hospital', mun: 'Municipal', sta: 'Santa', outr: 'Outras'};
const LETTERS = new Set(['hc', 'fmusp', 'faepa', 'unicamp', 'unifesp', 'sp', 'uga', 'ii', 'iii', 'iv', 'avc']);
/** A published name in capitals, made readable. */
export const nice = text => (text || '').toLowerCase().split(/\s+/).map((word, i) => WHOLE[word] || (LETTERS.has(word) ? word.toUpperCase()
  : i && SMALL.has(word) ? word : word.replace(/\p{L}/u, c => c.toUpperCase()))).join(' ');

export const reasons = list => list.map(code => REASON[code] || code).join(', ');
export const outcome = row => el('span', {class: `tag ${TONE[row.outcome] || ''}`}, OUTCOME[row.outcome] || row.outcome);

/** Load again and again; the last answer stays on the page when a request fails. */
export function poll(work, seconds) {
  const alert = $('alert');
  const run = async () => {
    if (!document.hidden) {
      try { await work(); alert.hidden = true; } catch (error) { alert.textContent = error.message; alert.hidden = false; }
    }
    if (seconds) setTimeout(run, seconds * 1000);
  };
  return run();
}

const SPAN = 10 * 60 * 1000;
export const live = {data: null, listeners: []};

/** Rows from the newest to the oldest with their number: the newest event is as high as the total. */
export const numbered = (data, rows) => {
  const total = Object.values(data.totals).reduce((a, b) => a + b, 0);
  return rows.map((row, i) => ({...row, number: total - i}));
};
/** Every how many events a number is written, so that the numbers have 60 px each. */
export const step = (width, count) => [10, 20, 50, 100].find(n => width * n / (count || 1) >= 60) || 100;
/** The group of events that came last: the numbers after `after`. It stays the last one until the next group comes. */
/** The right end of the strip: now, and the day of the data the stream is sending (the source has dates, no hours). */
export const nowSays = status => {
  if (!status?.day) return L('now', 'bây giờ');
  const date = new Date(status.day.slice(0, 10) + 'T00:00:00Z').toLocaleDateString(LOCALE, {day: 'numeric', month: 'long', timeZone: 'UTC'});
  return L(`now (${date})`, `bây giờ (${date})`);
};
/** Places for dots from right to left, at least `gap` px apart: caught events sent together stand side by side. */
export const spread = (xs, gap = 9) => xs.reduce((out, x) => [...out, out.length ? Math.min(x, out.at(-1) - gap) : x], []);
export const arrived = (state, total) => !state ? {total, after: total} : total > state.total ? {total, after: state.total} : state;

function drawStrip(landed) {
  const box = $('strip-marks'), width = box.clientWidth || 700, now = Date.now() + (live.skew || 0);
  const ns = 'http://www.w3.org/2000/svg', svg = document.createElementNS(ns, 'svg'), rows = numbered(live.data, live.data.recent), every = step(width, rows.length);
  let free = Infinity;                                 // the numbers are written from right to left, none over another
  const add = (tag, attributes, text) => {
    const node = document.createElementNS(ns, tag);
    for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
    if (text) node.textContent = text;
    svg.append(node);
  };
  svg.setAttribute('viewBox', `0 0 ${width} 40`);
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', L('Events of the last 10 minutes', 'Các sự kiện trong 10 phút gần nhất'));
  const where = row => width * (1 - (now - utc(row.sent_at)) / SPAN), caught = rows.filter(r => r.outcome !== 'ACCEPTED');
  // Caught events (rejected or a repeat) are red dots on their own row, so they never hide the valid event sent with them.
  for (const [i, x] of spread(caught.map(where)).entries()) {
    if (x < 0) continue;
    const row = caught[i], fresh = row.number > live.group.after;
    add('circle', {cx: x, cy: 6, r: 4, class: ['dot', fresh && landed && 'landed'].filter(Boolean).join(' ')});
    svg.lastChild.append(Object.assign(document.createElementNS(ns, 'title'), {textContent: `${num(row.number)}: ${OUTCOME[row.outcome] || row.outcome}`}));
  }
  for (const [i, row] of rows.entries()) {
    const x = where(row), bad = row.outcome !== 'ACCEPTED', fresh = row.number > live.group.after, tenth = row.number % every === 0;
    if (x < 0) continue;
    if (!bad) add('line', {x1: x, x2: x, y1: fresh ? 12 : 14, y2: tenth ? 27 : 24, class: ['mark', tenth && 'tenth', fresh && 'fresh', fresh && landed && 'landed'].filter(Boolean).join(' ')});
    const at = Math.min(x, width - 30);
    if ((i && !tenth) || at < 26 || at > free) continue;
    add('text', {x: at, y: 38, 'text-anchor': 'middle', class: i ? '' : 'newest'}, num(row.number));
    free = at - 58;
  }
  box.replaceChildren(svg);
}

/** [running, text]. The age is that of the newest event on the page, so it also grows when the processing stands still. */
function say({status, recent}) {
  const last = recent.length ? Date.now() + (live.skew || 0) - utc(recent[0].sent_at) : null;
  if (status.error) return [false, L('Reconnecting', 'Đang kết nối lại')];
  if (status.day < status.warm_until) return [false, L(`Loading ${day(status.day)}`, `Đang nạp ${day(status.day)}`)];
  if (last == null || last > 90000) return [false, L('No new events', 'Chưa có sự kiện mới')];
  // The age counts from when the newest event reached this page, so it is 0 s when one comes. The time from sending to showing
  // (median of the last 10 minutes) is said apart: an event can only be shown once the stream has checked and stored it.
  const seconds = Math.max(0, Math.round((Date.now() - (live.seenAt || Date.now())) / 1000)), delay = live.data.delay_seconds;
  const lag = delay == null ? '' : L(`, shown ${Math.round(delay)} s after sending`, `, hiện sau ${Math.round(delay)} giây`);
  return [true, L(`New event ${seconds} s ago${lag}`, `Sự kiện mới ${seconds} giây trước${lag}`)];
}

function tell(landed) {
  if (!live.data) return;
  const [running, text] = say(live.data), pill = $('strip-say');
  pill.className = `pill ${running ? 'on' : 'off'}`;
  pill.textContent = text;
  $('strip-now').textContent = nowSays(live.data.status);
  drawStrip(landed);
}

async function refresh() {
  const before = live.group;
  if (!document.hidden) {
    try {
      const data = await get('/api/live');
      live.skew = utc(data.now) - Date.now();
      live.data = data;
      live.group = arrived(before, Object.values(data.totals).reduce((a, b) => a + b, 0));
      if (!before || live.group !== before) live.seenAt = Date.now();
      live.listeners.forEach(listener => listener(data));
    } catch { /* the next request tries again; the age of the last event keeps growing on the page */ }
    tell(before && live.group !== before);
  }
  setTimeout(refresh, 3000);
}

/** The HTML holds the English text; data-vi the Vietnamese one, data-icon the name of an icon. */
function dress() {
  document.documentElement.lang = LANG;
  for (const node of document.querySelectorAll('[data-icon]')) node.prepend(icon(node.dataset.icon));
  if (LANG === 'vi') for (const node of document.querySelectorAll('[data-vi]')) {
    if (node.placeholder) node.placeholder = node.dataset.vi; else node.textContent = node.dataset.vi;
  }
  document.title = `${document.title} – HospitalLake`;
}

export function page(current) {
  dress();
  const header = el('header', {class: 'top'}, el('a', {class: 'brand', href: 'index.html'}, el('span', {class: 'logo'}, icon('heart')), 'HospitalLake'),
    el('nav', {'aria-label': L('Pages', 'Trang')}, PAGES.map(([href, sign, name]) => el('a', {href, 'aria-current': href === current && 'page'}, icon(sign), name))),
    el('button', {class: 'lang', type: 'button', lang: LANG === 'vi' ? 'en' : 'vi', onclick: switchLanguage}, LANG === 'vi' ? 'English' : 'Tiếng Việt'));
  const strip = el('div', {class: 'strip'}, el('span', {class: 'pill off', id: 'strip-say'}, L('Connecting', 'Đang kết nối')),
    el('small', {}, L('10 min', '10 phút')), el('div', {id: 'strip-marks'}), el('small', {id: 'strip-now'}, nowSays()));
  const main = document.querySelector('main');
  main.prepend(el('p', {class: 'alert', id: 'alert', role: 'status', hidden: true}));
  document.body.prepend(header, strip);
  document.body.append(el('footer', {}, L('Data: anonymous hospital records of São Paulo state, DATASUS Brazil', 'Dữ liệu: hồ sơ nội trú ẩn danh của bang São Paulo, DATASUS Brazil')));
  refresh();
  setInterval(() => tell(false), 1000);
}

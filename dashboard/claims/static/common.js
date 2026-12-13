// Shell of every page: navigation, the strip with the events of the last ten minutes, and small helpers.
import {icon} from './icons.js';
import {L, LANG, LOCALE, switchLanguage} from './lang.js';
import {OUTCOME, REASON, SEX, TONE} from './words.js';

const PAGES = [['index.html', 'grid', L('Overview', 'Tổng quan')], ['live.html', 'zap', L('Live', 'Trực tiếp')], ['flow.html', 'route', L('Data flow', 'Đường dữ liệu')],
  ['quality.html', 'alert', L('Bad data', 'Dữ liệu lỗi')], ['history.html', 'chart', L('History', 'Lịch sử')], ['model.html', 'spark', L('Prediction', 'Dự đoán')]];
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

function drawStrip() {
  const box = $('strip-marks'), width = box.clientWidth || 700, now = Date.now() + (live.skew || 0);
  const ns = 'http://www.w3.org/2000/svg', svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', `0 0 ${width} 24`);
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', L('Events of the last 10 minutes', 'Các sự kiện trong 10 phút gần nhất'));
  for (const row of live.data?.recent || []) {
    const x = width * (1 - (now - utc(row.sent_at)) / SPAN), bad = row.outcome !== 'ACCEPTED', line = document.createElementNS(ns, 'line');
    if (x < 0) continue;
    for (const [name, value] of Object.entries({x1: x, x2: x, y1: bad ? 2 : 7, y2: 21, class: bad ? 'mark bad' : 'mark'})) line.setAttribute(name, value);
    svg.append(line);
  }
  box.replaceChildren(svg);
}

/** [running, text] */
function say(status) {
  const last = status.last_sent_at ? Date.now() + (live.skew || 0) - status.last_sent_at * 1000 : null;
  if (status.error) return [false, L('Reconnecting', 'Đang kết nối lại')];
  if (status.day < status.warm_until) return [false, L(`Loading ${day(status.day)}`, `Đang nạp ${day(status.day)}`)];
  if (last == null || last > 60000) return [false, L('No new events', 'Chưa có sự kiện mới')];
  const seconds = Math.max(0, Math.round(last / 1000));
  return [true, L(`Live, ${seconds} s ago`, `Trực tiếp, ${seconds} giây trước`)];
}

function tell() {
  if (!live.data) return;
  const [running, text] = say(live.data.status), pill = $('strip-say');
  pill.className = `pill ${running ? 'on' : 'off'}`;
  pill.textContent = text;
  drawStrip();
}

async function refresh() {
  if (!document.hidden) {
    try {
      const data = await get('/api/live');
      live.skew = utc(data.now) - Date.now();
      live.data = data;
      live.listeners.forEach(listener => listener(data));
    } catch { /* the next request tries again; the age of the last event keeps growing on the page */ }
    tell();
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
    el('small', {}, L('10 min', '10 phút')), el('div', {id: 'strip-marks'}), el('small', {}, L('now', 'bây giờ')));
  const main = document.querySelector('main');
  main.prepend(el('p', {class: 'alert', id: 'alert', role: 'status', hidden: true}));
  document.body.prepend(header, strip);
  document.body.append(el('footer', {}, L('Data: anonymous hospital records of São Paulo state, DATASUS Brazil', 'Dữ liệu: hồ sơ nội trú ẩn danh của bang São Paulo, DATASUS Brazil')));
  refresh();
  setInterval(tell, 1000);
}

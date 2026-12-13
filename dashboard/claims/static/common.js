// Shell of every page: navigation, the strip with the events of the last ten minutes, and small helpers.
import {OUTCOME, REASON} from './words.js';

const PAGES = [['index.html', 'Tổng quan'], ['live.html', 'Trực tiếp'], ['flow.html', 'Đường dữ liệu'], ['quality.html', 'Dữ liệu lỗi'], ['history.html', 'Lịch sử'], ['model.html', 'Dự đoán']];
export const $ = id => document.getElementById(id);
export const num = value => Math.round(value).toLocaleString('vi-VN');
export const percent = (part, whole = 1, digits = 1) => whole ? (100 * part / whole).toLocaleString('vi-VN', {maximumFractionDigits: digits, minimumFractionDigits: digits}) + '%' : '–';
export const day = text => text ? text.slice(0, 10).split('-').reverse().join('/') : '–';
export const utc = text => new Date(text.replace(' ', 'T').replace(/Z?$/, 'Z'));
export const clock = date => date.toLocaleTimeString('vi-VN', {hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false, timeZone: 'Asia/Ho_Chi_Minh'});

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
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || `Máy chủ trả lời ${response.status}`);
  return body;
}

/** The row of large numbers: [[name, value]]. */
export const figures = (id, list) => $(id).replaceChildren(...list.map(([name, value]) => el('div', {}, el('dt', {}, name), el('dd', {}, value))));

const SMALL = new Set(['de', 'da', 'do', 'das', 'dos', 'e', 'em', 'com', 'ou', 'a', 'o']), WHOLE = {hosp: 'Hospital', mun: 'Municipal', sta: 'Santa', outr: 'Outras'};
const LETTERS = new Set(['hc', 'fmusp', 'faepa', 'unicamp', 'unifesp', 'sp', 'uga', 'ii', 'iii', 'iv', 'avc']);
/** A published name in capitals, made readable. */
export const nice = text => (text || '').toLowerCase().split(/\s+/).map((word, i) => WHOLE[word] || (LETTERS.has(word) ? word.toUpperCase()
  : i && SMALL.has(word) ? word : word.replace(/\p{L}/u, c => c.toUpperCase()))).join(' ');

export const reasons = list => list.map(code => REASON[code] || code).join(', ');
export const outcome = row => {
  const [text, tone] = OUTCOME[row.outcome] || [row.outcome, ''];
  return el('span', {class: `tag ${tone}`}, text);
};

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
  svg.setAttribute('viewBox', `0 0 ${width} 40`);
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', 'Các sự kiện trong 10 phút gần nhất');
  const add = (tag, attributes, text) => {
    const node = document.createElementNS(ns, tag);
    for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
    if (text) node.textContent = text;
    svg.append(node);
  };
  for (const m of width < 480 ? [10, 5, 0] : [10, 8, 6, 4, 2, 0]) add('text', {x: width * (1 - m / 10), y: 39, 'text-anchor': m === 10 ? 'start' : m ? 'middle' : 'end'}, m ? `${m} phút trước` : 'bây giờ');
  for (const row of live.data?.recent || []) {
    const x = width * (1 - (now - utc(row.sent_at)) / SPAN);
    if (x < 0) continue;
    const bad = row.outcome !== 'ACCEPTED';
    add('line', {x1: x, x2: x, y1: bad ? 2 : 8, y2: 24, class: bad ? 'mark bad' : 'mark'});
  }
  box.replaceChildren(svg);
}

function say(status) {
  const last = status.last_sent_at ? Date.now() + (live.skew || 0) - status.last_sent_at * 1000 : null;
  if (status.error) return ['Không gửi được sự kiện', 'Đang thử kết nối lại'];
  if (status.day < status.warm_until) return ['Đang nạp các ngày đầu', `Đến ngày ${day(status.day)}`];
  if (last == null || last > 60000) return ['Chưa có sự kiện mới', last ? `Lần cuối ${Math.round(last / 60000)} phút trước` : 'Đang khởi động'];
  return ['Đang nhận dữ liệu', `Mới nhất ${Math.max(0, Math.round(last / 1000))} giây trước`];
}

function tell() {
  if (!live.data) return;
  const [head, text] = say(live.data.status);
  $('strip-say').replaceChildren(el('b', {}, head), text);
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

export function page(current) {
  const header = el('header', {class: 'wrap top'}, el('strong', {}, 'HospitalLake'),
    el('nav', {'aria-label': 'Trang'}, PAGES.map(([href, name]) => el('a', {href, 'aria-current': href === current && 'page'}, name))));
  const strip = el('div', {class: 'strip'}, el('div', {class: 'wrap'},
    el('div', {class: 'say', id: 'strip-say'}, el('b', {}, 'Đang kết nối'), ' '), el('div', {id: 'strip-marks'}),
    el('div', {class: 'key'}, el('div', {}, el('i'), 'hợp lệ'), el('div', {}, el('i', {class: 'bad'}), 'có lỗi'))));
  const main = document.querySelector('main');
  main.classList.add('wrap');
  main.prepend(el('p', {class: 'alert', id: 'alert', role: 'status', hidden: true}));
  document.body.prepend(header, strip);
  document.body.append(el('footer', {class: 'wrap'}, 'Nguồn: hồ sơ nội trú đã ẩn danh của bang São Paulo, DATASUS (Bộ Y tế Brazil)'));
  refresh();
  setInterval(tell, 1000);
}

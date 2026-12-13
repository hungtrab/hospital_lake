import {$, el, get, num, page, poll} from './common.js';
import {ENGINE, EXAMPLES, about, cell, engineOf, look, size} from './data-queries.js';
import {icon} from './icons.js';
import {L} from './lang.js';

page('data.html');
const LAYERS = [[['bronze'], 'Bronze', L('raw copy', 'bản gốc')], [['silver'], 'Silver', L('clean data', 'dữ liệu sạch')], [['gold'], 'Gold', L('ready counts', 'số đã đếm sẵn')],
  [['clickhouse', 'mongodb'], L('Fast stores', 'Kho nhanh'), L('for the website', 'cho website')]];

const STORE = {clickhouse: 'ClickHouse stay_events', mongodb: 'MongoDB stay_events'};

// The store is read from the query, never picked by hand: a Trino query cannot be sent to ClickHouse or the other way round.
const engine = () => engineOf($('text').value);
const said = () => { $('engine').textContent = L(`Runs on ${ENGINE[engine()]}`, `Chạy trên ${ENGINE[engine()]}`); };

function fill(_, text) {
  $('text').value = text;
  said();
}

async function run(event) {
  event?.preventDefault();
  $('run').disabled = true;
  $('said').className = '';
  $('said').textContent = L('Running', 'Đang chạy');
  try {
    const response = await fetch('/api/sql', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({engine: engine(), sql: $('text').value})});
    const answer = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(answer.error || L('No answer. Try again.', 'Chưa có kết quả. Hãy thử lại.'));
    $('said').textContent = L(`${num(answer.rows.length)}${answer.truncated ? '+' : ''} rows, ${answer.seconds} s`, `${num(answer.rows.length)}${answer.truncated ? '+' : ''} dòng, ${answer.seconds} giây`);
    $('result').replaceChildren(el('table', {}, el('thead', {}, el('tr', {}, answer.columns.map((name, i) => el('th', {class: typeof answer.rows[0]?.[i] === 'number' && 'n'}, name)))),
      el('tbody', {}, answer.rows.map(row => el('tr', {}, row.map(value => el('td', {class: typeof value === 'number' ? 'n' : 'cut', title: cell(value)}, cell(value))))))));
  } catch (error) {
    $('said').className = 'wrong';
    $('said').textContent = error.message;
    $('result').replaceChildren();
  }
  $('run').disabled = false;
}

const open = table => { fill(...look(table)); $('ask').scrollIntoView({behavior: 'smooth'}); run(); };
$('examples').replaceChildren(...EXAMPLES.map(([name, , text]) => el('button', {type: 'button', onclick: () => { fill(null, text); run(); }}, name)));
$('form').addEventListener('submit', run);
$('text').addEventListener('input', said);
$('text').addEventListener('keydown', event => { if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) run(event); });
fill(...EXAMPLES[0].slice(1));

poll(async () => {
  const {tables} = await get('/api/tables');
  $('layers').replaceChildren(...LAYERS.map(([layers, name, note]) => el('section', {class: 'card store'}, el('h2', {}, icon('layers'), name, el('small', {}, note)),
    tables.filter(t => layers.includes(t.layer)).map(t => el('button', {type: 'button', title: L('Show rows', 'Xem dữ liệu'), onclick: () => open(t)},
      el('b', {}, STORE[t.layer] || t.name.split('.').at(-1)), el('span', {class: 'about'}, about(t)), el('span', {}, L(`${num(t.rows)} rows`, `${num(t.rows)} dòng`)), el('small', {}, size(t.bytes)))))));
}, 60);

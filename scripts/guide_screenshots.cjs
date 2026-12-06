// Chụp ảnh cho docs/guide/huong-dan-teammate.md: site tĩnh + API giả lập, giao diện tiếng Việt,
// các nút cần bấm được khoanh đỏ và đánh số. Chạy: node scripts/guide_screenshots.cjs
const {chromium} = require('playwright');
const path = require('node:path');
const site = path.resolve(__dirname, '../dashboard/hospital/static');
const out = path.resolve(__dirname, '../docs/guide/images');
const base = 'https://hospital.test';

function fixture() {
  const now = new Date().toISOString(), day = now.slice(0, 10);
  const hours = Array.from({length: 14}, (_, h) => ({arrivals: [40,22,15,12,18,60,190,420,510,470,380,300,260,240][h], admissions: [3,2,1,1,2,4,9,18,22,21,17,14,12,11][h]}));
  return {
    status: {simulation: {enabled: true, sent_events: 89617, last_sent_at: now, days: [], visits: 5315, profile: 'bach-mai-v1', version: 5, start_date: '2026-11-21'}},
    overview: {date: day, queried_at: now, charts: {as_of: now, hours, ages: {child: 210, adult: 1630, senior: 980, unknown: 12}, waits: {short: 1240, medium: 870, long: 420, hour_plus: 96, unknown: 0}, conditions: {'Tiêu hóa': 612, 'Tim mạch': 410, 'Nội tiết': 380, 'Cơ xương khớp': 300, 'Hô hấp': 205, 'Khác': 520}},
      today: {arrivals: 3137, admissions: 137, discharges: 96, outpatients: 2401, labs: 1820, abnormal_labs: 244},
      state: {current_patients: 418, icu_occupancy: 45, total_icu_beds: 160, processed_events: 312, latency_p95_seconds: 7.4, event_time: now},
      departments: [{department: 'INTERNAL_MEDICINE', patients: 132}, {department: 'CARDIOLOGY', patients: 98}, {department: 'SURGERY', patients: 81}, {department: 'EMERGENCY', patients: 62}, {department: 'ICU', patients: 45}]},
    history: Array.from({length: 10}, (_, i) => ({date: new Date(Date.now() - i * 864e5).toISOString().slice(0, 10), admissions: 120 + i * 3, discharges: 110 + i * 4})),
    weekly: [{department: 'CARDIOLOGY', previous_admissions: 210, current_admissions: 232, change_pct: 10.5}, {department: 'ICU', previous_admissions: 64, current_admissions: 58, change_pct: -9.4}],
    patients: {items: [
      {encounter_id: 'E-BM-20261205-0412', patient_id: 'P-VISIT-0412', department: 'CARDIOLOGY', status: 'inpatient', event_time: now, last_event: 'BED_ASSIGNED'},
      {encounter_id: 'E-BM-20261205-0398', patient_id: 'P-VISIT-0398', department: null, status: 'consulting', event_time: now, last_event: 'CONSULTATION_STARTED'},
      {encounter_id: 'E-BM-20261205-0377', patient_id: 'P-VISIT-0377', department: 'ICU', status: 'inpatient', event_time: now, last_event: 'TRANSFER'}], as_of: now, more: false},
    timeline: [
      {event_id: '1', event_type: 'PATIENT_REGISTERED', department: null, event_time: now},
      {event_id: '2', event_type: 'CONSULTATION_STARTED', department: null, event_time: now},
      {event_id: '3', event_type: 'ADMISSION', department: 'CARDIOLOGY', event_time: now},
      {event_id: '4', event_type: 'LAB_RESULT', department: 'CARDIOLOGY', event_time: now}],
    rooms: {as_of: now, rooms: Array.from({length: 12}, (_, i) => ({id: 'CARD-R' + (i + 1), wing: 'Tim mạch', name: 'Buồng ' + String(i + 1).padStart(3, '0'), capacity: 4, beds: ['B' + (i * 4 + 1), 'B' + (i * 4 + 2)],
      patients: i % 3 ? [{patient: 'BN-0' + i, encounter: 'E-BM-20261205-04' + i, bed: 'B' + (i * 4 + 1), status: 'Đã nhập viện', since: now, specialty: 'Tim mạch', doctor: 'BS. Lan'}] : []}))},
    manual: {items: [{encounter_id: 'E-MAN-1', patient_id: 'DEMO-22', department: 'CARDIOLOGY', bed_id: 'B12', updated_at: now, revision: 2}],
      departments: ['INTERNAL_MEDICINE', 'CARDIOLOGY', 'SURGERY', 'ICU'], condition_groups: ['Tim mạch', 'Hô hấp', 'Tiêu hóa']},
  };
}

// Khoanh đỏ + số thứ tự cho từng selector.
async function mark(page, targets) {
  await page.evaluate(list => {
    document.querySelectorAll('.guide-badge').forEach(n => n.remove());
    document.querySelectorAll('[data-guide]').forEach(n => { n.style.outline = ''; n.removeAttribute('data-guide'); });
    list.forEach(([selector, label]) => {
      const node = document.querySelector(selector);
      if (!node) throw new Error('missing ' + selector);
      node.dataset.guide = '1'; node.style.outline = '3px solid #d62828'; node.style.outlineOffset = '3px';
      const r = node.getBoundingClientRect(), b = document.createElement('span');
      b.className = 'guide-badge'; b.textContent = label;
      const inDialog = !!node.closest('dialog');
      Object.assign(b.style, {position: inDialog ? 'fixed' : 'absolute', left: (r.left + (inDialog ? 0 : window.scrollX) - 14) + 'px', top: (r.top + (inDialog ? 0 : window.scrollY) - 14) + 'px', zIndex: 9999,
        background: '#d62828', color: '#fff', font: '700 14px system-ui', borderRadius: '50%', width: '24px', height: '24px', display: 'grid', placeItems: 'center'});
      (node.closest('dialog') ?? document.body).append(b);
    });
  }, targets);
}

(async () => {
  const browser = await chromium.launch();
  const open = async (file, width = 1440, height = 900) => {
    const page = await browser.newPage({viewport: {width, height}});
    page.on('dialog', d => d.dismiss());
    await page.addInitScript(() => localStorage.setItem('hospital-lang', 'vi'));
    await page.route(base + '/**', route => {
      const url = new URL(route.request().url());
      if (!url.pathname.startsWith('/api/')) return route.fulfill({path: path.join(site, url.pathname === '/' ? 'index.html' : url.pathname.slice(1))});
      const key = url.pathname.slice(5).split('?')[0];
      return route.fulfill({json: fixture()[key] ?? {}});
    });
    await page.goto(base + '/' + file);
    await page.waitForTimeout(1300);
    return page;
  };
  const shot = async (page, name, clip) => { await page.screenshot({path: path.join(out, name), ...(clip ? {clip} : {})}); console.log(name); };

  // 1. Trang chủ: header, bật/tắt mô phỏng, đổi ngôn ngữ.
  let p = await open('index.html');
  await mark(p, [['header nav', '1'], ['#lang-toggle', '2'], ['#toggle', '3'], ['.metrics', '4']]);
  await shot(p, '01-trang-chu.png');
  // 2. Tìm lượt khám + mở hành trình.
  await p.locator('#patients').scrollIntoViewIfNeeded();
  await mark(p, [['#search', '1'], ['#patient-status', '2'], ['#patient-department', '3'], ['#patient-rows tr:first-child button', '4']]);
  const box = await p.locator('#patients').boundingBox();
  await shot(p, '02-tim-luot-kham.png', {x: 0, y: box.y, width: 1440, height: Math.min(box.height + 20, 900)});
  await p.locator('#patient-rows tr:first-child button').first().click();
  await p.waitForTimeout(700);
  await mark(p, [['#track-journey', '1'], ['#close-journey', '2']]);
  await shot(p, '03-hanh-trinh.png');
  // 3. Báo cáo lịch sử.
  await p.keyboard.press('Escape');
  await p.locator('#reports').scrollIntoViewIfNeeded();
  const rep = await p.locator('#reports').boundingBox();
  await mark(p, [['#history', '1'], ['#reports .panel:last-child table', '2']]);
  await shot(p, '04-bao-cao.png', {x: 0, y: rep.y - 10, width: 1440, height: Math.min(rep.height + 30, 900)});
  await p.close();

  // 4. Dashboard.
  p = await open('dashboard.html');
  await mark(p, [['#refresh', '1'], ['#hour-chart', '2'], ['#wait-chart', '3']]);
  await shot(p, '05-dashboard.png');
  await p.locator('#tracking').scrollIntoViewIfNeeded();
  await p.fill('#visit', 'E-BM-20261205-0412');
  await p.click('#track-form button');
  await p.waitForTimeout(900);
  await mark(p, [['#visit', '1'], ['#track-form button', '2'], ['#tracked-events', '3'], ['#untrack', '4']]);
  const tr = await p.locator('#tracking').boundingBox();
  await shot(p, '06-theo-doi-luot-kham.png', {x: 0, y: tr.y - 10, width: 1440, height: Math.min(tr.height + 30, 900)});
  const sec = p.locator('.processing').locator('xpath=ancestor::section');
  await sec.evaluate(n => window.scrollTo(0, n.getBoundingClientRect().top + window.scrollY - 90));
  await mark(p, [['.processing', '1'], ['.data-path summary', '2']]);
  const dp = await sec.boundingBox();
  await shot(p, '07-duong-di-du-lieu.png', {x: dp.x - 10, y: dp.y - 10, width: dp.width + 20, height: Math.min(dp.height + 30, 800)});
  await p.close();

  // 5. Bản đồ buồng.
  p = await open('map.html');
  await p.fill('#map-query', 'BN-01');
  await p.waitForTimeout(500);
  await mark(p, [['#map-query', '1'], ['#filter-wing', '2'], ['#floor', '3'], ['#plan', '4']]);
  await shot(p, '08-ban-do.png');
  await p.close();

  // 6. Nhập tay.
  p = await open('manual.html');
  await p.fill('#code', 'DEMO-23');
  await mark(p, [['#code', '1'], ['#ward', '2'], ['#intake button', '3'], ['#cases tr:first-child button', '4']]);
  await shot(p, '09-nhap-tay.png');
  await p.click('#cases tr:first-child button');
  await p.waitForTimeout(400);
  await mark(p, [['#destination', '1'], ['#change button[type=submit]', '2'], ['#discharge', '3'], ['#show-events', '4']]);
  await shot(p, '10-chuyen-khoa-xuat-vien.png');
  await p.close();
  await browser.close();
})().catch(e => { console.error(e); process.exit(1); });

// Uses local static assets and optional read-only requests to HOSPITAL_WEB_URL.
const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');
const site = path.resolve(__dirname,'../../dashboard/hospital/static');
const PAGES = ['/','/dashboard.html','/patients.html','/manual.html','/batch.html','/streaming.html','/sql.html'];
(async () => {
  const live = process.env.HOSPITAL_WEB_URL;
  const base = live || 'https://dashboard.test';
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({viewport:{width:1440,height:950}, httpCredentials:live ?
      {username:'admin',password:process.env.HOSPITAL_WEB_PASSWORD,origin:new URL(base).origin} : undefined});
    // These checks read the Vietnamese UI; the site defaults to English (i18n.js).
    await page.addInitScript(() => localStorage.setItem('hospital-lang', 'vi'));
    const errors = [], writes = [];
    page.on('pageerror', e => errors.push(e.message));
    page.on('request', r => { if (r.url().includes('/api/') && r.method() !== 'GET') writes.push(r.method()); });
    let unavailable = false;
    if (!live) {
      await page.route(base+'/**',async route => {
        const url = new URL(route.request().url());
        if (!url.pathname.startsWith('/api/')) {
          const file = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
          return route.fulfill({path:path.join(site,file)});
        }
        const now = new Date().toISOString(), day = now.slice(0,10);
        const data = {
          status:{simulation:{enabled:true,sent_events:11,last_sent_at:now,days:[],visits:5315}},
          overview:{date:day,queried_at:now,today:{arrivals:2,admissions:1,discharges:0,outpatients:0,labs:0,abnormal_labs:0},
                    state:{current_patients:3,icu_occupancy:1,admissions_5m:2,discharges_5m:1,total_icu_beds:20,event_time:now,processed_events:40,latency_p95_seconds:1.5},
                    departments:[{department:'ICU',patients:1},{department:'CARDIOLOGY',patients:2}]},
          gold:{first_date:'2025-01-01',last_date:'2026-08-31',queried_at:now,
                departments:[{department:'EMERGENCY',admissions:4222353,discharges:4218246,mean_stay_days:0.3}],
                labs:[{test:'Glucose',tests:8422731,abnormal:2319335,abnormal_pct:27.5}]},
          history:[{date:day,admissions:1,discharges:0}],
          manual:{items:[],departments:['ICU','INTERNAL_MEDICINE'],condition_groups:[]},
          patients:{items:[{encounter_id:'E-TRACK',patient_id:'P-TRACK',department:'ICU',status:'inpatient',event_time:now,last_event:'ADMISSION'}],page:1,pages:1,total:1,as_of:now},
          timeline:[{event_id:'0',event_type:'PATIENT_REGISTERED',department:null,event_time:now},
                    {event_id:'1',event_type:'ADMISSION',department:'ICU',event_time:now}],
          'demo/storage':{total_bytes:2048,iceberg:[{layer:'gold',table:'department_daily_metrics',rows:3040,files:2,bytes:2048}],clickhouse:[{table:'hospital_snapshots',rows:5,bytes:100}]},
          'demo/metrics':{prometheus:true,series:{kafka_lag:[[1,2],[2,0]]},queries:{kafka_lag:'sum(kafka_lag)'}}
        };
        if (unavailable && url.pathname === '/api/gold') return route.fulfill({status:503,json:{error:'unavailable'}});
        return route.fulfill({json:data[url.pathname.slice(5)]});
      });
    }
    await page.goto(base+'/dashboard.html');
    await page.locator('#gold-departments tr').first().waitFor();
    await page.locator('#enabled').getByText('Đang bật',{exact:true}).waitFor();
    await page.locator('#flow .flow-row').first().waitFor();
    for (const id of ['current','icu','adm5','dis5']) assert.notEqual(await page.locator('#'+id).textContent(),'—',id);
    assert.ok(await page.locator('#departments .department-row').count()>0 || await page.locator('#departments p').count()===1);
    assert.ok(await page.locator('#gold-labs tr').count()>0);
    assert.match(await page.locator('#gold-note').textContent(),/\d{2}\/\d{2}\/\d{4}/);
    assert.equal(await page.locator('#dash-message').isHidden(),true);
    if (!live) {
      assert.equal(await page.locator('#current').textContent(),'3');
      assert.match(await page.locator('#gold-labs').innerText(),/27,5%/);
      unavailable = true;
      await page.locator('#refresh').click();
      await page.locator('#dash-message:not([hidden])').waitFor();
      assert.equal(await page.locator('#current').textContent(),'3', 'other panels keep their data');
      unavailable = false;
      await page.locator('#refresh:enabled').click();
      await page.locator('#dash-message[hidden]').waitFor({state:'attached'});
    }
    await page.goto(base+'/patients.html');
    await page.locator('#patient-rows button').first().click();
    await page.locator('#events strong').first().waitFor();
    assert.equal(await page.locator('#journey').isVisible(),true);
    await page.locator('#close-journey').click();
    for (const url of PAGES) {
      await page.goto(base+url);
      const hrefs = await page.locator('header nav a').evaluateAll(links => links.map(a => a.getAttribute('href')));
      assert.deepEqual(hrefs, PAGES, url);
      assert.equal(await page.locator('header nav a[aria-current=page]').getAttribute('href'), url);
      const links = await page.locator('a[href]').evaluateAll(as => as.map(a => a.getAttribute('href')));
      for (const href of links) assert.ok(PAGES.includes(href.split(/[?#]/)[0] || url) || /^https?:/.test(href), url+' links to '+href);
      await page.waitForLoadState('networkidle');
      for (const width of [1440,390]) {
        await page.setViewportSize({width,height:900});
        assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'layout of '+url+' at '+width);
        if (process.env.HOSPITAL_CHECK_DIR) {
          await fs.mkdir(process.env.HOSPITAL_CHECK_DIR,{recursive:true});
          const name = (url === '/' ? 'index' : url.slice(1, -5)) + '-' + width + '.png';
          await page.screenshot({path:path.join(process.env.HOSPITAL_CHECK_DIR,name),fullPage:true});
        }
      }
      await page.setViewportSize({width:1440,height:950});
    }
    await page.goto(base+'/sql.html');
    assert.ok(await page.locator('#sql-example option').count()>=3,'SQL examples');
    assert.match(await page.locator('#sql-text').inputValue(),/SELECT/);
    assert.deepEqual(errors,[]); assert.deepEqual(writes,[]);
    console.log('PASS',live?'deployed':'fixture','seven pages, navigation, dashboard layers, journey, responsive layout; all API reads');
  } finally {await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});

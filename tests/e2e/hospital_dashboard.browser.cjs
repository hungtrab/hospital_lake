// Uses local static assets and optional read-only requests to HOSPITAL_WEB_URL.
const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');
const site = path.resolve(__dirname,'../../dashboard/hospital/static');
const PAGES = ['/','/live.html','/flow.html','/patients.html','/tech.html'];
// Old addresses are kept as redirects to a tab of the five pages.
const MOVED = {'/dashboard.html':'/','/wards.html':'/live.html','/streaming.html':'/live.html','/manual.html':'/patients.html',
  '/assistant.html':'/patients.html','/batch.html':'/tech.html','/sql.html':'/tech.html','/issues.html':'/tech.html',
  '/tech.html#pipeline':'/flow.html'};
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
    let unavailable = false, freshDown = false, serve;
    if (!live) {
      serve = async route => {
        const url = new URL(route.request().url());
        if (!url.pathname.startsWith('/api/')) {
          const file = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
          return route.fulfill({path:path.join(site,file)});
        }
        const now = new Date().toISOString(), day = now.slice(0,10);
        const data = {
          status:{simulation:{enabled:true,sent_events:11,last_sent_at:now,days:[],visits:5315}},
          overview:{date:day,queried_at:now,today:{arrivals:2,admissions:1,discharges:0,outpatients:0,labs:4,abnormal_labs:1},
                    state:{current_patients:3,icu_occupancy:1,admissions_5m:2,discharges_5m:1,total_icu_beds:20,available_icu_beds:19,event_time:now,processed_events:40,latency_p95_seconds:1.5},
                    charts:{hours:[{arrivals:2,admissions:1}]},
                    departments:[{department:'ICU',patients:1},{department:'CARDIOLOGY',patients:2}]},
          gold:{first_date:'2025-01-01',last_date:'2026-08-31',queried_at:now,
                departments:[{department:'EMERGENCY',admissions:4222353,discharges:4218246,mean_stay_days:0.3}],
                labs:[{test:'Glucose',tests:8422731,abnormal:2319335,abnormal_pct:27.5}]},
          history:[{date:day,admissions:1,discharges:0}],
          'gold-history':{queried_at:now,rows:[['2025-01-01','ICU',10,8,'batch'],['2025-01-02','EMERGENCY',30,29,'batch'],
                          ['2025-02-01','ICU',12,11,'batch'],['2025-05-01','ICU',4,4,'live']]},
          manual:{items:[],departments:['ICU','INTERNAL_MEDICINE'],condition_groups:[]},
          patients:{items:[{encounter_id:'E-TRACK',patient_id:'P-TRACK',department:'ICU',status:'inpatient',event_time:now,last_event:'ADMISSION'}],page:1,pages:1,total:1,as_of:now},
          timeline:[{event_id:'0',event_type:'PATIENT_REGISTERED',department:null,event_time:now},
                    {event_id:'1',event_type:'ADMISSION',department:'ICU',event_time:now}],
          'demo/storage':{total_bytes:2048,iceberg:[{layer:'gold',table:'department_daily_metrics',rows:3040,files:2,bytes:2048}],clickhouse:[{table:'hospital_snapshots',rows:5,bytes:100}]},
          rooms:{as_of:now,rooms:[{id:'ICU-01',name:'Buồng 001',wing:'Hồi sức tích cực',capacity:4,patients:[{full_name:'A',patient:'P-1',encounter:'E-1',bed:'B1'}]}]},
          surgeries:{items:[]},
          'live-feed':{source:'mongodb',as_of:now,items:[{event_id:'EV-1',event_type:'ADMISSION',event_time:now,patient_id:'P-1',name:'A',encounter_id:'E-1',department:'ICU',details:{}}]},
          'event-rate':{items:[{minute:now,events:5}]},
          'event-trace':{event:{},steps:[{key:'event',done:true,at:now},{key:'kafka',done:true,at:now,after_seconds:0.1,partition:0,offset:1}]},
          'data-issues':{groups:[],total_groups:0,total_rows:0,recent_groups:0,shown:0,unavailable:[],queried_at:now},
          freshness:{now,items:[{key:'speed',last:now,next:now,cadence:'stream',seconds:10},
            {key:'batch_gold',last:now,next:now,cadence:'nightly',schedule:'17 1 * * *'}]},
          'assistant/model':{genders:['F'],metrics:{mlp:{auc:0.6,accuracy:0.6,brier:0.2},baseline:{auc:0.5,accuracy:0.5,brier:0.25}},trained_at:now,train_rows:1,test_rows:1,layers:[4,2]},
          'demo/metrics':{prometheus:true,series:{kafka_lag:[[1,2],[2,0]]},queries:{kafka_lag:'sum(kafka_lag)'}}
        };
        if (unavailable && url.pathname === '/api/gold') return route.fulfill({status:503,json:{error:'unavailable'}});
        if (freshDown && url.pathname === '/api/freshness') return route.fulfill({status:503,json:{error:'unavailable'}});
        return route.fulfill({json:data[url.pathname.slice(5)]});
      };
      await page.route(base+'/**', serve);
    }
    await page.goto(base+'/');
    // The overview reads Trino; right after a rollout its caches are cold.
    await page.locator('#g-departments .hbar').first().waitFor({timeout:90000});
    await page.locator('#c-hours svg').waitFor({timeout:90000});
    for (const id of ['k-current','k-icu','k-adm','k-dis']) assert.notEqual(await page.locator('#'+id).textContent(),'—',id);
    assert.ok(await page.locator('#g-labs .hbar').count()>0);
    assert.match(await page.locator('#gold-note').textContent(),/\d{2}\/\d{2}\/\d{4}/);
    // History: months as pickable columns; a month opens its days and departments, a tooltip shows values.
    await page.locator('#c-history .band.can-pick').first().waitFor({timeout:90000});
    await page.locator('#c-history .band.can-pick').first().hover();
    assert.ok((await page.locator('.chart-tip').textContent()).length > 0, 'tooltip');
    await page.locator('#c-history .band.can-pick').first().click();
    await page.locator('#c-history-days .band').first().waitFor();
    assert.ok(await page.locator('#hist-m-departments .hbar').count() > 0);
    await page.locator('#hist-close').click();
    assert.equal(await page.locator('#hist-detail').isHidden(), true);
    if (!live) {
      // Gap months between the layers, dividers at the batch end and live start, filters by department.
      assert.equal(await page.locator('#c-history .gap').count(), 2);
      assert.equal(await page.locator('#c-history .divider').count(), 2);
      await page.locator('#hist-departments button', {hasText: /ICU|Intensive|Hồi sức/}).click();
      assert.equal(await page.locator('#hist-total').textContent(), '26');
      await page.locator('#hist-metric button[data-metric=discharges]').click();
      assert.equal(await page.locator('#hist-total').textContent(), '23');
      // Legend entries hide and show a series.
      const legend = page.locator('#c-hours .legend button').first();
      await legend.click(); assert.equal(await legend.getAttribute('aria-pressed'), 'false');
      await legend.click(); assert.equal(await legend.getAttribute('aria-pressed'), 'true');
      assert.equal(await page.locator('#k-current').textContent(),'3');
      assert.match(await page.locator('#g-labs').innerText(),/27,5%/);
      assert.equal(await page.locator('#notice').isHidden(),true);
    }
    await page.goto(base+'/live.html');
    await page.locator('#feed li .iconbtn').first().click();
    await page.locator('#feed .steps-line li').first().waitFor();
    await page.locator('[role=tab][data-tab=beds]').click();
    await page.locator('#ward-summary .wing').first().waitFor();
    await page.goto(base+'/patients.html');
    await page.locator('#patient-rows button').first().click();
    await page.locator('#events strong').first().waitFor();
    assert.equal(await page.locator('#journey').isVisible(),true);
    await page.locator('#close-journey').click();
    for (const [old, target] of Object.entries(MOVED)) {
      await page.goto(base+old);
      await page.waitForURL(url => new URL(url).pathname === target);
    }
    for (const url of PAGES) {
      await page.goto(base+url);
      const hrefs = await page.locator('header nav a').evaluateAll(links => links.map(a => a.getAttribute('href')));
      assert.deepEqual(hrefs, PAGES, url);
      assert.equal(await page.locator('header nav a[aria-current=page]').getAttribute('href'), url);
      const links = await page.locator('a[href]').evaluateAll(as => as.map(a => a.getAttribute('href')));
      for (const href of links) assert.ok(PAGES.includes(href.split(/[?#]/)[0] || url) || /^https?:/.test(href) || href.startsWith('/grafana/'), url+' links to '+href);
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
    // Data flow page: the freshness tiles moved here from Engineering.
    await page.goto(base+'/flow.html');
    assert.equal(await page.locator('header nav a[href="/flow.html"]').getAttribute('aria-current'), 'page');
    assert.match(await page.locator('header nav a[href="/flow.html"]').innerText(), /Luồng dữ liệu/);
    // The tiles wait for /api/overview, which reads Trino and is slow on a cold deployment.
    await page.locator('#flow-nodes .node').first().waitFor({timeout:90000});
    assert.equal(await page.locator('#flow-nodes .node').count(), 6);
    await page.locator('#fresh-rows tr:not(:has(td[colspan]))').first().waitFor({timeout:90000});
    // Batch Gold and the model are recomputed by the nightly-recompute ScheduledSparkApplication.
    assert.match(await page.locator('#fresh-rows').innerText(), /Mỗi ngày \(17 1 \* \* \*, UTC\)/);
    await page.goto(base+'/tech.html');
    assert.equal(await page.locator('[data-tab=pipeline]').count(), 0);
    if (!live) {
      // A failing freshness API leaves the player working and shows the error in the table.
      freshDown = true;
      await page.goto(base+'/flow.html');
      // The error replaces the loading row (which has a td), so wait for a bare row with the message.
      await page.locator('#fresh-rows tr:not(:has(td))', {hasText: /\S/}).first().waitFor();
      // Task 3: the diagram is drawn even when freshness fails.
      assert.ok(await page.locator('#flow-svg > *').count() > 0, 'diagram without freshness');
      freshDown = false;
      // The player, on a fake clock: steps, branches, pause and continue, scripts, background tabs, reduced motion, phones.
      const contexts = [];
      const player = async (options = {}, lang = 'vi') => {
        const ctx = await browser.newContext({viewport:{width:1440,height:950}, ...options});
        contexts.push(ctx);
        await ctx.addInitScript(l => localStorage.setItem('hospital-lang', l), lang);
        await ctx.route(base+'/**', serve);
        const p = await ctx.newPage();
        p.on('pageerror', e => errors.push(e.message));
        await p.clock.install();
        await p.goto(base+'/flow.html');
        await p.locator('g.flow-node').first().waitFor();
        return p;
      };
      const at = p => p.locator('#flow-dots button[aria-current=step]').innerText();
      const lit = async (p, ids) => {
        for (const id of ids) assert.match(await p.locator(`g.flow-node[data-id=${id}]`).getAttribute('class'), /\bon\b/, id);
      };
      const fp = await player();
      assert.equal(await fp.locator('#flow-dots button').count(), 8);
      assert.equal(await at(fp), '1');
      await lit(fp, ['gen']);
      for (let i = 0; i < 3; i++) await fp.locator('#flow-next').click();
      assert.equal(await at(fp), '4');
      await lit(fp, ['bronze', 'silver', 'squar', 'quar']);
      assert.equal(await fp.locator('#flow-panel .box').count(), 4, 'In + three branches');
      for (const id of ['gen_kafka', 'kafka_spark']) {
        const edge = fp.locator(`path.flow-edge[data-id=${id}]`);
        assert.match(await edge.getAttribute('class'), /\bdone\b/, id);
        assert.ok(await edge.getAttribute('marker-end'), id);
      }
      const ahead = fp.locator('path.flow-edge[data-id=spark_ch]');
      assert.match(await ahead.getAttribute('class'), /\bdim\b/);
      assert.equal(await ahead.getAttribute('marker-end'), null, 'no arrow for a later step');
      assert.equal(await fp.locator('g.flow-badge[data-id=kafka]').textContent(), '2');
      assert.ok(await fp.locator('circle.flow-dot').count() > 0, 'moving dots');
      const play = fp.locator('#flow-play'), panel = fp.locator('#flow-panel');
      // One toggle with a changing label and no aria-pressed: "Pause, pressed" would read as paused.
      assert.equal(await play.getAttribute('aria-pressed'), null);
      assert.equal(await play.getAttribute('aria-label'), 'Tạm dừng');
      assert.equal(await panel.getAttribute('aria-live'), 'off', 'no announcement every 7 s while playing');
      await play.click();
      assert.equal(await play.getAttribute('aria-label'), 'Chạy tiếp');
      assert.equal(await panel.getAttribute('aria-live'), 'polite', 'steps chosen by hand are announced');
      await fp.clock.runFor(15000);
      assert.equal(await at(fp), '4', 'paused');
      await play.click();
      assert.equal(await play.getAttribute('aria-label'), 'Tạm dừng');
      await fp.clock.runFor(7100);
      assert.equal(await at(fp), '5', 'continues after 7 s');
      // A background tab or a sleeping laptop counts as at most one second.
      await fp.clock.fastForward(120000);
      await fp.clock.runFor(100);
      assert.equal(await at(fp), '5', 'no catch-up after a long gap');
      await fp.clock.runFor(7100);
      assert.equal(await at(fp), '6');
      await play.click();
      await fp.locator('[data-mode=batch]').click();
      assert.equal(await fp.locator('#flow-dots button').count(), 5);
      assert.equal(await at(fp), '1');
      assert.equal(await play.getAttribute('aria-label'), 'Chạy tiếp', 'switching keeps the pause');
      await fp.clock.runFor(15000);
      assert.equal(await at(fp), '1');
      await fp.locator('[data-mode=quar]').click();
      assert.equal(await fp.locator('#flow-dots button').count(), 4);
      await lit(fp, ['squar', 'quar']);
      await fp.locator('#flow-dots button').nth(3).click();
      await lit(fp, ['bronze', 'b2s', 'silver', 's2g', 'gold']);
      const rp = await player({reducedMotion: 'reduce'});
      await rp.locator('#flow-next').click();
      assert.equal(await rp.locator('circle.flow-dot').count(), 0, 'no moving dots with reduced motion');
      await rp.clock.runFor(7100);
      assert.equal(await at(rp), '3', 'reduced motion still advances');
      const ep = await player({}, 'en');
      assert.match(await ep.locator('g.flow-node[data-id=kafka]').textContent(), /Event queue/);
      assert.match(await ep.locator('#flow-panel').innerText(), /Something happens in the hospital/);
      const mp = await player({viewport: {width: 390, height: 844}});
      assert.ok(await mp.evaluate(() => document.documentElement.scrollWidth <= innerWidth), 'page fits a phone');
      assert.ok(await mp.locator('.flow-scroll').evaluate(n => n.scrollWidth > n.clientWidth), 'diagram scrolls sideways');
      for (const ctx of contexts) await ctx.close();
    }
    await page.goto(base+'/tech.html#sql');
    assert.ok(await page.locator('#sql-example option').count()>=3,'SQL examples');
    assert.match(await page.locator('#sql-text').inputValue(),/SELECT/);
    assert.deepEqual(errors,[]); assert.deepEqual(writes,[]);
    console.log('PASS',live?'deployed':'fixture','five pages and their tabs, redirects, navigation, charts, event path, journey, responsive layout; all API reads');
  } finally {await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});

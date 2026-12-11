# Pipeline Flow Page Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A new website page `/flow.html` that plays the HospitalLake pipeline step by step (new-data and past-data scripts) with pause/continue, plus the existing freshness tiles moved from Engineering › Data path.

**Architecture:** Static files only (no API or server change). `flow-steps.js` holds the diagram geometry and the bilingual step script as plain data; `flow.js` draws the SVG and runs the player; `flow-freshness.js` is today's `tech.js` moved unchanged in behaviour. The approved mockup `.superpowers/brainstorm/525-1797011243/content/flow-v13.html` is the visual and textual reference: copy its node/edge geometry, palette, step texts and state rules.

**Tech Stack:** Vanilla JS + SVG + CSS in `dashboard/hospital/static`, `i18n.js` for UI strings, Playwright e2e (`tests/e2e/hospital_dashboard.browser.cjs`), `node --test` unit tests.

**Spec:** `docs/superpowers/specs/2026-12-12-pipeline-flow-design.md`

## Global Constraints

- Static files only; no new dependency, no API/nginx/worker change. Deploy with `deploy_web.sh <sha> web` (does not restart the generator).
- CSP: no inline `<script>`; inline `style` attributes are allowed.
- Every visible UI string exists in English and Vietnamese. Short UI strings live in `i18n.js` (`t()` / `data-i18n`); the long step script lives in `flow-steps.js` as `FLOW_TEXT.en` / `FLOW_TEXT.vi`, chosen with `LANG` (deviation from the spec's "through i18n.js": the script is ~13 steps × 8 fields; keeping it as data keeps `i18n.js` readable). Static HTML must contain no hard-coded Vietnamese (existing test).
- Palette (fixed by kind): source `#2f6fb5`, queue `#6d4fc4`, Spark `#e0702a`, Bronze `#a0622d`, Silver `#5f7183`, Gold `#b8860b`, quarantine `#c0392b`, serving `#0e7c86`, viewers `#be3a7d`.
- States: not reached = pale (fill-opacity .13) and node opacity .5, edge grey without arrowhead; passed = fill-opacity .22, solid border, step badge in the node colour, edge in destination colour at opacity .6 with arrowhead; active = solid fill, white text, glow, dark `#183343` step badge, edge in destination colour 3.5 px dashed and animated, moving dot. No preview of the next step.
- Auto-advance every 7000 ms; after the last step go back to step 1. Scripts: speed 8 steps, batch 5 steps, quarantine 4 steps.
- Wait times as in the mockup (Kafka < 0.1 s, trigger ≤ 10 s, micro-batch 30–40 s, p95 27 s, live Gold minute 07 hourly + 1–2 min, full batch ≈ 85 min, Gold job ≈ 11 min, Trino 2–3 s). Sample data is labelled as one synthetic patient.
- Authorship: commit as `frichickens`; no AI co-author trailer or "Generated with" footer (AGENTS.md §31).

## Review Focus

- Reduced motion (`prefers-reduced-motion: reduce`): no moving dots, no dash animation, steps still advance — test in Task 3.
- Switching script while paused: goes to step 1 of the other script and stays paused — test in Task 3.
- Phone width 390 px: the page itself does not scroll sideways; only the diagram box does — test in Task 3.
- Tab in background for minutes: on return the player advances at most one step (cap the frame delta at 1000 ms) — test in Task 3 by faking time with `page.clock`.
- `/api/freshness` failing: the player still works and the freshness table shows the error — test in Task 1.

---

### Task 1: Page shell, navigation, move the freshness tiles

**Files:**
- Create: `dashboard/hospital/static/flow.html`
- Rename: `dashboard/hospital/static/tech.js` → `dashboard/hospital/static/flow-freshness.js`
- Modify: `dashboard/hospital/static/tech.html` (remove Data path tab button and `#tab-pipeline` section; drop `/tech.js` script tag)
- Modify: `dashboard/hospital/static/shared.js` (NAV, `#pipeline` redirect)
- Modify: `dashboard/hospital/static/i18n.js` (en + vi keys)
- Test: `tests/e2e/hospital_dashboard.browser.cjs`

**Interfaces:**
- Produces: `flow.html` with these ids used by Tasks 2–3: `#flow-mode` (segmented buttons `data-mode="speed"|"batch"|"quar"`), `#flow-prev`, `#flow-play`, `#flow-next`, `#flow-dots`, `#flow-progress` (inner `<i>`), `#flow-svg` (empty `<svg viewBox="0 0 1300 540">`), `#flow-legend`, `#flow-panel`; then the moved freshness cards with unchanged ids `#flow-nodes`, `#flow-note`, `#fresh-rows`, `#fresh-note`. Scripts in order: `/i18n.js`, `/shared.js`, `/flow-steps.js`, `/flow.js`, `/flow-freshness.js`.
- i18n keys (en/vi): `nav.flow` "Data flow"/"Luồng dữ liệu", `flow.title`, `flow.lead`, `flow.mode.speed` "New data (every second)"/"Dữ liệu mới (từng giây)", `flow.mode.batch` "Past data (in batches)"/"Dữ liệu quá khứ (theo lô)", `flow.mode.quar` "Bad data (quarantine)"/"Dữ liệu lỗi (cách ly)", `flow.prev`, `flow.pause`, `flow.play`, `flow.forward` (button labels), `flow.stepN` "Step {n}", `flow.step` "Step {n}/{total} · {title}", `flow.wait` "Wait: {text}", `flow.in` "In", `flow.out` "Out", `flow.outBranch` "Out · branch {k} · {name}", `flow.table` "table", `flow.next` "Next → {text}", `flow.example` (one-line note that samples are one synthetic patient and waits are measured on GKE), `flow.legend.<kind>` for the 9 kinds, `flow.legend.states`, `flow.lane.speed|store|quar|batch|serve`, `flow.diagram` (aria-label), `flow.freshTitle` heading for the moved tiles. Update `tech.lead` (en/vi) to drop "the path of the data and its freshness". Remove `tech.tab.pipeline`.

- [ ] **Step 1: Write the failing e2e checks**

In `hospital_dashboard.browser.cjs`: add `'/flow.html'` to `PAGES`; add a check that `/tech.html#pipeline` ends on `/flow.html`; on `/flow.html` assert the nav link `a[href="/flow.html"]` has `aria-current="page"` and text `Luồng dữ liệu`, `#fresh-rows tr` count ≥ 1 and `#flow-nodes .node` count = 6; assert `/tech.html` has no `[data-tab=pipeline]`. Add a second fixture pass where `/api/freshness` returns 503: `#fresh-rows` contains text, `#flow-svg` still has child nodes (this part passes only after Task 3; mark it with a `// Task 3` comment and add it now).

- [ ] **Step 2: Run to see it fail**

Run: `NODE_PATH="$SP/pw/node_modules" node tests/e2e/hospital_dashboard.browser.cjs`
Expected: FAIL (`/flow.html` not found).

- [ ] **Step 3: Implement**

`flow.html` copies the header/nav/lang markup of `tech.html`; `git mv tech.js flow-freshness.js` and replace its last three lines with `loadPipeline(); every(10000, loadPipeline);`. `NAV` becomes Overview, Live, **Data flow (`/flow.html`, icon `route`)**, Patients, Engineering; update the "Four pages" comment. In `shared.js` before the tab code: `if (location.pathname === '/tech.html' && location.hash === '#pipeline') location.replace('/flow.html');`.

- [ ] **Step 4: Run e2e and node tests**

Run: `NODE_PATH="$SP/pw/node_modules" node tests/e2e/hospital_dashboard.browser.cjs` → passes except the `// Task 3` assertion (comment it out until Task 3 if it blocks the run). `cd dashboard/hospital && node --test i18n.test.mjs worker.test.mjs` → pass.

- [ ] **Step 5: Commit** — `feat(web): add Data flow page and move freshness tiles there`

---

### Task 2: Diagram geometry and bilingual step script as data

**Files:**
- Create: `dashboard/hospital/static/flow-steps.js`
- Test: `dashboard/hospital/flow.test.mjs`

**Interfaces:**
- Produces (globals, no DOM access):
  - `FLOW_NODES`: `{id: {x, y, w, h, kind}}` for the 19 ids of the mockup (`gen kafka spark bronze silver gold squar quar issues files ingest b2s s2g lg ch mongo trino web graf`), geometry copied from mockup `N`; `kind` ∈ `src queue proc bronze silver gold bad serve user` per mockup `KIND`.
  - `FLOW_EDGES`: `{'<src>_<dst>': 'svg path d'}` copied from mockup `E` (every key is `<node>_<node>`, drawn in the direction of flow).
  - `FLOW_COLORS`: `{kind: hex}` (palette from Global Constraints).
  - `FLOW_SCRIPT`: `{speed: Step[8], batch: Step[5], quar: Step[4]}` where a plain step is `{on: id[], e: edge[]}` and a branch step is `{pre?: {on, e}, A: Branch, B: Branch, C?: Branch}`, `Branch = {on: id[], e: edge[], bad?: true}`.
  - `FLOW_TEXT`: `{en, vi}`, each `{lanes: {speed, store, quar, batch, serve}, nodes: {id: [title, tech, note]}, speed: Text[8], batch: Text[5], quar: Text[4]}`; plain `Text = {t, wait, clock, what, inp, out, writes, next}`, branch `Text = {t, wait, clock, inp, next, A: {t, what, out, writes}, B: …, C?: …}`. Vietnamese = mockup v7 texts; English = faithful translation.

- [ ] **Step 1: Write the failing tests** in `flow.test.mjs` (load the file in `vm` like `i18n.test.mjs`):
  - `script sizes`: speed 8, batch 5, quar 4.
  - `uniform blocks`: every node text has three non-empty strings; `squar` and `quar` share the same title.
  - `every reference exists`: every `on` id is in `FLOW_NODES`; every `e` key is in `FLOW_EDGES`; for every edge key `a_b`, both `a` and `b` are node ids; every node `kind` is a key of `FLOW_COLORS`.
  - `each branch ends where its edges point`: for every step/branch, each edge's destination is in that step's/branch's `on` (or in `pre.on`).
  - `languages match`: for `en` and `vi`, same node ids with 3 strings each, same lane keys, same step counts, each Text has every field of its shape non-empty, branch letters match `FLOW_SCRIPT`.
  - `speed step 4 has three branches, C is bad`: `FLOW_SCRIPT.speed[3].C.bad === true` and `C.on` is `['squar','quar']`; `FLOW_SCRIPT.quar[3].on` includes `bronze` and `silver`.

- [ ] **Step 2: Run** `cd dashboard/hospital && node --test flow.test.mjs` → FAIL (file missing).

- [ ] **Step 3: Implement `flow-steps.js`** by moving the mockup data into the shapes above.

- [ ] **Step 4: Run** `node --test flow.test.mjs i18n.test.mjs` → PASS.

- [ ] **Step 5: Commit** — `feat(web): describe the pipeline flow as data in both languages`

---

### Task 3: The player

**Files:**
- Create: `dashboard/hospital/static/flow.js`
- Modify: `dashboard/hospital/static/ui.css` (flow styles, scoped under `.flow-page`)
- Test: `tests/e2e/hospital_dashboard.browser.cjs`

**Interfaces:**
- Consumes: Task 1 ids, Task 2 globals, `t`, `LANG`, `el`, `$` from `shared.js`/`i18n.js`.
- Produces DOM contract used by tests: nodes `g.flow-node[data-id]` with class `dim|done|on`; edges `path.flow-edge[data-id]` with class `dim|done|on` and `marker-end` only when not `dim`; badges `g.flow-badge[data-id]` whose text is the step number; moving dots `circle.flow-dot`; `#flow-play` has `aria-pressed="true"` while playing and its `aria-label` is `t('flow.pause')`/`t('flow.play')`; dots are `button` with `aria-current="step"` on the active one; root `.flow-page` gets class `paused` when paused.

- [ ] **Step 1: Write the failing e2e checks** (fixture run, `/flow.html`, Vietnamese UI):
  - Starts playing on step 1: `#flow-dots button` count 8, active dot text `1`, `g.flow-node[data-id=gen].on`.
  - `#flow-next` ×3 → step 4: nodes `bronze`, `silver`, `squar`, `quar` have class `on`; `#flow-panel .box` count 4 (In + 3 Out); edges of steps 1–3 (`gen_kafka`, `kafka_spark`) are `done` with `marker-end`; `spark_ch` is `dim` without `marker-end`.
  - Badges at step 4: `g.flow-badge[data-id=kafka]` text `2`.
  - Pause: click `#flow-play`, `aria-pressed="false"`, `page.clock.runFor(15000)` → still step 4. Play again → after `runFor(7100)` step 5.
  - Mode switch while paused: pause, click `[data-mode=batch]` → 5 dots, step 1, still paused; `[data-mode=quar]` → 4 dots, step 1 lights `squar` and `quar`.
  - Background cap: `page.clock.runFor(120000)` in one jump while playing → advanced by exactly one step.
  - Reduced motion: new page with `reducedMotion: 'reduce'` → `circle.flow-dot` count 0 and steps still advance after `runFor(7100)`.
  - 390 px viewport: `document.documentElement.scrollWidth <= 390` and `.flow-scroll` `scrollWidth > clientWidth`.
  - Re-enable the Task 1 `// Task 3` assertion (freshness 503 → `#flow-svg` has nodes).
  - Install `page.clock` before `goto` in this section.

- [ ] **Step 2: Run** e2e → FAIL.

- [ ] **Step 3: Implement `flow.js`**

`render()` follows mockup v7 (`parts`, `setE`, badges, panel). Timer: one `requestAnimationFrame` loop with `delta = Math.min(now - last, 1000)`, `STAY = 7000`. Pause calls `svg.pauseAnimations()` and toggles `.paused` (CSS pauses dash animation). Reduced motion: `matchMedia('(prefers-reduced-motion: reduce)')` → skip creating dots and disable dash animation in CSS. Text comes from `FLOW_TEXT[LANG]`; panel escapes all text. Legend built from `FLOW_COLORS` + `t('flow.legend.*')`. The SVG sits in `div.flow-scroll` (`overflow-x:auto`, svg `min-width:1100px`); under 760 px `.io` stacks to one column.

- [ ] **Step 4: Run** e2e (fixture) and `node --test` → PASS. Take screenshots of speed step 4 and batch step 3 (en and vi) and compare with the mockup.

- [ ] **Step 5: Commit** — `feat(web): play the pipeline step by step with pause and continue`

---

### Task 4: Docs, full check, ship

**Files:**
- Modify: `sitemap.md` (website paragraph: five pages, Data flow = `flow.html` + `flow-steps.js` + `flow.js` + `flow-freshness.js`; Engineering tabs now Needs attention, Batch import, SQL)
- Modify: `docs/demo-guide-vi.md` (replace "Kỹ thuật › Đường dữ liệu" with "Luồng dữ liệu": what to show, ⏸/▶, the three scripts; menu list of five)

- [ ] **Step 1:** Update both docs.
- [ ] **Step 2:** Run everything: WSL unit tests (`wsl_test.sh tests/unit`), `node --test i18n.test.mjs worker.test.mjs flow.test.mjs`, fixture e2e. All pass.
- [ ] **Step 3:** Commit `docs: describe the Data flow page`, push branch `feat/tv4-flow-page`, open PR (body: what/why/how to run/tests, "§33 audit skipped at the teammate's request"), merge to main.
- [ ] **Step 4:** Deploy: `bash deploy_web.sh <merge-sha> web`; run live e2e with `HOSPITAL_WEB_URL`; open `/flow.html` on the live site and step through both scripts.

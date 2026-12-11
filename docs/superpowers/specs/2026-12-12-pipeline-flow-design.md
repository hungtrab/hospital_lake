# Pipeline flow page — design

Date: 2026-12-12 · Owner: TV4 · Status: waiting for approval

## Why

The lecturer cares most about the data FLOW. The website shows the pipeline only as six freshness
tiles (Engineering › Data path). During the demo the presenter needs one screen that walks a record
through the whole Lambda architecture, step by step, and can be paused to explain each step.

## Goals

- A separate page, **Data flow** (`/flow.html`), in the top menu between *Live* and *Patients*.
- One diagram of the whole pipeline: new data (JSON events) → queue (Kafka) → continuous processing
  (Spark Streaming) → store (Bronze / Silver / Gold on MinIO + Iceberg) → recompute (batch Spark) →
  answer (ClickHouse, MongoDB, Trino) → website and Grafana.
- A **quarantine zone** ("giữ lại, không xoá") with two blocks of identical format, both titled
  "Quarantine": *Bronze quarantine* (`bronze.stream_events_quarantine`, unreadable stream events) and
  *Silver quarantine* (`silver.quarantine` for batch rule failures and `silver.realtime_rejected` for
  contradictory stream events), plus a third block *Needs attention* (website page reading the three
  tables through Trino) so the bad-data story stays inside the zone. Every block shows the same three lines: what it does, technology, note.
- Three fixed scripts, as in mockup v13: **New data** (8 steps; step 4 has three branches, the third
  sending broken events to Bronze quarantine and contradictions to Silver quarantine), **Past data**
  (5 steps; bad rows to Silver quarantine) and **Bad data** (4 steps): kept in 3 tables, never deleted →
  grouped by error code and value on the Needs attention block (Trino, refreshed every 60 s;
  garbage not listed there; its count is on Stream health) → a person decides (catalog: add a mapping such as ICU2 → ICU; logic: pick
  the right record; garbage: keep for lookup) → re-run cleaning and aggregation from Bronze, which still holds the
  originals, so fixed rows flow into Silver and Gold. States the current limit: the speed layer has no
  job that replays Bronze quarantine.
- Every block has a fixed colour by kind (source blue, queue violet, Spark orange, Bronze brown,
  Silver slate, Gold gold, quarantine red, serving teal, viewers magenta), shown in a colour key.
  State changes only how strong that colour is: not reached = pale and faded; passed = tinted
  fill, solid border and a round badge with its step number; active = solid fill, white text,
  glow, dark step badge. Parallel branches (A/B/C) are simply several active blocks at once.
- The step's arrows animate with a moving dot; an arrow takes the colour of the block it points
  to, and the matching Out box in the step panel uses the same colour.
- Edges are orthogonal (no diagonals), at least 15 px from any block, and enter blocks at a right
  angle; a lit edge has a white halo so the one or two unavoidable crossings read as a hop; lane
  labels sit on top with a white outline.
- Arrows: only steps 1..current show arrowheads (past = destination colour, lighter; current = destination colour, animated).
  Later edges are grey with no arrowhead. No "next step" preview.
- Controls: ⏮, ⏸/▶ (pauses the timer and every animation), ⏭, numbered step dots, progress bar.
  Auto-advance every 7 s; loops back to step 1.
- Plain-language labels, technology names kept as secondary text (e.g. "Queue · Kafka").
- English and Vietnamese through `i18n.js`, like every other page.

## Non-goals

- No live tracing of a real event (option B from the discussion); can be added later.
- No new API, no server change, no new dependency. Static HTML/JS/CSS only.
- No GIF/video file.

## Decisions (mine, correct if wrong)

- The existing freshness tiles and update-schedule table move from Engineering › Data path to the
  bottom of the new page; the Engineering page keeps Problems / Batch / SQL.
  `/tech.html#pipeline` redirects to `/flow.html`.
- Sample values in the step panels are illustrative (labelled as an example of one synthetic
  patient); wait times are the measured GKE values (Kafka < 0.1 s, trigger 10 s, micro-batch
  30–40 s, p95 end-to-end 27 s, live Gold at minute 07 each hour, full batch ≈ 85 min).
- Respects `prefers-reduced-motion`: no moving dots or dashes, steps still advance.
- On narrow screens the diagram scrolls sideways; the step panel stacks In above Out.

## Approaches considered

1. **SVG + small JS on the page (chosen).** Sharp at any size, bilingual text, pausable, no build.
2. Animated GIF / video. Cannot pause per step cleanly, no translation, blurry text. Rejected.
3. Link to the published artifact. Not inside the product, cannot be shown offline. Rejected.

## Files

- New: `dashboard/hospital/static/flow.html`, `flow.js` (diagram data + player).
- Changed: `shared.js` (menu entry, new icon), `ui.css` (flow styles), `i18n.js` (en/vi keys),
  `tech.html` / `tech.js` (remove Data path tab, redirect hash; freshness code moves to `flow.js`).
- Tests: Playwright e2e — page loads, 8 / 5 steps, pause stops auto-advance, ⏭ moves one step,
  only steps ≤ current have arrowheads, freshness tiles still render; node i18n key parity.
- Docs: `sitemap.md` (5 pages), `docs/demo-guide-vi.md` (where to show the flow).

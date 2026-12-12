# One hospital model for batch, stream and load tests: design

Draft of 2026-12-12 for TV4's approval. Owner: TV4.

## Why

TV4 wants a generator that behaves like a real hospital, so that the charts make sense and
the MLP has something to learn, and that can also put the system under load, for the course
report and to test the system itself.

Today there are two unrelated generators:

| | Batch (history) | Stream (live) |
|---|---|---|
| Visits per day | about 46,500 at the end, growing from almost 0 | 5,315 (Bạch Mai, published 2025 total) |
| When people come | uniformly random over the whole period | hour and weekday profile |
| Department | uniform choice among the wards | follows age and diagnosis group |
| Stay | uniform range per visit type | triangular, 1-9 days, same for everybody |
| Labs and vitals | independent of everything | constants (glucose 5.2 or 8.5, SpO2 98) |
| Period | 2025-01-01 to 2026-09-01 | from 2026-12-05 |

Consequences, all measured: the departments' monthly admission trends correlate at 0.9999 or
more, the history is nine times larger than the live hospital, three months are empty, and the
MLP scores AUC 0.478 on live visits, which is chance level.

Fast-forward makes it worse. At x200 a four-day stay is recorded as half an hour: the median
stay of the visits admitted on 12 December is 0.5 h, against 85-116 h on 6-8 December.

## Goals

1. One model file describes the hospital; batch and stream both use it, so history and live fit.
2. Volume is a separate setting: the same hospital at x1 for the demo, x2 and x5 for load tests.
3. The speed buttons (x1, x200, x500, pause) work exactly as now.

Not goals: a disease simulator, diagnosis, new technology. Anti-goal: tuning the data until the
MLP looks good.

## Approaches

- **A. Repair the batch generator alone.** Small, but the live labs stay constants and the two
  halves keep drifting apart.
- **B. One shared model (proposed).** Batch and stream ask the same functions. More work once.
- **C. Replay MIMIC-IV.** Real patients, but the open demo has 100 of them, from one US hospital,
  with shifted dates. It stays a reference for distributions and an external test of the MLP.

## The model (`generators/hospital_model.py`)

Pure functions with a seed. Every number is a named constant with its source, or the word
*assumption*. Published figures are those in `docs/hospital-profile.md`; their links are checked
again during the work.

**Arrivals.** Visits per day = 5,315 x growth x month x weekday x public holiday x daily noise, per
diagnosis group. Each group has its own month curve (for example respiratory and cardiovascular
peaks in winter, infections in late summer and autumn), its own weekday curve (emergencies are flat,
clinics are not) and its own yearly growth. Tết empties the clinics and not the emergency room.
A few outbreaks of some weeks touch single groups.

**Patients.** A pool of people with a fixed sex, birth year and chronic conditions. Chronic
patients come back more often; a patient never has two visits at once.

**A visit.** Age, group and chronic conditions give a hidden severity. Severity drives, each with
its own noise: admission, ward, first vital signs, first lab values, and the stay (log-normal, by
ward and group). So the stay is partly predictable from what is known at admission, and partly not.
Hospital-wide targets: 13.6 % admitted, mean stay 4.89 days. With 4,000 beds this gives about 88 %
occupancy (721 admissions a day x 4.89 days).

**Gold bed use** takes the 4,000 real beds of the model instead of beds per 1,000 patients.

**Bad data** stays: duplicates, department aliases, discharge before admission, as now.

## Fast-forward

Each event also carries `sim_time` (the hospital's own clock) and `sim_speed`. `event_time` stays
the wall clock, so Kafka, the windows, the watermark and the "Happening now" page do not change.

- Stay lengths, and with them the MLP labels, use `sim_time`: correct at any speed.
- Visits that arrived while the speed was above x1 are left out of the daily history, so a demo no
  longer draws a false peak. They still train the MLP.

## New data on GKE

1. History from 2025-01-01 to the evening before the switch, about 3.8 million visits.
2. The visits still open at that moment go to the live simulator (the existing T0 handover).
3. The live part starts again from the switch: the present one is distorted by fast-forward and its
   hospital clock already stands at February 2027.

The old tables are removed only after the new ones passed the checks below. Expected machine time
about one hour for the batch path (14.1 million visits took about three).

## Load tests

A script starts a temporary second Iceberg catalog with its own storage path and Kafka topic, runs
the unchanged jobs against it, writes a report and removes everything. The demo tables are never
touched.

- **Batch:** x1, x2, x5 with the time of each step, rows per second and CPU and memory. x5 is about
  19 million visits, more than today's history. x10 does not fit safely on the present 20 GiB disks.
- **Stream:** raises events per second step by step until Kafka lag keeps growing, and reports the
  highest rate that held, the latency and the resources. The memory of the four machines is not
  enough for two streams, so the live stream pauses during this test and then catches up.

## Checks before the switch

- Visits per day, admission share, mean stay and occupancy per ward within 10 % of the targets.
- Monthly trends of two departments no longer move together (correlation below 0.9), and each
  department shows its own season.
- No empty day between history and live; the step between the two is within the normal daily noise.
- MLP against the baseline on held-out visits, next to the best score that the hidden severity
  itself allows. Expected AUC 0.70-0.80. It is reported as measured.
- The same model scored on the MIMIC demo patients, reported as measured, with the size of the sample.
- Speed tests: the same visit has the same stay at x1 and x200. All present speed tests still pass.

## Honest limits for the report

The MLP learns rules that this file wrote, so a good score proves that the training pipeline works,
not that it predicts real patients. Month curves and the link between severity and stay are mostly
assumptions. After a fast-forward the hospital clock stays ahead of the wall clock.

## Open decisions

1. Restart the live part at the switch (proposed), or keep the distorted days.
2. Leave fast-forward visits out of the daily history (proposed), or show them on simulated dates,
   which puts future days on the chart.

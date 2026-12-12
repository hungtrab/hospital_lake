# One hospital model for batch, stream and load tests: design

Second draft of 2026-12-12 for TV4's approval. Owner: TV4. Changed after TV4's answer: trends come from
real records, from any country, instead of curves that we draw.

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

- **A. Curves that we write** (first draft). Easy to steer, but the trends and the link between
  illness and stay would be our own invention. Rejected by TV4.
- **B. Real records as templates (proposed).** Every simulated visit copies a real, de-identified one:
  its date, age, sex, diagnosis, ward and stay. Trends and relations are then those of the source.
- **C. MIMIC-IV alone.** The open demo has 100 patients, with shifted dates. The full set needs a
  credentialed account per person. It stays an external test of the MLP.

## The model (`generators/hospital_model.py`)

### One source

SIH/SUS, the admissions paid by Brazil's public health system (DATASUS, "RD" files). One row per
admission: admission and discharge date, ICD-10 code, age, sex, specialty, urgent or planned, ICU days,
hospital. São Paulo state has 222,849 rows in the January 2024 file, and files exist up to September 2026.

Yale emergency visits and PhysioNet 2012 were also opened and left out (TV4's decision): they would only
make labs, vital signs and emergency details on the dashboard more lifelike, they come from other
patients, and the course is about the data platform.

### How a visit is made

**Admissions.** A group of the largest general hospitals of São Paulo state, chosen so that they admit
about 720 people a day together. Their real admission dates are kept, so the season, the weekday
pattern, public holidays and growth of each ward are the measured ones. Nothing is multiplied: x1 is
the real volume of these hospitals. Wards follow the source: surgical and clinical specialty, ICD-10
chapter I for cardiology, ICU days for the ICU.

**Emergency visits that go home and outpatient visits** are simulated. Their daily number follows the
real curve of the urgent and of the planned admissions, with the admission share of 13.6 % that the live
simulator already uses.

**Labs and vital signs** stay simulated from plausible ranges, as now. They feed the dashboard and give
the stream its volume. They say nothing about the stay.

**Dates without data.** A file holds the admissions *billed* in that month, so the latest months are
incomplete. Days after the last complete month, and the live part, replay the same weekday 52 weeks
earlier.

**Load tests** at x2 and x5 draw more templates for the same days.

**Bad data** stays: duplicates, department aliases, discharge before admission, as now.

**Gold bed use** takes a fixed number of beds per ward, set from the peak occupancy of the source, instead
of beds per 1,000 patients.

### What the source does not have

Hours of admission and discharge, a patient number across admissions, emergency and outpatient visits,
labs and vital signs. All of these are simulated and marked as such, in the code and in the report.

### Privacy

The SIH rows carry a birth date, a postcode and a claim number. The import drops them and keeps age in
years and the three-character ICD-10 code. Source files and prepared rows are never committed: a script
downloads and prepares them. Tests use a small made-up sample. The DATASUS terms
of use are read and the source is cited before anything is published.

### Where the source is downloaded

A Kubernetes job downloads them straight into the cluster, prepares the rows and stores only the small
result in MinIO. Nothing goes through a teammate's computer. The 21 admission files of 2025-01 to 2026-09
are about 410 MB; the cluster reads them at about 350 KB/s (measured), so about 20 minutes. The job unpacks
one file at a time and deletes it.

### What the MLP can learn

Measured on 146,969 adult surgical and clinical admissions of the January 2024 file, half to learn and
half to test, with simple group averages; target: stay above 3 days (40.3 %).

| Known at admission | AUC |
|---|---|
| ward | 0.625 |
| ward, age, sex | 0.668 |
| ward, urgent or planned, age, sex | 0.717 |
| the same and the diagnosis | 0.795 |

The MLP has no diagnosis today. It gets two new inputs, diagnosis group and urgent or planned, and loses the
labs and vital signs: simulated without a link to the stay, they would only add noise.

## Fast-forward

Each event also carries `sim_time` (the hospital's own clock) and `sim_speed`. `event_time` stays
the wall clock, so Kafka, the windows, the watermark and the "Happening now" page do not change.

- Stay lengths, and with them the MLP labels, use `sim_time`: correct at any speed.
- Visits that arrived while the speed was above x1 are left out of the daily history, so a demo no
  longer draws a false peak. They still train the MLP.

## New data on GKE

1. History from 2025-01-01 to the evening before the switch: about 0.5 million admissions, plus the
   emergency and outpatient visits. At 13.6 % admitted that is about 3.8 million visits.
2. The visits still open at that moment go to the live simulator (the existing T0 handover).
3. The live part starts again from the switch: the present one is distorted by fast-forward and its
   hospital clock already stands at February 2027.

The old tables are removed only after the new ones passed the checks below. Expected machine time
about one hour for the batch path (14.1 million visits took about three).

## Load tests

A script starts a temporary second Iceberg catalog with its own storage path and Kafka topic, runs
the unchanged jobs against it, writes a report and removes everything. The demo tables are never
touched.

- **Batch:** x1, x2, x5 with the time of each step, rows per second and CPU and memory. The size at x5
  depends on the outpatient volume; it must stay below what the 20 GiB disks hold (about 19 million visits).
- **Stream:** raises events per second step by step until Kafka lag keeps growing, and reports the
  highest rate that held, the latency and the resources. The memory of the four machines is not
  enough for two streams, so the live stream pauses during this test and then catches up.

## Checks before the switch

- Admissions per ward and month, weekday shares, and the stay quartiles per ward equal those of the
  selected source rows within 5 %.
- No empty day between history and live; the step between the two is within the normal daily noise.
- MLP against the baseline and against the group averages above, on held-out visits split by time.
  Reported as measured.
- The same model scored on the MIMIC demo patients with the inputs both have, reported with the sample size.
- Speed tests: the same visit has the same stay at x1 and x200. All present speed tests still pass.

## Honest limits for the report

Real: the admissions (date, age, sex, diagnosis, ward, stay), copied from de-identified Brazilian records.
Simulated: everything else, see above. The seasons are those of São Paulo: winter is June to August, and
there is no Tết. The demo must not call this a Vietnamese hospital. The source covers only admissions paid
by the public system. After a fast-forward the hospital clock stays ahead of the wall clock.

## Open decisions

1. Decided by TV4: the live part restarts at the switch.
2. Leave fast-forward visits out of the daily history (proposed), or show them on simulated dates,
   which puts future days on the chart.

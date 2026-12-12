# Dashboard built on the published hospital stays

Approved by TV4 on 2026-12-12. Replaces the hospital-simulator dashboard; `plan.md` described the old
synthetic data. The old code and tables stay in the repository.

## Intent

Show a data platform on real data. Every number on the site comes from a column of the source
(SIH/SUS "RD" files, São Paulo state, about 255,000 rows a month). No field is made up: no names, hours,
labs, vital signs, beds, rooms or doctors.

## Approaches

1. Fill the old dashboard and invent what the source lacks. Rejected: the invented part dominated.
2. Ten hospitals, new dashboard. Rejected: too few events for a stream.
3. **Whole state, new dashboard, stream replays real stays (chosen).**

## Data

- Landing and Bronze: 29 source columns as published text. Personal and claim columns are never read.
- Silver: typed and decoded with the official DATASUS tables; rejected rows keep their reasons.
  Rows of type "long stay continuation" repeat a stay already counted and are set aside, not errors.
- Split at 2026-04-01: batch holds admissions before it. Stays still open on that day are closed by the
  stream.
- Admissions after June 2026 are incomplete (billing delay) and are not used.

## Stream

- Replays the admissions and discharges from 2026-04-01 in date order. The source has no hours, so a
  day's events are spread evenly and the site has no hourly chart. `event_time` is the date of the event.
- An admission event carries only what its row says about the admission; a discharge event the rest.
- Speed buttons move the replay clock; pausing stops it.

## Bad data

The sender also sends deliberately broken copies of real events and keeps a ledger of them (Kafka
partition and offset, kind). Kinds: duplicate, late, discharge before admission, missing diagnosis,
missing hospital, impossible age, unknown diagnosis code, broken JSON, unsupported version. A button sends
a set on demand. The stream gives every Kafka record one outcome: accepted, duplicate, late or rejected with
reasons. The site compares ledger and outcomes per kind, so a missed one is visible. Errors found in the
source itself are counted separately. Rejected events never reach the statistics.

## Parts

- `spark/claims/`: rules shared by batch and stream, Bronze/Silver/Gold jobs, stream job.
- `generators/stay_replay/`: sender and fault ledger.
- `dashboard/claims/`: API and pages (overview, live, history, data quality, long-stay model).
- New tables in the running Iceberg catalog and ClickHouse; the old site keeps running until the switch.

## Model

Long stay (over 3 days) from fields of the admission, split by time. ICU use is an outcome and is no input.
The principal diagnosis is written on the bill, so it may be more precise than at the bedside; the site
says so.

## Success

Counts per layer add up; every injected fault is caught; the model is compared with the rate per
specialty. If the checks have not passed on the evening of 2026-12-13, the demo uses the previous site.

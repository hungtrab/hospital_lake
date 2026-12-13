# Dashboard on published hospital stays

The website shows one source: the inpatient records (SIH/SUS "RD" files) that DATASUS, the data office of
Brazil's Ministry of Health, publishes for São Paulo state. They are already anonymous. Every number on the site
comes from a column of that source. The source has no names, hours, labs, vital signs or beds, so the site has
none either. Design: `docs/superpowers/specs/2026-12-12-real-stays-dashboard-design.md`.

## Flow

```text
DATASUS files -> generators/real_admissions/land.py -> s3a://warehouse/claims/_landing
BATCH   landing -> bronze.claims_raw -> silver.stays, silver.stays_rejected -> gold.stays_* -> Trino -> website
STREAM  replay source -> generators/stay_replay -> Kafka hospital.stays -> spark/claims/stream.py
          -> bronze.stay_events_raw, silver.stay_events, silver.stay_events_rejected (Iceberg)
          -> ClickHouse hospital.stay_events -> website;  MongoDB stay_events
FOLD    bronze.claims_raw + bronze.stay_events_raw, every evening -> silver.stays, gold.stays_* (finished stream days)
```

At first batch holds the stays admitted before 2026-04-01; the daily fold moves this boundary forward. The stream replays the real admissions and discharges from that
day on and also closes the stays that were still open. Both use the same rules (`spark/claims/rules.py`).

- **Only the timing is generated.** The source gives dates without hours. `event_time` is the real date; the sender
  spreads events at a fixed 8 a minute (`REPLAY_PER_MINUTE`), and the site has no hourly chart.
- **Warm-up.** On first start the sender sends the first two weeks at once, so that the charts have live days.
- **Privacy.** Birth date, postcode, claim and tax numbers, home town and skin colour are never read. Source files and
  prepared rows are never committed.
- Admissions after June 2026 are incomplete, because hospitals bill late, and are not used.

## The boundary between batch and stream

`spark/claims/fold.py` runs every day at 13:00 UTC (20:00 in Vietnam). It reads both raw Bronze tables again, applies
the batch rules, and replaces `silver.stays` and Gold. The newest seven finished days and the running day stay with the
stream; every earlier day belongs to batch afterwards. These are days of the records: at 8 events a minute the replay
needs almost two real days for one weekday, so on many evenings the boundary does not move.

- **Nothing is counted twice.** `gold.stays_daily` carries, in the same commit, the last Kafka offset that batch read
  (`stream_offsets`). The website adds an event of the stream if its day is newer than batch **or** its offset is. A late
  event of a folded day is therefore counted at once, and batch takes it in on the next run.
- **Safe to repeat.** Every run starts from Bronze. `stays_daily` is written last, so a failed run leaves the totals as
  they were. `--suffix _check` writes to separate tables for a comparison.
- The model is not trained again by the fold.

## Bad data

Every 20 real events the sender adds one broken copy of a real event, and the button on the page **Dữ liệu lỗi** sends
one of each kind. The sender writes each into a ledger with its Kafka partition and offset. The stream gives every Kafka
record one outcome, and the page compares the two, so a fault that slips through is shown as missed.

| Fault | Outcome |
|---|---|
| Same event twice | `DUPLICATE`, counted once |
| Event of an earlier day (2 days or more) | `LATE`, counted on its own day |
| Discharge before admission, missing or unknown diagnosis, missing hospital, impossible age, broken JSON, unknown version | `REJECTED` with the reason, kept in quarantine, not counted |

## Run on GKE

```bash
make gke-claims STEP=land     # download inside the cluster, 21 files
make gke-claims STEP=batch    # Bronze, Silver, Gold and the replay source
make gke-claims STEP=model    # long-stay network
make gke-claims STEP=stream   # topic and streaming job; the checkpoint survives a restart
make gke-claims STEP=fold     # take the finished stream days into batch now
make gke-claims-schedule      # ... and every evening
```

`IMAGE=<reference>` picks another Spark image. `make gke-up` deploys the website and the API with the sender; the steps
above are separate. Do not start `hospital-stream` or `nightly-recompute` beside them: they belong to the earlier
synthetic hospital, and the cluster has no memory for both.

The page **Data** lists the tables with rows and size and has a read-only query box for Trino, ClickHouse and MongoDB.
Prometheus reads Kafka lag and batch times from the stream (`claims-stream-metrics:8090`); Grafana is at `/grafana/`
([dashboards](../dashboard/grafana/README.md)).

## Measured on GKE, 2026-12-12 and 13

| What | Result |
|---|---|
| Landing | 21 monthly files, 5,200,350 rows |
| Batch | 809 s: 3,709,227 stays, 636 hospitals, 92,887 rows set aside, 1,501,036 events to replay |
| Set aside | 92,819 continuation bills of a long stay (no errors), 53 invalid sex, 15 invalid age |
| Stream, warm-up | 228,000 events, about 25 s per batch of 20,000 |
| Stream, steady | 8 to 9 events in each of 39 minutes checked; a batch takes about 10 s, an event is on the site about 17 s after it was sent (median) |
| Counts after five restarts | Kafka 228,519 = Bronze 228,519 = ClickHouse 228,519; Silver 228,492 = accepted + late; no event twice |
| Fold of 1 to 7 April, trial on separate tables | 400 s; 55,851 admissions and 53,527 discharges, on each day the same as counted by the stream; none of the 455 earlier days changed |
| Injected faults | 40 of 40 caught, all nine kinds; one press of the button is answered in about 25 s |

A batch of two events costs as much as one of hundreds: the time goes into planning and commits, not data. Building the
check expressions once instead of per batch brought it from 25 s to 10 s. Turning off whole-stage code generation made no
difference and was not kept. Every 40 batches (about
five minutes) the stream joins its small files and drops table versions older than an hour, beside the running batches;
after the first tidying of 286 files a batch went from 11 s to 6 s.

## Long-stay model

`spark/claims/model.py`: will a stay last more than 3 days? A multilayer perceptron on what is known at admission: age,
sex, urgency, specialty, diagnosis and requested procedure. Rates per code come from January to June 2025, training uses
501,052 admissions of July to December 2025, the test 499,986 admissions of January to March 2026.

| Test admissions | ROC AUC | Accuracy | Brier score |
|---|---|---|---|
| Network | 0.866 | 0.787 | 0.142 |
| Rate of the specialty | 0.701 | 0.677 | 0.199 |

Days in intensive care are an outcome and no input. The diagnosis is the one on the bill and can be more precise than at
the bedside, so results in practice could be lower. This is a data exercise and no medical advice.

## Limits to state in a report

The website shows figures, not caveats; these belong in the report:

- The main diagnosis comes from the billing record, so it can be more exact than the diagnosis on arrival. The model may do worse in real use.
- The live part replays published stays from 2026-04-01 at a steady rate. The source has dates but no times of day.
- 92,819 source records continue a long stay. They are kept apart so that a stay is not counted twice; they are not errors.

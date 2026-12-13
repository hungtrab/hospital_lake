# Advanced Spark analytics (pivot, UDAF, bucketed join)

Optional (P3) additions on top of the batch pipeline. They read Silver and
write Gold, so they never change the core Bronze → Silver → Gold contract.
All data is synthetic.

| Technique | Code | Output / consumer |
|---|---|---|
| `DataFrame.pivot` with an explicit value list, `unpivot` back as a check | `spark/analytics/advanced_gold.py` | `gold.department_hourly_admissions` (department × local hour h00..h23), Grafana *Advanced Analytics*, `sql/trino/analytics_queries.sql` |
| pandas grouped-aggregate UDF (UDAF) for exact percentiles, compared with `percentile_approx` | same | `gold.department_los_percentiles` |
| Iceberg `bucket(N, encounter_id)` + storage-partitioned join | `spark/analytics/bucketing_experiment.py` | report and both `explain(mode="formatted")` plans |

```bash
make batch                 # Silver must exist
make spark-advanced        # writes both Gold tables, report in results/spark/advanced-gold.json
make spark-bucketing       # experiment, results/spark/bucketing*.{json,txt}
make analytics-query       # Trino reads of the two Gold tables
```

## How each check works

- **Pivot.** Admission hours use hospital local time (`Asia/Ho_Chi_Minh`). The
  job unpivots the result and fails unless the unpivoted sum, the pivot total
  and the number of admitted encounters are equal.
- **UDAF.** A pandas UDF cannot share one `agg()` with built-in aggregates, so
  the UDAF grouping and the built-in grouping (count, mean, `percentile_approx`)
  are joined on department. The UDAF interpolates linearly, while
  `percentile_approx` returns an observed value, so a small group can differ
  by one gap between neighbouring stays. The job only enforces the 5 %
  tolerance for departments with at least 100 discharged stays.
- **Bucketing.** The two Silver tables are copied into `iceberg.experiments.*`
  with `PARTITIONED BY (bucket(16, encounter_id))`. Silver itself is not
  changed, because its partition spec is a shared contract. The copies are
  dropped afterwards. Broadcast joins are disabled during the experiment and
  `spark.sql.sources.v2.bucketing.enabled` /
  `spark.sql.iceberg.planning.preserve-data-grouping` are on. The job also
  checks that both joins return the same answer.

## Measured on 2026-12-05 (Compose, Spark 3.5.5, Iceberg 1.9.0, 1,000 patients)

Evidence: `artifacts/spark/` (captured before the follow-up that renamed
`morning_peak_share_pct` to `h07_h10_share_pct` and added
`tolerance_checked_departments` to the report).

- `make spark-advanced`: PASS, 3,058 admissions over 5 departments, 28 s.
  The largest gap between the UDAF p90 and `percentile_approx` was 0.2 %
  (SURGERY p90 169.3 h vs 169.7 h; ICU 308.4 h vs 308.8 h, 0.14 %).
- `make spark-bucketing`: lab_results 12,719 rows, vitals 9,248 rows.
  The plain join plan has **2** shuffle Exchanges on `encounter_id` (one per
  side). The bucketed join has **0**: the scans feed the sort-merge join
  directly. Both joins return 38,462 pairs.
- **Timing:** at this size the removed shuffle gives no measurable speedup.
  The first run took 1.58 s plain vs 1.11 s bucketed, and later runs about
  0.05 s each, dominated by fixed overhead. The result shows the plan change,
  not a performance gain. A gain would need a much larger table and was not
  measured. Shuffle bytes were not recorded.
- The batch generator draws admission times uniformly over the day, so the
  hourly pivot shows an even spread (each 4-hour block ≈ 1/6 of admissions).
  It demonstrates the technique, not a real arrival pattern.

## Join strategies and join order (`spark/analytics/join_strategies.py`)

Read-only; nothing is written to the lakehouse. Run against Silver with
`python -m spark.analytics.join_strategies --output-dir results/spark`
inside the Spark image, or locally on generator Parquet with
`--parquet-dir <dir>` (departments are mapped with the Silver rule first).

- **Broadcast.** Lab results joined to their encounter, counted per
  department, three ways: Spark's own choice (`automatic`), broadcast off
  (`sort_merge`), and broadcast off plus an `F.broadcast` hint on the
  encounter side (`broadcast`). The report counts `SortMergeJoin`,
  `BroadcastHashJoin`, shuffle `Exchange` and `BroadcastExchange` nodes in
  each formatted plan.
- **Join order.** Labs × vitals × encounters for the busiest department.
  Without the cost based optimiser Spark keeps the written order, so the job
  compares labs ⋈ vitals first (`late_filter`), the filtered encounters first
  (`early_filter`), and per-encounter counts before joining
  (`pre_aggregated`, where pair totals are `sum(n_labs × n_vitals)`). It
  records how many rows the first join produces.
- Every timed run builds a new DataFrame (collecting the same one again reuses
  its shuffle files) after one warm-up run; the run fails if two variants
  disagree.

### Measured on 2026-12-13 (local Spark 4.0.2, Apple M2, 8 cores, 8 GB, seed 42)

| Patients | Variant | Shuffles | First join rows | Best of 5 |
|---|---|---|---|---|
| 50,000 | automatic (picks broadcast) | 1 | | 0.23 s |
| 50,000 | sort_merge | 3 | | 0.19 s |
| 50,000 | broadcast hint | 1 | | 0.19 s |
| 200,000 | automatic (keeps sort-merge) | 3 | | 0.40 s |
| 200,000 | sort_merge | 3 | | 0.40 s |
| 200,000 | broadcast hint | 1 | | 0.57 s |
| 200,000 | late_filter | 4 | 7,599,619 | 0.71 s |
| 200,000 | early_filter | 4 | 551,171 | 0.66 s |
| 200,000 | pre_aggregated | 4 | 181,611 | 0.41 s |

- At 50,000 patients the encounter side is under the 10 MB threshold and
  Spark broadcasts it by itself. At 200,000 (604,909 encounters) it is not,
  and forcing the broadcast is 40 % slower on one machine. A likely reason is
  that the driver must collect and hash 604,909 rows while the shuffle it
  avoids is only a local disk write; the hint should pay off when the shuffle
  crosses the network, which this run does not measure.
- Pre-aggregating removes the lab × vital pairs before the second join and is
  the fastest order (0.41 s vs 0.71 s). Filtering first cuts the rows by 14×
  but saves less time, because both sides are still shuffled in full.
- Evidence: `artifacts/spark/join-strategies-{50k,200k}.json`,
  `artifacts/spark/joins/*-plan.txt`.

## Admission time series (`spark/analytics/admission_trends.py`)

Read-only. Bed admissions (emergency, inpatient, ICU) per department and
local date (UTC+7) on a calendar spine built with `F.sequence` + `explode`, so
empty days count as 0. Window functions partitioned by department: 7-day
rolling sum and mean (`rowsBetween(-6, 0)`), change against the previous day
(`lag 1`) and the same weekday a week earlier (`lag 7`), running total and the
busiest day (`row_number`). Readmissions: per patient, `lag` of the previous
discharge; an admission within 30 days of it counts for the new department.
The job fails if the calendar adds or loses admissions or a running total does
not end at the department's admissions.

At 200,000 patients (2026-12-13, same machine): 363,050 admissions over 608
days in 5.9 s; EMERGENCY averages 298.7 a day with a 7-day peak of 4,373;
the 30-day readmission rate is 14.75 % (14.6–14.9 % by department). The generator draws visits
independently, so these numbers show the technique, not a clinical pattern.
Evidence: `artifacts/spark/admission-trends-200k.json` and the daily series
`admission-trends-200k-daily.csv`.

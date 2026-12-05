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

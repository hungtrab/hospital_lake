# Measurement evidence

Raw outputs behind every number in the report and the slides. `results/` stays
ignored by Git (it holds logs, kubeconfig and secrets); the files below were
copied from it, or exported from the cluster, without credentials.

| Number in the report / slides | File |
|---|---|
| Batch scaling grid, 10,000 and 30,000 patients, 2 and 4 executors | `gke/batch-benchmark.json`, `gke/batch-10k.jsonl` |
| Node failure under load: ready again after 302 s (`recovered_seconds` 301.8), 14,537 writes during the outage samples (8,421 after the first one, from `timeline`), census equal in Silver and ClickHouse. The script's own check is FAIL because it also counted later events; the `recheck` of the `[start, end)` window is PASS, every event once | `gke/node-failure.json` |
| Realtime smoke test on GKE | `gke/realtime-smoke.txt` |
| Bronze at 3.7 million patients: 131.6 million rows, commits 13:20 to 13:31 UTC on 6 Dec | `gke/large-batch/iceberg-snapshots.csv` (rows `bronze.*` with `added` = 3,700,000 patients) |
| Repeated 1 million batch did not reach Silver: Bronze 5,700,015 patients, Silver 4,700,015 | `gke/large-batch/iceberg-snapshots.csv` (`total` of `bronze.patients_raw` vs `silver.patients`) |
| Silver and Gold at full size, part 1 (2 executors): submitted 15:54:38, last Silver commit 17:28:21 = 5,623 s | `gke/large-batch/silver-gold-part1-driver.log`, `iceberg-snapshots.csv` |
| Part 2 (4 executors): 5,077.9 s, Silver 4,871.8 s, Gold 147.8 s; total 10,701 s | `gke/large-batch/silver-gold-part2-driver.log` (last line, JSON) |
| Gold at full size: 14.07 million encounters, 58.94 million lab results | `gke/large-batch/silver-gold-part2-driver.log` (`job=silver_to_gold input_rows`) |
| Streaming stress test: 100 events/s for 30 min, 180,000 messages and 180,000 Bronze rows, largest p95 19.99 s, restart at 908.6 s and new batches of both queries by 941.8 s (33 s) | `stream/stress-light-probes-100/validated-summary.json`, `summary.json`, `samples.jsonl` |
| Three failed stress runs before the reported one | `stream/failed-runs/*-summary.json` |
| Catalog lock recovery: all 207,295 offsets present once | `stream/catalog-recovery.json` |
| Realtime path after the catalog fix | `stream/realtime-catalog-recovery.json` |
| Compaction: 1,821 files to 1, 452,410 rows, checksum unchanged | `stream/compaction-live.json`, `stream/compaction-offsets.json` |
| Pivot, pandas UDAF, MLlib | `spark/advanced-gold.json`, `spark/analytics-query.txt` |
| Sort-merge vs bucketed join: exchanges 2 to 0, 38,462 pairs | `spark/bucketing.json`, `spark/bucketing-plain-plan.txt`, `spark/bucketing-bucketed-plan.txt` |
| MongoDB backfill 53,779 events in 446 s; 53,927 events equal in Silver and MongoDB; journey 3.1 ms vs 4.8 s | `gke/mongodb/measurements.json`, `gke/mongodb/journey_timing.py` |

Times in the Spark logs and in `iceberg-snapshots.csv` are UTC.

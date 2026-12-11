# Live hospital simulation

The public website is a Cloudflare Worker with static assets. Its `HOSPITAL_API`
VPC service binding reaches `hospital-api:8088` through the named Cloudflare
Tunnel running beside the VPS containers. Database ports remain on loopback.

The simulator sends synthetic journeys to Kafka. Spark preserves Bronze,
validates the Silver event ledger and publishes ClickHouse snapshots. The web
API queries ClickHouse and Trino; it never computes hospital totals from the
producer's SQLite database. SQLite holds schedules, manual operator commands, current manual bed assignments and the durable producer outbox.
The hourly Spark job recomputes `gold.live_department_daily_metrics` from Silver;
the weekly report uses that historical table and excludes today's partial day.
Every Iceberg commit keeps the files it replaced for time travel, and the
streaming `MERGE` commits every micro-batch, so without expiry the warehouse
only grows (the VPS warehouse went from 12 to 58 GB). The same `live-batch`
loop therefore runs `spark/batch/iceberg_maintenance.py` after every 6th
successful Gold run (`LIVE_MAINTENANCE_EVERY`): snapshots older than
`ICEBERG_RETENTION_HOURS` (24) are expired, the last `ICEBERG_RETAIN_LAST` (5)
are always kept, and the job checks that the snapshot current before the run
still reads the same row count. Orphan-file removal is opt-in
(`--remove-orphans`) because it lists MinIO through Hadoop S3A.

### Disk recovery on 6 December 2026

The VPS disk reached 98 % (5.1 GB free) and `stream`, `clickhouse` and
`live-batch` had stopped. Measured causes and fixes:

| Where | Size | Cause | Fix |
|---|---:|---|---|
| MinIO `*/metadata/` of the 4 streaming tables | ≈ 59 GB | one `metadata.json` per commit (every minute), each embedding the whole snapshot history; ≈ 6,000 files per table | `iceberg_maintenance.py` expired snapshots (6,000 → 5) and enabled `write.metadata.delete-after-commit`; `scripts/iceberg_metadata_cleanup.py --delete` removed 24,008 unreferenced metadata files |
| ClickHouse `system.trace_log`, `system.text_log` | 13.2 GB + 3.5 GB | diagnostic logs kept forever | truncated; `infra/docker/clickhouse/system-logs.xml` disables `trace_log` and sets 3–7 day TTLs |

Measured with `du` inside the MinIO container and `system.parts` in ClickHouse:
before the cleanup the four streaming tables' `metadata/` directories held
13.4–15.2 GB each (59.2 GB of candidates), their `data/` directories 18.5 MB to
219 MB; later on 6 December the whole warehouse used 0.67 GB (Silver 329 MB,
Bronze 315 MB, Gold 2 MB). ClickHouse `trace_log` was 13.2 GB and `text_log`
3.5 GB.

Afterwards 81 GB were free and every table returned the same row and snapshot
counts as before. MinIO only released the space after a container restart.

`iceberg_metadata_cleanup.py` keeps every file referenced by the metadata log,
the retained snapshots' manifest lists and all manifests, deletes only files
older than 72 h whose names match Iceberg metadata, and compares row and
snapshot counts before and after. It deletes with a signed S3 `DeleteObjects`
call because a nearly full MinIO rejects the marker PUT that pyarrow's
`delete_file` issues. Run `make iceberg-metadata-cleanup` (dry run) and add
`CLEANUP_ARGS=--delete` to remove.

The stream had been down for 11 days, longer than Kafka's 24 h retention, so
its checkpoint pointed at 4 offsets Kafka had deleted (the last events sent on
24 November). Restart procedure used: start the stream once with
`KAFKA_FAIL_ON_DATA_LOSS=false` (it resumes at the earliest available offset),
republish the 4 events from the producer outbox with their original event IDs
(the outbox stores each event's Kafka partition and offset), confirm them in
Bronze and Silver, then recreate the stream with the default `true`.

## Manual admission demo

Open **Nhập tay**, enter a synthetic code such as `DEMO-22`, optionally enter age and condition group, select **Cấp cứu**, then choose **Nhập viện**. **Xem trên bản đồ** locates the assigned bed after Spark processes the event. Return to **Nhập tay**, select **Tim mạch** as the destination and choose **Chuyển khoa**. **Xuất viện** releases the second bed. **Xem hành trình** retrieves the registration, admission, assignment, transfer, release and discharge from the Silver ledger. Automatic arrivals can be paused throughout this demo.

The opt-in browser test creates and discharges a synthetic patient. With `HOSPITAL_WEB_URL` and `HOSPITAL_WEB_PASSWORD` set in the environment, run `node tests/e2e/hospital_manual.browser.cjs`.

## Operation

New installations start paused. The VPS pilot was enabled on **2026-11-19**.
The pilot switched to the Bạch Mai (central Hanoi) profile on the same day. The producer keeps
started journeys and uses a time-varying Poisson process for future registrations.
The live settings are `SIM_PROFILE=bach-mai-v1` and `SIM_DAILY_VISITS=5315`.
This value controls the long-run mean across weekdays and weekends. Individual
dates have random counts. See [calibration and resources](hospital-profile.md).
Unstarted visits missed by over three seconds expire. Patients already registered
keep their follow-up events in the durable Kafka outbox.
New arrivals cover 366 simulated days from `SIM_START_DATE`; already planned
discharges continue afterwards.

The page **Happening now** (`live.html`) sets the speed of the simulated
hospital clock: ×1, ×20 or ×200 (`POST /api/simulation {"speed": 20}`), or pauses
it. At ×N arrivals come N times faster and every planned delay (wait, stay, lab
turnaround) takes 1/N of the wall time, so occupancy stays realistic. Events
still carry wall-clock event times (`wall_event` in `daily_service.py`), so the
stream's future-event rule, watermark and 5-minute windows are unchanged. Pause
freezes the simulated time; resume continues from it. Daily totals of a day run
at ×20 are about 20 times a real day.
This is synthetic operational data, not real patients or medical guidance.

Open the website over HTTPS, sign in as **admin** in the browser login dialog,
then choose **Bật mô phỏng**. The account protects both the dashboard and the API. Enabling before the start date does not send visits early.
Pause/resume and schedule state survive an API/container restart. If Kafka is
unavailable, events stay pending. An ambiguous acknowledgement can replay a
stable event ID; downstream deduplication handles that retry.

On the VPS, from `~/hospital-lake-live`, `make live-status`, `make live-up`,
and `make live-stop` preserve all state. `make live-check PYTHON=.runtime/bin/python`
runs a known synthetic journey with a Spark restart; run this on a quiet stack.
The equivalent inspection commands are:

```sh
docker compose -p hospital-live --env-file homecoming.env \
  -f docker-compose.yml -f infra/deploy/compose.live.yml ps
docker compose -p hospital-live --env-file homecoming.env \
  -f docker-compose.yml -f infra/deploy/compose.live.yml logs --tail 80 stream hospital-api
```

Keep `homecoming.env` private (mode 600). Do not use `down -v`: the volumes hold
Kafka, Iceberg/MinIO, ClickHouse and the simulator outbox. Stop/start or recreate
containers with volumes retained. The live stack runs only `realtime_aggregates.py`
as its streaming writer; the compatible clinical helpers are not a second writer.

## Rebuild on a fresh machine

Create private credentials from `.env.example` plus the required variables in
`infra/deploy/compose.live.yml`. Build the pinned MinIO and Iceberg images from
their existing Dockerfiles, and build `hospital-lake/spark:completion` with
`infra/docker/spark/Dockerfile`. Build `hospital-api` using the Compose overlay.
The preloaded image tag does not embed machine addresses; repository source is
mounted read-only and endpoints come from container environment variables.

Create a Cloudflare Tunnel and HTTP VPC service targeting `hospital-api:8088`;
put its service ID in `dashboard/hospital/wrangler.jsonc`, its tunnel token in the
private VPS environment. Prepare a mode-600 JSON file outside source control with
the matching VPS values for `HOSPITAL_SERVICE_TOKEN` and `HOSPITAL_ADMIN_TOKEN`,
and a `HOSPITAL_LOGIN_DIGEST` field. Compute the latter as lowercase hex SHA-256
of the exact UTF-8 Authorization header value: `Basic ` followed by standard
Base64 of UTF-8 `admin:<password>`. Use a password prompt or secret manager.
After the Kubernetes and browser checks pass, run `npm ci` and
`npx wrangler deploy --secrets-file /private/path/secrets.json` in `dashboard/hospital`.
Never put either API credential in static assets or Wrangler plaintext config.

## Validation boundaries

Unit tests cover deterministic schedules, outbox retries, overnight journeys,
input contracts and API authentication. Worker tests cover fixed backend routes,
credential replacement, mutation authorization, body limits and safe failures.
The live integration gate is `scripts/realtime_smoke.py`: it checks Kafka bytes,
quarantine, Silver deduplication, abnormal labs, ClickHouse and Grafana results.
Record actual results in `progress.md`; Compose deployment does not certify the
separate Kubernetes, scaling or failure-recovery integration gates.

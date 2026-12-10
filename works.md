# HospitalLake — 9-Week Work Allocation

## Phân công cuối kỳ (cập nhật 07/12/2026)

Hệ thống đã hoàn thành và đang chạy trên GKE. Phần việc còn lại là **hiểu,
trình bày và bảo vệ** hệ thống: thuyết trình, demo, trả lời vấn đáp, sửa lỗi
nhỏ nếu phát hiện. Phân công dưới đây chia hệ thống thành **4 lát dọc có khối
lượng tương đương** (mỗi lát khoảng 3.000 dòng code cần đọc), không dựa trên ai
đã viết phần nào. Mỗi thành viên phải giải thích được lát của mình mà không cần
mở tài liệu, và đọc chéo một lát khác để có thể trả lời thay khi cần.

| | TV1 (Hùng) | TV2 | TV3 | TV4 |
|---|---|---|---|---|
| Lát hệ thống | Hạ tầng GKE, giám sát và thực nghiệm | Speed layer (stream) | Lakehouse, truy vấn và website | Dữ liệu nguồn và batch layer |
| Luồng chính | cụm GKE: Kubernetes, Spark Operator, Strimzi, Prometheus, Grafana; scale và sự cố (không gồm môi trường local) | event → Kafka → Structured Streaming → Iceberg / ClickHouse / MongoDB | Iceberg trên MinIO → Trino → API → website; bảo trì bảng | file → Spark → Bronze → Silver → Gold |
| Phần report | 2.1 kiến trúc, 3.1 đến 3.4, 3.6; 4 Experiments; Lesson 5, 8, 11 | 2.3 speed layer, 2.4 trace một admission; Lesson 3, 7 | 3.5 kỹ thuật Spark; Lesson 4, 6, 10 | 1 Problem, dữ liệu; 2.2 batch; Lesson 1, 2, 9 |
| Phần demo | toàn bộ buổi demo (xem `docs/demo-guide-vi.md`) | không demo; trả lời câu hỏi về Manual entry, Streaming, trace event | không demo; trả lời câu hỏi về SQL, Storage, Patients, Dashboard | không demo; trả lời câu hỏi về Batch, chất lượng dữ liệu, Gold |
| Đọc chéo | lát của TV2 | lát của TV3 | lát của TV4 | lát của TV1 |

Câu hỏi vấn đáp thường gặp, theo người trả lời chính:

- **TV1 (Hùng):** service nào chạy ở đâu trên GKE; mất một node thì sao; giới hạn quota 12 vCPU; kết quả benchmark lấy từ file nào trong `artifacts/`.
- **TV2:** event-time, watermark, khử trùng lặp, event đến muộn; stream restart có mất hoặc lặp dữ liệu không; vì sao có cả ClickHouse và MongoDB.
- **TV3:** Iceberg snapshot, time travel, compaction; Trino khác ClickHouse thế nào; website có cho ghi dữ liệu không (quyền chỉ đọc).
- **TV4:** vì sao Bronze giữ dữ liệu thô; chạy lại batch có sinh dòng trùng không; quarantine hoạt động thế nào; vì sao partition theo ngày, không theo `patient_id`.

### Read list

Mỗi người đọc hết file trong danh sách của mình, chạy được lệnh kiểm tra ở cuối
mỗi mục, và đọc kèm test tương ứng trong `tests/`. Bộ ba tài liệu chung cả nhóm
cùng đọc: `plan.md`, `docs/demo-guide-vi.md`, `artifacts/README.md`.

**TV1 (Hùng) — Hạ tầng GKE, giám sát và thực nghiệm**

Chỉ phần chạy trên GKE; Docker Compose và kind ở máy local không thuộc read list.

```text
Makefile (các target gke-*)
infra/docker/ (Dockerfile của image Spark và web đẩy lên GKE)
infra/k8s/kafka/, minio/, iceberg/, trino/, clickhouse/, mongodb/
infra/k8s/spark/hospital-batch.yaml, hospital-stream.yaml, storage.yaml
infra/k8s/gke/web.yaml, minio-distributed.yaml
infra/k8s/observability/, prometheus/, grafana/
dashboard/grafana/ (provisioning và dashboard JSON)
scripts/k8s.py, gke.py, deploy_observability_k8s.py
scripts/gke_batch_benchmark.py, gke_node_failure.py, k8s_recovery.py, analyze_benchmark.py
artifacts/README.md và các file số đo trong artifacts/gke/
tests/unit/test_k8s.py, test_gke.py, test_gke_node_failure.py, test_grafana_dashboards.py
Kiểm tra: kubectl -n hospital-lake get pods; make gke-compact (đọc, không cần chạy)
```

**TV2 — Speed layer**

```text
generators/stream_generator/event_models.py, producer.py, daily_service.py,
    daily_schedule.py, manual_visits.py, provincial.py
spark/streaming/kafka_reader.py
spark/streaming/bronze_sink.py, kafka_to_bronze.py
spark/streaming/realtime_aggregates.py
spark/streaming/clinical_metrics.py
spark/streaming/clickhouse_sink.py
spark/common/stream_metrics.py, clickhouse.py, mongo.py
spark/batch/mongo_backfill.py
sql/iceberg/create_stream_bronze_tables.sql, create_realtime_tables.sql
sql/clickhouse/schema.sql, live_schema.sql, views.sql
scripts/stream_gate.py, realtime_benchmark.py, checkpoint_demo.sh
tests/unit/test_realtime_aggregates.py, test_kafka_reader.py, test_stream_bronze_sink.py, test_mongo_store.py
Kiểm tra: make stream, rồi trace một encounter theo docs/demo-guide-vi.md
```

**TV3 — Lakehouse, truy vấn và website**

```text
spark/common/config.py, iceberg.py, trino.py
spark/batch/iceberg_maintenance.py, compact_tables.py
scripts/iceberg_metadata_cleanup.py, run_queries.py
sql/trino/queries.sql, analytics_queries.sql, live_room_occupancy.sql, live_visit_charts.sql
spark/analytics/advanced_gold.py, bucketing_experiment.py
spark/ml/length_of_stay.py
dashboard/hospital/server.py, demo_api.py, room_map.py
dashboard/hospital/static/demo.js, dashboard.js, patient-search.js, app.js
tests/unit/test_demo_api.py, test_hospital_api.py, test_iceberg_maintenance_args.py, test_advanced_gold.py
Kiểm tra: make query; mở tab SQL và chạy các ví dụ có sẵn
```

**TV4 — Dữ liệu nguồn và batch layer**

```text
generators/batch_generator/generate.py, schemas.py, config.yaml
generators/mimic_demo/convert.py, replay.py
generators/identity.py
spark/batch/generate_distributed.py
spark/batch/ingest_bronze.py
spark/batch/bronze_to_silver.py
spark/batch/silver_to_gold.py
spark/batch/run_pipeline.py
spark/batch/live_daily_gold.py
spark/common/bronze.py, normalization.py, data_quality.py
sql/iceberg/create_bronze_tables.sql, create_silver_tables.sql, create_gold_tables.sql
scripts/data_quality_demo.py, verify_bronze.py, run_gold.py
dashboard/quality_manager/server.py
tests/unit/test_batch_generator.py, test_bronze_to_silver.py, test_gold_metrics.py, test_data_quality.py
Kiểm tra: make generate-data, make batch, make query
```

### Cách cân bằng

- Hùng (TV1) làm toàn bộ demo. TV2–TV4 không demo, nhưng mỗi người có một phần
  report, một phần thuyết trình slide và một nhóm câu hỏi vấn đáp về các tab demo
  thuộc lát của mình; không ai chỉ lo slide hoặc chỉ lo tài liệu.
- Nếu một người đọc xong sớm, chuyển sang đọc chéo sâu hơn, không nhận thêm lát.
- Trước buổi bảo vệ, mỗi người tự trình bày lát của mình cho người đọc chéo nghe
  và trả lời 5 câu hỏi do người đó đặt.

---

## Lịch sử: lịch vận hành từ 21/11/2026

Theo yêu cầu mới ngày 19/11, Hùng hoàn thiện các task và tích hợp VPS/website,
không chờ bàn giao thêm từ TV2–TV4. Website Cloudflare đã nối VPS `homecoming`.
VPS đã bật chạy thử ngày 19/11. Lịch chính từ 21/11 dùng mô hình Poisson theo giờ, quy mô trung bình 5.315 lượt/ngày theo quy mô Bệnh viện Bạch Mai, Hà Nội.
Gate realtime có restart, API thật, Gold chạy lại và giao diện đã được kiểm chứng.
Cập nhật tiếp trong ngày 19/11: cụm Kubernetes mới đã qua batch, realtime,
scale 2→4 và phục hồi có tải. Kết quả đo ở `progress.md`.
Chi tiết vận hành: [docs/live-deployment.md](docs/live-deployment.md).

### Điều chỉnh ngày 19/11: Hùng tự hoàn thành ba task độc lập

Theo yêu cầu mới, **không giao thêm ba task nhỏ cho TV2–TV4**. Hùng/Codex đã
implement và kiểm tra local cả ba phần trong [đặc tả](docs/independent-tasks.md):

| Phần | Đầu ra | Kiểm chứng local |
|---|---|---|
| Lịch đến khám | `generators/stream_generator/daily_schedule.py`: config → lịch JSON, ID ổn định, giờ UTC | 7 unit tests; CLI chạy thật, timezone/đầu ngày/cuối ngày, input lỗi |
| Đối chiếu qua đêm | `data/samples/overnight_journey.json` + `scripts/verify_patient_journey.py` | 6 unit tests; CLI PASS=0, số sai=1, JSON/schema sai=2 |
| So sánh hai tuần | `sql/trino/department_week_comparison.sql` + `scripts/department_week_report.py` | 6 unit tests; thực thi file SQL bằng SQLite, đối chiếu output cố định |

Bằng chứng: `results/independent-tasks-20261119/summary.json` và log/output cùng
thư mục. Các công cụ chỉ dùng thư viện chuẩn; actual dùng thử comparator là
fixture tổng hợp, không phải kết quả pipeline thật. SQLite PASS chưa chứng nhận
Trino. Phần code này chưa commit/push và không được ghi nhận là đóng góp của TV2–TV4.

### Phân công còn lại

- **Hùng:** tích hợp code mới trên remote với bản local; nối ba công cụ vào
  pipeline, làm toàn bộ web/API, VPS/Cloudflare và scheduler có lưu tiến độ.
- **TV2–TV4:** giữ nguyên phần đóng góp đã có trên GitHub; không còn deadline
  20/11 cho ba task nhỏ. Nếu phát hiện lỗi trong code các bạn đã bàn giao, ghi
  rõ lỗi để phối hợp sửa; không tạo thêm việc chỉ để tăng số commit.
- **21–22/11:** mục tiêu kiểm tra tích hợp, qua ngày, restart/persistence,
  K8s/scale/recovery và fresh deploy. Gate chưa đạt phải ghi đúng là chưa đạt.
- **23/11:** mục tiêu bắt đầu mô phỏng hằng ngày sau khi các gate đạt; chưa tạo
  hoặc bật lịch tự động. Không suy ra hệ thống hoàn tất từ 19 unit tests local.

### Máy chủ và giới hạn đã quan sát

SSH alias `homecoming` truy cập được ngày 16/11. Có 16 CPU logic, khoảng 15 GiB RAM
(8,3 GiB khả dụng tại lúc kiểm tra), ổ `/` còn 17 GiB/226 GiB. Docker có sẵn,
không có container chạy; chưa tìm thấy `kubectl`/`cloudflared` trong PATH.
Chưa kiểm chứng đủ tài nguyên cho toàn stack hoặc scale 4 executor. TV1 phải
chốt profile RAM/disk và dành dung lượng cho dữ liệu trước triển khai; không tự
xóa image/volume của project khác. Không chạy benchmark tải lớn trên dịch vụ
hằng ngày; dùng môi trường/thời gian kiểm thử riêng.

Phương án triển khai: giao diện/API gateway trên Cloudflare; backend xử lý,
Kafka, Spark, MinIO/Iceberg, Trino, ClickHouse, Grafana/Prometheus trên máy chủ.
Nối backend qua kết nối có xác thực; giữ database nội bộ. Chưa tạo Cloudflare
deployment, tunnel hoặc lịch tự động. Mỗi bước triển khai phải ghi rõ điều đã
kiểm chứng; demo một máy chủ không chứng minh HA hoặc scale nhiều máy.

---

> Kế hoạch chia việc cho **4 thành viên ngang hàng**, không phân biệt lead/phó/member.  
> Mục tiêu: trong **9 tuần**, cả 4 người đều có **code chạy được mỗi tuần**, workload tương đối cân bằng, và cuối mỗi tuần hệ thống phải tiến thêm một mốc tích hợp rõ ràng.

---

# 1. Nguyên tắc chia việc

## 1.1 Không chia theo chức danh

Sử dụng ký hiệu:

- **TV1**
- **TV2**
- **TV3**
- **TV4**

Không có lead/phó/member. Mỗi người đều chịu trách nhiệm implement, test, review và integration.

---

## 1.2 Yêu cầu commit hàng tuần

Mỗi thành viên, mỗi tuần phải có ít nhất:

- **1 PR có code/config executable thực chất** được merge;
- ít nhất **1 test hoặc smoke check** liên quan trực tiếp tới phần mình làm;
- commit phải nằm trong một trong các loại:
  - Python/Scala application code;
  - Spark job;
  - SQL;
  - Kafka producer/consumer;
  - test code;
  - Docker/Kubernetes/Helm configuration;
  - dashboard provisioning JSON;
  - benchmark/load-test script;
  - automation script.

Các thay đổi sau **không được tính là task chính của tuần**:

- chỉ sửa README;
- chỉ update tài liệu;
- chỉ đổi tên file;
- format/lint đơn thuần;
- commit placeholder/TODO;
- chỉ review code người khác.

Documentation vẫn có thể cập nhật khi cần, nhưng không được dùng thay cho nhiệm vụ kỹ thuật.

---

## 1.3 Definition of Done cho một task

Một task chỉ được coi là hoàn thành khi:

1. code chạy được;
2. có cách reproduce bằng command/script;
3. có test hoặc validation;
4. không làm hỏng pipeline hiện tại;
5. được merge vào nhánh chính;
6. output của task dùng được bởi ít nhất một block tiếp theo trong pipeline.

---

# 2. Cách cân bằng workload

Kế hoạch cố tình không để một người làm mãi một mảng.

Trong 9 tuần, mỗi người đều phải chạm vào nhiều lớp:

- data generation;
- Spark batch;
- Lakehouse/Iceberg;
- Kafka/streaming;
- serving/query;
- Kubernetes;
- testing/benchmark;
- integration/hardening.

Mỗi tuần workload mục tiêu khoảng **6–8 story points/người**.

Quy ước gần đúng:

| Loại task | Story point |
|---|---:|
| Feature nhỏ + test | 2 |
| Component hoàn chỉnh | 3 |
| Integration giữa 2 service | 3 |
| Distributed/K8s component | 3–4 |
| Benchmark/fault-recovery | 3–4 |

Không cần chấm point tuyệt đối; mục đích là tránh tình trạng một người làm một service lớn còn người khác chỉ sửa dashboard/docs.

---

# 3. Kế hoạch 9 tuần

---

# Tuần 1 — Bootstrap + Data Model + Local Infrastructure

## Mục tiêu cuối tuần

Có thể chạy local:

```text
Synthetic schema
      +
MinIO
      +
Iceberg Catalog
      +
Trino
      +
Spark connectivity
```

và repo có cấu trúc đủ để 4 người làm song song.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Implement core Python data models/schema cho `patient`, `encounter`, `lab_result`; tạo generator bản nhỏ | Generate được dataset 1,000 patients; FK patient/encounter hợp lệ; có unit tests |
| **TV2** | Dựng `docker-compose` cho MinIO + Iceberg REST Catalog + network/volumes; bootstrap bucket | `docker compose up` chạy ổn; bucket warehouse tự tạo; health checks pass |
| **TV3** | Tạo Spark common module: config, SparkSession, Iceberg catalog config, S3/MinIO connector | Một Spark smoke job tạo/đọc được Iceberg test table |
| **TV4** | Dựng Trino + Iceberg catalog config; viết integration smoke query và script kiểm tra toàn stack | Trino query được Iceberg table do TV3 tạo; smoke test trả exit code đúng |

### Integration cuối tuần

```text
Spark
  ↓
Iceberg table on MinIO
  ↓
Trino SELECT
```

---

# Tuần 2 — Synthetic Big Dataset + Bronze Layer

## Mục tiêu cuối tuần

Có pipeline:

```text
Synthetic Parquet
      ↓
Spark
      ↓
Bronze Iceberg
      ↓
Trino
```

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Mở rộng generator cho `medication`, `vital`, `bed_event`; thêm configurable scale + deterministic seed | Generate được 10k/100k patients từ config; Parquet output; chạy lại cùng seed cho kết quả deterministic |
| **TV2** | Implement Iceberg Bronze schemas/tables + partition strategy + table bootstrap script | Tạo được toàn bộ `bronze.*`; table metadata lưu trên MinIO; Trino nhìn thấy |
| **TV3** | Implement Spark `ingest_bronze.py`: raw Parquet → Bronze; ingestion metadata; idempotent batch ID | Chạy lại cùng batch không duplicate ngoài thiết kế; log input/output rows |
| **TV4** | Implement batch validation harness + Trino verification queries + row-count/checksum integration test | Tự động kiểm tra source count vs Bronze count; phát hiện ingestion lỗi |

### Integration cuối tuần

```bash
make generate-data
make batch-bronze
make verify-bronze
```

phải chạy end-to-end.

---

# Tuần 3 — Silver + Gold Batch Pipeline

## Mục tiêu cuối tuần

Hoàn thành:

```text
Bronze
  ↓
Silver
  ↓
Gold
  ↓
Trino analytics
```

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Implement Silver transformations cho `patients` + `encounters`: normalize department, timestamps, dedup | Test được duplicate, invalid timestamp, department aliases |
| **TV2** | Implement Silver transformations cho `labs`, `medications`, `vitals`, `bed_events` | Dữ liệu typed/clean; abnormal lab flag đúng; invalid vital bị quarantine |
| **TV3** | Implement shared data-quality + quarantine framework cho Spark batch | Invalid rows có reason code; metrics `valid/invalid/duplicate` được emit |
| **TV4** | Implement Gold batch jobs: `hospital_hourly_metrics`, `department_daily_metrics`, `lab_daily_metrics`, `icu_occupancy` | Trino query được Gold; sample expected-value tests pass |

### Integration cuối tuần

Một command phải tạo được toàn bộ:

```text
raw
→ bronze
→ silver
→ gold
```

và chạy ít nhất 5 analytical SQL queries.

---

# Tuần 4 — Kafka + Event Simulator + Streaming Skeleton

## Mục tiêu cuối tuần

Live event đi được:

```text
Simulator
   ↓
Kafka
   ↓
Spark Structured Streaming
```

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Implement streaming event models + hospital event producer (`ADMISSION`, `DISCHARGE`, `LAB_RESULT`, `VITAL`,...) | Producer hỗ trợ `--rate`; event envelope đúng schema; deterministic seed |
| **TV2** | Dựng Kafka local stack + topic bootstrap + partition strategy + health/test scripts | Topics tự tạo; produce/consume smoke test pass; partition key theo patient |
| **TV3** | Implement Spark Structured Streaming Kafka reader: deserialize, schema validate, watermark, dedup | Consume live events; duplicate `event_id` bị xử lý; malformed event không crash job |
| **TV4** | Implement streaming Bronze sink + DLQ path + streaming integration test | Raw event ghi được xuống Iceberg; bad event vào DLQ/quarantine; test chạy liên tục 5 phút |

### Integration cuối tuần

```text
1000 events/s
→ Kafka
→ Spark
→ Bronze Iceberg
```

chạy ổn tối thiểu 10 phút.

---

# Tuần 5 — Realtime Analytics + ClickHouse + Grafana

## Mục tiêu cuối tuần

Có dashboard realtime thay đổi khi event chạy.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Implement realtime hospital-state aggregation: current patients, admission/discharge windows | Metrics thay đổi đúng theo known test event sequence |
| **TV2** | Implement realtime ICU/department/lab aggregations bằng Structured Streaming | Có `icu_occupancy`, `department metrics`, `abnormal labs last 15m`; event-time window hoạt động |
| **TV3** | Dựng ClickHouse schema + Spark/stream sink + retry/idempotency logic | Realtime rows query được trong vài giây; restart stream không tạo duplicate nghiêm trọng |
| **TV4** | Implement Grafana provisioning + datasource + 3 dashboard JSON: Overview, Realtime, Historical | `docker compose up` tự load dashboard; không cần click-config bằng tay |

### Integration cuối tuần

Demo:

```text
ADMISSION event
      ↓
Kafka
      ↓
Streaming
      ↓
ClickHouse
      ↓
Grafana

Current patients: N → N+1
```

---

# Tuần 6 — Kubernetes Migration

## Mục tiêu cuối tuần

Toàn bộ core platform chạy trên Kubernetes.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Kubernetes hóa MinIO + Iceberg Catalog + Trino: manifests/Helm values/PVC/config | Các service ready; Trino query Iceberg trên cluster |
| **TV2** | Dựng Strimzi Kafka trên K8s + KafkaTopic resources + producer deployment | Producer trong cluster push được events; broker restart vẫn recover |
| **TV3** | Dựng Spark Operator + `SparkApplication` cho batch và streaming jobs | Submit được batch SparkApplication và long-running streaming SparkApplication |
| **TV4** | Kubernetes hóa ClickHouse + Grafana + Prometheus + persistent volume/service config | Grafana và Prometheus truy cập được; ClickHouse giữ data qua pod restart |

### Integration cuối tuần

```bash
kubectl get pods -n hospital-lake
```

tất cả core service phải healthy và một flow:

```text
producer → Kafka → Spark → ClickHouse → Grafana
```

chạy trên K8s.

---

# Tuần 7 — Observability + Scale + Recovery

## Mục tiêu cuối tuần

Chứng minh K8s/distributed processing có ý nghĩa thật.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Instrument Spark batch + streaming custom metrics; expose throughput/latency metrics | Prometheus scrape được `rows/sec`, `events/sec`, batch duration |
| **TV2** | Implement Kafka lag monitoring + scalable load generator/load profiles | Có command tạo 100/1k/5k/10k events/s; Kafka lag hiển thị trên Grafana |
| **TV3** | Implement Spark scaling scripts/config; test 2→4 executors và collect throughput | Có script reproducible; đo được lag/throughput trước và sau scale |
| **TV4** | Implement failure-injection + recovery test harness cho Spark executor/service pods | Script tự kill pod, chờ recover, kiểm tra stream tiếp tục xử lý |

### Integration cuối tuần

Phải demo được:

```text
load ↑
→ lag ↑
→ executors ↑
→ throughput ↑
→ lag ↓
```

và:

```text
kill Spark executor
→ K8s restart/recover
→ stream tiếp tục
```

---

# Tuần 8 — Benchmark + End-to-End Reliability

## Mục tiêu cuối tuần

Có benchmark thật, script chạy lại được, không chỉ screenshot.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Implement batch benchmark runner cho 100k/500k/1M patients và 1/2/4 executors | Xuất machine-readable CSV/JSON: runtime, rows/s, CPU/memory nếu lấy được |
| **TV2** | Implement streaming benchmark runner cho 100/1k/5k/10k events/s | Ghi throughput, consumer lag, end-to-end latency theo profile |
| **TV3** | Implement Iceberg maintenance/performance jobs: compaction/small-file handling + benchmark before/after | Có measurable table/file-count/query improvement hoặc kết luận rõ nếu không cải thiện |
| **TV4** | Implement automated E2E regression suite: generator → batch → Kafka → stream → ClickHouse/Trino assertions | Một command chạy smoke/E2E và fail rõ block nào lỗi |

### Integration cuối tuần

Chạy:

```bash
make benchmark
make e2e
```

và thu được kết quả tái lập được.

---

# Tuần 9 — Hardening + Final Integrated Build

## Mục tiêu cuối tuần

Không thêm feature lớn mới. Tập trung biến toàn bộ thành một system ổn định để demo/chấm.

| Thành viên | Nhiệm vụ code | Acceptance criteria |
|---|---|---|
| **TV1** | Hardening data generation + batch pipeline: large-run bugs, memory issues, idempotency, deterministic demo dataset | Full batch pipeline chạy clean ít nhất 2 lần liên tiếp |
| **TV2** | Hardening Lakehouse/query path: Iceberg partitions, Trino query performance, MinIO persistence, failure cases | Restart storage/query pods không làm mất warehouse; query set pass |
| **TV3** | Hardening streaming path: restart Kafka/Spark, checkpoint recovery, DLQ, late/duplicate event tests | 30-minute stress run không crash; restart job resume được |
| **TV4** | Hardening K8s + serving layer: one-command deploy/reset/demo, dashboard provisioning, health gates | Fresh cluster → deploy → demo được bằng scripted commands, không config tay |

### Cross-integration bắt buộc

Trong tuần 9, mỗi thành viên phải sửa ít nhất **1 integration bug nằm ngoài module chính của mình**.

Ví dụ:

- TV1 sửa bug Spark ↔ Iceberg;
- TV2 sửa bug Kafka ↔ streaming;
- TV3 sửa bug ClickHouse/Grafana;
- TV4 sửa bug batch/Trino.

Mục đích: đảm bảo không ai chỉ hiểu một silo duy nhất.

---

# 4. Ma trận trách nhiệm tổng thể

| Mảng | TV1 | TV2 | TV3 | TV4 |
|---|---:|---:|---:|---:|
| Data generation | ●●● | ● | ● | ● |
| Spark batch | ●● | ●● | ●●● | ●● |
| Iceberg/Lakehouse | ● | ●●● | ●● | ●● |
| Kafka | ●● | ●●● | ●● | ●● |
| Structured Streaming | ●●● | ●● | ●●● | ●● |
| ClickHouse | ● | ● | ●●● | ●● |
| Grafana | ● | ● | ● | ●●● |
| Kubernetes | ●● | ●●● | ●●● | ●●● |
| Monitoring | ●● | ●●● | ●● | ●●● |
| Benchmark/Test | ●●● | ●●● | ●●● | ●●● |

`●●●` không có nghĩa là "owner cao hơn", chỉ có nghĩa người đó có nhiều task trực tiếp hơn trong mảng đó. Tổng effort 9 tuần phải tương đương nhau.

---

# 5. Khối lượng dự kiến theo tuần

Để tránh lệch workload:

| Tuần | TV1 | TV2 | TV3 | TV4 |
|---|---:|---:|---:|---:|
| 1 | 7 SP | 7 SP | 7 SP | 7 SP |
| 2 | 7 SP | 7 SP | 8 SP | 6–7 SP |
| 3 | 7 SP | 7 SP | 7 SP | 8 SP |
| 4 | 7 SP | 7 SP | 8 SP | 7 SP |
| 5 | 7 SP | 7 SP | 8 SP | 7 SP |
| 6 | 8 SP | 8 SP | 8 SP | 8 SP |
| 7 | 7 SP | 7 SP | 8 SP | 8 SP |
| 8 | 8 SP | 8 SP | 8 SP | 8 SP |
| 9 | 7 SP | 7 SP | 7 SP | 7 SP |

Sai lệch nhỏ là bình thường; nếu một task phát sinh lớn hơn dự kiến thì chuyển một subtask cho người có workload thấp hơn ngay trong tuần.

---

# 6. Quy tắc Git/PR

## Branch

Mỗi task dùng branch:

```text
feat/<week>-<short-name>
fix/<week>-<short-name>
bench/<week>-<short-name>
infra/<week>-<short-name>
```

Ví dụ:

```text
feat/w3-silver-encounters
infra/w6-strimzi-kafka
bench/w8-streaming-load
```

---

## PR

Mỗi PR phải ghi:

```text
What:
- Component được implement

How to run:
- command cụ thể

How tested:
- test/smoke command

Output:
- expected result
```

Không merge PR nếu không có cách chạy/test rõ ràng.

---

## Review

Không phân công vòng review chéo TV1–TV4. Agent của mỗi thành viên phải tự
spawn một agent độc lập để audit milestone/PR của mình theo **AGENTS.md §33**:
Claude dùng **Opus 4.8, effort high**; Codex dùng **gpt-6.1-sol-high**
(model `gpt-6.1-sol`, effort `high`).

Audit FAIL thì sửa, kiểm tra lại và audit lại. Audit PASS và các kiểm tra bắt buộc
đều pass thì agent tự merge PR, không chờ thành viên khác review hay hỏi lại
xác nhận. Phải merge đúng commit đã audit và tuân thủ branch protection.

Audit không thay thế task code cá nhân hay weekly integration gate.

---

# 7. Weekly Integration Gate

Không được coi một tuần là hoàn thành chỉ vì 4 branch đều có code.

Cuối mỗi tuần phải chạy một integration gate.

| Tuần | Gate |
|---|---|
| 1 | Spark → Iceberg → Trino |
| 2 | Generated Parquet → Bronze → verify |
| 3 | Bronze → Silver → Gold → analytical SQL |
| 4 | Simulator → Kafka → Streaming → Bronze |
| 5 | Event → Kafka → Spark → ClickHouse → Grafana |
| 6 | Full core flow chạy trên Kubernetes |
| 7 | Scale + pod failure recovery |
| 8 | Benchmark + automated E2E |
| 9 | Fresh deploy → full demo without manual patching |

Nếu gate fail thì ưu tiên sửa integration trước khi mở feature mới.

---

# 8. Phân bổ file/module chính

Phân bổ đọc code cuối kỳ: xem mục "Read list" ở đầu file. Đây chỉ là phân bổ ban đầu để tránh conflict. Không phải quyền sở hữu độc quyền.

## TV1

Chạm nhiều vào:

```text
generators/
spark/batch/
spark/streaming/realtime state
scripts/benchmark batch
```

## TV2

Chạm nhiều vào:

```text
infra/docker/
sql/iceberg/
infra/k8s/kafka/
load generator
```

## TV3

Chạm nhiều vào:

```text
spark/common/
spark/streaming/
infra/k8s/spark/
iceberg maintenance
```

## TV4

Chạm nhiều vào:

```text
sql/trino/
sql/clickhouse/
dashboard/grafana/
infra/k8s/observability/
tests/e2e/
```

Đến tuần 7–9 phải cross-module để tránh silo.

---

# 9. Deliverables sau 9 tuần

Sau tuần 9, cả nhóm phải có code cho toàn bộ:

```text
Synthetic Hospital Dataset
          |
          +------------------------+
          |                        |
          v                        v
      Spark Batch                Kafka
          |                        |
          v                        v
       Bronze              Structured Streaming
          |                        |
          v                        |
        Silver <-------------------+
          |
          v
         Gold
        /    \
       /      \
    Trino   ClickHouse
       \      /
        \    /
        Grafana
```

và:

```text
Docker/local
     +
Kubernetes
     +
Prometheus
     +
Benchmark
     +
Failure Recovery
     +
Automated E2E Tests
```

---

# 10. Tiêu chí công bằng cuối kỳ

Trước khi kết thúc project, kiểm tra lịch sử Git.

Mỗi thành viên phải có:

- code commit trong **cả 9 tuần**;
- feature code ở ít nhất **4 lớp khác nhau** của hệ thống;
- ít nhất **1 task Spark/data processing**;
- ít nhất **1 task streaming hoặc Kafka**;
- ít nhất **1 task K8s/infra executable**;
- ít nhất **1 task test/benchmark/integration**;
- ít nhất **1 integration bug fix ngoài module chính**.

Không để tình trạng:

```text
Một người: Spark + Kafka + K8s toàn bộ
Một người: dashboard
Một người: docs
Một người: slides
```

Kế hoạch này cố tình buộc cả 4 người đều có contribution kỹ thuật đủ rõ để nhìn vào Git history cũng thấy workload tương đối cân bằng.

---

# 11. Tóm tắt phân chia theo phase

```text
Weeks 1–3
=========
Build the Lakehouse
Data → Bronze → Silver → Gold → Trino

Weeks 4–5
=========
Build realtime path
Events → Kafka → Spark Streaming → ClickHouse → Grafana

Week 6
======
Move core system to Kubernetes

Week 7
======
Observability + scaling + failure recovery

Week 8
======
Benchmark + automated E2E

Week 9
======
Hardening + full integrated demo
```

Mọi tuần, cả **TV1–TV4 đều phải merge executable code**.

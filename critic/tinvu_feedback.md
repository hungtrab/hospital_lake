# Feedback của TV2 (Vũ Thường Tín): các điểm project còn yếu

Ngày: 05/12/2026. Đối chiếu với `main` tại `50ccc93` và nhánh
`feat/spark-ml-los` tại `8e035bf`.

- Mục 1–7: các điểm còn yếu.
- Mục 8: proposal, tức kế hoạch khắc phục chi tiết kèm phân công đề xuất.

## Nguồn đối chiếu

- **Rubric môn IT4043E:** lấy từ project BrainWatch của khóa trước
  (<https://github.com/pqhhust/Big-Data-Project>), file `docs/RUBRIC-COVERAGE.md`.
  File này đã bị xóa ở commit cuối `7f3ee77`; bản dùng ở đây đọc từ commit cha
  `def24fa`. Nhóm đó viết lại từ trang môn học tháng 5/2026, **không phải bản
  gốc của thầy**, nên cần đối chiếu với rubric hiện hành.
- Rubric gồm:
  - 5 thành phần bắt buộc;
  - 20 mục Spark chia 6 nhóm;
  - 4 phần báo cáo;
  - 11 mục Lessons Learned, mỗi mục viết theo 4 bước
    Problem → Approaches Tried → Final Solution → Key Takeaways.
- **Tài liệu nội bộ dùng để đối chiếu:** `plan.md` §23 và §33, `works.md`
  tuần 8–9 và §10, `progress.md`, `docs/benchmark.md`.

BrainWatch là đề tài EEG nên code không dùng lại được. Thứ dùng được là cách họ
gắn từng mục rubric với file code, lệnh chạy và mục báo cáo tương ứng.

---

## 1. Thành phần bắt buộc: 2 mục dễ bị trừ điểm

| Rubric | BrainWatch | HospitalLake | Vấn đề |
|---|---|---|---|
| Data processing | Spark 3.5 | Spark 3.5 | Đạt |
| Message queue | Kafka KRaft | Kafka KRaft + Strimzi | Đạt |
| Deployment (*"Docker alone is not encouraged"*) | AWS EKS | kind 1 node; website trên VPS chạy bằng Compose | Đạt, nhưng buổi demo nên chạy trên K8s chứ không phải Compose |
| **Database (NoSQL)** | Cassandra 4.1 | **ClickHouse** | ClickHouse là cơ sở dữ liệu OLAP dạng cột, truy vấn bằng SQL. Thường **không được xếp vào NoSQL**, nên mục này dễ bị trừ |
| **Distributed storage** | HDFS: 1 NameNode + 2 DataNode, RF=2 | MinIO `replicas: 1` (`infra/k8s/minio/platform.yaml`). Kafka 1 broker, `replication.factor: 1` (`infra/k8s/kafka/platform.yaml`) | Gọi là phân tán nhưng thực tế **chỉ có 1 bản**, không có replication |

**Đề xuất**

- **NoSQL:** hỏi thầy xem ClickHouse có được tính không. Nếu không, thêm một kho
  NoSQL nhỏ (Cassandra hoặc Redis) lưu trạng thái hiện tại của bệnh nhân theo
  `patient_id`, ghi từ `foreachBatch` đang có. Việc này cũng lấp được bảng
  `hospital_current_state` mà `plan.md` §7.3 đã đặt ra nhưng chưa làm.
- **Lưu trữ phân tán:**
  - MinIO chuyển sang chế độ distributed (4 pod, erasure coding);
  - Kafka chuyển sang 3 broker, RF=3, `min.insync.replicas: 2`;
  - nếu máy không đủ tài nguyên thì phải giải thích rõ trong báo cáo, không để
    người chấm tự phát hiện.

---

## 2. Spark: còn thiếu 6/20 mục

**Đã có (kèm vị trí trong code):**

- **Window function:**
  - cộng dồn theo giờ ở `spark/batch/silver_to_gold.py:112`;
  - `Window.partitionBy` ở `spark/streaming/realtime_aggregates.py`.
- **Hàm tổng hợp nâng cao:** `countDistinct`, `percentile_approx`.
- **Biến đổi nhiều tầng:** Bronze → Silver → Gold.
- **UDF:** `spark/streaming/realtime_aggregates.py:82`.
- **Join:** join thường; `left_semi` và `left_anti` trong
  `spark/common/data_quality.py`.
- **Partition pruning:** Iceberg partition theo `days()` / `months()`.
- **Persist:** `persist` / `unpersist`.
- **Structured Streaming:**
  - output mode append, update và complete;
  - watermark, xử lý dữ liệu trễ;
  - state qua `dropDuplicatesWithinWatermark`.
- **Exactly-once:** checkpoint kết hợp `MERGE INTO`, đã kiểm chứng.
- **Tổng hợp theo cửa sổ thời gian.**

**Còn thiếu:**

| Mục rubric | Hiện trạng | Cách bổ sung gợi ý |
|---|---|---|
| Pivot / unpivot | Không có | Bảng số ca nhập viện theo khoa × giờ (hoặc khoa × ngày trong tuần) |
| Custom aggregation (UDAF) | Không có `pandas_udf` hay `Aggregator` | Dùng `pandas_udf` dạng grouped-agg để tính histogram thời gian nằm viện hoặc phân vị thời gian chờ theo khoa |
| Broadcast join | Không có `F.broadcast` | Bảng capacity (5 khoa) trong `silver_to_gold.py:160` là bảng chiều rất nhỏ, chỉ cần thêm `F.broadcast(capacity_frame)` |
| Multi-join optimisation / `explain` | Không có lời gọi `explain()`; AQE không được cấu hình tường minh | Bật và ghi rõ AQE; lưu `explain(mode="formatted")` trước và sau khi tối ưu làm bằng chứng |
| Bucketing | Không có | Iceberg có sẵn `PARTITIONED BY (bucket(16, patient_id))`. BrainWatch bỏ mục này vì không có Hive metastore, còn mình làm được ngay |
| MLlib | Chưa có trên `main`. **TV1 đang làm** trên nhánh `feat/spark-ml-los` (`8e035bf`, 05/12, chưa merge): LinearRegression dự đoán thời gian nằm viện từ Silver | Merge nhánh này là đạt mục rubric. Có vài góp ý để bảo vệ được kết quả (mục 8, P3.5) |
| GraphFrames | Không có | Dữ liệu batch **không dùng được**: `bed_events` chỉ chuyển giường trong cùng một khoa (`generate.py:294-310`). Luồng realtime có di chuyển thật giữa ED/phòng khám và khoa nội trú (`generators/stream_generator/provincial.py:254-267`), từ đó dựng được đồ thị luồng người bệnh (mục 8, P3.6). BrainWatch bỏ mục này vì đề tài của họ không có đồ thị |

Các mục không nằm trên luồng xử lý chính có thể gom vào một script demo riêng,
như BrainWatch đã làm với `scripts/spark_advanced_demo.py`.

---

## 3. Báo cáo cuối: chưa có (việc lớn nhất)

Repo mới có slide và báo cáo checkpoint 1 (`docs/slides/checkpoint-1*.tex`) cùng
bộ slide giải thích. **Chưa có báo cáo cuối kỳ.** Rubric yêu cầu:

1. Problem Definition
2. Architecture and Design
3. Implementation Details
4. **Lessons Learned** gồm 11 mục, mỗi mục viết theo 4 bước:
   Data Ingestion, Data Processing with Spark, Stream Processing, Data Storage,
   System Integration, Performance Optimization, Monitoring & Debugging, Scaling,
   Data Quality & Testing, Security & Governance, Fault Tolerance.

Phần Lessons Learned đã có nhiều chất liệu thật, ghi ở `docs/benchmark.md`,
`next_step.md` và `progress.md`:

- Sink Bronze chạy `MERGE` trên toàn bảng mỗi micro-batch, gây OOM khi bảng có
  khoảng 660k dòng.
- Writer Iceberg ghi theo kiểu fanout làm driver 512 MiB bị OOM; đã sửa bằng
  `fanout-enabled=false`.
- Catalog SQLite báo lỗi `SQLITE_BUSY_SNAPSHOT` khiến stream liên tục restart.
- Trino bị OOM-kill ở khoảng phút 18 của lần stress test.
- Image `apache/spark:3.5.5-python3` chạy Python 3.8 nên annotation `list[dict]`
  bị lỗi.
- Test Gold sai khi chạy ở múi giờ +07.
- Bảng stream có quá nhiều file nhỏ; compaction gom 1.821 file thành 1.
- Phục hồi khi một executor bị ngắt lúc đang có tải.

Ngoài báo cáo còn cần:

- slide cuối;
- video demo (BrainWatch giới hạn tối đa 5 phút);
- danh sách đóng góp của từng thành viên.

---

## 4. Kế hoạch tuần 8 chưa làm xong

| Việc (`works.md` tuần 8, `plan.md` §23) | Hiện trạng |
|---|---|
| Batch benchmark 100k/500k/1M bệnh nhân × 1/2/4 executor | **Chưa chạy.** `docs/benchmark.md` ghi rõ "controlled batch size/executor comparisons … not yet certified". Hiện chỉ có một lần chạy 1.000 bệnh nhân |
| Streaming benchmark 100/1k/5k/10k event/s | Mới có 100 event/s trong 30 phút và 1.000 event/s trong 10 phút (gate tuần 4). `make benchmark` chỉ chạy một mức `--rate` mỗi lần, **chưa quét nhiều mức**, chưa đo ở 5k và 10k |
| `make e2e`: một lệnh chạy từ generator → batch → Kafka → stream → ClickHouse/Trino | **Không có target `e2e`** trong `Makefile`. Hiện chỉ có các bước rời (`k8s-smoke`, `stream-gate`, `scripts/live_gate.py`) |
| Gold `patient_timeline`, `hospital_current_state` (`plan.md` §7.3) | Chưa có; `silver_to_gold.py` mới ghi 4 bảng |

---

## 5. Bằng chứng và tài liệu

- **Thư mục `results/` nằm trong `.gitignore`.** Mọi bằng chứng mà README và
  `progress.md` trích dẫn đều **không có trên GitHub**, gồm `results/final-gate/`,
  `results/completion/`, `results/live-deploy/`, `results/k8s/`, `results/poisson/`…
  Người chấm clone repo về sẽ gặp link hỏng. Nên chọn các file JSON/log nhỏ và
  commit vào một thư mục riêng (ví dụ `artifacts/`), như BrainWatch làm với
  `artifacts/eks/`.
- **Tài liệu mâu thuẫn hoặc lỗi thời:**
  - `docs/benchmark.md` (16/11) vẫn ghi "Actual Kubernetes executor scaling,
    active-workload pod failure recovery … not yet certified", trong khi
    `progress.md` (19/11) báo đã chạy scale 2→4 và phục hồi khi đang có tải.
  - Mục *Status* trong `README.md` vẫn mô tả từ tuần 1–2.
  - `plan.md` §33 *Final Acceptance Checklist* chưa đánh dấu mục nào.
- **Chưa có bảng đối chiếu rubric.** Nên viết `docs/rubric-coverage.md`: mỗi mục
  rubric ghi kèm file/hàm, lệnh `make` và mục báo cáo tương ứng, và ghi rõ lý do
  với những mục cố ý không làm. Tài liệu này rẻ nhưng rất có lợi khi bảo vệ.

---

## 6. Đóng góp trên Git (`works.md` §10)

Tiêu chí cuối kỳ: mỗi thành viên có commit trong cả 9 tuần, có task
Spark/streaming/K8s/test-benchmark và ít nhất một bản sửa lỗi tích hợp ngoài
module chính.

Số commit (không tính merge) trên `main` tại `50ccc93`:

| Thành viên | Số commit | Ghi chú |
|---|---:|---|
| hungtrab | 58 | |
| frichickens | 35 | |
| Duck | 18 | |
| Vũ Thường Tín (TV2) | 14 | Bị tách thành 3 danh tính: `Nituv05` với hai email khác nhau, và `Vũ Thường Tín` |

Phần của TV2 cần làm:

- thêm `.mailmap` để gộp 3 danh tính, sửa email trên GitHub để commit được gắn
  vào đúng tài khoản;
- commit của TV2 hiện chỉ có vào 2 đợt: 24/10 (Silver clinical, Kafka local) và
  17/11 (5 commit clinical streaming aggregation). Task tuần 8 của TV2, quét
  streaming benchmark ở nhiều mức tải (mục 4), vẫn đang trống, nên nhận làm.

---

## 7. Thứ tự ưu tiên đề xuất

1. Báo cáo cuối kèm 11 mục Lessons Learned, slide và video demo.
2. Hỏi thầy về NoSQL. Nếu ClickHouse không được tính thì thêm Cassandra hoặc Redis.
3. Bổ sung 6 mục Spark còn thiếu: pivot, UDAF, broadcast + `explain`/AQE,
   bucketing Iceberg, MLlib, GraphFrames.
4. Chạy batch benchmark (kích thước dữ liệu × số executor) và streaming benchmark
   (quét nhiều mức tải); thêm `make e2e`.
5. Commit bằng chứng vào `artifacts/`; cập nhật README và `docs/benchmark.md`;
   viết `docs/rubric-coverage.md`.
6. Chạy MinIO và Kafka với nhiều replica trên K8s, hoặc giải thích giới hạn
   trong báo cáo.

Cách làm chi tiết cho từng việc nằm ở mục 8.

---

## 8. Proposal: kế hoạch khắc phục

Đây là đề xuất, **cần cả nhóm thống nhất** trước khi làm. Chưa có hạn nộp chính
thức nên kế hoạch chia theo giai đoạn, không gắn ngày cụ thể.

### Nguyên tắc

- **Không làm hỏng luồng đang chạy.** Tính năng mới đi bằng script/target riêng
  hoặc có cờ bật/tắt. Website trên VPS vẫn chạy bình thường.
- **Mỗi việc phải có đủ:** lệnh `make` để chạy lại, test, và bằng chứng commit
  vào `artifacts/`. Đúng tinh thần "chỉ ghi chạy được khi có lệnh tái lập" của
  `AGENTS.md`.
- **Chia việc cho cả 4 người**, để ai cũng đáp ứng tiêu chí `works.md` §10: có
  task Spark, streaming, K8s và test/benchmark.

### P0. Làm ngay, trước mọi việc khác

1. **Hỏi thầy 3 câu:**
   - ClickHouse có được tính là "Database (NoSQL)" không?
   - MinIO/Kafka chạy 1 node trên kind có chấp nhận được không, hay phải chạy
     nhiều node hoặc lên cloud?
   - Hạn nộp, định dạng và độ dài báo cáo; thời lượng demo.

   Câu trả lời quyết định P1 và P2 có cần làm hay không.
2. **Dọn ổ đĩa.** Máy dev hiện còn **9,2 GiB trống (96% đã dùng)**, không đủ cho
   benchmark 1M bệnh nhân hay cụm nhiều replica. Cần còn trống khoảng 30 GiB,
   hoặc chạy benchmark trên máy khác.
3. **Thống nhất phân công** (bảng cuối mục này) và tạo issue/branch cho từng gói việc.

### P1. Thêm kho NoSQL: Cassandra (bỏ qua nếu thầy chấp nhận ClickHouse)

**Vì sao chọn Cassandra thay vì Redis hay MongoDB:**

- Cassandra thiết kế theo Dynamo: consistent hashing, quorum N/R/W, hinted
  handoff. Khớp trực tiếp với bài L05–L06, nên dễ trình bày lý thuyết.
- Hợp với tải ghi nhiều.
- Ghi theo khóa chính là upsert, nên tự nhiên idempotent khi micro-batch bị
  replay sau restart.

**Schema đề xuất:**

```sql
CREATE KEYSPACE hospital WITH replication =
  {'class': 'SimpleStrategy', 'replication_factor': 3};  -- 1 nếu chỉ có 1 node

-- Trạng thái hiện tại của từng người bệnh: tra theo khóa, phản hồi mức mili-giây
CREATE TABLE hospital.patient_current_state (
  patient_id text PRIMARY KEY,
  encounter_id text, status text, department text, bed_id text,
  last_event_type text, last_event_time timestamp, updated_at timestamp
);

-- Hành trình của một lượt khám, sắp theo thời gian
CREATE TABLE hospital.encounter_timeline (
  encounter_id text, event_time timestamp, event_id text,
  event_type text, department text, payload text,
  PRIMARY KEY ((encounter_id), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time ASC, event_id ASC);
```

**Cách làm:**

- **Luồng ghi:**
  - thêm bước ghi Cassandra vào `foreachBatch` sẵn có trong
    `spark/streaming/realtime_aggregates.py`, dùng chính micro-batch đã
    validate/dedup, nên vẫn giữ nguyên một writer;
  - connector: `spark-cassandra-connector_2.12` bản 3.5.x cho Spark 3.5;
  - dùng `event_time` làm write timestamp. Cassandra giải quyết xung đột theo
    last-write-wins, nên sự kiện đến trễ không đè trạng thái mới hơn. Đây cũng
    là một ý hay cho phần Lessons Learned.
- **Luồng đọc:** API của dashboard tra trạng thái người bệnh và hành trình qua
  Cassandra theo khóa thay vì chạy truy vấn Trino. Đo độ trễ của hai cách để so sánh.
- **Triển khai:**
  - Compose: service `cassandra` trong profile realtime;
  - K8s: StatefulSet. Nếu đủ RAM (khoảng 1–1,5 GiB mỗi node) thì chạy 3 node
    để demo quorum: ghi/đọc `CONSISTENCY QUORUM`, tắt 1 node vẫn hoạt động.

**Tiêu chí hoàn thành:**

- Sự kiện ADMISSION xuất hiện trong Cassandra sau 1 micro-batch (khoảng 10–20 giây).
- Restart stream rồi replay không tạo dòng trùng: số dòng timeline bằng số
  `event_id` duy nhất.
- Sự kiện trễ không ghi đè trạng thái mới hơn.
- Có unit test cho hàm dựng dòng ghi, integration test opt-in và lệnh `make cassandra-smoke`.

**Ước lượng:** 3–4 ngày công.

### P2. Lưu trữ và Kafka phân tán thật

- **Cụm kind:** đổi `infra/k8s/kind.yaml` thành 1 control-plane + 3 worker; dùng
  pod anti-affinity để các replica nằm trên các node khác nhau.
- **MinIO:**
  - StatefulSet 4 replica, chạy
    `minio server http://minio-{0...3}.<headless-svc>.<ns>.svc.cluster.local/data`;
  - erasure coding cho phép mất 1 pod mà vẫn đọc/ghi được.
- **Kafka (Strimzi):**
  - `KafkaNodePool.replicas: 3`;
  - `default.replication.factor: 3`, `min.insync.replicas: 2`;
  - topic `replicas: 3`;
  - producer đã dùng `acks="all"` sẵn.
- **Demo:**
  - đang có producer chạy thì tắt 1 pod MinIO và 1 broker Kafka;
  - kết quả cần thấy: Trino vẫn trả kết quả, Bronze vẫn đủ mọi offset và mỗi
    offset đúng một lần;
  - dùng lại logic của `scripts/k8s_recovery.py`.
- **Phương án dự phòng** nếu thiếu tài nguyên (cần thêm khoảng 3–4 GiB RAM):
  - giữ 1 replica trên K8s;
  - chạy riêng một bài đo MinIO 4 node trên Compose;
  - ghi rõ giới hạn trong báo cáo.

**Ước lượng:** 2–3 ngày công.

### P3. Bổ sung 6 mục Spark còn thiếu

- Code đặt trong `spark/analytics/`, chạy bằng `make spark-advanced`.
- Mỗi mục có test riêng.
- Kết quả và `explain` lưu vào `artifacts/spark/`.

**P3.1 Broadcast join + AQE + `explain`** (nhanh nhất, nên làm trước)

- Dùng `F.broadcast(capacity_frame)` tại `spark/batch/silver_to_gold.py:160`.
- Trong `spark/common/iceberg.py`, bật tường minh:
  - `spark.sql.adaptive.enabled`;
  - `spark.sql.adaptive.coalescePartitions.enabled`;
  - `spark.sql.adaptive.skewJoin.enabled`.
- Thêm unit test kiểm tra plan có `BroadcastHashJoin`, như BrainWatch làm ở
  `test_patient_dim_join_uses_broadcast`.
- Lưu `explain(mode="formatted")` trước và sau khi tối ưu.

**P3.2 Bucketing bằng Iceberg**

- Tạo bản sao bucket của hai bảng fact lớn:
  - `silver.lab_results_bucketed`, `PARTITIONED BY (bucket(16, encounter_id))`;
  - `silver.vitals_bucketed`, cùng kiểu bucket.
- Bật hai cấu hình:
  - `spark.sql.sources.v2.bucketing.enabled=true`;
  - `spark.sql.iceberg.planning.preserve-data-grouping=true`.
- Join hai bảng theo `encounter_id`. Mục tiêu: plan không còn `Exchange`
  (storage-partitioned join).
- So sánh thời gian chạy và lượng dữ liệu shuffle với bản không bucket.
- Nếu Spark vẫn chèn `Exchange` thì ghi nhận đúng như vậy, và chuyển sang chứng
  minh bucket pruning khi lọc theo `encounter_id`.
- Có thể minh họa thêm *partition evolution* (bài L04) bằng
  `ALTER TABLE … ADD PARTITION FIELD`.

**P3.3 Pivot / unpivot**

- Pivot `silver.encounters` thành bảng khoa × giờ trong ngày:
  `groupBy("department").pivot("hour", list(range(24))).count()`. Truyền sẵn
  danh sách giá trị để Spark không phải quét thêm một lượt.
- Unpivot ngược lại bằng `DataFrame.unpivot` (Spark ≥ 3.4).
- Ghi kết quả ra Gold để Grafana vẽ heatmap.

**P3.4 UDAF**

- Viết `pandas_udf` dạng grouped-agg tính phân vị 90 của thời gian chờ hoặc
  thời gian nằm viện theo khoa.
- Test đối chiếu với `percentile_approx` để chứng minh kết quả đúng.

**P3.5 MLlib: hoàn thiện nhánh `feat/spark-ml-los` của TV1**

**Hiện trạng nhánh** (`8e035bf`, chưa merge):

- Pipeline: `Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler`
  → `LinearRegression`.
- Dữ liệu: `silver.encounters` + `silver.patients`; kết quả ghi ra
  `gold.length_of_stay_predictions`, có truy vấn Trino đi kèm.
- Kết quả đo: R² = 0,74; RMSE 36,07 giờ, so với baseline 70,95 giờ.

Merge nhánh này là đạt mục MLlib.

**Góp ý để bảo vệ được kết quả:**

1. **Giải thích đúng nguồn gốc R².**
   - Batch generator bốc thời gian nằm viện **đều trong một khoảng cố định theo
     `encounter_type`**: outpatient 0,5–3 giờ, emergency 2–12 giờ, inpatient
     24–240 giờ, ICU 24–336 giờ (`generators/batch_generator/generate.py:57-63`).
   - Vì vậy mô hình thực chất học lại 4 giá trị trung bình theo loại lượt khám.
   - `docs/ml.md` đang ghi "stay length depends mainly on department". Nên sửa
     thành `encounter_type`.
2. **Tính trần R² lý thuyết của bộ mô phỏng để so sánh.**
   - Bộ dự đoán tốt nhất có thể là trung điểm khoảng thời gian của từng
     `encounter_type`; tính R² của bộ dự đoán này trên cùng tập test.
   - Nếu R² 0,74 gần mức trần, có thể khẳng định mô hình đã học đúng quy tắc sinh
     dữ liệu. Câu trả lời này chắc hơn nhiều so với chỉ đưa ra con số R².
3. **Thêm tuning.** Bài L13 (learning outcome 4) dạy `ParamGridBuilder` +
   `CrossValidator`/`TrainValidationSplit`, nhưng nhánh hiện mới fit một lần với
   `regParam` cố định. Nên thêm grid cho `regParam`/`elasticNetParam`, và so
   sánh thêm với `RandomForestRegressor` hoặc `GBTRegressor`.
4. **Ghi rõ giới hạn đã biết.** Model chưa lưu lên MinIO vì image thiếu S3A, và
   chưa chạy trên K8s. Hai điểm này nên có trong báo cáo.

**Mở rộng tùy chọn (chỉ khi còn thời gian):** thêm một bài toán phân loại trên
dữ liệu mô phỏng Bạch Mai, dự đoán khả năng nhập nội trú lúc tiếp nhận.

- Feature: luồng cấp cứu/ngoại trú, nhóm bệnh, tuổi, giờ đến.
- Mô hình: `LogisticRegression`; đánh giá bằng AUC.
- Lợi thế: xác suất nhập viện thật của bộ mô phỏng đã biết
  (`generators/stream_generator/hanoi_mix.py:55-62`), nên có thể kiểm tra mô hình
  học đúng hay sai: hệ số lớn với "Tim mạch", gần 0 với "Khám sức khỏe".

**P3.6 GraphFrames: đồ thị luồng người bệnh**

- **Dữ liệu:** hành trình realtime trong Silver.
- **Đỉnh:** các khu/khoa (ED, phòng khám chuyên khoa, khoa nội trú, ICU).
- **Cạnh:** lượt người bệnh đi từ bước này sang bước kế tiếp trong cùng một
  lượt khám. Lấy bằng window function `lead` theo `event_time`; trọng số là số lượt.
- **Phân tích:**
  - `inDegrees` và `pageRank`: khoa nào hút nhiều người bệnh nhất, khoa nào có
    nguy cơ tắc nghẽn;
  - motif `(a)-[]->(b); (b)-[]->(c)`: các lộ trình phổ biến.
- **Package:** GraphFrames bản dành cho Spark 3.5.

**Ước lượng cả P3:** 4–5 ngày công.

### P4. Benchmark và E2E

**Batch: `scripts/batch_benchmark.py`, chạy bằng `make benchmark-batch`**

- Quét kích thước dữ liệu {100k, 500k, 1M bệnh nhân} × số executor {1, 2, 4}.
  Chạy trên SparkApplication của K8s, đổi `executor.instances` cho từng ô.
- Mỗi ô chạy ít nhất 2 lần trên **dữ liệu mới**. Lần replay sẽ bỏ qua bước ghi
  Bronze nên không được dùng để so tốc độ.
- Ghi ra JSON/CSV:
  - số dòng, số byte;
  - thời gian từng bước Bronze, Silver, Gold;
  - rows/s;
  - CPU và RAM lấy từ Prometheus.
- 1.000 bệnh nhân ứng với khoảng 36 nghìn dòng, nên 1M bệnh nhân là khoảng 36
  triệu dòng. Nếu không đủ tài nguyên thì dừng ở 500k và ghi rõ lý do.

**Streaming: mở rộng `scripts/realtime_benchmark.py`, chạy bằng `make benchmark-sweep`**

- Thêm tham số `--rates 100,1000,5000,10000`; mỗi mức chạy 5–10 phút, với 2 và
  4 executor.
- Ghi lại:
  - throughput của producer và consumer (tính từ chênh lệch offset Kafka);
  - lag lớn nhất và lag lúc kết thúc;
  - độ trễ p95;
  - CPU và RAM.
- Từ 5.000 event/s trở lên phải chạy ít nhất 2 process producer, vì 1 process
  mới đạt khoảng 9.600 event/s.
- **Kết luận cần rút ra:** mức tải bền vững cao nhất, tức mức cao nhất mà lag
  không tăng liên tục. Không suy diễn quá phạm vi đã đo (`plan.md` §23).

**E2E: `make e2e`**

- Các bước:
  1. sinh dữ liệu 100 bệnh nhân;
  2. chạy batch;
  3. kiểm tra số đếm trên Trino;
  4. gửi một chuỗi sự kiện đã biết trước;
  5. chờ xử lý;
  6. kiểm tra Bronze, Silver, ClickHouse (và Cassandra nếu đã làm P1).
- Nếu lỗi, thoát với mã ≠ 0 và in tên bước bị lỗi.
- Dùng lại logic của `scripts/live_gate.py`, `scripts/stream_gate.py` và `scripts/k8s.py`.

**Ước lượng:** 3–4 ngày công, phần lớn là thời gian chờ máy chạy.

### P5. Báo cáo cuối, slide, video

**Định dạng:** LaTeX. Đặt trong `docs/report/`, dùng lại cấu trúc và lệnh `make` của `docs/slides/`.

**Dàn ý, khớp với rubric:**

1. **Problem Definition**
   - bài toán;
   - vì sao là Big Data: phân tích 5V bằng số liệu thật của nhóm;
   - phạm vi và giới hạn; dữ liệu là dữ liệu giả lập.
2. **Architecture & Design**
   - Lambda hay Kappa, vì sao chọn Lambda;
   - vì sao chọn từng công nghệ và phương án đã loại;
   - sơ đồ hệ thống;
   - mô hình dữ liệu Bronze/Silver/Gold.
3. **Implementation Details**
   - batch, streaming, serving;
   - K8s;
   - kiểm soát chất lượng dữ liệu;
   - website và VPS.
4. **Evaluation**
   - benchmark (P4);
   - scale và phục hồi;
   - compaction;
   - giới hạn của các phép đo.
5. **Lessons Learned:** 11 mục, mỗi mục viết theo 4 bước.
6. **Kết luận.**
7. **Phụ lục**
   - bảng đối chiếu rubric;
   - hướng dẫn chạy;
   - đóng góp của từng người.

**Phân chia 11 mục Lessons Learned, kèm chất liệu sẵn có:**

| # | Mục | Chất liệu thật đã có | Người viết đề xuất |
|---|---|---|---|
| 1 | Data Ingestion | Bronze không ép kiểu, không làm mất dữ liệu nguồn; dedup theo offset; DLQ/quarantine | TV3 |
| 2 | Data Processing with Spark | Fanout writer gây OOM driver; image Spark chạy Python 3.8; P3 | TV3 |
| 3 | Stream Processing | `MERGE` toàn bảng gây OOM; watermark và dedup; exactly-once qua restart | TV2 |
| 4 | Data Storage | Iceberg partition; compaction 1.821 file → 1; time travel cho phân trang | TV1 |
| 5 | System Integration | Lỗi `SQLITE_BUSY_SNAPSHOT` của catalog; Cloudflare Tunnel ↔ VPS | TV1 |
| 6 | Performance Optimization | Trino OOM ở phút 18; probe chuyển sang HTTP; benchmark P4 | TV2 |
| 7 | Monitoring & Debugging | Prometheus, Grafana, `stream_metrics` | TV4 |
| 8 | Scaling | Scale 2 → 4 executor; quét mức tải P4 | TV4 |
| 9 | Data Quality & Testing | 36 kịch bản dữ liệu bẩn; test sai ở múi giờ +07; hơn 226 test | TV1 |
| 10 | Security & Governance | Đăng nhập admin cho dashboard; database chỉ mở loopback; dữ liệu giả lập; không commit secret | TV4 |
| 11 | Fault Tolerance | Phục hồi khi executor bị ngắt lúc có tải; checkpoint; P2 | TV2 |

**Slide và video:**

- slide khoảng 15 phút trình bày;
- video demo tối đa 5 phút: query lịch sử → sự kiện realtime → dashboard cập
  nhật → scale → phục hồi sau lỗi;
- tổng duyệt trên một cụm mới tạo, gắn tag `v1.0.0`.

**Ước lượng:** 4–5 ngày, cả nhóm cùng làm.

### P6. Bằng chứng, tài liệu, Git

**Thư mục `artifacts/`:**

- chỉ chọn file JSON/log tóm tắt, tổng dung lượng vài MB;
- chạy quét secret trước khi commit;
- **tuyệt đối không commit** `results/k8s/kubeconfig`, `.env`, hay file chứa
  tài khoản/mật khẩu admin (phải xem lại `account-check.json` trước);
- sửa link `results/...` trong README và `progress.md` sang `artifacts/...`.

**Tài liệu:**

- cập nhật `docs/benchmark.md` và mục Status trong README;
- đánh dấu checklist `plan.md` §33;
- viết `docs/rubric-coverage.md`, kèm `scripts/check_rubric_coverage.py` kiểm tra
  mọi file được trích dẫn đều tồn tại; chạy script này trong `make test`.

**Git:** thêm `.mailmap` để gộp các danh tính của cùng một người.

**Ước lượng:** 1–2 ngày công.

### Phân công đề xuất (cần nhóm thống nhất)

| Gói việc | Người đề xuất | Lý do |
|---|---|---|
| P1 Cassandra, P4 streaming sweep | **TV2 Tín** | Đã làm Kafka và clinical streaming; streaming benchmark là task tuần 8 của TV2. P1 cũng cho TV2 một task K8s (StatefulSet) |
| P3.1–P3.4 (broadcast/AQE, bucketing, pivot, UDAF) | **TV3 Duck** | Đã làm cấu hình Spark và Bronze ingestion |
| P3.5 MLlib | **TV1 Hùng** | Đang làm trên nhánh `feat/spark-ml-los` |
| P3.6 GraphFrames | **TV1 Hùng** hoặc **TV3** | Cần hiểu bộ mô phỏng Bạch Mai (`provincial.py`, `hanoi_mix.py`), phần do TV1 viết |
| P2 MinIO/Kafka phân tán, `make e2e` | **TV4 frichickens** | Đã làm observability trên K8s và Grafana |
| P4 batch benchmark, P6, biên tập báo cáo | **TV1 Hùng** | Nắm phần tích hợp, VPS và K8s |
| Lessons Learned | Theo bảng ở P5 | Mỗi người viết 2–3 mục thuộc mảng mình làm |

### Thứ tự thực hiện

1. **Giai đoạn 0:** P0. Hỏi thầy, dọn ổ đĩa, chốt phân công.
2. **Giai đoạn 1** (việc nhanh, ăn điểm ngay):
   - P3.1, P3.3, P3.4;
   - P6 (`artifacts/`, `rubric-coverage.md`, `.mailmap`);
   - dựng khung báo cáo;
   - bắt đầu P1.
3. **Giai đoạn 2:** hoàn thành P1, P2, P3.2, P3.5, P3.6.
4. **Giai đoạn 3:** P4. Benchmark chạy **sau** P2, để số đo phản ánh đúng hạ
   tầng cuối cùng.
5. **Giai đoạn 4:**
   - viết xong báo cáo và Lessons Learned, slide, video;
   - đóng băng code;
   - tổng duyệt trên cụm mới, gắn tag `v1.0.0`.

**Nếu thiếu thời gian, cắt theo thứ tự sau:**

- **Giữ:** P5, P3.1–P3.4, P6, và P1 nếu thầy không chấp nhận ClickHouse.
- P2 chuyển sang phương án dự phòng (giải thích trong báo cáo).
- P4 chỉ chạy 100k/500k bệnh nhân và 100/1k/5k event/s.
- P3.6 (GraphFrames) có thể bỏ, nhưng phải ghi lý do trong `rubric-coverage.md`.

# Feedback của TV2 (Vũ Thường Tín): các điểm project còn yếu

Ngày: 05/12/2026. Đối chiếu với `main` tại `50ccc93`.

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
| MLlib | Không có `pyspark.ml` | Dự đoán thời gian nằm viện hoặc khả năng nhập ICU từ dữ liệu Gold/Silver, dùng `VectorAssembler` + `LogisticRegression`/`RandomForest`, đánh giá trên tập holdout (`plan.md` §31 "Optional E") |
| GraphFrames | Không có | Dữ liệu `bed_events` có sẵn chuyển khoa, tạo thành đồ thị khoa → khoa; tính in-degree/PageRank để tìm khoa nhận chuyển nhiều nhất. BrainWatch bỏ mục này vì đề tài của họ không có đồ thị; đề tài của mình thì có |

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

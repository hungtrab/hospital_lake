# Đánh giá của TV4 (frichickens): HospitalLake so với tiêu chí data lake và yêu cầu milestone

Ngày: 10/12/2026. Đối chiếu với `main` tại `908b1ec` (đã gồm MongoDB event
store, PR #56 và #57). Mọi nhận định dưới đây đều được kiểm tra trên code; chỗ
nào là ước lượng thì ghi rõ.

**Cập nhật khi merge (`main` tại `38f3ae4`):** PR #61 (`b9ca99d`) đã làm ba đề
xuất của mục 4: `COMMENT` cho bảng và cột (`sql/iceberg/table_comments.sql`,
áp dụng sau mỗi lần chạy Gold), broadcast join cho bảng công suất khoa
(`spark/batch/silver_to_gold.py`) và `stddev_length_of_stay_hours` trong
`gold.department_daily_metrics`. Các dòng tương ứng ở mục 2, 3 và 4 được đánh
dấu "Đã làm". PR #61 không đổi cách tính ngày hay lọc loại lượt khám, nên D1 và
D2 ở mục 6 vẫn đúng.

**Cập nhật 11/12/2026 (`main` tại `5542fdc`):** nhiều mục bên dưới đã được làm,
xem bảng trạng thái ở mục 9. Các mục 1–8 giữ nguyên nội dung lúc viết.

Bộ tiêu chí lấy từ Inmon (data pond, metadata), Gorelik (*The Enterprise Big
Data Lake*), bài Lakehouse (CIDR 2021), *Fundamentals of Data Engineering* và
nguyên tắc FAIR. Mục 3 đối chiếu với "Guidelines for Milestone Project" của
môn học.

## 1. Dự án đã giải được vấn đề lớn của bài toán chưa?

Bài toán trong `plan.md` §1.2: dữ liệu bệnh viện nằm rải rác ở nhiều hệ thống
(tiếp đón, nhập/xuất viện, xét nghiệm, thuốc, ICU, giường), và cần một nền tảng
thống nhất cho cả phân tích lịch sử lẫn realtime.

Dự án đã giải được **phần đường ống dữ liệu**: nạp, làm sạch, lưu trữ và phục
vụ dữ liệu batch lẫn realtime trên Kubernetes. Các vấn đề nghiệp vụ khó nhất
thì chưa:

| Vấn đề lớn của bài toán thật | Hiện trạng | Vì sao chưa |
|---|---|---|
| Gom dữ liệu từ nhiều hệ thống khác nhau | Mọi nguồn đều đến từ bộ giả lập, dùng chung một bộ ID và một schema (`generators/`). MIMIC demo cũng chỉ là một nguồn | Không có hệ thống bệnh viện thật để nối vào. Phần khó nhất là ghép mã giữa các hệ thống và nhận ra cùng một bệnh nhân ở nhiều nơi, nhưng phần này không xuất hiện vì dữ liệu giả lập đã khớp sẵn |
| Một bức tranh thống nhất | Hai thế giới tách rời: quá khứ (batch, `bronze.*_raw` → `silver.*` → `gold.*`) và hiện tại (stream, `silver.realtime_*`), không ghép với nhau. Live không được nạp số bệnh nhân đang nằm viện từ batch | Lớp phục vụ chưa gộp batch với live, mới dừng ở mô tả. Đây là bước quan trọng của Lambda |
| Số liệu realtime đầy đủ | Sự kiện trễ quá watermark 10 phút (`kafka_reader.py:173`) bị loại khỏi Silver. Chúng chỉ còn trong `bronze.stream_events_raw`; Prometheus đếm số lượng (`hospital_stream_batch_late_events`) nhưng không biết là sự kiện nào. Generator tạo khoảng 2% sự kiện trễ | Chưa có job đếm bù từ Bronze. `mongo_backfill.py` chỉ chép những sự kiện **đã có** trong Silver sang MongoDB, nên không cứu được sự kiện trễ |
| Quyền riêng tư dữ liệu y tế | Trino không xác thực người dùng (`infra/docker/trino/config.properties` không có authenticator, chạy HTTP không mã hoá). Không che cột, không ghi nhật ký truy cập | Đồ án dùng dữ liệu giả lập nên chưa ưu tiên. Với bệnh viện thật thì thiếu phần này là không triển khai được |
| Người dùng thật dùng được | Có Grafana và website, nhưng chưa có bác sĩ hay điều dưỡng nào dùng thử | Không tiếp cận được người dùng thật |

Lý do chung: phạm vi đồ án (`AGENTS.md` §1, `plan.md` §1.3) là chứng minh kỹ
thuật Big Data (Lambda, Lakehouse, K8s, khả năng mở rộng, phục hồi sau lỗi),
không phải triển khai cho bệnh viện thật. Dữ liệu giả lập và thời gian 9 tuần
làm cho phần tích hợp và quản trị chỉ được làm ở mức minh hoạ.

## 2. Đối chiếu từng tiêu chí

| # | Tiêu chí | Mức | Bằng chứng | Còn thiếu |
|---|---|---|---|---|
| 2 | Chia vùng | Đạt tốt | Bronze 8 bảng → Silver 10 → Gold 5 (thêm 3 bảng tuỳ chọn). Có quarantine riêng (`bronze.stream_events_quarantine`, `silver.quarantine`, `silver.realtime_rejected`). Batch và live tách bạch | Không có vùng lưu trữ dài hạn (archive) |
| 6 | Định dạng mở | Đạt tốt | Parquet + Iceberg (chuẩn mở) + Iceberg REST catalog trên MinIO (S3 API). Spark và Trino cùng đọc một bảng. ClickHouse và MongoDB chỉ là bản sao để phục vụ; Iceberg là nguồn sự thật (`spark/common/mongo.py` docstring) | Không đáng kể |
| 9 | Gắn với mục đích cụ thể | Đạt | Mỗi bảng Gold trả lời một câu hỏi rõ ràng: công suất giường/ICU, số nhập viện, thời gian nằm viện, xét nghiệm bất thường, so sánh khoa. Website có `/api/gold`, Grafana có dashboard lịch sử. MongoDB có lý do đo được: tra hành trình một lượt khám mất trung vị 3 ms so với 4,8 s qua Trino (`artifacts/gke/mongodb/measurements.json`) | `silver.patients`, `silver.vitals`, `silver.medications` không có bảng Gold lõi nào dùng (chỉ ML tuỳ chọn và thí nghiệm bucketing), tức đang thu "phòng khi cần" |
| 5 | Dữ liệu đáng tin | Phần lớn đạt | Iceberg ACID: không có ghi dở dang. `ingest_bronze` kiểm tra schema chặt, sai là huỷ cả batch trước lần commit đầu. Silver kiểm tra dữ liệu, dòng lỗi vào quarantine kèm mã lý do. Khử trùng theo `event_id`. MERGE và upsert MongoDB (`$setOnInsert`) chạy lại không sinh trùng; đã đối chiếu Silver 53 927 = MongoDB 53 927 sự kiện. ClickHouse chỉ công bố snapshot đã ghi đủ (`published_snapshots`) | Sự kiện trễ bị bỏ **im lặng**, trái với `AGENTS.md` §14 "avoid silently dropping". Không có bước đối chiếu số giữa batch và live |
| 7 | Truy nguồn gốc, tái lập | Một phần | Tái lập tốt: generator có seed cố định, `make batch`, `_batch_id` cho phép chạy lại an toàn, snapshot Iceberg để xem lại phiên bản cũ, Bronze giữ nguyên dữ liệu thô để chạy lại, hạ tầng là code (`infra/k8s/`), số liệu báo cáo có file gốc trong `artifacts/` | Nguồn gốc dữ liệu chỉ có trên tài liệu (docs, ERD), không có công cụ tự ghi lại. Snapshot cũ mất sau khi `iceberg_maintenance` xoá |
| 4 | Tự phục vụ | Một phần | Trino SQL; website có SQL console chỉ đọc (user `hospital-demo-console`, `infra/docker/trino/rules.json`); Grafana dựng bằng code; truy vấn mẫu trong `sql/trino/*.sql` | Chưa có catalog nghiệp vụ, nên muốn tự lấy dữ liệu vẫn phải biết trước tên bảng và cột |
| 1 | Tìm được dữ liệu | Một phần | Iceberg REST catalog cho biết danh sách bảng, schema, snapshot; `SHOW TABLES` / `DESCRIBE` qua Trino. Bronze có `_source`, `_ingested_at`, `_batch_id`. Có `docs/data-model.md` | **Đã làm** ở PR #61: `COMMENT` cho bảng và cột (`sql/iceberg/table_comments.sql`). Còn thiếu: không có tìm kiếm, không ghi chủ sở hữu. Phép thử "người mới tìm được bảng trong 5 phút": làm được nếu đọc docs, nhưng catalog không tự giải thích được |
| 8 | Bảo mật, chi phí, vận hành | Vận hành tốt, bảo mật yếu | Vận hành: Prometheus + Grafana theo dõi pipeline (Kafka lag, sự kiện trễ, CPU); đã thử phục hồi khi kill pod/node trên GKE; có dọn snapshot và file mồ côi; `make gke-*` cho mọi thao tác demo. Mật khẩu để trong K8s Secret, không commit | Không có cảnh báo (`infra/k8s/prometheus/` không có rule hay Alertmanager). Không TLS. MinIO dùng một khoá chung. MongoDB 1 replica. Chi phí chưa đo |
| 3 | Phân quyền | Yếu | Trino có phân quyền theo file `rules.json`: user console chỉ đọc catalog `lakehouse`. MongoDB tách user `hospital_writer` (readWrite, cho Spark) và `hospital_reader` (read, cho website) (`infra/docker/mongodb/create-users.js`) | Trino không xác thực: người gọi tự khai tên user qua `X-Trino-User`, nên ai gọi được tới Trino cũng khai được user khác. Ngoài user console, mọi user đều `"allow": "all"`. Không phân quyền theo dòng/cột, không che dữ liệu nhạy cảm |

Theo FAIR:

- **F** (tìm được, tiêu chí 1): một phần, vì thiếu catalog nghiệp vụ.
- **A** (truy cập được, tiêu chí 3 và 4): một phần, vì tự phục vụ ổn nhưng phân
  quyền yếu.
- **I** (tương tác được, tiêu chí 6): đạt.
- **R** (tái sử dụng, tiêu chí 5 và 7): phần lớn đạt.

## 3. Đối chiếu với "Guidelines for Milestone Project"

Ký hiệu: **Có** = có code và bằng chứng; **Yếu** = có nhưng thiếu bằng chứng
hoặc không nằm trong luồng chính; **Chưa** = không có.

### 3.1 Yêu cầu kỹ thuật

| Yêu cầu | Mức | Project dùng gì |
|---|---|---|
| Lambda hoặc Kappa | Có | Lambda: nhánh batch và nhánh stream. Thiếu bước gộp batch với live ở lớp phục vụ (mục 1) |
| Apache Spark | Có | PySpark cho batch và Structured Streaming |
| Lưu trữ phân tán (HDFS hoặc tương đương) | Có | MinIO (S3) + Iceberg. Trên GKE: 4 pod MinIO (`infra/k8s/gke/minio-distributed.yaml`), chịu được mất 1 ổ khi mất node (`docs/gke.md`) |
| Message queue | Có | Kafka (Strimzi). Trên GKE: 3 broker, RF 3, `min.insync.replicas=2` (`docs/gke.md:14`). Manifest mặc định `infra/k8s/kafka/platform.yaml` vẫn là 1 broker, RF 1 |
| NoSQL | Có (yếu) | MongoDB event store (`spark/common/mongo.py`). Mới có 1 replica (`infra/k8s/mongodb/platform.yaml:34`) |
| Kubernetes hoặc Cloud | Có | GKE, các lệnh `make gke-*` |

### 3.2 Yêu cầu Spark

| Nhóm | Mục | Mức | Bằng chứng / còn thiếu |
|---|---|---|---|
| 1. Tổng hợp phức tạp | Window function, hàm tổng hợp nâng cao | Có | Cộng dồn `rowsBetween` (`spark/batch/silver_to_gold.py:112`), `row_number` khử trùng (`spark/batch/mongo_backfill.py:31`), `first().over()` (`spark/streaming/realtime_aggregates.py:109`), `percentile_approx` |
| | Pivot / unpivot | Có | `spark/analytics/advanced_gold.py`; unpivot dùng để kiểm tra lại tổng |
| | Hàm tổng hợp tự viết | Có | pandas UDAF tính percentile chính xác (`advanced_gold.py:61`), đối chiếu với `percentile_approx` |
| 2. Biến đổi nâng cao | Nhiều tầng, nối chuỗi thao tác | Có | Bronze → Silver → Gold |
| | UDF cho logic nghiệp vụ | Yếu | UDF duy nhất (`realtime_aggregates.py:82`) tách JSON, chưa phải logic nghiệp vụ |
| 3. Join | Broadcast join | Đã làm (PR #61) | `F.broadcast(capacity_frame)` trong `spark/batch/silver_to_gold.py`. Còn thiếu: chưa lưu plan `BroadcastHashJoin` vào `artifacts/spark/` làm bằng chứng |
| | Sort-merge join | Có | `spark/analytics/bucketing_experiment.py`: Exchange từ 2 xuống 0, plan trong `artifacts/spark/` |
| | Tối ưu nhiều join | Chưa | Không có gì về thứ tự join hay AQE |
| 4. Tối ưu hiệu năng | Partition pruning | Yếu | Bảng partition theo ngày (`sql/iceberg/create_bronze_tables.sql:35,56`), MERGE thêm điều kiện pruning (`spark/streaming/bronze_sink.py:43`), nhưng chưa đo số file được bỏ qua |
| | Bucketing | Có | Có plan; `docs/spark-advanced.md` ghi rõ chưa thấy nhanh hơn ở 1 000 bệnh nhân |
| | Cache / persist | Yếu | Có dùng (`advanced_gold.py:137`, `spark/batch/ingest_bronze.py:117`, `mongo_backfill.py:70`), chưa so sánh có và không cache |
| | Execution plan | Có | `explain(mode="formatted")` trong thí nghiệm bucketing. Thêm: batch 2 và 4 executor trên GKE (`artifacts/gke/batch-benchmark.json`) |
| 5. Streaming | Structured Streaming | Có | Luồng chính đang chạy trên GKE |
| | Nhiều output mode | Yếu | append/update/complete chỉ có trong `spark/streaming/clinical_metrics.py` (`make clinical-*`), không thuộc luồng chính đang deploy; luồng chính dùng `foreachBatch` |
| | Watermark, dữ liệu trễ | Yếu | Watermark 10 phút (`spark/streaming/kafka_reader.py:173`). Sự kiện trễ chỉ bị loại và được đếm, chưa đếm bù (mục 1) |
| | Quản lý state | Có | `dropDuplicatesWithinWatermark`, cửa sổ trượt 5 phút/1 phút, checkpoint; stress test chạy lại sau 33 s (`artifacts/stream/stress-light-probes-100/`) |
| | Exactly-once | Yếu | Checkpoint + đích ghi idempotent (MERGE theo offset Kafka/`event_id`, `ReplacingMergeTree`, `$setOnInsert`). Đã kiểm chứng mỗi sự kiện ghi một lần khi mất node (`artifacts/gke/node-failure.json`) và khi khôi phục catalog (`artifacts/stream/catalog-recovery.json`). Nên gọi là effectively-once; ghi ClickHouse/MongoDB không chung giao dịch với checkpoint (`AGENTS.md` §39) |
| 6. Phân tích nâng cao | Spark MLlib | Có | `spark/ml/length_of_stay.py`: Imputer → StringIndexer → OneHotEncoder → LinearRegression, so với RandomForest (`make ml`) |
| | GraphFrames | Chưa | Không có |
| | Thống kê, chuỗi thời gian | Yếu | Có percentile, trung bình, chuỗi giờ/ngày, cộng dồn, cửa sổ trượt. Chưa có `stddev`/`corr`, xu hướng, mùa vụ hay dự báo |

### 3.3 Điểm dễ bị hỏi vặn

1. Pivot, UDAF, bucketing và ML là job tuỳ chọn (`make spark-advanced`,
   `make spark-bucketing`, `make ml`), không chạy trong `make batch`. Khi demo
   phải chạy riêng hoặc chỉ vào `artifacts/spark/`.
2. Phần Spark nâng cao chỉ đo trên 1 000 bệnh nhân.
3. Output mode nằm ở `clinical_metrics.py`, không phải luồng đang chạy trên GKE.

## 4. Đề xuất, xếp từ rẻ đến đắt

Mục 1–3 nâng các tiêu chí data lake ở mục 2; mục 4–7 lấp các ô "Chưa"/"Yếu"
của mục 3. Chỉ mục 7 thêm thư viện mới.

1. **(Đã làm ở PR #61)** **Thêm `COMMENT` cho bảng và cột Silver/Gold** trong `sql/iceberg/*.sql`
   (`COMMENT ON TABLE`, `COMMENT ON COLUMN` qua Trino, hoặc
   `ALTER TABLE … ALTER COLUMN … COMMENT` qua Spark). `DESCRIBE` trên Trino sẽ
   hiện mô tả, nâng tiêu chí 1, 4 và chữ F của FAIR. Ước lượng nửa ngày, không
   đụng pipeline.
2. **Job đếm bù sự kiện trễ:** mỗi giờ đọc `bronze.stream_events_raw` vài giờ
   gần nhất, tách và kiểm tra bằng đúng `parse_kafka_events` /
   `validate_payload`, MERGE vào `silver.realtime_events` theo `event_id`, cập
   nhật `silver.realtime_encounters`; `mongo_backfill` sau đó chép sang MongoDB.
   Nâng tiêu chí 5 và sửa chỗ đang bỏ im lặng. Ước lượng 1–2 ngày.
3. **Bật xác thực mật khẩu cho Trino** (`password-authenticator` dạng file) và
   thu hẹp luật `"allow": "all"` theo vai trò (Spark ghi, website đọc, Grafana
   đọc). Nâng tiêu chí 3. Phải sửa mọi client (Spark, website, Grafana,
   scripts), nên cần cả nhóm thống nhất. Ước lượng 1–2 ngày.
4. **(Đã làm ở PR #61; còn thiếu file plan trong `artifacts/spark/`)** **Broadcast join có bằng chứng:** dùng `F.broadcast()` cho bảng công suất
   khoa ở `silver_to_gold.py:160`, lưu `explain()` cho thấy
   `BroadcastHashJoin` vào `artifacts/spark/`. Ước lượng vài giờ.
5. **Bằng chứng partition pruning:** `EXPLAIN ANALYZE` trên Trino (hoặc
   `explain()` trên Spark) cho truy vấn lọc theo ngày, so số file và byte đọc
   với truy vấn không lọc. Ước lượng vài giờ.
6. **(`stddev` đã làm ở PR #61; `corr` chưa)** **Thống kê:** thêm `stddev` / `corr` vào Gold (ví dụ tương quan tuổi và
   thời gian nằm viện). Ước lượng nửa ngày.
7. **GraphFrames:** đồ thị chuyển khoa (đỉnh = khoa, cạnh = lượt chuyển),
   chạy PageRank hoặc tìm đường chuyển khoa phổ biến. Thư viện mới nên cần cả
   nhóm đồng ý (`AGENTS.md` §5). Ước lượng 1–2 ngày.

Các ước lượng thời gian là của TV4, chưa đo.

## 5. Phát hiện thêm: batch và stream chưa nối, bản sửa hồ sơ bị mất

Bổ sung ngày 10/12/2026, cũng đối chiếu với `main` tại `908b1ec`. Mục này
chưa sửa code; đề xuất cần cả nhóm thống nhất.

### 5.1 Hai nhánh Lambda chưa nối: ba tình huống nguy hiểm

`publish()` (`spark/streaming/realtime_aggregates.py`) chỉ đếm lượt khám mà
stream đã thấy ADMISSION và chưa thấy DISCHARGE
(`seen_admission AND event_type <> 'DISCHARGE'`). Không có job nào nối batch
với stream, nên:

| Tình huống | Sai thế nào | Hậu quả với bài toán điều phối giường |
|---|---|---|
| Bệnh nhân nhập viện trước khi stream chạy | Không được đếm; giường ICU trống = `REALTIME_ICU_BEDS` − số stream đếm, nên bị thổi phồng | Báo còn giường ICU khi đã đầy |
| DISCHARGE đến trễ quá watermark 10 phút | Lượt khám không bao giờ đóng; `realtime_encounters` không tự dọn nên "bệnh nhân ma" tích luỹ | Báo ICU đầy giả, từ chối hoặc chuyển bệnh nhân không cần thiết |
| ADMISSION đến trễ | Bệnh nhân không bao giờ được đếm | Đếm thiếu |
| Batch Gold và live cho hai số khác nhau, không có đối chiếu | Silver và ClickHouse khớp nhau (418 = 418 trên GKE) nhưng cùng thiếu dữ liệu; không có cảnh báo | Sai mà không ai biết, mất niềm tin vào dashboard |

Trong mô phỏng hiện tại, tình huống đầu chưa xảy ra: batch phủ 2025-01-01 →
2026-09-01 (`generators/batch_generator/config.yaml`), stream bắt đầu với bệnh
viện rỗng từ 2026-11-21, và hai bên dùng mã khác nhau (`P00000001` so với
`P-<visit_id>`). Nó sẽ xảy ra khi triển khai ở bệnh viện thật. Sự kiện trễ đến
từ producer (`generators/stream_generator/event_models.py`,
`late_event_probability=0.02`); bộ giả lập trên website (`daily_service.py`)
không cố ý tạo sự kiện trễ.

### 5.2 Bản sửa hồ sơ ở batch sau bị đưa vào quarantine

Bệnh viện thật thường sửa sổ sách: sửa giờ xuất viện, khoa ghi nhầm, huỷ nhập
viện nhầm, gộp hồ sơ trùng (HL7 v2 có A08, A11, A13, A40). Project xử lý như
sau:

- Bronze nhận bản sửa nếu nó đến trong batch mới (`_batch_id` khác). Đúng.
- Silver gộp bản giống hệt nhau, nhưng cùng khoá mà khác nội dung thì **mọi**
  bản đều vào quarantine `DUPLICATE_KEY` (`spark/common/data_quality.py:31`,
  `spark/batch/bronze_to_silver.py:13`). Không phân biệt "xung đột trong cùng
  một batch" với "batch sau sửa batch trước".
- Hậu quả: sửa giờ xuất viện của lượt khám E123 làm E123 **biến mất** khỏi
  Silver và Gold thay vì được sửa.
- Stream không có loại sự kiện sửa hay huỷ; mã lượt khám gắn với bệnh nhân khác
  bị loại `ENCOUNTER_PATIENT_CONFLICT`.

Đề xuất sửa, không cần đổi schema (Bronze đã có `_ingested_at`, `_batch_id`):

1. Gộp bản giống hệt như cũ, nhưng mỗi phiên bản giữ thêm lần nạp gần nhất
   (`max(_ingested_at)`).
2. Theo từng khoá: **batch gần nhất chứa khoá đó quyết định nội dung**. Phiên
   bản cũ hơn không phải lỗi: không vào quarantine, đếm vào metric mới
   `superseded_rows` (vẫn còn nguyên trong Bronze để truy vết).
3. Hai phiên bản khác nhau trong cùng batch gần nhất vẫn là xung đột thật:
   giữ `DUPLICATE_KEY`.
4. Phiên bản mới nhất không hợp lệ thì vào quarantine với lý do của nó, **không**
   quay về bản cũ (nguồn đã nói bản cũ sai).
5. Dòng thiếu khoá (null hoặc rỗng) không bao giờ bị thay thế; vẫn vào
   quarantine `MISSING_<KEY>`.

Phải cập nhật cùng lúc: `docs/data-model.md:187,361`,
`docs/data-cleaning.md:60`, bất biến số dòng trong
`scripts/data_quality_demo.py:107` (cộng thêm `superseded_rows`),
`next_step.md:144` và test `tests/unit/test_bronze_to_silver.py`,
`tests/unit/test_silver_clinical.py`. Về lâu dài, nguồn nên gửi `updated_at`
hoặc `record_version` để không phụ thuộc thứ tự nạp; generator batch nên sinh
khoảng 0,5% bản sửa ở một batch sau để demo.

### 5.3 Lộ trình nối hai nhánh

| Phần | Làm gì | Sửa tình huống | Ước lượng |
|---|---|---|---|
| 1. Sửa sai từ Bronze | Mỗi giờ, trong tiến trình stream: đọc `bronze.stream_events_raw` lọc theo **`_ingested_at`** 6 giờ qua (không lọc theo `event_time`, để trễ bao lâu cũng bắt được); kiểm tra bằng `parse_kafka_events` + `validate_payload`; lấy sự kiện chưa có trong `realtime_events` / `realtime_rejected` / quarantine; ghi bằng chính `update_state()`. Chạy trong tiến trình stream để chỉ có một tiến trình ghi (catalog SQLite đã từng lỗi lock, `artifacts/stream/catalog-recovery.json`). Metric `hospital_stream_repaired_events` đặt cạnh "Rows dropped as late" | Bệnh nhân ma, đếm thiếu do trễ. Số hiện tại đúng lại sau tối đa khoảng 1 giờ; cửa sổ 5 phút đã công bố không tính lại | 1–2 ngày |
| 2. Đối chiếu | Ngay sau Phần 1, chỉ đọc, xuất qua cổng metric sẵn có (`stream:8090`): `hospital_unreconciled_events` (Bronze 24 giờ có mà Silver/rejected/quarantine không có), `hospital_stale_open_encounters` (mở quá `STALE_ENCOUNTER_HOURS=48`; generator tối đa 32 giờ), `hospital_census_drift` (Silver trừ ClickHouse). Panel Grafana đỏ khi khác 0. Không tự cho xuất viện (không suy đoán lâm sàng, `realtime_aggregates.py:27`) | Sai mà không biết; sự kiện mất hẳn hoặc quá khoảng 6 giờ | 0,5–1 ngày |
| 3a. View ghép | View Trino `gold.department_daily_unified`: trước mốc lấy batch Gold, từ mốc lấy live Gold, cột `source`; khoảng trống giữa hai mốc hiện rõ | Hai số khác nhau | 0,5–1 ngày |
| 3b. Nạp trạng thái ban đầu (tuỳ chọn) | Tại mốc T, MERGE lượt khám còn mở của `silver.encounters` vào `realtime_encounters`; bộ giả lập phải sinh DISCHARGE cho họ, nếu không họ thành bệnh nhân ma (Phần 2 sẽ bắt). Cần dùng chung mã bệnh nhân giữa batch và stream | Thiếu bệnh nhân lúc chuyển giao | 1–2 ngày |

Gói tối thiểu: Phần 1 + 3a. Gói nên làm: Phần 1 + 2 + 3a. Phần 3b chỉ cần khi
nói tới triển khai ở bệnh viện đang vận hành; trong mô phỏng có thể ghi rõ giới
hạn "bệnh viện mô phỏng bắt đầu rỗng từ 21/11/2026".

### 5.4 NoSQL: đạt tối thiểu, chưa thuyết phục

MongoDB đáp ứng ô "Database: NoSQL" (có trên GKE, nằm trong luồng chạy, có số
đo 3 ms so với 4,8 s, tách user đọc/ghi). Còn thiếu: 1 replica, không có
`make gke-kill-mongo`, không có test tích hợp với MongoDB thật. Bước rẻ nhất:
replica set 3 node + bài thử kill khi stream đang ghi (khoảng 1,5 ngày). Nếu
nhóm muốn NoSQL làm database vận hành chính, Cassandra thay được cả MongoDB lẫn
ClickHouse (Spark tính sẵn số dashboard; Trino connector Cassandra cho truy vấn
tuỳ ý, Grafana đã có datasource Trino), nhưng tốn khoảng 5–8 ngày và trái
`AGENTS.md` §5, §54 nếu không có quyết định của nhóm.

Các ước lượng ở mục 5 cũng là của TV4, chưa đo.

## 6. Lỗi xử lý dữ liệu khác

Bổ sung ngày 10/12/2026, đối chiếu với `main` tại `908b1ec`. Ngoài sự kiện trễ
(mục 5.1) và bản sửa hồ sơ bị quarantine (mục 5.2). Chưa sửa code.

### Mức cao: con số trên dashboard sai nghĩa

**D1. "Nhập viện" và thời gian nằm viện của batch trộn khám ngoại trú.**
`spark/batch/silver_to_gold.py` đếm mọi lượt khám, không lọc
`encounter_type`, cho `admissions`, `current_patients`, `unique_patients`,
`avg_length_of_stay_hours` và `bed_utilization`. Bộ giả lập batch có 40% lượt
ngoại trú dài 0,5–3 giờ, gán vào khoa nội trú
(`generators/batch_generator/generate.py:59`), dù config ghi "outpatient
encounters do not occupy beds". Hậu quả: "nhập viện" bị thổi phồng khoảng 40%;
thời gian nằm viện trung bình của khoa bị kéo xuống (TV4 ước tính khoa Tim mạch
khoảng 48 giờ so với khoảng 132 giờ của nội trú, tính theo trọng số profile,
chưa đo); `bed_utilization` tính cả người không nằm giường. Stream chỉ đếm
ADMISSION nội trú/ICU (`generators/stream_generator/provincial.py`), nên batch
và live đo hai thứ khác nhau dưới cùng tên `admissions`. Sửa: chỉ số giường và
thời gian nằm viện lọc `encounter_type IN ('inpatient','icu')`, ngoại trú thành
chỉ số riêng; áp dụng cả LOS percentile ở `spark/analytics/advanced_gold.py` và
`/api/gold`.

**D2. "Ngày" của batch theo UTC, của live theo giờ Việt Nam.** Batch dùng
`to_date(...)` với session UTC (`silver_to_gold.py`), nên một ngày batch là
07:00 hôm đó đến 07:00 hôm sau theo giờ Việt Nam. `spark/batch/live_daily_gold.py`
dùng `Asia/Ho_Chi_Minh`. Cùng nhãn `date` nhưng lệch 7 giờ: bệnh nhân vào lúc
02:00 ngày 5 bị tính vào ngày 4. Ảnh hưởng `department_daily_metrics`,
`lab_daily_metrics`, `/api/gold`, Grafana lịch sử và view ghép (mục 5.3, Phần
3a). Sửa: `to_date(from_utc_timestamp(..., 'Asia/Ho_Chi_Minh'))` cho các bảng
theo ngày.

### Mức trung bình–cao: mất dữ liệu dây chuyền

**D3. Một trường sai làm mất cả hồ sơ.** Lượt khám có giờ xuất viện trước giờ
nhập viện (bộ giả lập cố ý tạo 0,2%) bị quarantine nguyên lượt, nên lần nhập
viện không được đếm dù giờ nhập viện hợp lệ. Mọi xét nghiệm, giường, thuốc, sinh
hiệu của lượt khám đó bị `UNKNOWN_ENCOUNTER` (`spark/batch/bronze_to_silver.py:165`).
Tương tự, bệnh nhân sai giới tính kéo theo mọi lượt khám (`UNKNOWN_PATIENT`) và
toàn bộ dữ liệu lâm sàng. Quarantine không phân biệt lỗi gốc với bị kéo theo.
Sửa (cần nhóm thống nhất): giữ bản ghi và đánh dấu trường sai (ví dụ để
`discharge_time` null kèm cờ `discharge_time_invalid`); bản ghi con chỉ bị loại
khi cha thật sự không tồn tại, còn cha bị cách ly thì dùng mã riêng như
`PARENT_QUARANTINED`.

### Mức trung bình: số giường không khớp nguồn

**D4. Công suất giường cấu hình rời khỏi bộ giả lập.** Stream: `.env.example`
đặt `SIM_PROFILE=bach-mai-v1` (ICU 160 giường,
`generators/stream_generator/provincial.py:91`) nhưng `REALTIME_ICU_BEDS=20`,
nên giường ICU trống có thể âm; chỉ `infra/deploy/compose.live.yml` đặt 160.
Batch: bộ giả lập không giới hạn số người nằm cùng lúc theo công suất, còn
`GOLD_BED_CAPACITIES` cố định (ICU=20) bất kể quy mô. TV4 ước tính khoảng 3
bệnh nhân ICU cùng lúc ở 1 000 bệnh nhân, tăng tuyến tính theo quy mô; ở bộ
4,7 triệu bệnh nhân `occupancy_rate` có thể vượt 1 rất xa (chưa kiểm tra trên
dữ liệu GKE). Sửa: lấy công suất từ một nguồn (profile) và cảnh báo khi vượt
công suất.

**D5. Batch không theo dõi chuyển khoa.** Silver `encounters` chỉ có một
`department`; Gold tính toàn bộ thời gian nằm vào khoa đó. Bộ giả lập batch chỉ
chuyển giường trong cùng khoa (`generate.py:303`), nên lỗi bị che. Stream thì đi
theo TRANSFER. Ở bệnh viện thật (ER → khoa → ICU), công suất ICU của batch sẽ
sai. Sửa: tính công suất từ các khoảng thời gian trong `bed_events`.

### Mức thấp–trung bình

**D6. Stream xử lý trùng `event_id` không nhất quán.** MERGE vào
`silver.realtime_events` khớp theo cặp (`event_id`, `event_time`)
(`spark/streaming/realtime_aggregates.py`), nên một `event_id` gửi lại sau hơn
10 phút với `event_time` khác thành dòng thứ hai và live Gold đếm hai lần. Hai
bản cùng `event_id` khác nội dung: stream giữ bản đầu và bỏ im lặng bản sau,
còn batch quarantine `DUPLICATE_KEY`. Sửa: khớp theo `event_id` (vẫn giới hạn
theo khoảng `event_time` để Iceberg bỏ qua file) và đưa bản xung đột vào
`silver.realtime_rejected`.

### Thứ tự sửa đề xuất

1. D2 (vài giờ, ít rủi ro).
2. D1 (khoảng 1 ngày, phải sửa test Gold).
3. Bản sửa hồ sơ (mục 5.2).
4. D3 (cần nhóm thống nhất).
5. D4.
6. D5, D6.

D1 và D2 nên sửa trước view ghép (mục 5.3, Phần 3a); nếu không, view sẽ đặt
cạnh nhau hai con số khác định nghĩa. Các ước lượng ở mục 6 là của TV4, chưa đo.

## 7. Độ phủ theo use case thật

Bổ sung ngày 10/12/2026, đối chiếu với `main` tại `3d09434`. Các mục trên rà
theo đường đi của dữ liệu (nạp, làm sạch, tổng hợp). Mục này rà theo ba tình
huống sử dụng thật của bệnh viện. Điểm đánh dấu **MỚI** là phát hiện thêm.

### 7.1 Khách hiện tại

| Tình huống | Kết quả |
|---|---|
| Bệnh nhân mới đến, nhập viện | Stream đếm đúng nếu sự kiện không trễ (mục 5.1) |
| Khám ngoại trú, không nhập viện | Stream không đếm (đúng); batch đếm vào "nhập viện" (D1) |
| Chuyển khoa, xuất viện | Stream theo TRANSFER; batch không theo (D5); xuất viện trễ sinh bệnh nhân ma (mục 5.1) |
| Đang nằm viện lúc hệ thống bắt đầu chạy | Không được đếm (mục 5.1, Phần 3b) |
| Nhập tay trên website | Ổn: chống gửi trùng theo `request_id`, khoá lạc quan bằng `revision` (`generators/stream_generator/manual_visits.py`). Chỉ có ba thao tác: nhập viện, chuyển khoa, xuất viện |
| **MỚI:** xét nghiệm/sinh hiệu của lượt khám không tồn tại | Stream vẫn nhận, vì `update_state` chỉ kiểm tra xung đột chủ sở hữu và sự kiện sau xuất viện; batch quarantine `UNKNOWN_ENCOUNTER`. Hai nhánh xử lý khác nhau |
| Bệnh nhân cũ quay lại | Ba không gian mã tách rời: batch `P00000001`, giả lập `P-<visit_id>`, nhập tay `P-MAN-<code>`. Một người quay lại không bao giờ được nhận ra là cùng người |

### 7.2 Khách quá khứ

| Tình huống | Kết quả |
|---|---|
| Nạp lịch sử: file → Bronze → Silver → Gold | Kiểm tra schema tốt; còn D1, D2, D3, D4 (mục 6) |
| Số liệu lịch sử tổng hợp | Có: `/api/gold`, Grafana lịch sử |
| **MỚI:** xem lịch sử của một bệnh nhân | Website chỉ đọc `silver.realtime_events`, `silver.realtime_encounters`, `bronze.stream_events_raw` và các bảng Gold (`dashboard/hospital/server.py`), không bao giờ đọc `silver.encounters`. Tra một bệnh nhân chỉ thấy các lần khám từ stream; lịch sử batch chỉ có dạng số tổng |
| Lưu trữ lâu dài | `spark/batch/iceberg_maintenance.py` xoá snapshot cũ, nên mất khả năng xem lại "dashboard hôm đó hiện gì" sau thời hạn giữ |

### 7.3 Cập nhật hiện tại và quá khứ

| Tình huống | Kết quả |
|---|---|
| Sửa hồ sơ cũ bằng batch sau | Bị quarantine, bản ghi biến mất (mục 5.2) |
| Sửa file cũ và nạp lại cùng `batch_id` | `spark/batch/ingest_bronze.py` báo lỗi; phải nạp với `batch_id` mới |
| Bù sự kiện trễ | Chưa có; thiết kế ở mục 5.3, Phần 1 |
| Sửa thông tin lượt khám đang diễn ra (ví dụ ghi nhầm khoa) | Stream không có sự kiện "sửa"; website chỉ có ba thao tác. Chỉ có thể giả làm TRANSFER, sai nghĩa |
| Huỷ nhập viện/xuất viện nhầm (HL7 A11, A13) | Không hỗ trợ ở stream lẫn website |
| Gộp hai hồ sơ của cùng một người (HL7 A40) | Stream loại `ENCOUNTER_PATIENT_CONFLICT`; batch không có cơ chế gộp |
| **MỚI:** bản sửa có lan tới lớp phục vụ không | Gold batch: có (ghi đè toàn bộ). Live Gold: có (tính lại mỗi giờ). ClickHouse: chỉ snapshot mới. MongoDB: **không bao giờ**, vì ghi bằng `$setOnInsert` (`spark/common/mongo.py`): document đã có thì không cập nhật. Thiết kế cố ý để chạy lại không sinh trùng, nhưng bản sửa không bao giờ tới MongoDB |
| **MỚI:** xoá dữ liệu (nhập nhầm người, yêu cầu quyền riêng tư) | Không có đường xoá: Bronze chỉ thêm, snapshot Iceberg giữ bản cũ tới khi hết hạn, MongoDB và ClickHouse không có lệnh xoá. Với dữ liệu y tế thật, đây là yêu cầu pháp lý (Nghị định 13/2023/NĐ-CP về bảo vệ dữ liệu cá nhân) |

### 7.4 Tóm tắt

| Use case | Mức phủ của rà soát | Hệ thống hiện tại |
|---|---|---|
| 1. Khách hiện tại | Phần lớn | Chạy được; sai ở sự kiện trễ, lúc chuyển giao, bệnh nhân quay lại |
| 2. Khách quá khứ | Phần lớn | Có số tổng; không xem được lịch sử từng bệnh nhân |
| 3. Cập nhật | Đủ để thấy vấn đề | Gần như chưa hỗ trợ: sửa thì mất bản ghi, không có huỷ/gộp/xoá, MongoDB không nhận bản sửa |

Hệ thống xử lý tốt luồng một chiều: dữ liệu mới đến và lịch sử nạp một lần.
Việc cập nhật dữ liệu đã có (sửa, huỷ, gộp, xoá), vốn là việc hằng ngày ở bệnh
viện thật, gần như chưa được thiết kế.

Chưa rà: dữ liệu MIMIC (`generators/mimic_demo/convert.py`), thứ tự các sự kiện
cùng một mili giây, và ghi đồng thời giữa stream và batch khi cả hai cùng chạy.

## 8. "Sao không stream hết dữ liệu quá khứ?": Lambda có đứng vững không

Bổ sung ngày 11/12/2026, đối chiếu với `main` tại `1c57e45`.

### 8.1 Vấn đề

Hai bộ giả lập hiện là **hai bệnh viện độc lập chạy song song** (mục 5.1, 7.1):
batch là quá khứ của bệnh viện A, stream là hiện tại của bệnh viện B. Không có gì
buộc phải dùng batch: đổi các dòng lịch sử thành sự kiện rồi đẩy qua Kafka, nhìn
bề ngoài vẫn được. Thế giới stream cũng không bao giờ cần batch. Vì vậy thiết kế
hiện tại **không trả lời được** câu "tôi stream hết data quá khứ là được, các bạn
đang làm gì?".

Câu gợi ý đó là kiến trúc **Kappa**, một lựa chọn hợp lệ. Câu trả lời đúng không
phải "Kappa không làm được" mà là "với bài toán này Lambda hợp hơn vì…", và các
lý do chỉ thuyết phục khi project **cho thấy chúng xảy ra**.

### 8.2 Lý do cần batch và mức thể hiện hiện tại

| Lý do | Đã thể hiện? |
|---|---|
| 1. Quá khứ không tồn tại dưới dạng sự kiện: hệ thống cũ chỉ xuất trạng thái cuối (một dòng lượt khám có giờ vào, giờ ra), không có chuỗi sự kiện. Đổi thành sự kiện là tự tạo dữ liệu | Chưa: không có "hệ thống cũ chuyển sang hệ thống mới" |
| 2. Stream trong project sẽ vứt bỏ quá khứ: watermark 10 phút (`spark/streaming/kafka_reader.py:173`) loại mọi sự kiện có `event_time` cũ. Muốn phát lại lịch sử phải chạy một job không watermark, mà job đó thực chất là batch | Chứng minh được ngay bằng code hiện có; demo: đẩy vài sự kiện cũ vào Kafka, panel Grafana "Rows dropped as late" tăng |
| 3. Tính lại khi đổi định nghĩa chỉ số (ví dụ sửa D2): batch ghi đè Silver/Gold, khoảng 3 giờ trên 4 executor. Kappa phải phát lại log Kafka nhiều năm, và Kafka phải giữ được từng ấy dữ liệu | Một nửa: có số đo batch. Minh hoạ: ở tốc độ đã thử 100 sự kiện/s, 131,6 triệu dòng mất khoảng 15 ngày; tốc độ tối đa của stream chưa đo |
| 4. Batch sửa chỗ stream sai: sự kiện trễ (2%), hồ sơ được sửa sau | Chưa: chưa có job đếm bù (mục 5.3, Phần 1), bản sửa còn bị quarantine (mục 5.2) |
| 5. Phân tích cần cả tập dữ liệu: percentile thời gian nằm viện, huấn luyện ML, pivot | Có (`spark/analytics/advanced_gold.py`, `spark/ml/length_of_stay.py`) |

Hiện mới có lý do 5 và một nửa lý do 3; các lý do mạnh nhất (1, 2, 4) chưa thể
hiện được.

### 8.3 Cách khắc phục

Kịch bản **một bệnh viện, một dòng thời gian** trong `docs/report-plan.md` mục 2:

- Trước T0: hệ thống cũ chỉ có database và file xuất, nên phải nạp bằng batch
  (lý do 1).
- Tại T0: khoảng 3.500 bệnh nhân đang nằm viện; stream bắt đầu từ con số batch
  cung cấp. Đây là chỗ hai nhánh phải nối nhau.
- Sau T0: stream cho số tức thời; batch đếm bù sự kiện trễ và nhận file sửa đổi
  (lý do 4).
- Đổi định nghĩa chỉ số thì chạy lại batch, không phát lại Kafka (lý do 3).

### 8.4 Câu trả lời đề xuất

> Stream hết dữ liệu quá khứ là cách của kiến trúc Kappa, và nó hợp lệ. Nhóm chọn
> Lambda vì: (1) hệ thống cũ chỉ xuất bản ghi trạng thái cuối, không có chuỗi sự
> kiện, đổi thành sự kiện là tự tạo dữ liệu; (2) nhánh stream dùng watermark
> 10 phút để có số nhanh, nên sự kiện quá khứ bị loại vì quá trễ, muốn phát lại
> phải chạy một job không watermark, mà đó chính là batch; (3) khi sửa định nghĩa
> chỉ số hoặc nhận hồ sơ được sửa, batch tính lại toàn bộ trong khoảng 3 giờ, không
> cần giữ và phát lại log Kafka nhiều năm. Stream lo số "bây giờ", batch lo số
> đúng và sửa chỗ stream sai.

Câu (2) nói được ngay. Câu (1) và (3) chỉ thuyết phục khi đã có kịch bản một bệnh
viện và job đếm bù.

### 8.5 So sánh với dự án EEG (BrainWatch): stream đọc kết quả của batch

Đối chiếu với `pqhhust/Big-Data-Project` (`CODE_PLAN.md`,
`src/brainwatch/processing/speed_layer.py`, `src/brainwatch/processing/gold_layer.py`).
Mới đọc các file này, chưa rà toàn bộ repo.

- **Stream** chấm điểm bất thường EEG theo từng bệnh nhân (cửa sổ 1 phút, trượt
  30 giây) và ghi cảnh báo vào Cassandra. Cần vài giây.
- **Batch** dựng Bronze → Silver → Gold. `materialize_patient_enrichment`
  (`gold_layer.py:63`) lấy bối cảnh mới nhất của từng bệnh nhân (có xét nghiệm
  nguy kịch không, số lần đổi thuốc trong 24 giờ) và ghi vào bảng
  `patient_state` của Cassandra.
- **Chỗ nối:** stream đọc `patient_state` khi chấm điểm. Không có batch thì stream
  chấm điểm thiếu bối cảnh, nên câu "tại sao cần batch" có câu trả lời cụ thể.

| | EEG | HospitalLake |
|---|---|---|
| Stream dùng kết quả batch | Có (bối cảnh bệnh nhân) | Không |
| Một nhóm bệnh nhân cho cả hai nhánh | Có | Không (mục 8.1) |
| Hướng nối | Batch cung cấp dữ liệu cho stream | Chưa nối; đề xuất "batch sửa stream" (mục 5.3) |
| Vai trò stream | Cảnh báo từng bệnh nhân | Số liệu toàn viện |
| Vai trò batch | Báo cáo và cung cấp bối cảnh cho stream | Chỉ phân tích lịch sử |

EEG cũng có điểm yếu: lý do chọn Lambda họ ghi là "Course requirements: both
demonstrated", và trong các file đã đọc chưa thấy batch sửa chỗ stream sai hay
ghép kết quả hai nhánh. Nhưng chỉ riêng việc stream cần dữ liệu của batch đã là
lý do đứng vững.

### 8.6 Đề xuất: nối kiểu EEG, rẻ hơn "batch sửa stream"

1. **Nạp trạng thái tại T0** (`docs/report-plan.md`, mục 2, [Suggestion]): batch
   tạo ra các lượt khám còn mở, stream đọc và đi tiếp từ đó. Cùng kiểu nối với
   EEG.
2. **"Bình thường" từ lịch sử đặt cạnh số hiện tại** (có thể thêm): batch tính số
   nhập viện trung bình theo khoa × giờ × thứ trong tuần; dashboard hiện "Cấp
   cứu: 42 ca, đông hơn bình thường 30%". Phục vụ đúng định nghĩa bài toán ("so
   với lịch sử").
   - Gần nhất hiện có là `gold.department_hourly_admissions`
     (`spark/analytics/advanced_gold.py`). Bảng này chỉ là tổng theo khoa × giờ:
     chưa chia cho số ngày, chưa tách thứ trong tuần, và còn lẫn lượt ngoại trú
     (D1).
   - **Phụ thuộc kịch bản một bệnh viện:** khi batch và stream còn là hai bệnh
     viện khác nhau, so số hiện tại của bệnh viện này với "bình thường" của bệnh
     viện kia là vô nghĩa. Làm sau đề xuất 1.

### 8.7 Sau T0, batch gần như không còn tác dụng

Đối chiếu với `main` tại `5542fdc`. Bàn giao T0 (`9d79db3`) giải được lý do 1 ở
mục 8.2, nhưng các job batch vẫn chỉ đọc dữ liệu hệ thống cũ:

| Job batch | Đọc từ | Dữ liệu sau T0 có vào không |
|---|---|---|
| Gold (`spark/batch/silver_to_gold.py`, `spark/analytics/advanced_gold.py`) | `silver.encounters` (chỉ có dữ liệu hệ thống cũ) | Không |
| MLP nằm viện dài ngày (`spark/ml/los_mlp.py`) | `silver.encounters` | Không: mô hình không học từ bệnh nhân mới |
| Live Gold theo ngày (`spark/batch/live_daily_gold.py:14`) | `silver.realtime_events` (sau watermark) | Có, nhưng chỉ cộng lại số của stream |
| `spark/batch/mongo_backfill.py` | Bronze + Silver realtime | Có, nhưng chỉ chép sang MongoDB |

Hệ quả:
- Sau T0, "batch" chỉ là một bước tổng hợp của stream. Khoảng 2% sự kiện trễ vẫn
  nằm trong Bronze nhưng không bao giờ được đếm, kể cả trong số liệu ngày.
- Percentile thời gian nằm viện và MLP đứng yên tại T0.

Nguyên nhân là hai việc bị gộp làm một:
- **Nạp dữ liệu bằng file:** chỉ hệ thống cũ cần, nên đúng là dừng ở T0.
- **Xử lý batch** (tính lại từ dữ liệu gốc): phải chạy mãi, trên cả dữ liệu cũ
  lẫn mới.

### 8.8 Hai kiểu batch hỗ trợ stream

| Kiểu | Ý nghĩa | EEG | HospitalLake |
|---|---|---|---|
| A. Cung cấp bối cảnh cho stream **về sau** | Batch tính sẵn thông tin, stream đọc khi xử lý sự kiện mới | Có: `patient_state` cho chấm điểm (mục 8.5) | Có, một lần: bàn giao T0 |
| B. **Sửa kết quả đã qua** của stream | Batch tính lại từ dữ liệu gốc và thay số của stream | Chưa thấy trong các file đã đọc | Chưa có |

Kiểu B là phần cốt lõi của Lambda chuẩn: batch định kỳ tính lại từ **toàn bộ dữ
liệu gốc**, stream chỉ lấp khoảng thời gian từ lần batch gần nhất. Cả hai dự án
đều chưa có. Kiểu A cho thấy batch cần thiết, nhưng không trả lời được câu "sự
kiện trễ thì sao?".

### 8.9 Đề xuất: batch hằng đêm trên sự kiện sau T0

Mỗi đêm, batch đọc `bronze.stream_events_raw` của ngày hôm trước. Bảng này đủ
mọi sự kiện, gồm cả sự kiện trễ mà watermark đã loại. Sau đó:

1. Dựng các lượt khám của ngày đó (ADMISSION → TRANSFER → DISCHARGE thành một
   dòng) vào cùng mô hình với `silver.encounters`, để Silver có cả bệnh nhân cũ
   và mới.
2. Tính lại Gold của ngày đó. View `gold.department_daily_unified` (`98e17fa`)
   lấy số batch thay số live cho mọi ngày batch đã tính.
3. Tính lại percentile và huấn luyện lại MLP trên cả dữ liệu mới.

Câu trả lời cho thầy khi đó: "Stream cho số trong vài giây nhưng có thể thiếu sự
kiện trễ. Mỗi đêm batch tính lại từ dữ liệu gốc và thay bằng số đúng." Đây là mở
rộng của Phần 1 ở mục 5.3. Phần khó nhất là bước 1: chuyển chuỗi sự kiện của một
lượt khám thành một dòng lượt khám.

## 9. Trạng thái các đề xuất (`main` tại `5542fdc`, 11/12/2026)

| Mục critic | Trạng thái | Commit |
|---|---|---|
| Kịch bản một bệnh viện, bàn giao T0, bệnh nhân quay lại (8.3, 8.6 đề xuất 1) | Đã làm | `9d79db3` |
| Hồ sơ bệnh nhân ghép quá khứ và hiện tại (7.2) | Đã làm | `fc95f0a`, `2a45705` |
| View hợp nhất batch + live (5.3 Phần 3a) | Đã làm | `98e17fa` |
| Đo stream loại dữ liệu quá khứ (8.2 lý do 2) | Đã làm | `69b76ac` |
| D1 ngoại trú lẫn vào số liệu giường | Đã sửa | `0db2216` |
| D2 ngày theo UTC | Đã sửa (giờ Hà Nội) | `0db2216` |
| D4 công suất giường lệch | Đã sửa (`REALTIME_ICU_BEDS = 160`, có test) | `0db2216` |
| D5 batch bỏ qua chuyển khoa | Một phần: Gold đọc chuyển khoa từ `bed_events` (`silver_to_gold.py:154`); chưa kiểm tra số theo khoa | `0db2216` |
| Huỷ thao tác nhập nhầm (7.3) | Đã làm (10 phút, sự kiện bù trừ) | `b4d1f66` |
| Lượt khám bị bỏ mở khi dừng producer | Đã sửa | `c524e67` |
| Bản sửa hồ sơ bị quarantine (5.2, D3) | **Chưa** | |
| Đếm bù sự kiện trễ (5.3 Phần 1, mục 8.9) | **Chưa** | |
| Chỉ số đối chiếu (5.3 Phần 2) | **Chưa** | |
| D6 quy tắc MERGE và xung đột của stream | **Chưa** | |
| "Bình thường" từ lịch sử (8.6 đề xuất 2) | **Chưa** | |

## 10. Lỗi và dữ liệu xấu: hệ thống biết lúc nào, sửa được tới đâu

Đối chiếu với `main` tại `f95daa9`, 11/12/2026.

### 10.1 Sự cố hạ tầng: tự chạy lại khi ngắn, dừng mà không báo khi hỏng hẳn

| Sự cố | Hệ thống làm gì |
|---|---|
| ClickHouse lỗi tạm | Thử lại sau 1, 2, 4… giây |
| Job stream chết | Spark Operator khởi động lại tối đa 3 lần, cách 10 giây (`infra/k8s/spark/hospital-stream.yaml:14-17`), đọc tiếp từ checkpoint; MERGE theo offset nên không ghi trùng |
| Mất một máy GKE | K8s dựng lại pod; đã thử: phục hồi sau 302 s, mỗi sự kiện đúng một lần trong Bronze |
| MongoDB lỗi | Ghi log rồi chạy tiếp; phải chạy tay `make gke-mongo-backfill` |
| Live Gold một giờ lỗi | CronJob phút thứ 7 mỗi giờ tính lại toàn bộ, giờ sau tự đúng |
| Job batch lỗi | Thử lại 3 lần; sau đó chạy tay `make batch` (idempotent) |
| Hết 3 lần khởi động lại | Job stream ở trạng thái FAILED và đứng yên |
| Spark tắt quá 24 giờ, Kafka đã xoá tin | `failOnDataLoss=true`: dừng có chủ đích |

**Thiếu cảnh báo:** repo không có alert rule Prometheus hay Alertmanager. Stream
chết hẳn, Kafka dồn, sự kiện trễ hoặc quarantine tăng vọt, MongoDB ghi lỗi: chỉ
hiện thành biểu đồ, không ai được báo cho tới khi có người mở Grafana.

### 10.2 Dữ liệu xấu: phát hiện tốt, xử lý tiếp còn thiếu

Phần phát hiện và giữ lại đã tốt (mã lý do, không xoá âm thầm). Quarantine của
**batch sửa được**: Bronze giữ tất cả, Silver ghi đè toàn bộ, nên sửa luật rồi
chạy lại là dòng đó quay về Silver. Stream không có đường tương tự.

| # | Trường hợp | Hiện tại | Tại sao |
|---|---|---|---|
| 1 | Sự kiện trễ > 10 phút | Bị loại khỏi Silver, không vào quarantine; chỉ có con số trên Prometheus, không biết là sự kiện nào, không job nào đếm lại | Silver realtime đọc thẳng Kafka qua watermark; không job nào đọc lại `bronze.stream_events_raw` |
| 2 | Quarantine của stream là ngõ cụt | `stream_events_quarantine`, `realtime_rejected` chỉ để xem; topic `hospital.dlq` không code nào dùng | Không có công cụ sửa rồi đưa lại vào pipeline |
| 3 | Bản sửa hồ sơ ở batch | Cả nhóm vào quarantine `DUPLICATE_KEY` (mục 5.2) | Không có quy tắc phiên bản (`updated_at` hay batch mới nhất) |
| 4 | Quarantine dây chuyền (D3) | Lượt khám bị loại kéo theo xét nghiệm, sinh hiệu, thuốc thành `UNKNOWN_ENCOUNTER` | Kiểm tra khoá ngoại so với Silver đã lọc |
| 5 | Sự kiện của lượt khám không tồn tại | Xét nghiệm, chuyển giường cho `encounter_id` chưa từng nhập viện vẫn được nhận và đếm | Stream chỉ kiểm tra hai mâu thuẫn (`spark/streaming/realtime_aggregates.py:117-121`), không tra lượt khám đã biết |
| 6 | Xuất viện khi chưa nhập viện; xét nghiệm sau xuất viện | Được nhận | `EVENT_AFTER_DISCHARGE` chỉ áp cho ADMISSION và TRANSFER |
| 7 | Cùng `event_id`, khác `event_time` (D6) | Hai dòng trong `silver.realtime_events` | MERGE so khớp (`event_id`, `event_time`) (`realtime_aggregates.py:134-136`) |
| 8 | Một người, hai hồ sơ | `national_id` có trong Silver nhưng không ai kiểm tra trùng | Không có bước ghép danh tính |
| 9 | Sửa hoặc huỷ sau 10 phút | Chỉ huỷ được bước cuối trong 10 phút; MongoDB `$setOnInsert` không nhận bản sửa | Hợp đồng sự kiện không có sự kiện sửa đổi |

Năm nguyên nhân gốc:
1. Stream không bao giờ đọc lại Bronze (1, 2).
2. Không có quy tắc phiên bản (3, 7, 9).
3. Stream không tra dữ liệu tham chiếu (5, 6).
4. Kiểm tra khoá ngoại trên dữ liệu đã lọc (4).
5. Không ghép danh tính bệnh nhân (8).

### 10.3 Thứ tự đề xuất (ước lượng, chưa đo)

| Ưu tiên | Việc | Giải quyết | Ước lượng |
|---|---|---|---|
| 1 | Batch hằng đêm đọc Bronze (mục 8.9), kèm danh sách sự kiện trễ với lý do `LATE_EVENT` và chạy lại quarantine đã sửa luật | 1, 2 | 2–3 ngày |
| 2 | Silver lấy bản của batch mới nhất thay vì quarantine cả nhóm | 3, giảm 4 | ~1 ngày |
| 3 | Stream tra lượt khám đã biết (`realtime_encounters` và lượt khám bàn giao), mở rộng luật sau xuất viện | 5, 6 | ~1 ngày |
| 4 | MERGE theo riêng `event_id` | 7 | vài giờ |
| 5 | Alert rule Prometheus: stream không tiến triển 5 phút, Kafka dồn, sự kiện trễ và quarantine vượt ngưỡng, MongoDB ghi lỗi | Mục 10.1 | vài giờ |
| Có thể làm | Sự kiện sửa đổi; gộp hồ sơ theo `national_id` | 8, 9 | Phải đổi hợp đồng sự kiện |

Việc 1 và 2 giải quyết phần lớn: mọi dữ liệu xấu đều truy được và sửa được, không
chỉ "được giữ lại".

## 11. Phân loại dữ liệu lỗi: chỉ một phần cần người sửa

Đối chiếu với `main` tại `a830a67`, 11/12/2026. Quyết định của TV4 (11/12): tab
"Cần xử lý" chỉ chứa loại A bên dưới; sự kiện trễ do máy tự bù, không vào tab.

### 11.1 Quarantine hiện tại trộn bốn loại

Ba bảng `bronze.stream_events_quarantine`, `silver.realtime_rejected`,
`silver.quarantine` có khoảng 40 mã lỗi nhưng không có trạng thái, người xử lý
hay thông báo.

| Loại | Mã lỗi | Người sửa được? | Hiển thị |
|---|---|---|---|
| **A. Cần người** | Danh mục: `UNKNOWN_DEPARTMENT`, `UNKNOWN_LAB_TEST`, `UNSUPPORTED_LAB_UNIT`, `INVALID_ENCOUNTER_TYPE`, `INVALID_STATUS`, `INVALID_BED_EVENT_TYPE`, `UNSUPPORTED_EVENT_TYPE`, `UNSUPPORTED_VERSION`. Logic: `ENCOUNTER_PATIENT_CONFLICT`, `ENCOUNTER_PATIENT_MISMATCH`, `STATUS_DISCHARGE_MISMATCH`, `EVENT_AFTER_DISCHARGE` | Có: thêm ánh xạ, hoặc quyết định sự kiện nào đúng | Tab "Cần xử lý", gom theo nhóm |
| **B. Rác** | `INVALID_JSON`, `MISSING_*`, `INVALID_PAYLOAD`, `INVALID_EVENT_TIME`, `FUTURE_EVENT_TIME`, sinh hiệu/xét nghiệm/liều vô lý, `INVALID_GENDER` | Không sửa được từng dòng; chỉ khi tăng đột biến (nguồn hỏng) | Số đếm theo mã, cảnh báo khi vượt ngưỡng |
| **C. Dây chuyền** | `UNKNOWN_PATIENT`, `UNKNOWN_ENCOUNTER` ở batch (D3) | Không cần: sửa bản ghi cha là hết | Ghi "kéo theo N dòng" ở dòng cha |
| **D. Máy nên tự xử lý** | `DUPLICATE_KEY`: cả hai bản cùng khoá đều bị loại (`spark/common/data_quality.py:124-150`) | Không nên bắt người chọn; ngoài đời thường là bản cập nhật | Hết sau khi có luật "bản mới nhất" (mục 10.3 việc 2) |

### 11.2 Sự kiện trễ không nằm trong quarantine

Quá watermark 10 phút, sự kiện vẫn ở `bronze.stream_events_raw` nhưng bị bỏ khỏi
Silver realtime mà không ghi lại ở đâu. Không cần người: batch hằng đêm đọc lại
Bronze và bù vào Silver/Gold (mục 8.9, 10.3 việc 1). Màn hình chỉ cần dòng "Hôm
qua có N sự kiện đến trễ, đã bù xong".

### 11.3 Đề xuất tab "Cần xử lý" [Cần làm]

- **Bảng `silver.data_issues`**, mỗi dòng là một nhóm lỗi loại A, khoá
  `group_key` = mã lỗi + giá trị gây lỗi (ví dụ `UNKNOWN_DEPARTMENT|ICU2`, 1.240
  dòng → một phiếu). Cột: mã lỗi, nhóm (danh mục/logic), số dòng, lần đầu và lần
  cuối thấy, trạng thái (MỚI, ĐANG XỬ LÝ, CHỜ CHẠY LẠI, XONG, BỎ QUA), người xử
  lý, ghi chú. Job gom từ ba bảng quarantine mỗi 10 phút, MERGE theo
  `group_key` để không tạo phiếu trùng.
- **Sửa nhóm danh mục**: danh mục khoa và xét nghiệm hiện cứng trong code
  (`spark/common/normalization.py:36`, `:58`). Cần bảng ánh xạ trong Iceberg đọc
  cùng danh mục cứng; thêm ánh xạ rồi chạy lại cả nhóm từ Bronze.
- **Sửa nhóm logic**: hiện timeline lượt khám để người chọn sự kiện đúng; cần sự
  kiện huỷ (mục 10.2 trường hợp 9), nên để mức có thể làm.
- **XONG** chỉ khi chạy lại thành công và các dòng đã vào Silver, không phải lúc
  bấm nút.
- **Thông báo**: alert rule Grafana trên query Trino: có nhóm mới, hoặc nhóm MỚI
  quá 1 giờ → email/Telegram. Không thêm công nghệ.

| Việc | Ước lượng (chưa đo) |
|---|---|
| Bảng, job gom, trang danh sách (Bỏ qua, Chạy lại), cảnh báo | ~2 ngày |
| Bảng ánh xạ danh mục và form thêm ánh xạ | 1–2 ngày |
| Sửa nhóm logic bằng sự kiện huỷ | Có thể làm |

## 12. Tua nhanh: hai cách hiểu "đồng hồ" [Đã làm cách 1, cách 2 có thể làm]

Trang **Đang diễn ra** có nút ⏸ ×1 ×200 ×500 (`daily_service.py`, `SPEEDS`).

| Cách | Làm gì | Đổi lại |
|---|---|---|
| 1. Nén nhịp (đang dùng) | Người bệnh đến nhanh gấp N, mọi thời gian chờ/nằm viện ngắn đi N lần; giờ của sự kiện vẫn là giờ thật (`wall_event`) | Luật stream (event tương lai, watermark, cửa sổ 5 phút) giữ nguyên; số người nằm viện vẫn sát thực tế. Tổng theo ngày của một ngày chạy ×200 gấp khoảng 200 lần ngày thật. |
| 2. Đồng hồ bệnh viện chạy trước giờ thật | Giờ sự kiện là giờ ảo (ví dụ ngày 3–4 tháng sau sau vài phút), web hiện "ngày bệnh viện" | Phải nới luật FUTURE_EVENT_TIME và watermark theo đồng hồ ảo, tách ngày ảo khỏi ngày thật ở Gold live và mọi truy vấn "hôm nay"; nhiều thay đổi, rủi ro cho demo. **Có thể làm** sau khi chốt cách nhận biết dữ liệu giờ ảo. |

# Đánh giá của TV4 (frichickens): HospitalLake so với tiêu chí data lake và yêu cầu milestone

Ngày: 10/12/2026. Đối chiếu với `main` tại `908b1ec` (đã gồm MongoDB event
store, PR #56 và #57). Mọi nhận định dưới đây đều được kiểm tra trên code; chỗ
nào là ước lượng thì ghi rõ.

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
| 1 | Tìm được dữ liệu | Một phần | Iceberg REST catalog cho biết danh sách bảng, schema, snapshot; `SHOW TABLES` / `DESCRIBE` qua Trino. Bronze có `_source`, `_ingested_at`, `_batch_id`. Có `docs/data-model.md` | Không có `COMMENT` nào trên bảng hay cột trong `sql/iceberg/` (chỉ có comment SQL `--`). Không có tìm kiếm, không ghi chủ sở hữu. Phép thử "người mới tìm được bảng trong 5 phút": làm được nếu đọc docs, nhưng catalog không tự giải thích được |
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
| 3. Join | Broadcast join | Chưa | Không có `broadcast()` hay hint. Spark có thể tự broadcast bảng công suất 5 khoa (`silver_to_gold.py:160`) nhưng chưa có plan làm bằng chứng; thí nghiệm bucketing còn tắt broadcast |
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

1. **Thêm `COMMENT` cho bảng và cột Silver/Gold** trong `sql/iceberg/*.sql`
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
4. **Broadcast join có bằng chứng:** dùng `F.broadcast()` cho bảng công suất
   khoa ở `silver_to_gold.py:160`, lưu `explain()` cho thấy
   `BroadcastHashJoin` vào `artifacts/spark/`. Ước lượng vài giờ.
5. **Bằng chứng partition pruning:** `EXPLAIN ANALYZE` trên Trino (hoặc
   `explain()` trên Spark) cho truy vấn lọc theo ngày, so số file và byte đọc
   với truy vấn không lọc. Ước lượng vài giờ.
6. **Thống kê:** thêm `stddev` / `corr` vào Gold (ví dụ tương quan tuổi và
   thời gian nằm viện). Ước lượng nửa ngày.
7. **GraphFrames:** đồ thị chuyển khoa (đỉnh = khoa, cạnh = lượt chuyển),
   chạy PageRank hoặc tìm đường chuyển khoa phổ biến. Thư viện mới nên cần cả
   nhóm đồng ý (`AGENTS.md` §5). Ước lượng 1–2 ngày.

Các ước lượng thời gian là của TV4, chưa đo.

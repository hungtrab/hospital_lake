# Đánh giá của TV4 (frichickens): HospitalLake so với tiêu chí của một data lake tốt

Ngày: 10/12/2026. Đối chiếu với `main` tại `908b1ec` (đã gồm MongoDB event
store, PR #56 và #57). Mọi nhận định dưới đây đều được kiểm tra trên code; chỗ
nào là ước lượng thì ghi rõ.

Bộ tiêu chí lấy từ Inmon (data pond, metadata), Gorelik (*The Enterprise Big
Data Lake*), bài Lakehouse (CIDR 2021), *Fundamentals of Data Engineering* và
nguyên tắc FAIR.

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

## 3. Đề xuất, xếp từ rẻ đến đắt (không thêm công nghệ mới)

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

Các ước lượng thời gian là của TV4, chưa đo.

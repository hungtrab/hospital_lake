# Góp ý của TV4 (frichickens) cho feedback và proposal của TV2

Ngày: 05/12/2026. Đối chiếu với `main` tại `d965e6f` (đã gồm mục 8 proposal của
`critic/tinvu_feedback.md`). Sau đó PR #33 (`8249d2f`) đã merge MLlib vào
`main`; mục 4 đã tính phần này.

## 1. Kiểm chứng lại các nhận định của TV2

Các nhận định sau đúng khi đối chiếu với code trên `main`:

- MinIO `replicas: 1` (`infra/k8s/minio/platform.yaml:35`); Kafka 1 broker,
  `default.replication.factor: 1`, `min.insync.replicas: 1`
  (`infra/k8s/kafka/platform.yaml:9,45,46`).
- UDF ở `spark/streaming/realtime_aggregates.py:82`.
- Bảng capacity có 5 khoa, lấy từ `GOLD_BED_CAPACITIES`, join ở
  `spark/batch/silver_to_gold.py:160`.
- `results/` nằm trong `.gitignore` (dòng 28); không có file nào dưới
  `results/` được commit.
- `Makefile` chưa có target `e2e`.
- `docs/benchmark.md:96` vẫn ghi "not yet certified".
- Số commit không tính merge khớp: hungtrab 58, frichickens 35, Duck 18,
  TV2 14 (6 + 5 + 4 commit dưới 3 danh tính, tính tại `50ccc93`).

## 2. Những điểm cần cân nhắc lại

### 2.1 P1 Cassandra cần quyết định rõ của nhóm

- `AGENTS.md` §5 yêu cầu không thêm hệ phân tán mới khi chưa có quyết định của
  nhóm. §54 (Week 9 Freeze) ghi "no new database". Lịch 9 tuần đã qua, nên
  thêm Cassandra là ngoại lệ phải được cả nhóm chấp thuận và ghi lại.
- Thứ tự nên giữ đúng như P0: hỏi thầy trước. Chỉ làm P1 nếu ClickHouse không
  được tính.
- Ghi Cassandra trong `foreachBatch` của `realtime_aggregates.py` là thêm một
  điểm lỗi vào luồng realtime đang chạy trên VPS. Nếu làm, nên để sau một cờ
  bật/tắt và xử lý lỗi Cassandra riêng, không để lỗi ghi Cassandra làm hỏng
  micro-batch ghi ClickHouse.

### 2.2 P2 (giao cho TV4): replica trên kind vẫn chung một máy

- kind 1 control-plane + 3 worker vẫn là 4 container trên cùng một host.
  Pod anti-affinity chỉ trải pod ra các "node" ảo. Demo tắt pod chứng minh được
  khả năng chịu lỗi ở mức tiến trình, không chứng minh chịu lỗi khi mất máy.
  Báo cáo cần nói đúng như vậy.
- Tài nguyên: TV2 ghi máy dev còn 9,2 GiB trống; `works.md` ghi VPS có khoảng
  15 GiB RAM, lúc kiểm tra còn 8,3 GiB khả dụng. MinIO 4 pod, Kafka 3 broker
  cùng phần còn lại của stack khó chạy song song với dịch vụ hằng ngày.
- Chuyển MinIO từ 1 node sang distributed không giữ được dữ liệu cũ: phải dựng
  cụm mới hoặc sao chép dữ liệu sang. Tăng replica cho topic Kafka đã có cũng
  cần reassignment. Cách ít rủi ro nhất là làm trên cụm kind mới, không đụng
  vào stack đang chạy.
- Đề xuất cho TV4: làm phương án dự phòng trước (manifest nhiều replica, chạy
  thử một lần trên cụm mới, ghi kết quả), sau đó mới quyết định có dùng cho
  buổi demo hay không.

### 2.3 P4 batch benchmark: 1M bệnh nhân có thể mất nhiều giờ mỗi ô

Ước lượng từ hai lần đo đã có (chưa phải số đo):

| Lần đo | Dòng | Thời gian |
|---|---:|---:|
| 100 bệnh nhân, kind (`progress.md`) | 3.315 | 140,33 s |
| 1.000 bệnh nhân, 2 CPU / 2 GiB (`docs/benchmark.md`) | 36.281 | 159,41 s |

Chi phí cố định khoảng 130–140 s, chi phí biên khoảng 0,58 ms/dòng (khoảng
1.700 dòng/s với 2 CPU). Ngoại suy tuyến tính:

| Quy mô | Dòng | Ước tính với 2 CPU |
|---|---:|---:|
| 10k bệnh nhân | ~0,36 triệu | ~6 phút |
| ~28k bệnh nhân | ~1 triệu | ~12 phút |
| 100k bệnh nhân | ~3,6 triệu | ~37 phút |
| 1M bệnh nhân | ~36 triệu | ~6 giờ |

Hai điểm đo ở hai môi trường khác nhau, nên sai số có thể gấp 2–3 lần. Lưới
{100k, 500k, 1M} × {1, 2, 4} executor × 2 lần chạy có thể mất vài ngày máy.
Đề xuất:

- quét {10k, 30k, 100k} bệnh nhân × {2, 4} executor trước; mức 30k đã đạt
  khoảng 1 triệu dòng;
- chỉ chạy 500k/1M nếu các mức nhỏ cho thấy thời gian tăng tuyến tính và còn
  đủ ổ đĩa;
- mọi con số chưa đo phải ghi là ước lượng (`AGENTS.md` §28, §39).

### 2.4 P3: các điểm kỹ thuật cần kiểm tra

- **Broadcast:** bảng capacity 5 dòng nhỏ hơn ngưỡng
  `spark.sql.autoBroadcastJoinThreshold` mặc định (10 MB), nên Spark có thể đã
  tự broadcast. Cần chạy `explain()` trên code hiện tại trước; nếu plan đã có
  `BroadcastHashJoin` thì vẫn thêm `F.broadcast` cho rõ ý định, và ghi đúng là
  thay đổi không làm plan khác đi.
- **Bucketing:** cách làm ở P3.2 (bảng bản sao, kiểm tra plan không còn
  `Exchange`) là đúng. Không nên đổi partition spec của bảng Silver đang dùng,
  vì đó là thay đổi contract (`AGENTS.md` §34).
- **GraphFrames:** chuyển sang dữ liệu hành trình realtime là hợp lý. Cần thêm
  package vào image Spark; nên kiểm tra image trước, vì image
  `apache/spark:3.5.5-python3` từng gây lỗi Python 3.8.

## 3. Phần TV4 nhận

- **`make e2e`:** đúng task tuần 8 của TV4 (`works.md` dòng 411). TV4 nhận làm.
- **P2:** nhận theo phân công, làm theo hướng ở mục 2.2.
- **Broadcast + `explain` trong `silver_to_gold.py`:** đoạn join capacity
  (dòng 155–165) do TV4 viết ở tuần 3. TV4 có thể làm P3.1 nếu TV3 đồng ý.
- **Lessons Learned:** nhận mục 7 (Monitoring & Debugging), 8 (Scaling) và 10
  (Security & Governance) như bảng ở P5.

## 4. Đánh giá phần pipeline và code (ước lượng, không gồm báo cáo)

Trọng số do TV4 tự đặt, chỉ để tham khảo:

| Hạng mục | Trọng số | Điểm | Lý do |
|---|---:|---:|---|
| Streaming | 20% | 9 | Watermark, dedup, quarantine, `MERGE` theo offset Kafka, 100 event/s trong 30 phút có restart |
| Batch | 15% | 8,5 | Đủ Bronze → Silver → Gold, chạy lại an toàn, đối chiếu checksum |
| K8s và vận hành | 15% | 7,5 | Spark Operator, Strimzi, Prometheus, scale 2 → 4; kind một node, 1 replica |
| Danh sách Spark của đề | 15% | 7,5 | Khoảng 15/20 mục, tính cả MLlib vừa merge ở PR #33 |
| Lakehouse / lưu trữ | 10% | 7,5 | Iceberg snapshot, `MERGE`, compaction; MinIO 1 bản, catalog SQLite |
| Tầng phục vụ | 10% | 7,5 | Trino, ClickHouse, Grafana dựng bằng code; rủi ro mục NoSQL |
| Chất lượng code và test | 10% | 9 | 226 test pass, test contract, audit độc lập |
| Quy mô đã đo | 5% | 5 | Batch mới 36k dòng |

Tổng khoảng **8,0/10**. Thêm P3.1, P3.3, P3.4: khoảng 8,4. Thêm benchmark cỡ
triệu dòng: khoảng 8,7. Thêm `make e2e` và `artifacts/`: khoảng 8,9.

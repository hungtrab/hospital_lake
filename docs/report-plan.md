# Kế hoạch report HospitalLake (bản nháp)

Khung 1–5 theo yêu cầu report. **[Có]** là phần đã có trên `main`, **[Cần làm]**
là phần chưa có. Số liệu lấy từ `artifacts/` và `critic/tv4_lake_criteria.md`.

---

# 1. Bài toán

### Problem definition

- Ban điều phối bệnh viện cần biết **ngay bây giờ** còn bao nhiêu giường/ICU và
  khoa nào quá tải, đồng thời **so với lịch sử** (cùng kỳ, xu hướng, thời gian
  nằm viện) để quyết định nhận hay chuyển bệnh nhân và điều nhân lực.
- Dữ liệu nằm ở nhiều hệ thống (tiếp đón, nhập/xuất viện, xét nghiệm, thuốc,
  sinh hiệu, giường) và đến theo hai dạng: file lịch sử và sự kiện realtime.

### Why big data?

Bài toán có đủ các đặc điểm mà công cụ truyền thống không đáp ứng cùng lúc:

- **Khối lượng lớn, tăng liên tục.** Bệnh viện Bạch Mai công bố gần 1,94 triệu
  lượt khám và hơn 263.000 lượt điều trị nội trú năm 2025 (nguồn trong
  `docs/hospital-profile.md`). Mỗi lượt khám sinh nhiều bản ghi con: trong dữ
  liệu giả lập, 14 triệu lượt khám kéo theo 59 triệu xét nghiệm. Lịch sử nhiều
  năm phải giữ để so sánh. Ngay cả trên cụm 4 executor, tính lại Silver + Gold
  vẫn mất khoảng 3 giờ, nên cần lưu trữ và tính toán phân tán, mở rộng ngang.
- **Tốc độ.** Nhập viện, chuyển khoa, xuất viện, kết quả xét nghiệm xảy ra liên
  tục. Quyết định nhận hay chuyển bệnh nhân cần số liệu trong vài giây, không
  phải báo cáo cuối ngày, nên cần xử lý luồng.
- **Đa dạng nguồn.** Mỗi hệ thống một định dạng (file xuất định kỳ, bản tin sự
  kiện, CSV). Cần nơi lưu nguyên bản rồi chuẩn hoá sau, thay vì ép mọi nguồn
  vào một schema ngay từ đầu.
- **Dữ liệu không sạch.** Bản trùng, mã viết khác nhau, sự kiện đến trễ, hồ sơ
  bị sửa. Cần giữ dữ liệu gốc để xử lý lại và truy vết.
- **Hai nhu cầu cùng lúc.** Số tức thời và phân tích lịch sử chính xác trên
  cùng dữ liệu, nên cần kiến trúc kết hợp batch và stream.

### Limitations of current approaches

Các cách làm phổ biến nói chung (không phải khảo sát một bệnh viện cụ thể):

| Cách làm | Hạn chế |
|---|---|
| Truy vấn thẳng database nghiệp vụ (HIS/EMR, OLTP) | Thiết kế cho giao dịch từng bản ghi; báo cáo nặng làm chậm hệ thống đang phục vụ khám chữa bệnh. Mỗi hệ thống một database, một bộ mã, khó ghép |
| Tổng hợp thủ công (gọi điện giữa các khoa, Excel) | Chậm, dễ sai, không có lịch sử để phân tích |
| Data warehouse truyền thống + ETL ban đêm | Số liệu là của hôm qua. Schema cố định nên khó thêm nguồn. Mở rộng theo chiều dọc tốn kém. Không xử lý được luồng sự kiện |
| Dashboard chỉ dùng stream | Chỉ có "bây giờ", không có lịch sử; sự kiện trễ hay sai không có cách tính lại |
| Data lake chỉ là thư mục file | Không có ACID: đọc phải dữ liệu ghi dở, không kiểm soát schema, dễ thành "data swamp" (bài Lakehouse, CIDR 2021) |

Nối sang mục 3: HospitalLake dùng lakehouse (Iceberg trên MinIO) tách khỏi hệ
thống nghiệp vụ, mở rộng ngang; kiến trúc Lambda cho cả số tức thời (stream)
lẫn lịch sử chính xác (batch); Bronze giữ dữ liệu gốc để xử lý lại.

---

# 2. Dataset

### Description

| Nguồn | Phạm vi | Vai trò |
|---|---|---|
| Bộ giả lập batch (`generators/batch_generator`) | 01/2025 → 09/2026, quy mô tuỳ chỉnh, seed cố định | Lịch sử |
| Bộ giả lập stream, profile Bạch Mai (`generators/stream_generator`) + nhập tay trên website | Từ 21/11/2026, khoảng 5.315 lượt/ngày | Bệnh nhân hiện tại |
| MIMIC-IV demo (tuỳ chọn, `generators/mimic_demo`) | Khoảng 100 bệnh nhân thật đã ẩn danh | Chứng minh chạy được trên dữ liệu thật |

**Hạn chế hiện tại:** hai bộ giả lập là **hai bệnh viện độc lập** chạy song
song. Khác mã bệnh nhân (`P00000001` so với `P-<visit_id>`), có khoảng trống
09/2026 → 11/2026, stream bắt đầu với bệnh viện rỗng. Vì vậy dữ liệu không thử
được các tình huống thật: bệnh nhân đang nằm viện lúc chuyển hệ thống, bệnh nhân
cũ quay lại, hồ sơ được sửa.

#### Kịch bản mô phỏng cần có [Cần làm]: một bệnh viện, một dòng thời gian

```text
01/01/2025 ─── hệ thống cũ ───► T0 (ngày đưa hệ thống mới vào) ─── hệ thống mới ───► hiện tại
   lịch sử: file xuất từ database cũ    │    sự kiện realtime qua Kafka
                                        │
                     X bệnh nhân đang nằm viện tại T0
                     (có trong file cũ, chưa xuất viện)
```

**[Bắt buộc]** là các tình huống xảy ra hằng ngày, chiếm phần lớn lượng dữ liệu, và
làm được mà không cần thêm trường hay loại sự kiện mới. **[Có thể làm]** là
tình huống ít gặp hơn hoặc phải đổi hợp đồng sự kiện; chỉ làm nếu còn thời gian.

| # | Tình huống | Mức | Bộ giả lập phải làm | Pipeline phải cho ra |
|---|---|---|---|---|
| 1 | **X bệnh nhân đang nằm viện tại T0** | Bắt buộc | File xuất từ hệ thống cũ chứa các lượt khám còn mở (chưa có giờ xuất viện) tại T0. Sau T0, stream gửi tiếp TRANSFER / DISCHARGE cho đúng các lượt khám đó (cùng `encounter_id`) | Số bệnh nhân hiện tại tại T0 = X; giảm dần khi họ xuất viện |
| 2 | **Y bệnh nhân mới sau T0** | Bắt buộc | Stream sinh bệnh nhân và lượt khám mới, mã cùng dạng và tiếp nối mã cũ | Đếm như hiện nay |
| 3 | **Bệnh nhân cũ quay lại** | Bắt buộc | Một tỉ lệ lượt đến sau T0 dùng lại `patient_id` đã có trong file cũ | Tra một bệnh nhân thấy cả lượt khám cũ (batch) và mới (stream) |
| 4 | **Thông tin bệnh nhân thay đổi** (đổi nơi ở, sửa họ tên, sửa năm sinh) | Bắt buộc, làm cách rẻ | Một **file sửa đổi** của hệ thống cũ, nạp như batch mới, chứa bản ghi bệnh nhân với thông tin mới | Silver giữ bản của batch mới nhất, Bronze giữ mọi bản (critic mục 5.2) |
| 5 | **Lượt khám cũ được sửa** (giờ xuất viện, khoa) | Bắt buộc, làm cách rẻ | Cùng file sửa đổi ở tình huống 4 | Bản sửa thay bản cũ, không bị quarantine (critic mục 5.2) |
| 6 | **Huỷ thao tác nhập nhầm** | Có thể làm | ADMISSION / DISCHARGE bị huỷ ngay sau đó (sự kiện mới) | Lượt bị huỷ không được đếm |
| 7 | **Một người, hai hồ sơ** | Có thể làm | Đăng ký trùng (cùng `national_id`, khác `patient_id`), sau đó có sự kiện gộp | Sau khi gộp, một bệnh nhân có một dòng thời gian |
| 8 | Sự kiện trễ, trùng, hỏng | Đã có | Đã có (2% trễ, kèm bản trùng và bản hỏng) | Đếm bù và đối chiếu (critic mục 5.3) |

**Phạm vi bắt buộc và ước lượng** (của nhóm, chưa đo):

| Việc | Ước lượng |
|---|---|
| Bộ giả lập một bệnh viện: chung mã, file cũ có lượt khám còn mở tại T0, bệnh nhân quay lại, file sửa đổi, file đáp án | 1,5–2 ngày |
| Nạp trạng thái tại T0 (critic mục 5.3, Phần 3b) | 0,5–1 ngày |
| Silver chọn bản của batch mới nhất (critic mục 5.2) | khoảng 1 ngày |
| Website tra bệnh nhân đọc thêm `silver.encounters` | khoảng 0,5 ngày |
| **Tổng** | **khoảng 3,5–4,5 ngày** |

**Chọn X, Y theo số liệu thật:**
- **Y:** khoảng 5.315 lượt khám mỗi ngày, trong đó khoảng 13,6% nhập viện, theo
  báo cáo năm 2025 của Bạch Mai.
- **X:** theo định luật Little, số đang nằm viện ≈ số nhập viện/ngày × số ngày
  nằm trung bình = 263.000 / 365 × 4,89 ≈ **3.500 bệnh nhân**. Tức khoảng 88% của
  4.000 giường trong profile. Đây là phép tính của nhóm, cần ghi rõ trong report.
- **Các tỉ lệ còn lại** (quay lại, cập nhật, sửa, huỷ, trùng hồ sơ) là **giả định
  của nhóm**, cho phép cấu hình. Không trình bày như số liệu thật.

**Đáp án để kiểm tra:** bộ giả lập ghi kèm một file đáp án: số bệnh nhân đang nằm
tại T0 và mỗi ngày sau đó, các bệnh nhân quay lại, các bản sửa. Test so kết quả
pipeline với đáp án, thay vì chỉ kiểm tra "bảng có dữ liệu".

**Ảnh hưởng tới pipeline:**
- Phạm vi bắt buộc không đổi hợp đồng sự kiện hay schema. Chỉ cần nạp trạng
  thái ban đầu, dùng chung mã bệnh nhân và chọn bản mới nhất ở Silver.
- Phần **[Có thể làm]** thêm loại sự kiện mới, nên cả nhóm phải thống nhất trước
  (`AGENTS.md` §34).

#### [Suggestion] Bản tối giản làm ngay: nối hai bộ giả lập tại T0

Ước lượng khoảng 2–2,5 ngày (chưa đo). Phủ tình huống 1, 2, 3. Không đổi hợp đồng
sự kiện hay schema.

Bộ giả lập batch **đã sinh sẵn lượt khám còn mở** tại `end_date`: bệnh nhân chưa
xuất viện có `status = 'admitted'`, `discharge_time = null`
(`generators/batch_generator/generate.py:214-226`). Vì vậy không cần viết lại,
chỉ cần nối:

| Bước | Việc | Ước lượng |
|---|---|---|
| 1 | **Một mốc T0 chung:** `end_date` của batch bằng ngày stream bắt đầu (hiện là `2026-09-01` trong `config.yaml` và `2026-11-21` trong `daily_service.py`) | vài giờ |
| 2 | **Nạp trạng thái tại T0:** một job Spark nhỏ đọc `silver.encounters` có `status = 'admitted'`, MERGE theo `encounter_id` vào `silver.realtime_encounters` (`event_type = 'ADMISSION'`, `event_time = admission_time`, `event_id = 'SEED-' + encounter_id`, `seen_admission = true`). Số bệnh nhân hiện tại tại T0 = X ngay ở lần công bố đầu tiên. Chạy lại không nhân đôi | 0,5–1 ngày |
| 3 | **Stream tiếp tục X người đó:** khi khởi động, bộ giả lập stream đọc file lượt khám batch, lấy các lượt còn mở, coi giường của họ là đang có người, rồi lên lịch DISCHARGE (một phần có TRANSFER trước) trong vài ngày tới với đúng `encounter_id` và `patient_id`. MERGE hiện có giữ `seen_admission` và chuyển `event_type` sang DISCHARGE, nên số tự giảm | 0,5–1 ngày |
| 4 | **Bệnh nhân cũ quay lại:** một tỉ lệ lượt khám mới (giả định của nhóm, cấu hình được, ví dụ 20%) dùng `patient_id` lấy từ danh sách bệnh nhân batch thay cho `P-<visit>`. `encounter_id` vẫn là mã mới | 0,5 ngày |
| 5 | **Đáp án và kiểm tra:** bộ giả lập ghi X và danh sách lượt khám còn mở. Một test so số bệnh nhân hiện tại tại T0 với X. Một truy vấn Trino cho một bệnh nhân quay lại thấy cả lượt cũ (`silver.encounters`) và lượt mới | 0,5 ngày |

Sau khi làm, project trả lời được:
- Vì sao cần batch: hệ thống cũ chỉ có bản ghi trạng thái cuối (critic mục 8,
  lý do 1).
- Stream nối tiếp đúng những người đang nằm viện, số bệnh nhân đúng ngay từ phút
  đầu.
- Bệnh nhân cũ quay lại vẫn là một người.

Chưa làm trong bản tối giản:
- File sửa đổi (tình huống 4, 5): cần sửa Silver trước (critic mục 5.2).
- Huỷ, gộp hồ sơ.
- Website đọc lịch sử batch: khi demo dùng truy vấn Trino thay thế.
- Bảng giường trên MongoDB không có X người được nạp. Ghi rõ là hạn chế.

Cần kiểm tra trước khi làm:
- Tên khoa hai bên có khớp không. Batch có `EMERGENCY`, `ICU`, `CARDIOLOGY`,
  `INTERNAL_MEDICINE`, `SURGERY`; stream dùng danh sách khoa của profile bệnh
  viện.
- X phụ thuộc quy mô batch. Với cấu hình hiện tại (1.000 bệnh nhân) X rất nhỏ;
  muốn X gần 3.500 thì phải tăng quy mô hoặc chỉnh tỉ lệ nhập viện của batch.
- Báo người phụ trách generator và streaming trước, vì bước 2–4 động vào phần
  của họ.

### Attributes / format / fields

- **Format:** batch là Parquet (MIMIC chuyển từ CSV.gz sang Parquet); stream là
  JSON qua Kafka. Trong lakehouse, mọi bảng là Iceberg trên Parquet.
- **Trường chính:**
  - `patients`: `patient_id`, gender, birth_year, city, created_at.
  - `encounters`: `encounter_id`, `patient_id`, encounter_type (outpatient /
    emergency / inpatient / icu), department, admission_time, discharge_time,
    status.
  - `lab_results`, `vitals`, `medications`, `bed_events`: khoá riêng,
    `encounter_id`, giá trị, thời điểm.
  - Sự kiện stream: `event_id`, event_type (11 loại: ADMISSION, TRANSFER,
    DISCHARGE, LAB_RESULT…), event_time, version, payload (tuổi, nhóm bệnh,
    chuyên khoa, khoa, giường…).
  - Metadata Bronze: `_source`, `_ingested_at`, `_batch_id`; với Kafka thêm
    topic/partition/offset.
- **[Có thể làm] Trường và sự kiện mới** (phạm vi bắt buộc không cần):
  - Mọi bản ghi batch thêm `updated_at`, để Silver chọn bản mới nhất mà không
    phụ thuộc thứ tự nạp. Phạm vi bắt buộc dùng thứ tự batch (`_ingested_at`)
    thay thế.
  - Sự kiện stream mới: `PATIENT_UPDATED`, `ADMISSION_CANCELLED`,
    `DISCHARGE_CANCELLED`, `PATIENT_MERGED`. Tương ứng HL7 v2 A08, A11, A13, A40.
- **Lỗi cố ý:**
  - Batch: 1% bản trùng, 5% tên khoa viết khác, 0,2% giờ xuất viện sai.
  - Stream: 2% sự kiện trễ 11–30 phút, sự kiện trùng, sự kiện hỏng.

---

# 3. Design Structure (Datalake)

### Architecture: Lambda / why?

- Bài toán cần cùng lúc số "bây giờ" (vài giây) và số lịch sử chính xác (quét
  hàng triệu dòng), và cần batch để sửa chỗ stream bỏ sót.
- Không chọn Kappa: chỉ có một nhánh stream, tính lại lịch sử bằng cách phát lại
  Kafka. Cách này khó với lịch sử nạp từ file và dữ liệu có sửa đổi.

### Technologies / components / role

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Lưu trữ | MinIO (4 pod trên GKE) + Iceberg | Lakehouse Bronze/Silver/Gold, ACID, snapshot |
| Xử lý | Spark batch + Structured Streaming | Làm sạch, tổng hợp; watermark 10 phút, khử trùng |
| Hàng đợi | Kafka (Strimzi, 3 broker, RF 3) | Nhận sự kiện realtime |
| Truy vấn lịch sử | Trino | SQL trên Iceberg |
| Phục vụ realtime | ClickHouse | Snapshot số liệu tính sẵn |
| NoSQL | MongoDB | Tra hành trình bệnh nhân: 3 ms so với 4,8 s qua Trino |
| Hiển thị | Grafana + website | Dashboard, tra cứu, nhập liệu |
| Hạ tầng | GKE + Prometheus | Triển khai, giám sát, phục hồi |

### Data flow

- **Batch:** file → kiểm tra schema → Bronze → Silver (chuẩn hoá, quarantine có
  mã lý do) → Gold → Trino / Grafana / website.
- **Stream:** sự kiện → Kafka → Spark (kiểm tra, watermark, khử trùng) → Bronze
  + Silver realtime → ClickHouse (mỗi 10 s), MongoDB, live Gold (mỗi giờ).
- **[Cần làm]** "batch sửa stream" (đếm bù sự kiện trễ từ Bronze) và "ghép hai
  nhánh ở lớp phục vụ" (critic mục 5.3).
- **[Cần làm] Chuyển giao tại T0:** nạp file cuối cùng của hệ thống cũ, đưa X
  lượt khám còn mở vào trạng thái realtime, rồi mới mở luồng sự kiện mới. Thứ tự
  này để số bệnh nhân hiện tại đúng ngay từ phút đầu.

---

# 4. Learned? New knowledge?

### Problems during implementation?

- Catalog Iceberg (SQLite) bị lock khi ghi đồng thời; sau khi sửa, kiểm chứng
  207.295 offset, mỗi offset có đúng một lần (`artifacts/stream/catalog-recovery.json`).
- Stream sinh nhiều file nhỏ; compaction gộp 1.821 file thành 1, checksum không
  đổi (`artifacts/stream/compaction-live.json`).
- Stress test thất bại 3 lần trước khi đạt (`artifacts/stream/failed-runs/`).
- Trang timeline gọi Trino dồn dập làm Trino hết bộ nhớ (OOM).
- Batch 1 triệu bệnh nhân lặp lại không vào được Silver: Bronze 5,7 triệu,
  Silver 4,7 triệu (`artifacts/gke/large-batch/iceberg-snapshots.csv`).
- Mất node trên GKE: phục hồi sau 302 s, mỗi sự kiện vẫn được ghi đúng một lần
  (`artifacts/gke/node-failure.json`).

### Ba bài học về hiệu năng

Viết theo nguyên tắc chung; ví dụ của project chỉ là minh chứng và có thể đổi chỗ
khi code thay đổi. Mọi số đo trên cụm GKE 4 node (2 CPU, 8 GB mỗi node).

#### Bài học 1. Truy vấn cho màn hình: đọc đúng phần cần, đừng bắt người xem chờ

**Vấn đề chung.** Màn hình tổng quan làm mới liên tục, còn dữ liệu chỉ tăng. Truy
vấn nào đọc lại toàn bộ lịch sử ở mỗi lần làm mới sẽ chậm dần theo thời gian, dù
kết quả trả về luôn nhỏ.

**Nguyên tắc.**

1. *Lọc trên chính cột phân vùng hoặc cột có index.* Bọc cột đó trong một hàm (đổi
   múi giờ, cắt lấy ngày) có thể làm engine không bỏ qua được phân vùng nào. Hãy đổi
   mốc thời gian cần tìm sang kiểu của cột, rồi lọc bằng khoảng `>= … AND < …`.
2. *Sắp xếp theo đúng index đang có.* Thêm một cột phụ vào `ORDER BY` để phân định
   thứ tự là đủ để mất index và phải đọc cả bảng.
3. *Tìm tập nhỏ trước, lấy chi tiết sau.* Muốn biết "đang có gì" thì tìm mã các bản
   ghi còn mở trước, rồi chỉ đọc chi tiết của chúng.
4. *Gộp truy vấn.* Con số tổng và biểu đồ của cùng một tập dữ liệu nên lấy từ một
   truy vấn.
5. *Tách thời gian tính khỏi thời gian chờ.* Trả ngay kết quả cũ, kèm giờ của số
   liệu, và tính lại ở nền (stale-while-revalidate). Chỉ làm nóng cache khi có
   người xem, để hệ thống nghỉ khi không ai dùng.

**Minh chứng.**

| Truy vấn | Trước | Sau | Nguyên tắc |
|---|---|---|---|
| Số liệu hôm nay và lịch sử trên Tổng quan (Trino) | Người xem chờ 17–25 s | Trả từ cache; truy vấn chạy ở nền | 1, 4, 5 |
| Người bệnh đang ở phòng/giường nào (MongoDB) | 9,4 s, đọc 273 nghìn sự kiện; lúc máy bận 22–25 s, quá giới hạn 20 s nên phải chuyển sang Trino | 1,4–2,0 s lúc máy bận; chỉ đọc chi tiết của lượt khám còn mở. Kết quả giống hệt cách cũ | 3 |
| 40 sự kiện mới nhất (MongoDB) | 0,93 s, đọc 539 nghìn sự kiện | dưới 0,01 s, đọc 40 sự kiện | 2 |

**Giới hạn.** Cache đổi độ tươi lấy tốc độ: số hiển thị có thể cũ hơn một chu kỳ
làm mới. Số cần tức thời (số bệnh nhân hiện tại) vẫn đọc thẳng từ kho phục vụ realtime.

#### Bài học 2. Gộp file cuối ngày: ghi nhanh và đọc nhanh cần hai cách xếp file khác nhau

**Vấn đề chung.** Luồng realtime ghi từng lô nhỏ để số liệu mới nhanh, nên sinh rất
nhiều file nhỏ. Engine phân tích tốn thời gian mở file và đọc metadata hơn là đọc dữ
liệu. Kéo dài chu kỳ ghi thì ít file hơn, nhưng số liệu chậm hơn.

**Nguyên tắc.**

1. *Để luồng ghi cứ ghi nhanh, và gộp file sau.* Việc gộp chạy định kỳ vào giờ ít
   tải, cùng chuỗi công việc cuối ngày.
2. *Phân biệt bảng chỉ thêm với bảng bị sửa tại chỗ.* Bảng chỉ thêm gộp được khi
   luồng đang chạy. Bảng bị sửa liên tục dễ xung đột, nên phải dừng luồng.
3. *Gộp không được đổi dữ liệu.* So số dòng và checksum với snapshot ngay trước đó.
4. *Dọn cả metadata.* Mỗi lần ghi tạo một snapshot, kể cả lần ghi không có dòng nào.
   Không có gì để ghi thì đừng ghi; snapshot cũ phải được xoá định kỳ.
5. *Dùng một engine cho việc bảo trì.* Hai engine cùng hỗ trợ một định dạng bảng vẫn
   có thể ghi ra kiểu mã hoá mà engine kia không đọc được.

**Minh chứng.**

| Bảng | Số file trước → sau | Thời gian gộp | Luồng realtime |
|---|---|---|---|
| Sự kiện gốc (Bronze) | 2.976 → 97 | 364 s | Vẫn chạy |
| Sự kiện đã làm sạch (Silver) | 310 → 9 | 42 s | Vẫn chạy |

- Bảng lưu sự kiện bị từ chối không có dòng nào nhưng đã có 2.183 snapshot, và tốn
  217 s mỗi lần dọn. Đã sửa bằng nguyên tắc 4.
- Từng dùng lệnh gộp của Trino: Spark không đọc được file kết quả và job đêm bị hỏng
  ở bước gộp. Sau đó chỉ dùng Spark.

**Giới hạn.** Gộp file **không phải** nguyên nhân chính khiến website nhanh lên; đó là
bài học 3. Chưa đo riêng mức tăng tốc truy vấn do gộp file.

#### Bài học 3. Tận dụng phần cứng: tìm việc chạy phí trước khi thêm máy

**Vấn đề chung.** Hệ thống chậm thường được xử lý bằng cách thêm CPU. Trên một cụm
dùng chung, nguyên nhân có thể là một thành phần khác, không liên quan tới truy vấn
đang chậm, chiếm hết CPU của cùng máy.

**Nguyên tắc.**

1. *Đo theo từng máy và từng thành phần trước khi sửa.* Trung bình cả cụm che mất
   một máy đang quá tải.
2. *Loại bỏ việc không ai cần.* Công cụ mặc định tự ghi nhiều log và chỉ số nội bộ.
   Phần nào không ai đọc thì tắt.
3. *Cảnh giác với vòng lặp thất bại.* Việc nền thiếu bộ nhớ sẽ thử lại mãi: tốn CPU
   liên tục mà không xong, và không báo lỗi ra ngoài.
4. *Biết tài nguyên nào đang là giới hạn.* Cloud tính tiền theo máy. Nếu RAM là giới
   hạn thì giảm CPU làm hệ thống nhanh và ổn định hơn, chứ chưa giảm tiền.
5. *Xếp lịch việc nặng lệch giờ nhau* và giới hạn số lượt chạy đồng thời.
6. *Chỉ đổi một thứ mỗi lần và đo lại trong cùng điều kiện tải.*

**Minh chứng.** Trino chậm. Giả thuyết đầu tiên (file nhỏ, tốc độ giả lập cao) đều
sai: gộp file và đưa tốc độ về ×1 không giúp được. Đo theo từng máy cho thấy
ClickHouse, nằm cùng máy với Trino, liên tục gộp bảng chỉ số nội bộ của chính nó,
vượt giới hạn bộ nhớ và thử lại khoảng mỗi giây một lần.

| Chỉ số (cùng tốc độ ×1) | Trước | Sau khi tắt bảng chỉ số nội bộ |
|---|---|---|
| CPU của máy chạy ClickHouse và Trino | 100% | 22% |
| Truy vấn danh sách bệnh nhân | 6,5–10 s | 2,4–2,7 s |

**Giới hạn.** RAM các máy vẫn ở mức 72–83%, nên chưa bớt được máy nào. Muốn giảm chi
phí thì phải giảm RAM trước.

### Trade off (metrics, ...)?

| Lựa chọn | Được | Mất |
|---|---|---|
| Watermark 10 phút | State nhỏ, số nhanh | Khoảng 2% sự kiện trễ bị loại |
| Trigger 10 s | Số mới mỗi 10 s | Nhiều file nhỏ, phải compaction |
| Silver ghi đè toàn bộ | Chạy lại luôn ra cùng kết quả | Silver mất 4.872 s ở quy mô đầy đủ |
| Thêm MongoDB | Tra cứu 3 ms | Thêm một kho phải giữ nhất quán |
| 2 → 4 executor | Nhanh hơn | Tốn tài nguyên (`artifacts/gke/batch-benchmark.json`) |

### Final approaches?

- Ghi idempotent ở mọi đích (MERGE theo offset Kafka / `event_id`), checkpoint,
  chỉ công bố snapshot ClickHouse khi đã ghi đủ.
- Iceberg là nguồn sự thật; ClickHouse và MongoDB là bản sao dựng lại được.
- Compaction định kỳ cho các bảng stream.
- Hạn chế còn lại của chính project (batch và live chưa nối, chưa hỗ trợ sửa /
  huỷ / xoá dữ liệu, D1–D6): xem `critic/tv4_lake_criteria.md` mục 5–7.

---

# 5. Interactive UI

Mọi màn hình phục vụ bài toán điều phối bệnh viện. Người dùng: bác sĩ / điều
phối và kỹ sư vận hành (trọng tâm).

### Nguyên tắc hiển thị

- **Luôn ghi rõ số liệu của lúc nào**, ở đầu mỗi màn hình và mỗi khối số:
  "Số liệu lúc 14:32, thứ Năm 11/12/2026". Lịch sử ghi rõ khoảng ngày:
  "Từ 01/01/2025 đến 01/09/2026". Dùng giờ Việt Nam, định dạng ngày dd/mm/yyyy.
- **Không dùng thuật ngữ kỹ thuật** trên màn hình bác sĩ / điều phối: không
  ClickHouse, Kafka, Spark, Trino, Bronze/Silver/Gold, batch, snapshot,
  micro-batch, P95. Nói điều người dùng cần biết:

  | Không viết | Viết |
  |---|---|
  | "Cập nhật ClickHouse mỗi 10 s" | "Tự cập nhật mỗi 10 giây · lần tới lúc 14:32:20" |
  | "Lịch sử · lớp batch (Gold)" | "Số liệu các năm trước" |
  | "Hiện tại · lớp tốc độ" | "Ngay lúc này" |
  | "mọi batch Bronze" | (bỏ, chỉ ghi khoảng ngày) |
  | "Đã gửi vào Kafka. Hành trình cập nhật sau 1–3 phút" | "Đã ghi nhận. Thông tin sẽ hiện sau khoảng 1–3 phút" |
  | "Độ trễ P95 của lô" | "Số liệu chậm hơn thực tế khoảng 20 giây" |

- **Màn hình kỹ thuật** (trạng thái hệ thống, truy vấn SQL) được nhắc tên thành
  phần, nhưng chỉ làm chú thích phụ, sau câu dễ hiểu. Ví dụ: "Dữ liệu đang chờ
  xử lý: 120 tin (Kafka lag)".
- **Mỗi con số có đơn vị và ngữ cảnh**: "ICU còn 3 / 20 giường", không chỉ "3".
  Ngưỡng đáng chú ý tô màu (ví dụ ICU còn dưới 10% thì đỏ) kèm chữ, không chỉ
  dựa vào màu.
- **Ít mà rõ**: mỗi màn hình trả lời một câu hỏi chính; bỏ sơ đồ "đường đi của
  dữ liệu" khỏi màn hình bác sĩ (để ở màn hình kỹ thuật hoặc report).

**[Cần làm]** website hiện còn thuật ngữ trên màn hình bác sĩ, trong
`dashboard/hospital/static/i18n.js`: `dash.lead` ("Lớp tốc độ: Kafka → Spark →
ClickHouse…"), `dash.nowTitle`, `dash.goldTitle`, `dash.goldRange`,
`dash.flowNote` ("…trong Silver"), `dash.batchEvents` ("lô Spark"),
`dash.chUpdate` ("Bản cập nhật ClickHouse"), `dash.p95`, `demo.sent` ("Đã gửi
vào Kafka"). Cần soát cả bản tiếng Anh cùng file.

### Dashboard số bệnh nhân, phòng trống, ca mổ hiện tại (truy vấn tuỳ chỉnh)

- **[Có]** trang Tổng quan (biểu đồ speed layer và Gold), Đang diễn ra › Giường (bảng giường từ MongoDB), Grafana
  Hospital Overview và Realtime Operations.
- **[Có]** truy vấn tuỳ chỉnh: Kỹ thuật › SQL (Trino, user chỉ đọc).
- **[Cần làm]** "ca mổ hiện tại": dữ liệu chưa có sự kiện phẫu thuật. Gần nhất
  với dữ liệu sẵn có là số bệnh nhân đang nằm khoa SURGERY.

### Dashboard trạng thái hệ thống (lần cập nhật tới…)

- **[Có]** Đang diễn ra › Sức khỏe stream, Kỹ thuật › Đường dữ liệu và Nhập batch, Grafana Pipeline Monitoring: Kafka
  lag, sự kiện trễ, thời gian micro-batch.
- **[Cần làm]** hiện thời điểm và lần cập nhật tới bằng lời thường: "Số liệu
  hiện tại: tự cập nhật mỗi 10 giây, lần tới 14:32:20"; "Thống kê theo ngày: cập
  nhật mỗi giờ, lần tới 15:07". (Bên dưới là cơ chế: snapshot ClickHouse mỗi
  10 s, live Gold chạy phút thứ 7 mỗi giờ; chỉ ghi trong report, không ghi trên
  màn hình.)
- **[Cần làm]** chỉ số đối chiếu bằng lời thường: "Số liệu khớp" hoặc "Có 3 lượt
  khám mở quá 48 giờ, cần kiểm tra".
- **[Cần làm]** tab "Cần xử lý": chỉ lỗi người phải sửa (mã khoa/xét nghiệm lạ,
  mâu thuẫn bệnh nhân–lượt khám), gom theo nhóm, có thông báo; dữ liệu rác chỉ
  hiện số đếm; sự kiện trễ do batch đêm tự bù, chỉ báo "đã bù N sự kiện" (critic
  mục 11).

### Tra cứu trạng thái bệnh nhân (quá khứ → hiện tại)

- **[Có một phần]** `patients.html` và hành trình từ MongoDB, nhưng chỉ có dữ
  liệu stream.
- **[Cần làm]** đọc thêm `silver.encounters` và dùng chung mã bệnh nhân giữa
  batch và stream, để thấy cả quá khứ (critic mục 7.2).

### Thêm bệnh nhân / cập nhật trạng thái

- **[Có]** Người bệnh › Nhập tay: nhập viện, chuyển khoa, xuất viện; chống gửi trùng,
  khoá lạc quan.
- **[Cần làm]** sửa và huỷ thao tác nhầm (critic mục 7.3).

### Trợ lý AI dự đoán vấn đề sức khoẻ đơn giản (MLP, dữ liệu từ lakehouse)

Chỉ dùng dữ liệu đang có (dữ liệu không có chiều cao, cân nặng, nên bỏ ví dụ béo
phì). Huấn luyện bằng `MultilayerPerceptronClassifier` của Spark MLlib. Chọn một
trong hai bài:

| | A. Bệnh nhân đang chờ khám có phải nhập viện không? | B. Lượt nhập viện này có nằm dài ngày không? |
|---|---|---|
| Dữ liệu | Stream: Bronze `stream_events_raw` / MongoDB | Batch: `silver.encounters` + `patients` + xét nghiệm/sinh hiệu đầu tiên |
| Đầu vào | Tuổi, nhóm bệnh, chuyên khoa, sinh hiệu lúc phân loại | Loại lượt khám, khoa, tuổi, giới, xét nghiệm/sinh hiệu đầu tiên |
| Nhãn | Có ADMISSION (1) hay kết thúc bằng OUTPATIENT_COMPLETED (0) | Thời gian nằm viện > 72 giờ |
| Ý nghĩa | Ước lượng số giường sẽ cần từ hàng đợi hôm nay | Ước lượng giường nào sắp trống |
| Khối lượng | Khoảng 10 nghìn lượt khám (ước từ 53.927 sự kiện tới 07/12) | Tới 14 triệu lượt khám |
| Code | Phải viết phần lấy đặc trưng mới | Dùng lại pipeline của `spark/ml/length_of_stay.py` |

Lưu ý khi trình bày:

- Dữ liệu giả lập chỉ chứa quan hệ do bộ giả lập tạo ra; mô hình học lại các quy
  tắc đó, không học kiến thức y khoa.
- So MLP với một mốc đơn giản (đoán theo tỉ lệ trung bình từng nhóm). Nếu MLP
  không hơn thì nói thẳng.
- Tránh nhãn suy ra trực tiếp từ đầu vào (ví dụ "sốt = nhiệt độ ≥ 38°C" khi nhiệt
  độ là đầu vào).
- Giao diện ghi "minh hoạ trên dữ liệu giả lập, không phải chẩn đoán".

---

## Cần kiểm tra trước khi viết report

- Trường mức khẩn cấp có nằm trong payload stream không (ảnh hưởng bài A).
- Số lượt khám stream hiện có trên GKE (ước lượng 10 nghìn ở trên chưa đo).
- Đường dẫn file bằng chứng trong `artifacts/` khớp với số trong report.

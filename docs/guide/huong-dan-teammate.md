# Hướng dẫn cho thành viên nhóm: HospitalLake hoạt động thế nào, dùng website ra sao, đánh giá report, slide và website

Tài liệu này dành cho thành viên nhóm 22 cần hiểu hệ thống để thuyết trình, trả lời vấn đáp và
góp ý cho report/slide. Không cần đọc code.

**Hai bộ dữ liệu, đừng nói lẫn:**

- **Bản demo trên GKE và website dùng 100% dữ liệu giả lập.** Lịch sử 01/2025–08/2026 (khoảng 14 triệu
  lượt khám) do `generators/batch_generator` sinh với tham số tự đặt. Luồng realtime được hiệu chỉnh theo
  số liệu công bố của Bệnh viện Bạch Mai và Bệnh viện Đại học Y Hà Nội (nguồn: `docs/hospital-profile.md`).
- **Dữ liệu thật là MIMIC-IV demo, chạy riêng trên máy local** (`docs/mimic.md`); các kết quả MIMIC trong
  report và slide đo ở đó. Trên GKE không có dòng MIMIC nào (kiểm tra ngày 12/12/2026).

Bộ MIMIC-IV Clinical Database Demo (PhysioNet, giấy
phép mở ODbL) gồm 100 bệnh nhân ICU thật đã ẩn danh, 275 lượt nhập viện, 14.540 xét nghiệm,
17.077 đơn thuốc. Ở bản local, hệ thống **nhập** bộ này qua đường batch và **phát lại** nó thành luồng sự kiện
cho đường streaming. Bộ này quá nhỏ để đo quy mô, nên thử tải và bản demo dùng dữ liệu giả lập.
Màn hình website demo (phòng, bác sĩ) là do nhóm thiết kế. Tên tiếng Việt và số CCCD của bệnh nhân là
**giả lập**, sinh cố định từ mã bệnh nhân; số CCCD bắt đầu bằng mã tỉnh `000` (không tồn tại) nên không
thể trùng người thật.

- Report: [`docs/report/report.pdf`](../report/report.pdf) (7 trang, tiếng Anh)
- Slide: [`docs/slides/final/slides.pdf`](../slides/final/slides.pdf) (18 slide, theme HUST)
- Link website và tài khoản đăng nhập: hỏi Hùng (không ghi trong repo vì là thông tin đăng nhập).

---

## 1. Hệ thống làm gì, trong một đoạn

HospitalLake nhận dữ liệu bệnh viện theo **hai đường**:

1. **Đường batch (lịch sử):** file dữ liệu lớn → Spark xử lý → lưu thành bảng Iceberg trên MinIO qua
   ba lớp **Bronze → Silver → Gold** → truy vấn bằng Trino.
2. **Đường streaming (thời gian thực):** mỗi sự kiện (đăng ký, khám, nhập viện, chuyển khoa, xét
   nghiệm, xuất viện) → Kafka → Spark Structured Streaming → ghi vào Iceberg **và** ClickHouse.

Grafana và website đọc cả hai: số liệu lịch sử qua Trino, số liệu "ngay lúc này" qua ClickHouse. Đây
chính là **kiến trúc Lambda**: một lớp batch (chính xác, chậm) + một lớp tốc độ (nhanh, gần
thời gian thực), gặp nhau ở lớp phục vụ.

## 2. Sơ đồ luồng dữ liệu

```mermaid
flowchart LR
  subgraph Nguon["Nguồn dữ liệu"]
    G["Nhập dữ liệu thật<br/>MIMIC-IV demo (công khai)<br/>→ Parquet theo 6 thực thể"]
    S["Luồng sự kiện bệnh viện<br/>phát lại MIMIC-IV<br/>(bộ sinh tải cho thử nghiệm)"]
    W["Website: Nhập tay"]
  end

  subgraph Batch["Lớp batch"]
    SB["Spark batch"]
  end

  subgraph Speed["Lớp tốc độ"]
    K[("Kafka<br/>topic hospital.events")]
    SS["Spark Structured Streaming<br/>2 truy vấn"]
  end

  subgraph Lake["Lakehouse: Iceberg trên MinIO (nguồn sự thật)"]
    B["Bronze<br/>dữ liệu gốc + metadata nạp"]
    SI["Silver<br/>đã chuẩn hoá, khử trùng lặp<br/>+ bảng quarantine"]
    GO["Gold<br/>chỉ số theo giờ/ngày/khoa"]
  end

  CH[("ClickHouse<br/>snapshot hiện tại")]
  T["Trino<br/>SQL lịch sử"]
  UI["Grafana + Website"]

  G --> SB --> B
  S --> K
  W --> K
  K --> SS
  SS --> B
  SS --> SI
  SS --> CH
  B --> SI --> GO
  GO --> T
  SI --> T
  T --> UI
  CH --> UI
```

Nếu trình xem Markdown không vẽ được Mermaid, xem hình tương đương trong report (Figure 1) hoặc
slide "The whole process".

### 2.1 Đi theo một sự kiện cụ thể

Ví dụ: bệnh nhân `P-VISIT-0412` được **nhập viện vào khoa Tim mạch**.

| Bước | Ở đâu | Chuyện gì xảy ra | Vì sao quan trọng |
|---|---|---|---|
| 1 | Nguồn sự kiện | Gửi sự kiện `ADMISSION` có `event_id` (UUID), `event_time`, `version`, `payload` (từ bản phát lại MIMIC-IV hoặc nút Nhập tay trên website). | `event_id` ổn định: gửi lại trong cửa sổ watermark 10 phút bị loại trùng; Bronze vẫn giữ mọi bản tin Kafka. |
| 2 | Kafka | Gửi với `acks=all`; Kafka trả về partition + offset, outbox lưu lại. | Biết chắc sự kiện đã được Kafka nhận. |
| 3 | Streaming → Bronze | Ghi nguyên văn vào `bronze.stream_events_raw`, khoá theo (topic, partition, offset). Tin nhắn hỏng → `bronze.stream_events_quarantine`. | Chạy lại sau sự cố chỉ chèn các offset chưa có → không nhân đôi. |
| 4 | Streaming → Silver | Khử trùng lặp theo `event_id` (có watermark), kiểm tra luật lượt khám (ví dụ sự kiện sau khi đã xuất viện bị từ chối), ghi vào bảng sự kiện và bảng lượt khám Silver. | Dữ liệu sạch, có lý do cho mọi dòng bị loại. |
| 5 | ClickHouse | Ghi một **snapshot có phiên bản**, công bố nguyên tử qua `published_snapshots`. | Dashboard không bao giờ đọc nửa chừng. |
| 6 | Website/Grafana | "Đang nằm viện", "Đang ở ICU" đọc từ ClickHouse; biểu đồ theo giờ, hành trình đọc từ Trino trên Silver. | Số liệu nhanh + số liệu lịch sử. |
| 7 | Gold (theo giờ) | Job Gold chạy mỗi giờ tính `gold.live_department_daily_metrics` từ Silver. | Báo cáo lịch sử trên website. |

### 2.2 Ba lớp dữ liệu nói gì

| Lớp | Chứa gì | Cam kết |
|---|---|---|
| **Bronze** | Dữ liệu thô + `_source`, `_ingested_at`, `_batch_id` | Không sửa, không xoá; chạy lại không nhân đôi |
| **Silver** | Đã đổi kiểu, chuẩn hoá giờ (UTC), tên khoa, bỏ trùng | Mọi dòng bị loại có lý do: batch vào `silver.quarantine`, streaming vào `silver.realtime_rejected` |
| **Gold** | Chỉ số: theo giờ toàn viện, theo ngày theo khoa, xét nghiệm, công suất ICU | Tính lại toàn bộ từ Silver (ghi đè) |

### 2.3 Hệ thống chạy ở đâu

| Môi trường | Dùng để | Ghi chú |
|---|---|---|
| Docker Compose (máy cá nhân) | Phát triển | `make up`, `make batch`, `make query` |
| kind (Kubernetes 1 máy) | Kiểm tra manifest K8s | Không thể hiện được mất máy |
| **GKE** (4 VM, tự tăng tới 6) | Demo phân tán | MinIO 4 ổ trên 4 node, Kafka 3 broker; Kafka, MinIO và stream chịu được mất 1 VM (đo 1 lần); ClickHouse, Trino, catalog vẫn 1 bản sao |
| VPS trường | Chạy luồng sự kiện liên tục (thử tải dài ngày) | 1 máy 16 vCPU / 15 GB, 11 container |

## 3. Cách dùng website

Website mặc định **tiếng Anh**; bấm nút ngôn ngữ ở góc phải để chuyển sang tiếng Việt (lựa chọn được
nhớ trong trình duyệt). Ảnh dưới đây chụp ở chế độ tiếng Việt; **số màu đỏ** là thứ tự bấm.

Khi mở link, trình duyệt hiện hộp đăng nhập: nhập tài khoản nhóm.

### 3.1 Trang Tổng quan

![Trang tổng quan](images/01-trang-chu.png)

1. **Thanh điều hướng:** Tổng quan, Dashboard, Bản đồ, Người bệnh, Nhập tay, Báo cáo.
2. **Nút ngôn ngữ** (English / Tiếng Việt).
3. **Bật / Tạm dừng mô phỏng.** Khi bật, bộ mô phỏng gửi sự kiện vào Kafka theo nhịp bệnh viện
   thật. Chỉ bật khi demo.
4. **Bốn con số chính:** đang nằm viện, nhập viện hôm nay, xuất viện hôm nay, đang ở ICU. Cập nhật
   mỗi 20 giây.

### 3.2 Tra cứu một lượt khám

![Tra cứu lượt khám](images/02-tim-luot-kham.png)

1. Gõ **mã bệnh nhân hoặc mã lượt khám** (gõ một phần cũng được).
2. Lọc theo **trạng thái** (đang khám, đang nằm viện, …).
3. Lọc theo **khoa**; "Khu khám bệnh" là bệnh nhân ngoại trú chưa vào khoa nào.
4. Bấm **Xem** để mở hành trình lượt khám. "Tìm phòng" mở bản đồ tại phòng của bệnh nhân.

![Hành trình lượt khám](images/03-hanh-trinh.png)

Cửa sổ hành trình liệt kê các sự kiện theo thời gian (đăng ký → vào phòng khám → nhập viện →
xét nghiệm …).

1. **Theo dõi trên Dashboard:** chuyển sang Dashboard và theo dõi lượt khám này.
2. **Đóng** cửa sổ (hoặc phím Esc).

### 3.3 Báo cáo lịch sử (cuối trang Tổng quan)

![Báo cáo](images/04-bao-cao.png)

1. **Nhập và xuất viện theo ngày**, 14 ngày gần nhất có dữ liệu.
2. **So sánh hai tuần** theo khoa. Số liệu này tính theo batch (Gold mỗi giờ), nên có thể chậm hơn số
   liệu trực tiếp; đó là đúng thiết kế Lambda.

### 3.4 Dashboard vận hành

![Dashboard](images/05-dashboard.png)

1. **Làm mới** (trang tự làm mới mỗi 30 giây).
2. **Lượt đến và nhập viện theo giờ:** bấm vào một cột để xem số liệu giờ đó.
3. **Thời gian chờ đến khi vào khám**, chia theo nhóm (dưới 15 phút, 15–30 phút, …).

Cuộn xuống để theo dõi một lượt khám:

![Theo dõi lượt khám](images/06-theo-doi-luot-kham.png)

1. Nhập **mã lượt khám** (dạng `E-BM-…`), hoặc bấm "Theo dõi" ở cột "Lượt vừa cập nhật" bên phải.
2. Bấm **Theo dõi**.
3. Danh sách sự kiện của lượt khám, mới nhất ở trên, tự cập nhật.
4. **Bỏ theo dõi.** Lựa chọn được nhớ trong trình duyệt.

Ô **Đường đi của dữ liệu** cho thấy pipeline có đang chạy không:

![Đường đi của dữ liệu](images/07-duong-di-du-lieu.png)

1. Mô phỏng tự động bật/tắt, số sự kiện **Kafka đã xác nhận**, lần gửi cuối, số sự kiện trong
   **lô Spark gần nhất**, **độ trễ p95** của lô, lần **cập nhật ClickHouse** gần nhất. Nếu "Lần gửi
   mới nhất" tăng mà "Bản cập nhật ClickHouse" đứng yên → stream đang có vấn đề.
2. **Xem sơ đồ xử lý:** sơ đồ rút gọn mô phỏng → Kafka → Spark → Iceberg/Trino và ClickHouse.

### 3.5 Bản đồ phòng

![Bản đồ phòng](images/08-ban-do.png)

1. **Tìm trên bản đồ** theo mã bệnh nhân, mã lượt, tên phòng, chuyên khoa hoặc bác sĩ.
2. Lọc theo **khu nhà** và tình trạng phòng.
3. Chọn **tầng**.
4. Bấm vào một **phòng** để xem người bệnh, giường, bác sĩ ở cột bên phải.

Mặt bằng, phòng, giường và bác sĩ là do nhóm thiết kế, không phải sơ đồ của một bệnh viện thật.

### 3.6 Nhập tay (dùng khi demo)

Dùng để tạo một bệnh nhân demo và nhìn nó đi qua cả pipeline.

![Nhập tay: tiếp nhận](images/09-nhap-tay.png)

1. Nhập **mã bệnh nhân demo** (chữ in hoa, số, dấu gạch ngang; ví dụ `DEMO-23`).
2. Chọn **khoa nhập viện** (tuổi và nhóm bệnh không bắt buộc).
3. Bấm **Nhập viện**. Sự kiện được ghi ngay; bản đồ và hành trình cập nhật sau khi Spark xử lý
   (thường khoảng 1–2 phút: stream commit mỗi phút, trang làm mới mỗi 20 giây).
4. Hoặc bấm **Chọn** ở một lượt nhập tay có sẵn.

![Nhập tay: chuyển khoa, xuất viện](images/10-chuyen-khoa-xuat-vien.png)

1. Chọn **khoa tiếp nhận**.
2. **Chuyển khoa.**
3. **Xuất viện** (có hộp xác nhận).
4. **Xem hành trình** để kiểm tra sự kiện đã vào pipeline; "Xem trên bản đồ" để thấy giường mới.

### 3.7 Kịch bản demo 5 phút gợi ý

1. Mở Tổng quan, bấm **Bật mô phỏng**; chỉ vào bốn con số.
2. Vào **Nhập tay**, nhập viện `DEMO-xx` vào Tim mạch.
3. Chờ khoảng 1–2 phút, mở **Bản đồ**, tìm `DEMO-xx` → thấy giường.
4. **Chuyển khoa** sang Hồi sức tích cực → "Đang ở ICU" trên Tổng quan tăng 1.
5. Mở **Dashboard → Đường đi của dữ liệu**: Kafka đã xác nhận tăng, ClickHouse vừa cập nhật.
6. Kết thúc: **Tạm dừng mô phỏng**.

## 4. Các con số bạn sẽ bị hỏi

| Câu hỏi | Trả lời ngắn | Nguồn |
|---|---|---|
| Hệ thống chạy trên mấy máy, xử lý bao nhiêu dữ liệu? | VPS: 1 máy 16 vCPU, 15 GB RAM, 11 container. GKE: 4 VM `e2-standard-2`, tự tăng tới 6. Từ 19–24/11 VPS nhận 89.653 sự kiện (19.976 lượt khám, 2.681 ca nhập viện; ngày đông nhất 23.667 sự kiện). Batch: 30.000 bệnh nhân = 1,07 triệu dòng. | report §6 |
| Có mất hay nhân đôi sự kiện không? | 100 sự kiện/s trong 30 phút, khởi động lại stream ở phút 15: cả 180.000 offset có đúng một lần trong Bronze. | report §7, `docs/benchmark.md` |
| Mất một máy thì sao? | Xoá hẳn 1 VM GKE (có 1 broker, 1 ổ MinIO, 1 executor): Kafka vẫn nhận ghi (8.421 offset), MinIO đủ quorum 3/4, stream commit thêm 9 lô; 302 s sau mọi ổ MinIO, broker Kafka và executor Spark sẵn sàng lại. Lưu ý: script tự chấm FAIL 1/6 kiểm tra (truy vấn đếm cả sự kiện sau thí nghiệm); chạy lại truy vấn đúng cửa sổ offset thì đủ 16.797 sự kiện, mỗi cái một lần. Report giữ cả hai kết quả. | report §7, `artifacts/gke/node-failure.json` |
| Tăng executor có nhanh hơn không? | 2 → 4 executor: lớp Silver nhanh hơn 21–25 %, tổng khoảng 10 %. Dữ liệu gấp 3 chỉ chậm hơn khoảng 7 % → chi phí cố định chiếm phần lớn ở cỡ này. | report §7 |
| Có "exactly-once" không? | **Không khẳng định** exactly-once nói chung. Chỉ nói: trong các lần đo, mỗi sự kiện xuất hiện đúng một lần, nhờ khoá MERGE theo offset Kafka và khử trùng lặp theo `event_id`. | report §4, §7 |
| Có ML không? | Có một mô hình hồi quy dự đoán thời gian nằm viện (R² 0,7425), dùng để minh hoạ Spark MLlib; không dùng cho chẩn đoán. | report §7.4, `docs/ml.md` |

Những gì **không** được nói quá: ClickHouse, Iceberg REST catalog và Trino đều chỉ có 1 bản sao
(không HA); batch chưa thử quá 30.000 bệnh nhân; không có tự động scale theo Kafka lag.

## 5. Phiếu đánh giá report, slide và website

Đánh giá report, slide và website (cách dùng, nội dung, trình bày); **không đánh giá code**. Mỗi tiêu chí
chấm 1–5 và ghi chú cụ thể (số trang/slide + câu cần sửa). Gửi lại cho Hùng hoặc comment trực tiếp
vào PR.

Thang điểm: **5** không cần sửa · **4** sửa nhỏ câu chữ · **3** thiếu/khó hiểu một phần · **2** sai
hoặc gây hiểu nhầm · **1** phải viết lại.

### 5.1 Report (`docs/report/report.pdf`)

| # | Tiêu chí | Câu hỏi để tự kiểm tra | Điểm | Ghi chú (trang, câu) |
|---|---|---|---|---|
| R1 | Mục tiêu và phạm vi | Đọc §1 xong, có nói rõ hệ thống làm gì và **không** làm gì (không chẩn đoán, dữ liệu thật MIMIC-IV, không nêu tên bệnh viện cụ thể)? | | |
| R2 | Kiến trúc | Hình 1 + §2 có giải thích được vì sao là Lambda, và ClickHouse không phải nguồn sự thật? | | |
| R3 | Lớp batch | §3 có nói rõ Bronze/Silver/Gold mỗi lớp cam kết gì, và chạy lại có an toàn không? | | |
| R4 | Lớp streaming | §4 có giải thích được cách tránh mất/nhân đôi sự kiện mà không cần đọc code? | | |
| R5 | Quy trình và setup | §5 (đi theo một ca nhập viện) và §6 (setup thật: số máy, quy mô dữ liệu) có kể rõ hệ thống đang làm gì, chạy ở đâu? | | |
| R6 | Đánh giá: số liệu | Mỗi con số ở §7 có nguồn đo, có điều kiện đo (tải, cỡ dữ liệu, số lần chạy)? Có con số nào bạn thấy không thuyết phục? | | |
| R7 | Đánh giá: hình | Mỗi hình (Hình 1–3) và bảng trả lời một câu hỏi rõ ràng? Trục, đơn vị, chú thích đọc được khi in? Có hình nào thừa? | | |
| R8 | Trung thực | Có chỗ nào nói quá (HA, exactly-once, "production", hiệu năng không đo)? Thất bại có được ghi lại không? | | |
| R9 | Bài học và hạn chế | §8–§9 có cụ thể, có liên hệ với số liệu, không chung chung? | | |
| R10 | Văn phong tiếng Anh | Câu rõ, không kiểu quảng cáo, thuật ngữ nhất quán, không lỗi ngữ pháp? | | |
| R11 | Hình thức | Bố cục trang, bảng, đánh số hình/bảng, tham chiếu chéo, trang cuối, chính tả tên thành viên | | |
| R12 | Phần còn thiếu | MSSV, giảng viên, mục "Team contributions" đã điền đúng phần của bạn? | | |

### 5.2 Slide (`docs/slides/final/slides.pdf`)

| # | Tiêu chí | Câu hỏi để tự kiểm tra | Điểm | Ghi chú (slide số, câu) |
|---|---|---|---|---|
| S1 | Mạch trình bày | Thứ tự vấn đề → kiến trúc → batch → streaming → triển khai → thí nghiệm và benchmark → hạn chế → demo có hợp lý không? | | |
| S2 | Một ý mỗi slide | Mỗi slide có một thông điệp nói được trong một câu? Slide nào quá nhiều chữ? | | |
| S3 | Hình trên slide | Ngồi cuối phòng có đọc được nhãn hình (đặc biệt slide 3, 11 và 12)? Hình có khớp với lời nói kèm? | | |
| S4 | Số liệu | Số trên slide có khớp với report? | | |
| S5 | Câu chữ | Không kiểu marketing, không từ thừa, không hứa hẹn tính năng chưa có? | | |
| S6 | Thời lượng | Đọc thử: cả bộ có vừa thời gian thuyết trình của nhóm? Slide nào nên gộp/bỏ? | | |
| S7 | Phần của bạn | Phần bạn trình bày: bạn có giải thích được mọi dòng trên slide mà không cần nhìn code? | | |
| S8 | Demo | Slide "Demo" có khớp kịch bản ở mục 3.7 và chạy được trong thời gian cho phép? | | |
| S9 | Câu hỏi vấn đáp | Ghi 3 câu hỏi bạn đoán giảng viên sẽ hỏi; report/slide đã có câu trả lời chưa? | | |
| S10 | Hình thức | Theme HUST, số trang, trang tiêu đề, trang cảm ơn, phông chữ, tràn lề | | |

### 5.3 Website (dùng thử như người xem demo, không đọc code)

Làm lần lượt các bước ở mục 3, ở **cả hai ngôn ngữ**, trên máy tính và điện thoại.

| # | Tiêu chí | Câu hỏi để tự kiểm tra | Điểm | Ghi chú (trang, nút, ảnh chụp lỗi) |
|---|---|---|---|---|
| W1 | Hiểu ngay | Mở trang Tổng quan lần đầu: trong 10 giây có biết đây là gì, dữ liệu là mô phỏng? | | |
| W2 | Điều hướng | Tìm được Dashboard, Bản đồ, Nhập tay, Báo cáo mà không cần hỏi? Nút quay về rõ ràng? | | |
| W3 | Song ngữ | Chuyển English ↔ Tiếng Việt: còn chữ nào chưa dịch, dịch sai, hoặc lẫn hai thứ tiếng? | | |
| W4 | Tra cứu lượt khám | Tìm theo mã, lọc trạng thái/khoa, mở hành trình: kết quả đúng, không hiện "null"/"undefined"? | | |
| W5 | Dashboard | Biểu đồ theo giờ, thời gian chờ, tuổi, nhóm bệnh đọc được không? Bấm cột có hiện chi tiết? Theo dõi một lượt khám có tự cập nhật? | | |
| W6 | Bản đồ phòng | Tìm bệnh nhân, đổi khu/tầng, bấm phòng: thông tin giường, bác sĩ hiện đúng? | | |
| W7 | Nhập tay | Nhập viện → chuyển khoa → xuất viện một mã `DEMO-…`: thông báo lỗi/thành công dễ hiểu? Sau khoảng 1–2 phút có thấy trên bản đồ và hành trình? | | |
| W8 | Số liệu khớp nhau | Số "Đang nằm viện"/"Đang ở ICU" ở Tổng quan và Dashboard có khớp nhau? "Đường đi của dữ liệu" có cho thấy pipeline đang chạy? | | |
| W9 | Tốc độ và lỗi | Trang tải chậm, treo, hay báo lỗi kết nối ở đâu? Thông báo lỗi có nói cần làm gì? | | |
| W10 | Điện thoại | Mở trên điện thoại: bảng, biểu đồ, bản đồ có tràn màn hình hoặc nút quá nhỏ? | | |
| W11 | Giao diện | Màu, cỡ chữ, khoảng cách nhất quán? Có chỗ rối mắt hoặc kiểu "quảng cáo"? | | |
| W12 | Dùng cho demo | Theo kịch bản 3.7, demo trọn vẹn trong 5 phút được không? Bước nào dễ hỏng khi trình bày? | | |

### 5.4 Tổng kết của người đánh giá

- Ba điểm mạnh nhất:
- Ba chỗ cần sửa nhất (ưu tiên giảm dần):
- Câu/hình bạn đề xuất bỏ:
- Người đánh giá / ngày:

## 6. Chạy lại ảnh chụp trong tài liệu này

Ảnh được chụp từ chính các trang của website với API giả lập (không cần chạy hệ thống):

```bash
node scripts/guide_screenshots.cjs   # cần Playwright; ghi vào docs/guide/images/
```

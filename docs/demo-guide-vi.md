# Hướng dẫn demo HospitalLake (tiếng Việt)

Bản tiếng Việt của mục 5 trong [demo-guide.md](demo-guide.md). Mọi dữ liệu đều
là dữ liệu giả lập. Mở website, đăng nhập. Menu trên cùng có năm mục:
**Tổng quan**, **Đang diễn ra**, **Luồng dữ liệu**, **Người bệnh**, **Kỹ thuật**;
**Đang diễn ra**, **Người bệnh** và **Kỹ thuật** chia thành tab. Nút ngôn ngữ ở góc phải đổi giữa tiếng Anh và tiếng Việt. Địa chỉ cũ
(`dashboard.html`, `wards.html`, `streaming.html`, `manual.html`,
`assistant.html`, `batch.html`, `sql.html`, `issues.html`) tự chuyển sang tab
tương ứng; `tech.html#pipeline` chuyển sang **Luồng dữ liệu**.

## Trước khi khán giả vào (15 phút trước)

| Kiểm tra | Cách làm | Kết quả mong đợi |
|---|---|---|
| Pod | `kubectl get pods -n hospital-lake -o wide` | tất cả `Running`, nằm trên 4 VM; `mongodb-0` sẵn sàng |
| Stream | `kubectl get sparkapplication -n hospital-lake` | `hospital-stream` RUNNING |
| Bắt đầu từ trạng thái yên | **Đang diễn ra** | đang ⏸ hoặc ×1; tab **Sức khỏe stream**: Kafka backlog gần 0 |
| Làm nóng các trang chậm | **Kỹ thuật › Nhập batch** một lần, rồi **Kỹ thuật › SQL** → Trino → *Admissions per department (Gold)* → **Run** | bảng dung lượng và kết quả query hiện ra (lần đầu khoảng 30 s) |

## Từng trang: nhập gì, thấy gì, nói gì

### Tổng quan
- **Nhập:** không.
- **Thấy:** 4 ô số có icon (đang nằm viện, giường hồi sức trống, nhập và ra viện 5 phút qua, kèm số hôm nay); biểu đồ cột đến viện và nhập viện theo giờ; vòng tròn tỉ lệ xét nghiệm bất thường hôm nay; thanh % giường theo khu; đường nhập/ra viện 14 ngày; hai biểu đồ thanh từ Gold (nhập viện và thời gian nằm viện theo khoa, tỉ lệ xét nghiệm bất thường) kèm dòng *Lambda serving view*; danh sách ca mổ đang diễn ra. Rê chuột lên cột/điểm để xem số chính xác.
- **Nói:** "Phía trên là speed layer (ClickHouse, Silver realtime), phía dưới là batch layer (Gold qua Trino). Bệnh viện giả lập khoảng 5.300 lượt khám mỗi ngày, hiệu chỉnh theo số liệu công bố hằng năm."

### Đang diễn ra › Sự kiện
- **Bấm:** » ×200 ở thanh tốc độ; sau vài giây các dòng sự kiện chạy liên tục. ⋙ ×500 nhanh nhất (một ngày bệnh viện khoảng 3 phút). ⏸ để dừng hẳn (không thêm sự kiện), ▶ ×1 để về tốc độ thật. **Nhớ về ×1 sau khi demo.**
- **Thấy:** giờ hiện tại, trạng thái "Mô phỏng đang chạy ×200" hoặc "Đã dừng từ …"; đường số sự kiện mỗi phút (30 phút qua, từ MongoDB); đang nằm viện, giường hồi sức trống, độ trễ p95; mỗi dòng sự kiện có icon theo loại, tên người bệnh (bấm để mở hành trình) và nhãn khoa; xét nghiệm bất thường tô đỏ.
- **Bấm icon "Đường đi"** ở một dòng: dòng mở ra 6 bước Xảy ra → Kafka → Bronze → Silver → MongoDB → Dashboard, mỗi bước kèm số giây sau khi xảy ra (rê chuột để xem phân vùng, vị trí Kafka). Danh sách tạm dừng làm mới khi đang mở đường đi; bấm lại icon để đóng.
- **Nói:** "Đây là speed layer với từng sự kiện thật, không chỉ là con số tổng. Tua nhanh chỉ rút ngắn thời gian chờ; giờ của sự kiện vẫn là giờ thật nên luật thời gian sự kiện của stream không đổi."

### Đang diễn ra › Giường
- **Chọn:** bấm một thẻ khu (mặc định *Hồi sức tích cực*); tick *Free beds only* để chỉ xem buồng còn giường.
- **Thấy:** mỗi khu là một thẻ, mỗi ô vuông là một giường (ô màu là có người); bên dưới là các buồng của khu đã chọn, liệt kê người bệnh theo giường. Bấm vào người bệnh để mở hành trình.
- **Nói:** "Bảng giường đọc MongoDB (sự kiện vị trí cuối cùng của mỗi lượt khám), cập nhật sau mỗi micro-batch; Trino là đường dự phòng."

### Đang diễn ra › Sức khỏe stream
- **Thấy:** trạng thái generator, số event đã gửi, lần gửi cuối; các thẻ Prometheus 30 phút gần nhất: Kafka backlog, số dòng xử lý mỗi giây, thời gian micro-batch, bản trùng, event trễ, stream có đang chạy không (rê chuột để xem câu PromQL); nút mở Grafana.
- **Cuối buổi:** mở *Kết thúc bệnh nhân demo* → **Flush** rồi xác nhận. Flush dừng generator và cho ra viện các bệnh nhân đã nhập trên website, bằng event Kafka bình thường; không xóa dữ liệu nào.
- **Nói:** "Event vào Kafka, Spark Structured Streaming đọc theo micro-batch rồi ghi Iceberg, ClickHouse và MongoDB."

### Người bệnh › Nhập tay

| Ô | Nhập |
|---|---|
| Demo patient code | bấm **Fill example**: tự điền `DEMO-` và 5 chữ số, ví dụ `DEMO-48213` (chữ in hoa, số và `-`, tối đa 24 ký tự) |
| Age (tuổi, không bắt buộc) | 67 (Fill example điền sẵn) |
| Condition group (không bắt buộc) | nhóm đầu tiên (điền sẵn) |
| Admitting department | Internal medicine (điền sẵn) |

- **Bấm theo thứ tự:** **1. Admit** → chờ dòng nhập viện hiện trong hành trình → **2. Transfer to ICU** → **3. Discharge**. Mỗi nút là một event Kafka và mở khóa nút tiếp theo.
- **Thấy:** dòng phía trên hành trình ghi tên, mã bệnh nhân `P-MAN-DEMO-48213`, khoa và giường. Mỗi bước hiện trong hành trình bên phải sau 1 đến 3 phút (trang tự kiểm tra mỗi 15 s).
- **Nói:** "Hành trình đọc từ MongoDB: một lần tra index theo lượt khám, không phải quét lakehouse."
- **Ghi lại mã bệnh nhân** để dùng ở **Người bệnh › Tìm** và **Kỹ thuật › SQL**.

### Người bệnh › Tìm
- **Nhập:** mã từ **Nhập tay**, ví dụ `DEMO-48213` (một phần của mã cũng được) vào ô tìm kiếm lớn. Nút nhanh: *Tất cả*, *Đang nằm viện*, *Cảnh báo xét nghiệm*; *Thêm bộ lọc* mở trạng thái, khoa, xét nghiệm, ngày.
- **Bấm** **View** để mở hành trình; **Close** để quay lại. **Record** mở hồ sơ của người bệnh đó ở cuối trang.
- **Hồ sơ người bệnh** (cuối trang): nhập `P00000005` rồi **Show record**. Thấy các lượt khám 2025 đến 2026 của bệnh nhân lịch sử từ `silver.encounters` (mất vài giây vì Trino quét bảng 14 triệu lượt).
- **Nói:** "Lượt khám nào cũng tìm được theo mã bệnh nhân hoặc mã lượt khám; hồ sơ ghép lịch sử batch và lượt realtime."

### Người bệnh › Dự đoán nằm lâu
- **Bấm:** **Fill example** rồi **Estimate**.
- **Thấy:** xác suất lượt nhập viện kéo dài quá 72 giờ theo mạng MLP, tỉ lệ baseline của cùng loại lượt và khoa, bảng AUC, độ chính xác, điểm Brier của hai mô hình trên các lượt giữ lại để kiểm tra. Dòng cảnh báo: *minh hoạ trên dữ liệu giả lập, không phải chẩn đoán*.
- **Nói:** "Spark MLlib huấn luyện MLP trên Silver; website chấm điểm bằng trọng số đã xuất, kiểm tra khớp với Spark. Trên dữ liệu này MLP không tốt hơn baseline, vì bộ sinh dữ liệu chọn thời gian nằm viện chỉ theo loại lượt. Mô hình được huấn luyện lại mỗi ngày, có cả các lượt realtime, và ghi riêng AUC trên các lượt đó."

### Kỹ thuật › Cần xử lý
- **Thấy:** các lỗi cần người quyết định (mã chưa có trong danh mục, bản ghi mâu thuẫn), mỗi lỗi một dòng với số bản ghi và việc cần làm. Menu **Kỹ thuật** có số đỏ khi có lỗi mới trong 24 giờ.

### Luồng dữ liệu
- **Bấm:** chọn kịch bản **Dữ liệu mới (từng giây)**, **Dữ liệu quá khứ (theo lô)** hoặc **Dữ liệu lỗi (cách ly)**. Mỗi bước tự chuyển sau 7 giây; ⏸ để dừng giảng, ▶ chạy tiếp, ⏮ ⏭ hoặc các số để nhảy bước.
- **Thấy:** sơ đồ cả pipeline, mỗi loại khối một màu cố định. Khối đang chạy đậm và phát sáng, khối đã qua có số bước, khối chưa tới nhạt; mũi tên chỉ hiện tới bước hiện tại. Bên dưới: thời gian chờ, dữ liệu **Vào → Ra** (theo một bệnh nhân giả lập), bảng được ghi, bước tiếp theo. Bước tách nhánh (A/B/C) hiện mỗi nhánh một ô **Ra**, nhánh lỗi màu đỏ đi vào khu **Cách ly**. Kịch bản **Dữ liệu lỗi** đi tiếp: gom nhóm ở **Kỹ thuật › Cần xử lý**, người quyết định, chạy lại bước làm sạch từ Bronze.
- **Nói:** "Luồng nhanh: sự kiện tới màn hình trong khoảng nửa phút. Luồng tính lại: đọc lại cả kho, ghi đè nên chạy lại không nhân đôi. Dữ liệu lỗi không bị xoá: được cách ly kèm lý do và nạp lại từ bản gốc."

### Luồng dữ liệu › Độ mới của từng chặng
- **Thấy:** 6 khối Mô phỏng → Kafka → Spark Streaming → ClickHouse → Gold (live) → Gold (batch), mỗi khối ghi lần cập nhật gần nhất (xanh là mới, vàng là hơi cũ, đỏ là quá cũ hoặc chưa có); bên dưới là bảng lịch cập nhật (speed layer mỗi micro-batch, live Gold mỗi giờ phút 07, batch Gold và mô hình mỗi ngày lúc 01:17 UTC, tức 08:17 giờ Việt Nam).
- **Nói:** "Kiến trúc Lambda: batch là nguồn chuẩn cho các ngày đã tính, speed layer bù các ngày sau đó; view `gold.department_daily_unified` ghép hai phần bằng cột `source`. Mỗi sáng 08:17, job `nightly-recompute` dựng lại phần stream của Silver từ sự kiện gốc bằng đúng luật làm sạch của batch, tính lại Gold batch và huấn luyện lại mô hình, nên ngày hôm trước chuyển sang số batch."

### Kỹ thuật › Nhập batch
- **Bấm:** **Import example batch** (khoảng 1 phút). **View** cạnh một bảng để xem 20 dòng; **Refresh** để tải lại dung lượng.
- **Thấy:** 15 bệnh nhân giả lập có lỗi cố ý được ghi vào Bronze dưới một batch ID mới; các kiểm tra chất lượng Silver dạng SQL (một lượt khám trùng, một tên khoa không chuẩn...); 5 bệnh nhân mẫu. Bên dưới: số dòng, số file, dung lượng của từng bảng Iceberg trên MinIO, từng bảng ClickHouse và collection `events` của MongoDB.
- **Nói:** "Đây là batch layer: Bronze giữ nguyên dữ liệu đến, Silver loại dòng lỗi và ghi lý do, Gold tổng hợp. Iceberg trên MinIO là nguồn sự thật; ClickHouse và MongoDB là bản phục vụ."

### Kỹ thuật › SQL
Chọn **Engine**, rồi **Example**, rồi **Run**. Có thể sửa câu trong ô văn bản.

| Engine | Ví dụ chạy | Thấy |
|---|---|---|
| Trino · Iceberg lakehouse | *Admissions per department (Gold)* | số nhập viện và thời gian nằm viện trung bình từ Gold |
| Trino · Iceberg lakehouse | *Quarantine reasons (Silver)* | số dòng bị loại theo bảng và lý do |
| ClickHouse · serving | *Current hospital state* | số bệnh nhân hiện tại mà dashboard đang hiện |
| MongoDB · event store | *Events per type* | số event lưu theo từng loại |
| MongoDB · event store | *Admissions per department* | số nhập viện đếm từ document |

Hai câu tự gõ:
- MongoDB, xem event của bệnh nhân vừa nhập (một object JSON là bộ lọc):
  `{"patient_id": "P-MAN-DEMO-48213"}`
- Trino, cho thấy console chỉ đọc: `DROP TABLE lakehouse.gold.department_daily_metrics` bị từ chối trước khi tới Trino. Trên MongoDB, `[{"$out": "copy"}]` cũng bị từ chối.
- **Nói:** "Trino trả lời SQL lịch sử trên Iceberg, ClickHouse các số tổng hợp trực tiếp, MongoDB các event dạng document. Cả ba user đều chỉ đọc ngay trong engine, không chỉ chặn ở website."

## Thứ tự đề xuất (khoảng 10 phút)

1. Terminal: `kubectl get pods -n hospital-lake -o wide` (Kubernetes, pod trên 4 VM).
2. **Đang diễn ra** → » ×200; bấm "Đường đi" ở một dòng.
3. **Người bệnh › Nhập tay** → **Fill example** → **1. Admit** (mất 1 đến 3 phút, nên làm tiếp bước sau).
4. **Kỹ thuật › Nhập batch** → **Import example batch**, rồi xem bảng dung lượng.
5. **Tổng quan**, rồi **Luồng dữ liệu**: kịch bản **Dữ liệu mới**, ⏸ ở bước 4 (3 nhánh), rồi **Dữ liệu lỗi**.
6. **Kỹ thuật › SQL**: Trino *Admissions per department (Gold)*, rồi MongoDB *Events per type*.
7. **Người bệnh › Nhập tay** → **2. Transfer to ICU** → **3. Discharge**; hành trình dài thêm.
8. **Người bệnh › Tìm**: mã `DEMO-`; hồ sơ `P00000005`.
9. **Người bệnh › Dự đoán nằm lâu** → **Fill example** → **Estimate**.
10. **Đang diễn ra** → ▶ ×1; **Sức khỏe stream** → **Flush**.

## Nếu có bước chậm

- Hành trình chưa hiện: event đang chờ micro-batch tiếp theo; mở **Đang diễn ra** (sự kiện mới nhất) rồi quay lại.
- Bảng dung lượng ở **Kỹ thuật › Nhập batch** đang tải (lần đầu khoảng 30 s): chuyển sang **Tổng quan** trước.
- Trang báo nguồn dữ liệu chưa sẵn sàng: chạy câu tương ứng ở **Kỹ thuật › SQL**, hoặc mở slide có số đo.

Grafana ở `/grafana/` trên cùng website (đăng nhập bằng `GRAFANA_ADMIN_USER` /
`GRAFANA_ADMIN_PASSWORD` trong `results/gke/gke.env`): Hospital Overview,
Realtime Operations, Historical Analytics, Advanced Analytics, Pipeline
Monitoring.

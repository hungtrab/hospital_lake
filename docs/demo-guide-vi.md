# Hướng dẫn demo HospitalLake (tiếng Việt)

Bản tiếng Việt của mục 5 trong [demo-guide.md](demo-guide.md). Mọi dữ liệu đều
là dữ liệu giả lập. Mở website, đăng nhập. Menu trên cùng có hai nhóm:
**Clinical** (Overview, Wards and beds, Patients, Admission desk, Lab alerts,
Long-stay assistant) cho nhân viên y tế và **Engineering** (Dashboard, Batch
import, Streaming, SQL) cho kỹ sư. Nút ngôn ngữ ở góc phải đổi giữa tiếng Anh
và tiếng Việt.

## Trước khi khán giả vào (15 phút trước)

| Kiểm tra | Cách làm | Kết quả mong đợi |
|---|---|---|
| Pod | `kubectl get pods -n hospital-lake -o wide` | tất cả `Running`, nằm trên 4 VM; `mongodb-0` sẵn sàng |
| Stream | `kubectl get sparkapplication -n hospital-lake` | `hospital-stream` RUNNING |
| Bắt đầu từ trạng thái yên | tab **Streaming** | generator đang dừng, Kafka backlog gần 0 |
| Làm nóng các trang chậm | mở **Batch import** một lần, rồi **SQL** → Trino → *Admissions per department (Gold)* → **Run** | bảng dung lượng và kết quả query hiện ra (lần đầu khoảng 30 s) |

## Từng tab: nhập gì, thấy gì, nói gì

### Overview
- **Nhập:** không. Không bấm *Start simulation* ở đây; stream bật ở tab **Streaming**.
- **Thấy:** bệnh viện giả lập hôm nay: bệnh nhân nội trú theo khoa, xét nghiệm hôm nay.
- **Nói:** "Bệnh viện giả lập khoảng 5.300 lượt khám mỗi ngày, hiệu chỉnh theo số liệu công bố hằng năm."

### Happening now (Đang diễn ra)
- **Bấm:** » ×200 ở thanh tốc độ; sau vài giây các dòng sự kiện chạy liên tục. ⏸ để dừng hẳn (không thêm sự kiện), ▶ ×1 để về tốc độ thật. **Nhớ về ×1 sau khi demo.**
- **Thấy:** giờ hiện tại, trạng thái "Mô phỏng đang chạy ×200" hoặc "Đã dừng từ …"; bốn số của bệnh viện lúc này; dòng sự kiện viết bằng câu thường (ai đến, ai nhập viện khoa nào, kết quả xét nghiệm nào bất thường, ai ra viện sau bao lâu).
- **Bấm "Đường đi"** ở một dòng: thấy sự kiện đó vào Kafka (phân vùng, vị trí), Bronze, Silver, MongoDB, rồi lên số liệu dashboard, kèm số giây sau khi xảy ra.
- **Nói:** "Đây là speed layer với từng sự kiện thật, không chỉ là con số tổng. Tua nhanh chỉ rút ngắn thời gian chờ; giờ của sự kiện vẫn là giờ thật nên luật thời gian sự kiện của stream không đổi."

### Wards and beds
- **Chọn:** khu *Hồi sức tích cực* (mặc định) hoặc khu khác; tick *Free beds only* để chỉ xem buồng còn giường.
- **Thấy:** mỗi khu có số giường đang dùng trên tổng số; mỗi buồng liệt kê người bệnh theo giường. Bấm vào người bệnh để mở hành trình.
- **Nói:** "Bảng giường đọc MongoDB (sự kiện vị trí cuối cùng của mỗi lượt khám), cập nhật sau mỗi micro-batch; Trino là đường dự phòng."

### Streaming
- **Bấm:** **Start stream**. Cuối buổi: **Flush** rồi xác nhận.
- **Thấy:** *Events sent* tăng dần. Bên dưới là các thẻ Prometheus 30 phút gần nhất: Kafka backlog, số dòng xử lý mỗi giây, thời gian micro-batch, bản trùng, event trễ, stream có đang chạy không (rê chuột để xem câu PromQL).
- **Nói:** "Đây là speed layer: event vào Kafka, Spark Structured Streaming đọc theo micro-batch rồi ghi Iceberg, ClickHouse và MongoDB."
- **Flush** dừng generator và cho ra viện các bệnh nhân đã nhập trên website, bằng event Kafka bình thường; không xóa dữ liệu nào.

### Manual entry (nhập tay một bệnh nhân)

| Ô | Nhập |
|---|---|
| Demo patient code | bấm **Fill example**: tự điền `DEMO-` và 5 chữ số, ví dụ `DEMO-48213` (chữ in hoa, số và `-`, tối đa 24 ký tự) |
| Age (tuổi, không bắt buộc) | 67 (Fill example điền sẵn) |
| Condition group (không bắt buộc) | nhóm đầu tiên (điền sẵn) |
| Admitting department | Internal medicine (điền sẵn) |

- **Bấm theo thứ tự:** **1. Admit** → chờ dòng nhập viện hiện trong hành trình → **2. Transfer to ICU** → **3. Discharge**. Mỗi nút là một event Kafka và mở khóa nút tiếp theo.
- **Thấy:** dòng phía trên hành trình ghi tên, mã bệnh nhân `P-MAN-DEMO-48213`, khoa và giường. Mỗi bước hiện trong hành trình bên phải sau 1 đến 3 phút (trang tự kiểm tra mỗi 15 s).
- **Nói:** "Hành trình đọc từ MongoDB: một lần tra index theo lượt khám, không phải quét lakehouse."
- **Ghi lại mã bệnh nhân** để dùng ở tab **Patients** và **SQL**.

### Batch import
- **Bấm:** **Import example batch** (khoảng 1 phút). **View** cạnh một bảng để xem 20 dòng; **Refresh** để tải lại dung lượng.
- **Thấy:** 15 bệnh nhân giả lập có lỗi cố ý được ghi vào Bronze dưới một batch ID mới; các kiểm tra chất lượng Silver dạng SQL (một lượt khám trùng, một tên khoa không chuẩn...); 5 bệnh nhân mẫu. Bên dưới: số dòng, số file, dung lượng của từng bảng Iceberg trên MinIO, từng bảng ClickHouse và collection `events` của MongoDB.
- **Nói:** "Đây là batch layer: Bronze giữ nguyên dữ liệu đến, Silver loại dòng lỗi và ghi lý do, Gold tổng hợp. Iceberg trên MinIO là nguồn sự thật; ClickHouse và MongoDB là bản phục vụ."

### Dashboard
- **Nhập:** không; bấm **Refresh** nếu cần.
- **Thấy:** phía trên, *Right now · speed layer* từ ClickHouse (đang nằm viện, ICU, nhập và ra viện 5 phút gần nhất); phía dưới, *History · batch layer (Gold)* qua Trino, kèm dòng *Lambda serving view* cho biết batch trả lời những ngày nào, live trả lời những ngày nào; bảng *Update schedule* ghi lần cập nhật gần nhất và lần tới của từng phần (speed layer mỗi micro-batch, live Gold mỗi giờ phút 07, batch Gold và mô hình khi chạy lại); cuối trang là đường đi dữ liệu.
- **Nói:** "Kiến trúc Lambda: batch là nguồn chuẩn cho các ngày đã tính, speed layer bù các ngày sau đó; view `gold.department_daily_unified` ghép hai phần bằng cột `source`."

### Patients

| Ô | Nhập |
|---|---|
| Search | mã từ **Manual entry**, ví dụ `DEMO-48213` (một phần của mã cũng được) |
| Status, department, lab, ngày | để trống; hoặc Status *Inpatient* để xem các lượt đang nằm viện |

- **Bấm** **View** để mở hành trình; **Close** để quay lại. **Record** mở hồ sơ của người bệnh đó ở cuối trang.
- **Hồ sơ người bệnh** (cuối trang): nhập `P00000005` rồi **Show record**. Thấy các lượt khám 2025 đến 2026 của bệnh nhân lịch sử từ `silver.encounters` (mất vài giây vì Trino quét bảng 14 triệu lượt).
- **Nói:** "Lượt khám nào cũng tìm được theo mã bệnh nhân hoặc mã lượt khám; hồ sơ ghép lịch sử batch và lượt realtime."

### Long-stay assistant
- **Bấm:** **Fill example** rồi **Estimate**.
- **Thấy:** xác suất lượt nhập viện kéo dài quá 72 giờ theo mạng MLP, tỉ lệ baseline của cùng loại lượt và khoa, bảng AUC, độ chính xác, điểm Brier của hai mô hình trên các lượt giữ lại để kiểm tra. Dòng cảnh báo: *minh hoạ trên dữ liệu giả lập, không phải chẩn đoán*.
- **Nói:** "Spark MLlib huấn luyện MLP trên Silver; website chấm điểm bằng trọng số đã xuất, kiểm tra khớp với Spark. Trên dữ liệu này MLP không tốt hơn baseline, vì bộ sinh dữ liệu chọn thời gian nằm viện chỉ theo loại lượt."

### SQL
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
2. **Streaming** → **Start stream**.
3. **Manual entry** → **Fill example** → **1. Admit** (mất 1 đến 3 phút, nên làm tiếp bước sau).
4. **Batch import** → **Import example batch**, rồi xem bảng dung lượng.
5. **Dashboard**.
6. **SQL**: Trino *Admissions per department (Gold)*, rồi MongoDB *Events per type*.
7. **Manual entry** → **2. Transfer to ICU** → **3. Discharge**; hành trình dài thêm.
8. **Patients**: tìm mã `DEMO-`; hồ sơ `P00000005`.
9. **Long-stay assistant** → **Fill example** → **Estimate**.
10. **Streaming** → **Flush**.

## Nếu có bước chậm

- Hành trình chưa hiện: event đang chờ micro-batch tiếp theo; mở **Streaming** (số dòng mỗi giây) rồi quay lại.
- Bảng dung lượng ở **Batch import** đang tải (lần đầu khoảng 30 s): chuyển sang **Dashboard** trước.
- Trang báo nguồn dữ liệu chưa sẵn sàng: chạy câu tương ứng ở **SQL**, hoặc mở slide có số đo.

Grafana ở `/grafana/` trên cùng website (đăng nhập bằng `GRAFANA_ADMIN_USER` /
`GRAFANA_ADMIN_PASSWORD` trong `results/gke/gke.env`): Hospital Overview,
Realtime Operations, Historical Analytics, Advanced Analytics, Pipeline
Monitoring.

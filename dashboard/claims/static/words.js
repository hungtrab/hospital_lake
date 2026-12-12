// Vietnamese names of the codes used by the pipeline. Official Portuguese names stay as published.
export const SPECIALTY = {SURGICAL: 'Ngoại khoa', CLINICAL: 'Nội khoa', OBSTETRIC: 'Sản khoa', PEDIATRIC: 'Nhi khoa', PSYCHIATRY: 'Tâm thần',
  CHRONIC: 'Bệnh mạn tính', REHABILITATION: 'Phục hồi chức năng', TUBERCULOSIS: 'Lao', DAY_HOSPITAL: 'Điều trị trong ngày', OTHER: 'Khác'};
export const GROUP = {infectious: 'Bệnh nhiễm trùng', neoplasms: 'U bướu', blood: 'Bệnh máu', endocrine: 'Nội tiết, chuyển hoá', mental: 'Rối loạn tâm thần',
  nervous: 'Bệnh thần kinh', eye_ear: 'Mắt và tai', circulatory: 'Bệnh tuần hoàn', respiratory: 'Bệnh hô hấp', digestive: 'Bệnh tiêu hoá', skin: 'Bệnh da',
  musculoskeletal: 'Cơ xương khớp', genitourinary: 'Tiết niệu, sinh dục', pregnancy: 'Thai sản', injury: 'Chấn thương, ngộ độc', other: 'Nhóm khác', unknown: 'Không rõ'};
export const ENDING = {HOME: 'Về nhà', LEFT: 'Tự ý bỏ về', NEW_RECORD: 'Chuyển sang hồ sơ mới', TRANSFER: 'Chuyển viện', DEATH: 'Tử vong', ADMINISTRATIVE: 'Đóng hồ sơ hành chính', OTHER: 'Khác'};
export const SEX = {F: 'Nữ', M: 'Nam'};
export const EVENT = {ADMISSION: 'Nhập viện', DISCHARGE: 'Ra viện'};
export const OUTCOME = {ACCEPTED: ['Hợp lệ', 'good'], LATE: ['Đến trễ, vẫn tính', 'warn'], DUPLICATE: ['Trùng, bỏ qua', 'warn'], REJECTED: ['Bị loại', 'bad']};
export const FAULT = {DUPLICATE: 'Gửi trùng một sự kiện', LATE: 'Sự kiện đến trễ', DISCHARGE_BEFORE_ADMISSION: 'Ngày ra viện trước ngày nhập viện',
  MISSING_DIAGNOSIS: 'Thiếu mã bệnh', INVALID_DIAGNOSIS: 'Mã bệnh không tồn tại', MISSING_HOSPITAL: 'Thiếu mã bệnh viện', INVALID_AGE: 'Tuổi vô lý',
  BROKEN_JSON: 'Tin hỏng, không đọc được', UNSUPPORTED_VERSION: 'Sai phiên bản dữ liệu'};
export const HANDLING = {DUPLICATE: 'Chỉ đếm một lần', LATE: 'Tính vào đúng ngày của nó'};
export const REASON = {...FAULT, INVALID_JSON: 'Tin hỏng, không đọc được', INVALID_HOSPITAL: 'Mã bệnh viện sai', INVALID_SEX: 'Giới tính sai', INVALID_ADMISSION_DATE: 'Ngày nhập viện sai',
  INVALID_DISCHARGE_DATE: 'Ngày ra viện sai', INVALID_COST: 'Viện phí sai', INVALID_DEATH_FLAG: 'Thiếu thông tin tử vong', LONG_STAY_CONTINUATION: 'Hồ sơ nối tiếp của ca nằm dài',
  MISSING_EVENT_ID: 'Thiếu mã sự kiện', UNSUPPORTED_EVENT_TYPE: 'Loại sự kiện lạ', INVALID_EVENT_TIME: 'Ngày sự kiện sai', MISSING_PAYLOAD: 'Thiếu nội dung', MISSING_STAY_ID: 'Thiếu mã ca',
  EVENT_DAY_MISMATCH: 'Ngày không khớp nội dung'};

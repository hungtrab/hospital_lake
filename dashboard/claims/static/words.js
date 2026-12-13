// Names of the codes used by the pipeline. Names published in Portuguese without a translation here stay as they are.
import {table} from './lang.js';

export const SPECIALTY = table({SURGICAL: ['Surgery', 'Ngoại khoa'], CLINICAL: ['Internal medicine', 'Nội khoa'], OBSTETRIC: ['Obstetrics', 'Sản khoa'], PEDIATRIC: ['Pediatrics', 'Nhi khoa'],
  PSYCHIATRY: ['Psychiatry', 'Tâm thần'], CHRONIC: ['Chronic care', 'Bệnh mạn tính'], REHABILITATION: ['Rehabilitation', 'Phục hồi chức năng'], TUBERCULOSIS: ['Tuberculosis', 'Lao'],
  DAY_HOSPITAL: ['Day hospital', 'Điều trị trong ngày'], OTHER: ['Other', 'Khác']});
export const GROUP = table({infectious: ['Infections', 'Bệnh nhiễm trùng'], neoplasms: ['Tumors', 'U bướu'], blood: ['Blood', 'Bệnh máu'], endocrine: ['Endocrine', 'Nội tiết, chuyển hoá'],
  mental: ['Mental health', 'Rối loạn tâm thần'], nervous: ['Nervous system', 'Bệnh thần kinh'], eye_ear: ['Eye and ear', 'Mắt và tai'], circulatory: ['Heart and vessels', 'Bệnh tuần hoàn'],
  respiratory: ['Respiratory', 'Bệnh hô hấp'], digestive: ['Digestive', 'Bệnh tiêu hoá'], skin: ['Skin', 'Bệnh da'], musculoskeletal: ['Bones and muscles', 'Cơ xương khớp'],
  genitourinary: ['Urinary and genital', 'Tiết niệu, sinh dục'], pregnancy: ['Pregnancy and birth', 'Thai sản'], injury: ['Injury and poisoning', 'Chấn thương, ngộ độc'], other: ['Other', 'Nhóm khác'], unknown: ['Unknown', 'Không rõ']});
/** The most frequent procedures of DATASUS, by code. */
export const PROCEDURE = table({'0303140151': ['Pneumonia or flu care', 'Điều trị viêm phổi, cúm'], '0310010039': ['Normal birth', 'Sinh thường'], '0415010012': ['Several operations at once', 'Nhiều phẫu thuật trong một lần'],
  '0411010034': ['Cesarean birth', 'Sinh mổ'], '0303010037': ['Other bacterial infections', 'Điều trị nhiễm khuẩn khác'], '0301060088': ['Urgent medical care', 'Cấp cứu nội khoa'],
  '0407030034': ['Gallbladder removal', 'Cắt túi mật nội soi'], '0303100044': ['Pregnancy complications', 'Điều trị biến chứng thai kỳ'], '0303040149': ['Stroke care', 'Điều trị đột quỵ'],
  '0304100021': ['Cancer care', 'Điều trị nội khoa ung thư'], '0303150050': ['Other urinary diseases', 'Điều trị bệnh tiết niệu khác'], '0303060212': ['Heart failure care', 'Điều trị suy tim']});
export const ENDING = table({HOME: ['Went home', 'Về nhà'], LEFT: ['Left against advice', 'Tự ý bỏ về'], NEW_RECORD: ['Continued in a new record', 'Chuyển sang hồ sơ mới'], TRANSFER: ['Transferred', 'Chuyển viện'],
  DEATH: ['Died', 'Tử vong'], ADMINISTRATIVE: ['Closed by administration', 'Đóng hồ sơ hành chính'], OTHER: ['Other', 'Khác']});
export const SEX = table({F: ['Female', 'Nữ'], M: ['Male', 'Nam']});
export const EVENT = table({ADMISSION: ['Admitted', 'Nhập viện'], DISCHARGE: ['Discharged', 'Ra viện']});
export const OUTCOME = table({ACCEPTED: ['Valid', 'Hợp lệ'], LATE: ['Late, counted', 'Trễ, vẫn tính'], DUPLICATE: ['Duplicate, ignored', 'Trùng, bỏ qua'], REJECTED: ['Rejected', 'Bị loại']});
export const TONE = {ACCEPTED: 'good', LATE: 'warn', DUPLICATE: 'warn', REJECTED: 'bad'};
export const FAULT = table({DUPLICATE: ['Same event twice', 'Gửi trùng một sự kiện'], LATE: ['Late event', 'Sự kiện đến trễ'], DISCHARGE_BEFORE_ADMISSION: ['Discharged before admitted', 'Ra viện trước khi nhập viện'],
  MISSING_DIAGNOSIS: ['No diagnosis', 'Thiếu mã bệnh'], INVALID_DIAGNOSIS: ['Unknown diagnosis code', 'Mã bệnh không tồn tại'], MISSING_HOSPITAL: ['No hospital', 'Thiếu mã bệnh viện'], INVALID_AGE: ['Impossible age', 'Tuổi vô lý'],
  BROKEN_JSON: ['Unreadable message', 'Tin hỏng, không đọc được'], UNSUPPORTED_VERSION: ['Wrong version', 'Sai phiên bản dữ liệu']});
export const HANDLING = table({DUPLICATE: ['Counted once', 'Chỉ đếm một lần'], LATE: ['Put on its own day', 'Tính vào đúng ngày'], REJECTED: ['Set aside', 'Loại ra, giữ lại']});
export const REASON = {...FAULT, ...table({INVALID_JSON: ['Unreadable message', 'Tin hỏng, không đọc được'], INVALID_HOSPITAL: ['Wrong hospital code', 'Mã bệnh viện sai'], INVALID_SEX: ['Wrong sex code', 'Giới tính sai'],
  INVALID_ADMISSION_DATE: ['Wrong admission date', 'Ngày nhập viện sai'], INVALID_DISCHARGE_DATE: ['Wrong discharge date', 'Ngày ra viện sai'], INVALID_COST: ['Wrong cost', 'Viện phí sai'],
  INVALID_DEATH_FLAG: ['Outcome missing', 'Thiếu thông tin tử vong'], LONG_STAY_CONTINUATION: ['Continues a long stay', 'Hồ sơ nối tiếp của ca nằm dài'], MISSING_EVENT_ID: ['No event ID', 'Thiếu mã sự kiện'],
  UNSUPPORTED_EVENT_TYPE: ['Unknown event type', 'Loại sự kiện lạ'], INVALID_EVENT_TIME: ['Wrong event date', 'Ngày sự kiện sai'], MISSING_PAYLOAD: ['Empty message', 'Thiếu nội dung'], MISSING_STAY_ID: ['No stay ID', 'Thiếu mã ca'],
  EVENT_DAY_MISMATCH: ['Dates do not match', 'Ngày không khớp nội dung']})};
/** Suggestions for the form of the model: ICD-10 code and name. */
export const DISEASES = table({J18: ['Pneumonia', 'Viêm phổi'], I50: ['Heart failure', 'Suy tim'], I64: ['Stroke', 'Đột quỵ'], I21: ['Heart attack', 'Nhồi máu cơ tim'], A41: ['Sepsis', 'Nhiễm trùng huyết'],
  N39: ['Urinary infection', 'Nhiễm trùng tiết niệu'], K80: ['Gallstones', 'Sỏi mật'], K35: ['Appendicitis', 'Viêm ruột thừa'], S72: ['Broken thigh bone', 'Gãy xương đùi'], C50: ['Breast cancer', 'Ung thư vú'],
  E11: ['Type 2 diabetes', 'Tiểu đường type 2'], F20: ['Schizophrenia', 'Tâm thần phân liệt'], O80: ['Normal birth', 'Sinh thường'], O82: ['Cesarean birth', 'Sinh mổ']});

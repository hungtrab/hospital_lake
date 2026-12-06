// English (default) and Vietnamese for the HospitalLake site.
// Static markup uses data-i18n / data-i18n-placeholder / data-i18n-aria-label;
// scripts call t(key, vars). term() and serverText() translate Vietnamese
// strings that come from the API (simulator vocabulary and error messages);
// IDs and stored data are never changed.
const LANG_KEY = 'hospital-lang';
const LANG = (() => { try { return localStorage.getItem(LANG_KEY) === 'vi' ? 'vi' : 'en'; } catch { return 'en'; } })();
const LOCALE = LANG === 'vi' ? 'vi-VN' : 'en-GB';
const NUMBER_LOCALE = LANG === 'vi' ? 'vi-VN' : 'en-US';

const STRINGS = {
  en: {
    'site.tagline': 'Group 22 · simulated hospital',
    'nav.label': 'Navigation', 'nav.overview': 'Overview', 'nav.dashboard': 'Dashboard', 'nav.map': 'Room map',
    'nav.patients': 'Patients', 'nav.manual': 'Manual entry', 'nav.reports': 'Reports',
    'lang.switch': 'Tiếng Việt', 'lang.switchLabel': 'Chuyển sang tiếng Việt',
    'common.close': 'Close', 'common.view': 'View', 'common.nationalId': 'Citizen ID (synthetic) {id}', 'common.previous': 'Previous', 'common.next': 'Next',
    'common.clear': 'Clear filters', 'common.refresh': 'Refresh', 'common.fetchFailed': 'Could not load data',
    'journey.title': 'Visit journey', 'journey.track': 'Follow on the dashboard', 'journey.empty': 'No events yet',
    'journey.loading': 'Loading', 'journey.abnormal': 'Outside reference range', 'journey.age': '{n} years', 'journey.age.one': '{n} year',
    'journey.wait': 'Waited {n} min',

    'index.title': 'HospitalLake — simulated hospital operations',
    'index.description': 'Live operations of a simulated Hanoi hospital, processed by the HospitalLake data pipeline.',
    'index.context': 'Large general hospital profile · Hanoi time',
    'index.heading': 'Simulated hospital, today',
    'index.lead': 'Admissions, transfers and discharges from the HospitalLake pipeline. Every patient is synthetic.',
    'index.connecting': 'Connecting', 'index.readingStatus': 'Reading simulator status', 'index.start': 'Start simulation',
    'index.notice.loading': 'Loading data', 'index.metrics': 'Hospital figures',
    'index.current': 'In hospital now', 'index.currentHint': 'Current inpatients',
    'index.admissions': 'Admissions today', 'index.hanoiTime': 'Hanoi time',
    'index.discharges': 'Discharges today', 'index.dischargesHint': 'Completed stays',
    'index.icu': 'In ICU', 'index.icuReading': 'Reading capacity', 'index.icuBeds': 'of {n} ICU beds',
    'index.icuNone': 'No events received yet',
    'index.arrivals': 'Arrivals today', 'index.outpatients': 'Outpatient visits completed',
    'index.howTitle': 'How visits are simulated',
    'index.how1': 'The model is calibrated on published yearly figures of a large public general hospital in Hanoi (about 1.94 million visits and over 263,000 inpatient stays). The simulation averages 5,315 visits a day, with arrival times drawn per hour.',
    'index.how2': 'Floor plan, rooms, beds, staff rosters and patient codes are designed by the group.',
    'index.howLink': 'See rooms with patients',
    'index.byDepartment': 'Inpatients by department', 'index.now': 'Now',
    'index.labs': 'Lab results today', 'index.synthetic': 'Synthetic data',
    'index.labResults': 'Lab results', 'index.labAbnormal': 'Outside reference range',
    'index.labNote': 'Results are generated to test data processing and are not for diagnosis.',
    'index.trackContext': 'Visit tracking', 'index.findVisit': 'Find a visit',
    'index.searchLabel': 'Patient or visit code', 'index.searchPlaceholder': 'Full or partial code',
    'index.status': 'Status', 'index.allStatuses': 'All statuses', 'index.department': 'Department',
    'index.allDepartments': 'All departments', 'index.outpatientArea': 'Outpatient area', 'index.lab': 'Lab results',
    'index.labAll': 'All visits', 'index.labDone': 'Has results', 'index.labNone': 'No results yet',
    'index.labAbnormalOpt': 'Has an out-of-range result', 'index.labNormal': 'All within range',
    'index.from': 'Updated from', 'index.to': 'Until',
    'index.thPatient': 'Patient', 'index.thDepartment': 'Department', 'index.thStatus': 'Status',
    'index.thUpdated': 'Last update', 'index.thJourney': 'Journey',
    'index.loadingVisits': 'Loading visits', 'index.searching': 'Searching',
    'index.noVisits': 'No matching visits', 'index.loadFailed': 'Could not load results',
    'index.page': 'Page {page} · {n} visits', 'index.page.one': 'Page {page} · {n} visit', 'index.dateOrder': 'The end date must not be before the start date',
    'index.findRoom': 'Find room',
    'index.flowTitle': 'Admissions and discharges by day', 'index.flowRange': 'Last 14 days with data',
    'index.admit': 'Admissions', 'index.discharge': 'Discharges',
    'index.weekTitle': 'Two-week comparison', 'index.weekNote': 'Excludes today',
    'index.thLastWeek': 'Last week', 'index.thThisWeek': 'This week', 'index.thChange': 'Change',
    'index.weekFoot': 'The historical report is computed in batches and can lag behind the live figures.',
    'index.footer': 'HospitalLake · synthetic patient data', 'index.neverUpdated': 'No successful update yet',
    'index.updatedAt': 'Data as of {time}', 'index.patientsCount': '{n} patients', 'index.patientsCount.one': '{n} patient', 'index.loading': 'Loading',
    'index.simOn': 'Simulation running', 'index.simPilot': 'Pilot run', 'index.simPaused': 'Simulation paused',
    'index.simAverage': 'Average {n} visits a day', 'index.simSent': '{n} events sent', 'index.simSent.one': '{n} event sent',
    'index.simWeekend': 'Busy-weekend scenario', 'index.simPilotVisits': '{n} pilot visits today',
    'index.pause': 'Pause simulation', 'index.enable': 'Start simulation',
    'index.noInpatients': 'No inpatients at the moment', 'index.noHistory': 'History appears after the first admission',
    'index.weekNotReady': 'The historical report is not ready yet', 'index.weekShort': 'Not enough history for two weeks yet',
    'index.sourcesDown': 'Some sources are not ready. Earlier figures keep the time of the last successful read.',
    'index.sourcesOk': 'Synthetic data processed by the real pipeline. The page refreshes every 20 seconds.',
    'state.discharged': 'Discharged', 'state.inpatient': 'Inpatient', 'state.completed': 'Visit completed',
    'state.consulting': 'In consultation', 'state.waiting': 'Waiting',

    'dash.title': 'Dashboard · HospitalLake', 'dash.heading': 'Operations dashboard',
    'dash.sub': 'Simulated data · Hanoi time · refreshes every 30 seconds',
    'dash.arrivals': 'Arrivals today', 'dash.admissions': 'Admissions today', 'dash.discharges': 'Discharges today',
    'dash.current': 'In hospital now', 'dash.activity': 'Today', 'dash.readingDay': 'Reading today’s events',
    'dash.hourTitle': 'Arrivals and admissions by hour',
    'dash.hourHint': 'Hanoi time. Select a column to see that hour.', 'dash.arrive': 'Arrivals', 'dash.admit': 'Admissions',
    'dash.hourDetail': '{from}h–{to}h · {arrivals} arrivals · {admissions} admissions',
    'dash.hourCell': '{hour}h · {arrivals} arrivals · {admissions} admissions',
    'dash.waitTitle': 'Wait until consultation',
    'dash.waitHint': 'From arrival to the start of consultation, for consultations started today.',
    'dash.ageTitle': 'Age of arrivals', 'dash.ageHint': 'Each registration counts once.',
    'dash.conditionTitle': 'Condition group at registration',
    'dash.conditionHint': 'Count and share of all registrations today.', 'dash.moreConditions': 'Show the other groups',
    'dash.flowTitle': 'Admissions and discharges', 'dash.range': 'Range', 'dash.days': '{n} days',
    'dash.discharge': 'Discharges', 'dash.loadingChart': 'Loading chart', 'dash.noDay': 'No data recorded',
    'dash.pathTitle': 'Data path', 'dash.autoSim': 'Automatic simulation', 'dash.kafkaAck': 'Acknowledged by Kafka',
    'dash.lastSend': 'Last send', 'dash.batchEvents': 'Events in the last Spark batch',
    'dash.p95': 'Batch p95 latency', 'dash.chUpdate': 'ClickHouse update',
    'dash.pathShow': 'Show the processing path', 'dash.path1': 'Synthetic patients or manual entries',
    'dash.path2': 'Kafka receives events → Spark validates them', 'dash.history': 'History store',
    'dash.historyFlow': 'Iceberg on MinIO → Trino', 'dash.historyUse': 'Charts and journeys',
    'dash.live': 'Current figures', 'dash.liveFlow': 'ClickHouse', 'dash.liveUse': 'Inpatient count and latency',
    'dash.trackTitle': 'Follow a visit', 'dash.visitCode': 'Visit code', 'dash.follow': 'Follow',
    'dash.trackHint': 'Enter a code or pick a recent visit. The choice is kept in this browser.',
    'dash.untrack': 'Stop following', 'dash.recent': 'Recently updated visits', 'dash.loading': 'Loading',
    'dash.on': 'On', 'dash.paused': 'Paused', 'dash.visitsShare': '{n} visits · {pct}%', 'dash.visitsShare.one': '{n} visit · {pct}%',
    'dash.eventsCount': '{n} events', 'dash.eventsCount.one': '{n} event', 'dash.seconds': '{n} s',
    'dash.age.child': 'Under 18', 'dash.age.adult': '18–59', 'dash.age.senior': '60 and over',
    'dash.unknown': 'Not recorded', 'dash.wait.short': 'Under 15 min', 'dash.wait.medium': '15 to 30 min',
    'dash.wait.long': '30 to 60 min', 'dash.wait.hour_plus': '60 min or more',
    'dash.noRegistrations': 'No registrations yet', 'dash.noConsultations': 'No consultations started yet',
    'dash.chartsStale': 'Not updated. ', 'dash.chartsFailed': 'Could not load the chart data',
    'dash.chartsAsOf': 'Events processed up to the query at {time}.',
    'dash.chartsShared': ' The charts share one snapshot of at most 90 seconds.',
    'dash.dayOf': 'Figures for {date} · queried {time}', 'dash.statusAt': 'Producer status read at {time}',
    'dash.recentAsOf': 'Latest by event time · {time}', 'dash.noVisits': 'No visits yet',
    'dash.readFailed': 'Could not load data.', 'dash.lastOk': ' Last successful read {time}',
    'dash.readingJourney': 'Reading the journey', 'dash.enterCode': 'Enter a code or pick a recent visit.',
    'dash.newestFirst': 'Newest event first · read at {time}',
    'dash.noEventsYet': 'No events for this code yet. Checking again in 30 seconds.',
    'dash.journeyFailed': 'Could not update the journey. Retrying.', 'dash.todayUntil': 'Today counted up to the read at {time}',
    'dash.followVisit': 'Follow {id}',

    'map.title': 'Room map · HospitalLake', 'map.context': 'Simulated hospital · Hanoi', 'map.heading': 'Room map',
    'map.lead': 'Simulated floor plan. Select a room to see who is in consultation or admitted.',
    'map.reading': 'Reading data', 'map.searchSection': 'Search the map', 'map.searchLabel': 'Search the map',
    'map.searchPlaceholder': 'Room, department, patient code, bed, doctor', 'map.wingLabel': 'Building',
    'map.allWings': 'All buildings', 'map.occupancy': 'Room status', 'map.allRooms': 'All rooms',
    'map.occupied': 'Occupied', 'map.empty': 'Empty', 'map.available': 'Has space', 'map.full': 'Full',
    'map.wings': 'Buildings', 'map.plan': 'Floor plan', 'map.floor': 'Floor', 'map.floorLabel': 'Choose floor',
    'map.legendEmpty': 'Empty', 'map.legendBusy': 'Occupied', 'map.roomDetails': 'Room details',
    'map.pickRoom': 'Select a room on the plan.', 'map.matches': '{from}–{to} of {n} matching rooms',
    'map.noMatches': 'No matching rooms', 'map.floorN': 'Floor {n}', 'map.people': '{n} people', 'map.people.one': '{n} person',
    'map.wingSummary': '{rooms} rooms or areas · {people} people', 'map.floorOption': '{floor} · {people} people',
    'map.hall': 'Corridor · floor {n}', 'map.unmapped': 'No room code on the map', 'map.roomEmpty': 'The room is empty.',
    'map.bedUsed': '{bed} · occupied', 'map.bedFree': '{bed} · empty', 'map.visit': 'Visit {id}', 'map.bed': 'Bed {id}',
    'map.doctor': 'Doctor {name}', 'map.viewJourney': 'View journey',
    'map.updated': 'Updated {time} · refreshes every 20 seconds', 'map.stale': 'Could not load new data. ',
    'map.showingLast': 'Showing the previous update.',

    'manual.title': 'Manual entry · HospitalLake', 'manual.heading': 'Manual entry',
    'manual.lead': 'Use synthetic patient codes. Each action is saved at once; the map and journeys update after the pipeline processes the event.',
    'manual.intake': 'Admit a patient', 'manual.code': 'Demo patient code', 'manual.codePlaceholder': 'e.g. DEMO-22',
    'manual.codeTitle': 'Capital letters, digits or hyphens', 'manual.age': 'Age (optional)',
    'manual.condition': 'Condition group (optional)', 'manual.notRecorded': 'Not recorded', 'manual.ward': 'Admitting department',
    'manual.admit': 'Admit', 'manual.selectedTitle': 'Selected stay',
    'manual.pickHint': 'Pick a stay below or admit a patient to start.', 'manual.destination': 'Receiving department',
    'manual.transfer': 'Transfer', 'manual.discharge': 'Discharge', 'manual.showEvents': 'View journey',
    'manual.locate': 'Show on map', 'manual.loadingList': 'Loading the list', 'manual.casesTitle': 'Manual stays',
    'manual.thPatient': 'Patient', 'manual.thDepartment': 'Department', 'manual.thBed': 'Bed', 'manual.thStatus': 'Status',
    'manual.thUpdated': 'Updated', 'manual.thAction': 'Action',
    'manual.casesNote': 'Shows stays in progress and the 20 most recent discharges.',
    'manual.inpatient': 'Inpatient', 'manual.discharged': 'Discharged', 'manual.selected': 'Selected', 'manual.select': 'Select',
    'manual.none': 'No manual stays yet', 'manual.saving': 'Saving', 'manual.done.admit': 'Admitted',
    'manual.done.transfer': 'Transferred', 'manual.done.discharge': 'Discharged',
    'manual.savedNoList': 'Action saved. The list could not be reloaded.',
    'manual.confirmDischarge': 'Discharge {id} and release the bed?', 'manual.ready': 'Ready for manual entry',
    'manual.noBeds': 'The current configuration has no inpatient beds',
  },
  vi: {
    'site.tagline': 'Nhóm 22 · bệnh viện mô phỏng',
    'nav.label': 'Điều hướng', 'nav.overview': 'Tổng quan', 'nav.dashboard': 'Dashboard', 'nav.map': 'Bản đồ',
    'nav.patients': 'Người bệnh', 'nav.manual': 'Nhập tay', 'nav.reports': 'Báo cáo',
    'lang.switch': 'English', 'lang.switchLabel': 'Switch to English',
    'common.close': 'Đóng', 'common.view': 'Xem', 'common.nationalId': 'CCCD (giả lập) {id}', 'common.previous': 'Trước', 'common.next': 'Sau',
    'common.clear': 'Xóa bộ lọc', 'common.refresh': 'Làm mới', 'common.fetchFailed': 'Không lấy được dữ liệu',
    'journey.title': 'Hành trình lượt khám', 'journey.track': 'Theo dõi trên Dashboard', 'journey.empty': 'Chưa có sự kiện',
    'journey.loading': 'Đang tải', 'journey.abnormal': 'Ngoài khoảng tham chiếu', 'journey.age': '{n} tuổi',
    'journey.wait': 'Chờ {n} phút',

    'index.title': 'HospitalLake — Bệnh viện mô phỏng',
    'index.description': 'Hoạt động trực tiếp của một bệnh viện Hà Nội mô phỏng, xử lý qua pipeline dữ liệu HospitalLake.',
    'index.context': 'Hồ sơ bệnh viện đa khoa lớn · giờ Hà Nội',
    'index.heading': 'Bệnh viện mô phỏng, hôm nay',
    'index.lead': 'Nhập viện, chuyển khoa và xuất viện từ pipeline HospitalLake. Mọi người bệnh đều là dữ liệu tổng hợp.',
    'index.connecting': 'Đang kết nối', 'index.readingStatus': 'Đang đọc trạng thái mô phỏng', 'index.start': 'Bắt đầu mô phỏng',
    'index.notice.loading': 'Đang lấy dữ liệu', 'index.metrics': 'Chỉ số bệnh viện',
    'index.current': 'Đang nằm viện', 'index.currentHint': 'Người bệnh hiện tại',
    'index.admissions': 'Nhập viện hôm nay', 'index.hanoiTime': 'Giờ Việt Nam',
    'index.discharges': 'Xuất viện hôm nay', 'index.dischargesHint': 'Đã kết thúc lượt điều trị',
    'index.icu': 'Đang ở ICU', 'index.icuReading': 'Đang đọc sức chứa', 'index.icuBeds': 'Trên {n} giường ICU',
    'index.icuNone': 'Chưa nhận sự kiện',
    'index.arrivals': 'Lượt đến khám hôm nay', 'index.outpatients': 'Hoàn tất ngoại trú',
    'index.howTitle': 'Các lượt khám được mô phỏng như thế nào',
    'index.how1': 'Mô hình hiệu chỉnh theo số liệu công bố hằng năm của một bệnh viện đa khoa công lập lớn ở Hà Nội (gần 1,94 triệu lượt khám và hơn 263.000 lượt điều trị nội trú). Mô phỏng dùng trung bình 5.315 lượt/ngày, với thời điểm đến ngẫu nhiên theo giờ.',
    'index.how2': 'Sơ đồ, phòng, giường, kíp trực và mã người bệnh do nhóm thiết kế.',
    'index.howLink': 'Xem phòng đang có người bệnh',
    'index.byDepartment': 'Người bệnh theo khoa', 'index.now': 'Hiện tại',
    'index.labs': 'Xét nghiệm hôm nay', 'index.synthetic': 'Dữ liệu tổng hợp',
    'index.labResults': 'Kết quả xét nghiệm', 'index.labAbnormal': 'Ngoài khoảng tham chiếu',
    'index.labNote': 'Kết quả được sinh để kiểm thử xử lý dữ liệu, không dùng để chẩn đoán.',
    'index.trackContext': 'Theo dõi hành trình', 'index.findVisit': 'Tra cứu lượt khám',
    'index.searchLabel': 'Mã người bệnh / lượt khám', 'index.searchPlaceholder': 'Nhập toàn bộ hoặc một phần mã',
    'index.status': 'Trạng thái', 'index.allStatuses': 'Tất cả trạng thái', 'index.department': 'Khoa điều trị',
    'index.allDepartments': 'Tất cả khoa', 'index.outpatientArea': 'Khu khám bệnh', 'index.lab': 'Xét nghiệm',
    'index.labAll': 'Tất cả lượt khám', 'index.labDone': 'Đã có kết quả', 'index.labNone': 'Chưa có kết quả',
    'index.labAbnormalOpt': 'Có kết quả ngoài khoảng', 'index.labNormal': 'Tất cả trong khoảng',
    'index.from': 'Cập nhật từ ngày', 'index.to': 'Đến ngày',
    'index.thPatient': 'Người bệnh', 'index.thDepartment': 'Khoa', 'index.thStatus': 'Trạng thái',
    'index.thUpdated': 'Cập nhật gần nhất', 'index.thJourney': 'Hành trình',
    'index.loadingVisits': 'Đang tải lượt khám', 'index.searching': 'Đang tìm',
    'index.noVisits': 'Không có lượt khám phù hợp.', 'index.loadFailed': 'Không tải được kết quả',
    'index.page': 'Trang {page} · {n} lượt khám', 'index.dateOrder': 'Ngày kết thúc phải từ ngày bắt đầu trở đi',
    'index.findRoom': 'Tìm phòng',
    'index.flowTitle': 'Nhập và xuất viện theo ngày', 'index.flowRange': '14 ngày gần nhất có dữ liệu',
    'index.admit': 'Nhập viện', 'index.discharge': 'Xuất viện',
    'index.weekTitle': 'So sánh hai tuần', 'index.weekNote': 'Không tính ngày đang dở',
    'index.thLastWeek': 'Tuần trước', 'index.thThisWeek': 'Tuần này', 'index.thChange': 'Thay đổi',
    'index.weekFoot': 'Báo cáo lịch sử được tính theo đợt, có thể cập nhật sau số liệu trực tiếp.',
    'index.footer': 'HospitalLake · dữ liệu bệnh nhân tổng hợp', 'index.neverUpdated': 'Chưa có lần cập nhật thành công',
    'index.updatedAt': 'Dữ liệu lúc {time}', 'index.patientsCount': '{n} người', 'index.loading': 'Đang tải',
    'index.simOn': 'Mô phỏng đã bật', 'index.simPilot': 'Đang chạy thử', 'index.simPaused': 'Mô phỏng đang tạm dừng',
    'index.simAverage': 'Trung bình {n} lượt/ngày', 'index.simSent': 'đã gửi {n} sự kiện',
    'index.simWeekend': 'Kịch bản cuối tuần đông', 'index.simPilotVisits': '{n} lượt thử hôm nay',
    'index.pause': 'Tạm dừng mô phỏng', 'index.enable': 'Bật mô phỏng',
    'index.noInpatients': 'Hiện chưa có người bệnh đang nằm viện', 'index.noHistory': 'Lịch sử sẽ xuất hiện khi có lượt nhập viện',
    'index.weekNotReady': 'Báo cáo lịch sử chưa sẵn sàng', 'index.weekShort': 'Chưa đủ dữ liệu lịch sử trong hai tuần',
    'index.sourcesDown': 'Một số nguồn chưa sẵn sàng. Số liệu cũ (nếu có) vẫn giữ mốc thời gian lần lấy thành công.',
    'index.sourcesOk': 'Dữ liệu tổng hợp được lưu và xử lý qua pipeline thật. Trang tự cập nhật mỗi 20 giây.',
    'state.discharged': 'Đã xuất viện', 'state.inpatient': 'Đang nằm viện', 'state.completed': 'Đã khám xong',
    'state.consulting': 'Đang khám', 'state.waiting': 'Chờ khám',

    'dash.title': 'Dashboard · HospitalLake', 'dash.heading': 'Dashboard vận hành',
    'dash.sub': 'Dữ liệu mô phỏng · Giờ Hà Nội · Tự cập nhật mỗi 30 giây',
    'dash.arrivals': 'Lượt đến hôm nay', 'dash.admissions': 'Nhập viện hôm nay', 'dash.discharges': 'Xuất viện hôm nay',
    'dash.current': 'Đang nằm viện', 'dash.activity': 'Hoạt động trong ngày', 'dash.readingDay': 'Đang đọc các sự kiện trong ngày',
    'dash.hourTitle': 'Lượt đến và nhập viện theo giờ',
    'dash.hourHint': 'Giờ Hà Nội. Chọn một cột để xem số lượt trong giờ đó.', 'dash.arrive': 'Đến khám', 'dash.admit': 'Nhập viện',
    'dash.hourDetail': '{from}h–{to}h · {arrivals} lượt đến · {admissions} lượt nhập viện',
    'dash.hourCell': '{hour}h · {arrivals} lượt đến · {admissions} lượt nhập viện',
    'dash.waitTitle': 'Thời gian chờ đến khi vào khám',
    'dash.waitHint': 'Tính từ lúc đến viện đến khi bắt đầu khám, cho các lượt bắt đầu khám hôm nay.',
    'dash.ageTitle': 'Tuổi người đến khám', 'dash.ageHint': 'Mỗi lần đăng ký tính một lượt.',
    'dash.conditionTitle': 'Nhóm bệnh khi đăng ký',
    'dash.conditionHint': 'Số lượt và tỷ lệ trên toàn bộ lượt đăng ký hôm nay.', 'dash.moreConditions': 'Xem các nhóm còn lại',
    'dash.flowTitle': 'Nhập viện và xuất viện', 'dash.range': 'Khoảng xem', 'dash.days': '{n} ngày',
    'dash.discharge': 'Xuất viện', 'dash.loadingChart': 'Đang tải biểu đồ', 'dash.noDay': 'Chưa ghi nhận dữ liệu',
    'dash.pathTitle': 'Đường đi của dữ liệu', 'dash.autoSim': 'Mô phỏng tự động', 'dash.kafkaAck': 'Kafka đã xác nhận',
    'dash.lastSend': 'Lần gửi mới nhất', 'dash.batchEvents': 'Sự kiện trong lô Spark gần nhất',
    'dash.p95': 'Độ trễ P95 của lô', 'dash.chUpdate': 'Bản cập nhật ClickHouse',
    'dash.pathShow': 'Xem sơ đồ xử lý', 'dash.path1': 'Bệnh nhân giả lập hoặc thao tác nhập tay',
    'dash.path2': 'Kafka nhận sự kiện → Spark kiểm tra dữ liệu', 'dash.history': 'Kho lịch sử',
    'dash.historyFlow': 'Iceberg trên MinIO → Trino', 'dash.historyUse': 'Biểu đồ và hành trình',
    'dash.live': 'Số liệu hiện tại', 'dash.liveFlow': 'ClickHouse', 'dash.liveUse': 'Số người nằm viện và độ trễ',
    'dash.trackTitle': 'Theo dõi một lượt khám', 'dash.visitCode': 'Mã lượt khám', 'dash.follow': 'Theo dõi',
    'dash.trackHint': 'Nhập mã hoặc chọn một lượt gần đây. Lựa chọn được lưu trên trình duyệt này.',
    'dash.untrack': 'Bỏ theo dõi', 'dash.recent': 'Lượt vừa cập nhật', 'dash.loading': 'Đang tải',
    'dash.on': 'Đang bật', 'dash.paused': 'Đang tạm dừng', 'dash.visitsShare': '{n} lượt · {pct}%',
    'dash.eventsCount': '{n} sự kiện', 'dash.seconds': '{n} giây',
    'dash.age.child': 'Dưới 18 tuổi', 'dash.age.adult': '18–59 tuổi', 'dash.age.senior': 'Từ 60 tuổi',
    'dash.unknown': 'Chưa ghi nhận', 'dash.wait.short': 'Dưới 15 phút', 'dash.wait.medium': '15 đến dưới 30 phút',
    'dash.wait.long': '30 đến dưới 60 phút', 'dash.wait.hour_plus': 'Từ 60 phút',
    'dash.noRegistrations': 'Chưa ghi nhận lượt đăng ký.', 'dash.noConsultations': 'Chưa ghi nhận lượt bắt đầu khám.',
    'dash.chartsStale': 'Chưa cập nhật được. ', 'dash.chartsFailed': 'Chưa tải được số liệu biểu đồ',
    'dash.chartsAsOf': 'Sự kiện đã xử lý đến lần truy vấn {time}.',
    'dash.chartsShared': ' Các biểu đồ dùng chung bản số liệu tối đa 90 giây.',
    'dash.dayOf': 'Số liệu ngày {date} · Truy vấn {time}', 'dash.statusAt': 'Đọc trạng thái bộ gửi lúc {time}',
    'dash.recentAsOf': 'Gần nhất theo thời điểm sự kiện · {time}', 'dash.noVisits': 'Chưa có lượt khám',
    'dash.readFailed': 'Chưa tải được dữ liệu.', 'dash.lastOk': ' Lần đọc thành công gần nhất {time}',
    'dash.readingJourney': 'Đang đọc hành trình', 'dash.enterCode': 'Nhập mã hoặc chọn một lượt gần đây.',
    'dash.newestFirst': 'Sự kiện mới nhất ở trên · Đọc lúc {time}',
    'dash.noEventsYet': 'Chưa thấy sự kiện cho mã này. Hệ thống sẽ kiểm tra lại sau 30 giây.',
    'dash.journeyFailed': 'Chưa cập nhật được hành trình. Hệ thống sẽ thử lại.', 'dash.todayUntil': 'Ngày hiện tại tính đến lần đọc {time}',
    'dash.followVisit': 'Theo dõi {id}',

    'map.title': 'Bản đồ phòng · HospitalLake', 'map.context': 'Bệnh viện mô phỏng · Hà Nội', 'map.heading': 'Bản đồ phòng',
    'map.lead': 'Mặt bằng giả lập. Chọn phòng để xem người đang khám hoặc nằm điều trị.',
    'map.reading': 'Đang đọc dữ liệu', 'map.searchSection': 'Tra cứu trên bản đồ', 'map.searchLabel': 'Tìm trên bản đồ',
    'map.searchPlaceholder': 'Phòng, khoa, mã bệnh nhân, giường, bác sĩ', 'map.wingLabel': 'Khu nhà',
    'map.allWings': 'Tất cả khu', 'map.occupancy': 'Tình trạng phòng', 'map.allRooms': 'Tất cả phòng',
    'map.occupied': 'Có người', 'map.empty': 'Phòng trống', 'map.available': 'Còn chỗ', 'map.full': 'Đã đầy',
    'map.wings': 'Khu nhà', 'map.plan': 'Sơ đồ', 'map.floor': 'Tầng', 'map.floorLabel': 'Chọn tầng',
    'map.legendEmpty': 'Trống', 'map.legendBusy': 'Có người', 'map.roomDetails': 'Chi tiết phòng',
    'map.pickRoom': 'Chọn một phòng trên sơ đồ.', 'map.matches': '{from}–{to} / {n} phòng phù hợp',
    'map.noMatches': 'Không tìm thấy phòng phù hợp.', 'map.floorN': 'Tầng {n}', 'map.people': '{n} người',
    'map.wingSummary': '{rooms} phòng hoặc khu vực · {people} người', 'map.floorOption': '{floor} · {people} người',
    'map.hall': 'Hành lang · tầng {n}', 'map.unmapped': 'Chưa có mã phòng trên bản đồ', 'map.roomEmpty': 'Phòng đang trống.',
    'map.bedUsed': '{bed} · Có người', 'map.bedFree': '{bed} · Trống', 'map.visit': 'Lượt {id}', 'map.bed': 'Giường {id}',
    'map.doctor': 'Bác sĩ {name}', 'map.viewJourney': 'Xem hành trình',
    'map.updated': 'Cập nhật {time} · Tự làm mới mỗi 20 giây', 'map.stale': 'Chưa lấy được dữ liệu mới. ',
    'map.showingLast': 'Đang hiển thị lần cập nhật trước.',

    'manual.title': 'Nhập tay · HospitalLake', 'manual.heading': 'Nhập tay',
    'manual.lead': 'Dùng mã bệnh nhân giả lập. Mỗi thao tác được lưu ngay. Bản đồ và hành trình cập nhật sau khi hệ thống xử lý sự kiện.',
    'manual.intake': 'Tiếp nhận nội trú', 'manual.code': 'Mã bệnh nhân demo', 'manual.codePlaceholder': 'VD: DEMO-22',
    'manual.codeTitle': 'Dùng chữ in hoa, số hoặc dấu gạch ngang', 'manual.age': 'Tuổi (tùy chọn)',
    'manual.condition': 'Nhóm bệnh (tùy chọn)', 'manual.notRecorded': 'Chưa ghi nhận', 'manual.ward': 'Khoa nhập viện',
    'manual.admit': 'Nhập viện', 'manual.selectedTitle': 'Lượt điều trị đang chọn',
    'manual.pickHint': 'Chọn một lượt bên dưới hoặc nhập viện để bắt đầu.', 'manual.destination': 'Khoa tiếp nhận',
    'manual.transfer': 'Chuyển khoa', 'manual.discharge': 'Xuất viện', 'manual.showEvents': 'Xem hành trình',
    'manual.locate': 'Xem trên bản đồ', 'manual.loadingList': 'Đang tải danh sách', 'manual.casesTitle': 'Các lượt nhập tay',
    'manual.thPatient': 'Bệnh nhân', 'manual.thDepartment': 'Khoa', 'manual.thBed': 'Giường', 'manual.thStatus': 'Trạng thái',
    'manual.thUpdated': 'Cập nhật', 'manual.thAction': 'Thao tác',
    'manual.casesNote': 'Hiển thị các lượt đang điều trị và 20 lượt xuất viện gần nhất.',
    'manual.inpatient': 'Đang nội trú', 'manual.discharged': 'Đã xuất viện', 'manual.selected': 'Đang chọn', 'manual.select': 'Chọn',
    'manual.none': 'Chưa có lượt nhập tay', 'manual.saving': 'Đang ghi nhận', 'manual.done.admit': 'Đã nhập viện',
    'manual.done.transfer': 'Đã chuyển khoa', 'manual.done.discharge': 'Đã xuất viện',
    'manual.savedNoList': 'Đã lưu thao tác. Danh sách chưa tải lại được.',
    'manual.confirmDischarge': 'Xuất viện và trả giường cho {id}?', 'manual.ready': 'Sẵn sàng nhập tay',
    'manual.noBeds': 'Cấu hình hiện tại chưa có giường nội trú',
  },
};

// Department and event codes come from the pipeline as stable enums.
const DEPARTMENTS = {
  en: {ICU: 'Intensive care', CARDIOLOGY: 'Cardiology', INTERNAL_MEDICINE: 'Internal medicine', SURGERY: 'Surgery',
       EMERGENCY: 'Emergency'},
  vi: {ICU: 'Hồi sức tích cực', CARDIOLOGY: 'Tim mạch', INTERNAL_MEDICINE: 'Nội tổng hợp', SURGERY: 'Ngoại khoa',
       EMERGENCY: 'Cấp cứu'},
};
const EVENTS = {
  en: {CONSULTATION_STARTED: 'Consultation started', OUTPATIENT_COMPLETED: 'Outpatient visit completed',
       PATIENT_REGISTERED: 'Registered', ADMISSION: 'Admitted', BED_ASSIGNED: 'Bed assigned', TRANSFER: 'Transferred',
       LAB_RESULT: 'Lab result', VITAL_MEASUREMENT: 'Vital signs', BED_RELEASED: 'Bed released', DISCHARGE: 'Discharged'},
  vi: {CONSULTATION_STARTED: 'Vào phòng khám', OUTPATIENT_COMPLETED: 'Hoàn tất ngoại trú', PATIENT_REGISTERED: 'Đăng ký',
       ADMISSION: 'Nhập viện', BED_ASSIGNED: 'Nhận giường', TRANSFER: 'Chuyển khoa', LAB_RESULT: 'Kết quả xét nghiệm',
       VITAL_MEASUREMENT: 'Đo chỉ số', BED_RELEASED: 'Trả giường', DISCHARGE: 'Xuất viện'},
};

// Vietnamese vocabulary the simulator writes into events and room data
// (generators/stream_generator/provincial.py, hanoi_mix.py, dashboard/hospital/room_map.py).
const TERMS_EN = {
  'Hồi sức tích cực': 'Intensive care', 'Nội trú cấp cứu': 'Emergency inpatient', 'Tim mạch': 'Cardiology',
  'Ngoại khoa': 'Surgery', 'Nội tổng hợp': 'Internal medicine', 'Cấp cứu': 'Emergency',
  'Khám ngoại trú': 'Outpatient clinics', 'Khám cấp cứu': 'Emergency consultation', 'Phòng cấp cứu': 'Emergency room',
  'Chưa xác định phòng': 'Room not identified', 'Khám bệnh': 'Consultation',
  'Đang khám': 'In consultation', 'Đã nhập viện': 'Admitted', 'Chưa ghi nhận': 'Not recorded',
  'Mạn tính': 'Chronic care', 'Khám sức khỏe': 'Health check', 'Nội': 'Internal medicine', 'Ngoại': 'Surgery',
  'Răng hàm mặt': 'Dental and maxillofacial', 'Tai mũi họng': 'Ear, nose and throat', 'Mắt': 'Ophthalmology',
  'Y học cổ truyền': 'Traditional medicine', 'Da liễu': 'Dermatology', 'Truyền nhiễm': 'Infectious disease',
  'Sản': 'Obstetrics', 'Tiêm khớp': 'Joint injection', 'Nội tiết – đái tháo đường': 'Endocrinology and diabetes',
  'Nội tim mạch': 'Cardiology', 'Hô hấp': 'Respiratory', 'Thần kinh': 'Neurology', 'Nội tiết': 'Endocrinology',
  'Tiêu hóa': 'Gastroenterology', 'Thận – tiết niệu': 'Nephrology and urology', 'Cơ xương khớp': 'Musculoskeletal',
  'Huyết học': 'Haematology', 'Chấn thương': 'Injury', 'Phản vệ': 'Anaphylaxis', 'Ung bướu': 'Oncology', 'Khác': 'Other',
  'Viêm dạ dày và tá tràng': 'Gastritis and duodenitis', 'Bệnh gan khác': 'Other liver disease', 'Bệnh trĩ': 'Haemorrhoids',
  'Trào ngược dạ dày – thực quản': 'Gastro-oesophageal reflux', 'Tăng huyết áp nguyên phát': 'Essential hypertension',
  'Rối loạn chuyển hóa lipid': 'Lipid metabolism disorder', 'Đái tháo đường týp 2': 'Type 2 diabetes',
  'Thoái hóa cột sống': 'Spondylosis', 'Thoái hóa khớp gối': 'Knee osteoarthritis',
};
const TERM_PATTERNS_EN = [[/^Buồng (\d+)$/, 'Room $1'], [/^Phòng (.+)$/, 'Room $1']];

// Error messages returned by dashboard/hospital/server.py, manual_visits.py and worker.mjs.
const SERVER_EN = {
  'Khoa đã hết giường có thể cấp ngay. Hãy chọn khoa khác.': 'The department has no bed free right now. Choose another department.',
  'Yêu cầu phải là một đối tượng JSON.': 'The request must be a JSON object.',
  'Thao tác hoặc trường nhập không hợp lệ.': 'Invalid action or field.', 'Mã yêu cầu không hợp lệ.': 'Invalid request ID.',
  'Cấu hình bệnh viện hiện tại chưa có sơ đồ giường.': 'The current hospital configuration has no bed plan.',
  'Chọn một khoa có giường nội trú.': 'Choose a department with inpatient beds.',
  'Tuổi giả lập phải là số nguyên từ 0 đến 110.': 'The synthetic age must be a whole number from 0 to 110.',
  'Nhóm bệnh không hợp lệ.': 'Invalid condition group.',
  'Mã demo gồm 1–24 chữ in hoa, chữ số hoặc dấu gạch ngang.': 'The demo code has 1–24 capital letters, digits or hyphens.',
  'Mã lượt hoặc phiên bản không hợp lệ.': 'Invalid visit ID or revision.',
  'Mã yêu cầu này đã dùng cho một thao tác khác.': 'This request ID was already used for another action.',
  'Mã bệnh nhân đang có một lượt nội trú.': 'This patient code already has an inpatient stay.',
  'Lượt điều trị đã thay đổi. Hãy kiểm tra trạng thái mới nhất.': 'The stay has changed. Check its latest status.',
  'Khoa tiếp nhận phải khác khoa hiện tại.': 'The receiving department must differ from the current one.',
  'Gửi sự kiện chưa thành công; dữ liệu chờ vẫn được giữ để thử lại.': 'Sending events failed; pending data is kept and will be retried.',
  'Mã tìm kiếm dài tối đa 120 ký tự.': 'Search codes are at most 120 characters.', 'Trạng thái không hợp lệ.': 'Invalid status.',
  'Khoa không hợp lệ.': 'Invalid department.', 'Bộ lọc xét nghiệm không hợp lệ.': 'Invalid lab filter.',
  'Ngày không hợp lệ.': 'Invalid date.', 'Ngày phải có dạng YYYY-MM-DD.': 'Dates must look like YYYY-MM-DD.',
  'Ngày kết thúc phải từ ngày bắt đầu trở đi.': 'The end date must not be before the start date.',
  'Trang không hợp lệ.': 'Invalid page.', 'Mốc tra cứu không hợp lệ.': 'Invalid snapshot time.',
  'Mã lượt khám không hợp lệ.': 'Invalid visit ID.', 'Khóa quản lý không đúng.': 'Wrong admin key.',
  'Nguồn dữ liệu đang chưa sẵn sàng. Vui lòng thử lại.': 'The data source is not ready. Try again.',
  'Yêu cầu không hợp lệ.': 'Invalid request.', 'Cần trường enabled.': 'The enabled field is required.',
  'Máy chủ chưa xác nhận. Hãy thử lại cùng thao tác.': 'The server did not confirm. Retry the same action.',
  'Máy chủ dữ liệu chưa phản hồi. Vui lòng thử lại.': 'The data server did not respond. Try again.',
  'Kết nối máy chủ chưa được cấu hình.': 'The server connection is not configured.',
};

function t(key, vars) {
  // English singular forms live under '<key>.one' and apply when n is exactly 1.
  const singular = vars && (vars.n === 1 || vars.n === '1') && STRINGS[LANG][key + '.one'];
  const text = singular || STRINGS[LANG][key] || STRINGS.en[key] || key;
  return vars ? text.replace(/\{(\w+)\}/g, (_, name) => (name in vars ? String(vars[name]) : '{' + name + '}')) : text;
}
function term(value) {
  if (LANG === 'vi' || value == null) return value;
  const text = String(value);
  if (Object.prototype.hasOwnProperty.call(TERMS_EN, text)) return TERMS_EN[text];
  for (const [pattern, replacement] of TERM_PATTERNS_EN) if (pattern.test(text)) return text.replace(pattern, replacement);
  return text;
}
function serverText(message) {
  if (LANG === 'vi' || !message) return message;
  return Object.prototype.hasOwnProperty.call(SERVER_EN, message) ? SERVER_EN[message] : message;
}
const departmentName = code => DEPARTMENTS[LANG][code] || term(code);
const eventName = code => EVENTS[LANG][code] || code;

function applyStatic(root = document) {
  document.documentElement.lang = LANG;
  for (const node of root.querySelectorAll('[data-i18n]')) node.textContent = t(node.dataset.i18n);
  for (const node of root.querySelectorAll('[data-i18n-placeholder]')) node.placeholder = t(node.dataset.i18nPlaceholder);
  for (const node of root.querySelectorAll('[data-i18n-aria-label]')) node.setAttribute('aria-label', t(node.dataset.i18nAriaLabel));
  for (const node of root.querySelectorAll('[data-i18n-title]')) node.title = t(node.dataset.i18nTitle);
  const title = document.querySelector('meta[name="i18n-title"]');
  if (title) document.title = t(title.content);
  const description = document.querySelector('meta[name="description"][data-i18n-content]');
  if (description) description.content = t(description.dataset.i18nContent);
  const toggle = document.getElementById('lang-toggle');
  if (toggle) {
    toggle.textContent = t('lang.switch');
    toggle.setAttribute('aria-label', t('lang.switchLabel'));
    toggle.lang = LANG === 'vi' ? 'en' : 'vi';
    toggle.onclick = () => {
      try { localStorage.setItem(LANG_KEY, LANG === 'vi' ? 'en' : 'vi'); } catch {}
      location.reload();
    };
  }
}
applyStatic();

"""What counts as broken. Pure functions over one snapshot of the cluster (see cluster.py)."""
from __future__ import annotations

from dataclasses import dataclass

STREAM_APP = "hospital-stream"
BACKFILL_APP = "hospital-mongo-backfill"
NIGHTLY = "nightly-recompute"
# Waiting events and no finished batch for this long: the stream hangs. The first
# batch after a restart took eight minutes on GKE, so it gets the same time.
STUCK_SECONDS = 600
SERVICE_HOLD = 180


@dataclass(frozen=True)
class Problem:
    key: str
    level: str  # down | warn
    title: str
    impact: str
    data: str
    advice: str
    action: str | None = None  # restart_app | restart_deployment | rerun_cronjob
    target: str | None = None
    button: str = "🔄 Khởi động lại"
    confirm: str = ""
    hold: int = SERVICE_HOLD  # seconds it must last before it is reported


NAMES = {
    "stream": "Số liệu realtime", "web": "Trang web", "hospital-api": "API của trang web",
    "trino": "Trino (truy vấn lịch sử)", "grafana": "Grafana", "prometheus": "Prometheus (số đo hệ thống)",
    "kafka": "Kafka (hàng đợi sự kiện)", "minio": "MinIO (kho dữ liệu)", "mongodb": "MongoDB (hồ sơ người bệnh)",
    "clickhouse": "ClickHouse (số liệu đang diễn ra)", "iceberg-rest": "Danh mục bảng Iceberg",
    NIGHTLY: "Tính lại hằng đêm", "live-daily-gold": "Cập nhật lịch sử mỗi giờ",
    "iceberg-maintenance": "Dọn dẹp kho dữ liệu", "mongo-gap": "MongoDB thiếu sự kiện",
    "cluster": "Không đọc được trạng thái cụm GKE",
}

# name: (impact when broken, data)
DEPLOYMENTS = {
    "web": ("Không mở được trang web.", "Không ảnh hưởng."),
    "hospital-api": ("Trang web không có số, và không có sự kiện mới vì bộ giả lập chạy ở đây.",
                     "Không mất. Bộ giả lập chạy tiếp từ chỗ đã lưu."),
    "trino": ("Các biểu đồ lịch sử không tải được.", "Không ảnh hưởng."),
    "grafana": ("Không mở được dashboard Grafana.", "Không ảnh hưởng."),
    "prometheus": ("Không có số đo hệ thống, bot không biết stream có bị kẹt hay không.",
                   "Chỉ thiếu số đo trong lúc dừng."),
}

# name: (fewest ready servers that still serve, impact when broken, data)
STORES = {
    "kafka": (2, "Sự kiện mới không vào được hệ thống.", "Sự kiện đã nhận vẫn nằm trên đĩa."),
    "minio": (3, "Stream, job và biểu đồ lịch sử đều dừng.", "Vẫn nằm trên đĩa."),
    "mongodb": (1, "Không xem được hồ sơ người bệnh và phòng.",
                "Bản gốc vẫn ở Iceberg. Sau khi chạy lại có thể phải nạp bù."),
    "clickhouse": (1, "Trang \"Đang diễn ra\" không có số.", "Vẫn nằm trên đĩa."),
    "iceberg-rest": (1, "Stream, job và biểu đồ lịch sử đều dừng.", "Vẫn nằm trên đĩa."),
}

# name: (impact when broken, advice)
CRONJOBS = {
    "live-daily-gold": ("Biểu đồ lịch sử cũ hơn một giờ.", "Hệ thống tự chạy lại vào giờ tới."),
    "iceberg-maintenance": ("Chưa thấy ngay. Để lâu thì truy vấn chậm dần.", "Hệ thống tự chạy lại sau tối đa 6 giờ."),
}

UNREADABLE = Problem("cluster", "down", NAMES["cluster"], "Bot tạm thời không biết phần nào đang hỏng.",
                     "Không rõ.", "Mở trang web để kiểm tra. Bot tiếp tục thử mỗi 30 giây.", hold=300)


def _stream(snapshot, now):
    app = next((a for a in snapshot["apps"] if a["name"] == STREAM_APP), None)
    text = dict(key="stream", level="down", title="Số liệu realtime đã dừng",
                impact="Trang \"Đang diễn ra\" đứng số.", data="Chưa mất, sự kiện còn trong Kafka.")
    restart = dict(action="restart_app", target=STREAM_APP,
                   confirm="Số sẽ đứng khoảng 3–10 phút, rồi chạy tiếp từ chỗ đã lưu.")
    if app is None:
        return Problem(**text, advice="Stream chưa được cài trên cụm. Chạy make gke-stream.")
    if app["state"] != "RUNNING":
        return Problem(**text, **restart, advice=f"Trạng thái: {app['state'] or 'đang tạo'}. "
                                                 "Chờ vài phút, nếu vẫn dừng thì khởi động lại.")
    metrics = snapshot["stream"]
    if metrics and metrics["lag"] > 0:
        waited = now - max(metrics["last_completed"] or 0, app["started"] or 0)
        if waited > STUCK_SECONDS:
            text["title"] = "Số liệu realtime bị kẹt"
            return Problem(**text, **restart, hold=0,
                           advice=f"{int(metrics['lag'])} sự kiện đang chờ, không có lô nào xong trong "
                                  f"{int(waited // 60)} phút. Nên khởi động lại.")
    return None


def _last_finished(runs):
    return max((r for r in runs if r["finished"]), key=lambda r: r["finished"], default=None)


def _services(snapshot):
    for name, (impact, data) in DEPLOYMENTS.items():
        state = snapshot["deployments"].get(name)
        if state is None:
            yield Problem(name, "down", f"{NAMES[name]} không còn trên cụm", impact, data, "Cần cài lại từ repo.")
        elif state["want"] > 0 and state["ready"] == 0:
            yield Problem(name, "down", f"{NAMES[name]} đã dừng", impact, data,
                          "Chờ vài phút, nếu vẫn dừng thì khởi động lại.", "restart_deployment", name,
                          confirm="Phần này sẽ dừng thêm khoảng 1–3 phút.")


def _stores(snapshot):
    for name, (enough, impact, data) in STORES.items():
        state = snapshot["stores"].get(name) or dict(ready=0, want=enough)
        if state["ready"] >= state["want"]:
            continue
        down = state["ready"] < enough
        yield Problem(name, "down" if down else "warn",
                      f"{NAMES[name]} " + ("đã dừng" if down else f"thiếu {state['want'] - state['ready']} máy"),
                      impact if down else "Vẫn chạy, nhưng thêm một máy hỏng nữa có thể dừng.", data,
                      "Phần này giữ dữ liệu nên bot không khởi động lại. Nếu quá 10 phút, cần người vào kiểm tra.")


def _jobs(snapshot):
    nightly = _last_finished([a for a in snapshot["apps"]
                              if a["schedule"] == NIGHTLY and a["state"] in ("COMPLETED", "FAILED")])
    if nightly and nightly["state"] == "FAILED":
        yield Problem(NIGHTLY, "warn", "Job tính lại hằng đêm bị lỗi", "Số lịch sử và mô hình dự đoán vẫn là bản cũ.",
                      "Không mất, dữ liệu gốc còn nguyên.", "Chạy lại, hoặc chờ lần chạy 08:17 sáng hôm sau.",
                      "restart_app", nightly["name"], "▶️ Chạy lại",
                      "Job chạy khoảng 1 giờ, trong lúc đó web có thể chậm hơn.", 0)
    for name, (impact, advice) in CRONJOBS.items():
        last = _last_finished([j for j in snapshot["jobs"] if j["cron"] == name])
        if last and last["failed"]:
            yield Problem(name, "warn", f"Job \"{NAMES[name]}\" bị lỗi", impact, "Không mất.", advice,
                          "rerun_cronjob", name, "▶️ Chạy lại", "Job chạy nền, web vẫn dùng được.", 0)


def _mongo_gap(snapshot):
    failed_at = snapshot["mongo_failed_at"]
    if not failed_at:
        return None
    if any(a["name"] == BACKFILL_APP and a["state"] == "COMPLETED" and (a["started"] or 0) > failed_at
           for a in snapshot["apps"]):
        return None
    return Problem("mongo-gap", "warn", NAMES["mongo-gap"], "Hồ sơ của một số người bệnh thiếu vài sự kiện mới.",
                   "Không mất, bản gốc còn trong Iceberg.", "Bấm nạp bù khi MongoDB đã chạy ổn định.",
                   "restart_app", BACKFILL_APP, "📥 Nạp bù",
                   "Chép các sự kiện còn thiếu từ Iceberg, khoảng 7 phút. Không tạo bản ghi trùng.", 0)


def evaluate(snapshot, now):
    """Problems by key, worst first."""
    found = [_stream(snapshot, now), *_services(snapshot), *_stores(snapshot), *_jobs(snapshot), _mongo_gap(snapshot)]
    return {p.key: p for p in sorted((p for p in found if p), key=lambda p: p.level != "down")}

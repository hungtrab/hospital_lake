"""The Telegram ops bot: what it reports, when, and who may press a button."""
import copy
from pathlib import Path

import pytest
import yaml

from ops.telegram_bot import bot as bot_module
from ops.telegram_bot.bot import Bot
from ops.telegram_bot.checks import CRONJOBS, DEPLOYMENTS, evaluate
from ops.telegram_bot.cluster import RERUN_OF, Cluster, application, job, mongo_failures
from ops.telegram_bot.incidents import Incidents

ROOT = Path(__file__).resolve().parents[2]
NOW = 1_797_000_000.0


def healthy():
    return dict(
        deployments={name: dict(ready=1, want=1) for name in ("web", "hospital-api", "trino", "grafana", "prometheus")},
        stores={name: dict(ready=n, want=n) for name, n in
                dict(kafka=3, minio=4, mongodb=1, clickhouse=1, **{"iceberg-rest": 1}).items()},
        apps=[dict(name="claims-stream", schedule=None, state="RUNNING", started=NOW-9000, finished=None)],
        jobs=[dict(cron="iceberg-maintenance", started=NOW-600, finished=NOW-500, failed=False)], suspended=[],
        stream=dict(lag=0, last_completed=NOW-20),
        mongo_failed_at=None,
    )


def test_healthy_system_has_no_problem():
    assert evaluate(healthy(), NOW) == {}


@pytest.mark.parametrize("state", ["FAILED", "PENDING_RERUN", "SUBMITTED", ""])
def test_stream_that_is_not_running_can_be_restarted(state):
    s = healthy()
    s["apps"][0]["state"] = state
    problem = evaluate(s, NOW)["stream"]
    assert problem.level == "down" and problem.action == "restart_app"


def test_stream_without_application_has_no_button():
    s = healthy()
    s["apps"] = []
    assert evaluate(s, NOW)["stream"].action is None


def test_stream_that_stops_finishing_batches_with_waiting_events():
    s = healthy()
    s["stream"] = dict(lag=12, last_completed=NOW-601)
    assert evaluate(s, NOW)["stream"].action == "restart_app"


def test_quiet_hospital_is_not_a_broken_stream():
    s = healthy()
    s["stream"] = dict(lag=0, last_completed=NOW-5000)
    assert evaluate(s, NOW) == {}


def test_stream_gets_time_for_its_first_batch_after_a_restart():
    s = healthy()
    s["apps"][0]["started"] = NOW-120
    s["stream"] = dict(lag=500, last_completed=NOW-5000)
    assert evaluate(s, NOW) == {}


def test_service_down_and_service_switched_off_on_purpose():
    s = healthy()
    s["deployments"]["trino"] = dict(ready=0, want=1)
    s["deployments"]["grafana"] = dict(ready=0, want=0)
    problems = evaluate(s, NOW)
    assert list(problems) == ["trino"] and problems["trino"].action == "restart_deployment"


def test_data_stores_never_get_a_button():
    for name in ("kafka", "minio", "mongodb", "clickhouse", "iceberg-rest"):
        s = healthy()
        s["stores"][name]["ready"] = 0
        problem = evaluate(s, NOW)[name]
        assert (problem.level, problem.action) == ("down", None), name


def test_one_missing_kafka_or_minio_server_is_a_warning():
    s = healthy()
    s["stores"]["kafka"]["ready"] = 2
    s["stores"]["minio"]["ready"] = 3
    assert {k: p.level for k, p in evaluate(s, NOW).items()} == {"kafka": "warn", "minio": "warn"}


def test_failed_job_is_reported_until_a_later_run_succeeds():
    s = healthy()
    s["jobs"] = [dict(cron="iceberg-maintenance", started=NOW-9000, finished=NOW-6000, failed=True)]
    assert evaluate(s, NOW)["iceberg-maintenance"].action == "rerun_cronjob"
    s["jobs"].append(dict(cron="iceberg-maintenance", started=NOW-100, finished=None, failed=False))
    assert "iceberg-maintenance" in evaluate(s, NOW)
    s["jobs"][-1]["finished"] = NOW
    assert evaluate(s, NOW) == {}


def test_failed_nightly_run_names_the_application_to_run_again():
    s = healthy()
    s["apps"].append(dict(name="claims-fold-daily-1", schedule="claims-fold-daily", state="COMPLETED",
                          started=NOW-90000, finished=NOW-86000))
    s["apps"].append(dict(name="claims-fold-daily-2", schedule="claims-fold-daily", state="FAILED",
                          started=NOW-5000, finished=NOW-1000))
    problem = evaluate(s, NOW)["claims-fold-daily"]
    assert (problem.action, problem.target) == ("restart_app", "claims-fold-daily-2")


def test_job_switched_off_on_purpose_is_not_reported():
    s = healthy()
    s["jobs"] = [dict(cron="iceberg-maintenance", started=NOW-9000, finished=NOW-6000, failed=True)]
    s["suspended"] = ["iceberg-maintenance"]
    assert evaluate(s, NOW) == {}


def test_mongo_gap_is_shown_for_a_day_without_a_button():
    s = healthy()
    s["mongo_failed_at"] = NOW-1000
    problem = evaluate(s, NOW)["mongo-gap"]
    assert (problem.level, problem.action) == ("warn", None)
    assert evaluate(s, NOW+86400) == {}


def test_bot_watches_the_jobs_that_are_installed():
    from scripts import k8s
    from ops.telegram_bot import checks
    assert checks.STREAM_APP == k8s.claims_objects("stream", "x")[-1]["metadata"]["name"]
    assert checks.FOLD == k8s.claims_schedule("x")["metadata"]["name"]
    source = (ROOT / "spark/claims/stream.py").read_text(encoding="utf-8")
    assert f'queryName("{checks.STREAM_QUERY}")' in source
    rules = next(d for d in yaml.safe_load_all((ROOT / "infra/k8s/gke/ops-bot.yaml").read_text(encoding="utf-8"))
                 if d["kind"] == "Role")["rules"]
    assert next(r for r in rules if r["resources"] == ["pods/log"])["resourceNames"] == [f"{checks.STREAM_APP}-driver"]


# --- incidents: one message when it breaks, one when it works again ---

def broken(name="trino"):
    s = healthy()
    s["deployments"][name]["ready"] = 0
    return evaluate(s, NOW)


def test_short_outage_is_silent():
    incidents = Incidents()
    assert incidents.step(broken(), NOW) == []
    assert incidents.step(broken(), NOW+100) == []
    assert incidents.step({}, NOW+130) == []
    assert incidents.step({}, NOW+300) == []


def test_one_message_when_broken_and_one_when_recovered():
    incidents = Incidents()
    incidents.step(broken(), NOW)
    assert [e.kind for e in incidents.step(broken(), NOW+180)] == ["open"]
    assert incidents.step(broken(), NOW+900) == []
    assert incidents.step({}, NOW+930) == []          # could be a short flicker
    closed = incidents.step({}, NOW+1000)
    assert [(e.kind, e.seconds) for e in closed] == [("close", 930)]
    assert incidents.step({}, NOW+1100) == []


def test_mute_holds_back_the_message_and_expires():
    incidents = Incidents()
    incidents.mute("trino", NOW+3600)
    incidents.step(broken(), NOW)
    assert incidents.step(broken(), NOW+600) == []
    assert [e.kind for e in incidents.step(broken(), NOW+3601)] == ["open"]


def test_state_survives_a_restart_of_the_bot():
    incidents = Incidents()
    incidents.step(broken(), NOW)
    incidents.step(broken(), NOW+180)
    again = Incidents(copy.deepcopy(incidents.state))
    assert again.step(broken(), NOW+240) == []
    again.step({}, NOW+300)
    assert [e.kind for e in again.step({}, NOW+400)] == ["close"]


# --- the bot: permissions, confirmation, cooldown ---

class FakeTelegram:
    def __init__(self):
        self.calls = []

    def __call__(self, method, **body):
        self.calls.append((method, body))
        return dict(message_id=len(self.calls))

    def texts(self):
        return [b.get("text", "") for _, b in self.calls]


class FakeCluster:
    def __init__(self, snapshot):
        self.snapshot_value, self.actions, self.saved = snapshot, [], None

    def snapshot(self, _state, _now):
        if isinstance(self.snapshot_value, Exception):
            raise self.snapshot_value
        return self.snapshot_value

    def run(self, action, target):
        self.actions.append((action, target))

    def load(self):
        return {}

    def save(self, state):
        self.saved = copy.deepcopy(state)


def make_bot(ready=0):
    s = healthy()
    s["deployments"]["trino"]["ready"] = ready
    telegram, cluster = FakeTelegram(), FakeCluster(s)
    return Bot(telegram, cluster, allowed={7}), telegram, cluster


def press(data, user=7):
    return dict(callback_query=dict(id="1", data=data, message=dict(message_id=5, chat=dict(id=user)),
                                    **{"from": dict(id=user, first_name="A")}))


def test_alert_offers_restart_and_mute():
    bot, telegram, _ = make_bot()
    bot.tick(NOW)
    bot.tick(NOW+200)
    method, body = telegram.calls[-1]
    assert method == "sendMessage" and body["chat_id"] == 7 and "Trino" in body["text"]
    buttons = [b["callback_data"] for row in body["reply_markup"]["inline_keyboard"] for b in row]
    assert buttons == ["ask:trino", "mute:trino"]


def test_restart_needs_a_confirmation():
    bot, telegram, cluster = make_bot()
    bot.tick(NOW)
    bot.handle(press("ask:trino"), NOW+10)
    assert cluster.actions == []
    confirm = telegram.calls[-1][1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
    bot.handle(press(confirm), NOW+20)
    assert cluster.actions == [("restart_deployment", "trino")]


def test_old_confirmation_and_second_restart_are_refused():
    bot, _, cluster = make_bot()
    bot.tick(NOW)
    bot.handle(press(f"do:trino:{int(NOW)}"), NOW+121)
    assert cluster.actions == []
    bot.handle(press(f"do:trino:{int(NOW+130)}"), NOW+131)
    bot.handle(press(f"do:trino:{int(NOW+200)}"), NOW+201)
    assert len(cluster.actions) == 1
    bot.handle(press(f"do:trino:{int(NOW+800)}"), NOW+801)
    assert len(cluster.actions) == 2


def test_part_that_works_again_is_not_restarted():
    bot, _, cluster = make_bot()
    bot.tick(NOW)
    cluster.snapshot_value = healthy()
    bot.handle(press(f"do:trino:{int(NOW)}"), NOW+5)
    assert cluster.actions == []


def test_unknown_user_can_do_nothing_and_learns_only_their_id():
    bot, telegram, cluster = make_bot()
    bot.tick(NOW)
    bot.handle(press(f"do:trino:{int(NOW)}", user=99), NOW+5)
    bot.handle(dict(message=dict(chat=dict(id=99), text="/status", **{"from": dict(id=99)})), NOW+5)
    assert cluster.actions == []
    assert "99" in telegram.texts()[-1] and "Trino" not in telegram.texts()[-1]


def test_group_chat_is_ignored():
    bot, telegram, _ = make_bot()
    bot.handle(dict(message=dict(chat=dict(id=-100), text="/status", **{"from": dict(id=7)})), NOW)
    assert telegram.calls == []


def test_status_lists_the_broken_part_with_its_button():
    bot, telegram, _ = make_bot()
    bot.handle(dict(message=dict(chat=dict(id=7), text="/status", **{"from": dict(id=7)})), NOW)
    body = telegram.calls[-1][1]
    assert "🔴" in body["text"] and "Trino" in body["text"]
    assert "ask:trino" in str(body["reply_markup"])


def test_unreadable_cluster_is_reported_and_closes_nothing():
    bot, telegram, cluster = make_bot()
    bot.tick(NOW)
    bot.tick(NOW+200)
    cluster.snapshot_value = OSError("refused")
    sent = len(telegram.calls)
    bot.tick(NOW+230)
    bot.tick(NOW+400)
    assert len(telegram.calls) == sent
    bot.tick(NOW+531)
    assert len(telegram.calls) == sent+1 and "🟢" not in telegram.texts()[-1]


def test_failed_action_is_shown_and_can_be_tried_again():
    bot, telegram, cluster = make_bot()
    bot.tick(NOW)

    def refuse(*_):
        raise OSError("HTTP 403")
    cluster.run = refuse
    bot.handle(press(f"do:trino:{int(NOW)}"), NOW+5)
    assert "403" in telegram.texts()[-1]
    assert bot.incidents.cooldown("trino", NOW+6) == 0


def test_token_never_reaches_the_log(caplog, monkeypatch):
    def fail(*_a, **_k):
        raise OSError("https://api.telegram.org/botSECRET/x refused")
    monkeypatch.setattr(bot_module.urllib.request, "urlopen", fail)
    with pytest.raises(bot_module.TelegramError) as error:
        bot_module.telegram_api("SECRET")("getMe")
    assert "SECRET" not in str(error.value) and error.value.__cause__ is None


# --- reading Kubernetes objects ---

def test_kubernetes_objects_become_the_snapshot():
    app = application(dict(
        metadata=dict(name="claims-fold-daily-9", ownerReferences=[dict(kind="ScheduledSparkApplication", name="claims-fold-daily")]),
        status=dict(applicationState=dict(state="FAILED"), lastSubmissionAttemptTime="2026-12-12T01:17:00Z",
                    terminationTime=None)))
    assert (app["schedule"], app["state"], app["finished"]) == ("claims-fold-daily", "FAILED", None)
    failed = dict(type="Failed", status="True", lastTransitionTime="2026-12-12T07:22:00Z")
    scheduled = job(dict(metadata=dict(creationTimestamp="2026-12-12T06:37:00Z",
                                       ownerReferences=[dict(kind="CronJob", name="iceberg-maintenance")]),
                         status=dict(conditions=[failed])))
    assert scheduled["cron"] == "iceberg-maintenance" and scheduled["failed"]
    assert scheduled["finished"] - scheduled["started"] == 45 * 60
    by_bot = job(dict(metadata=dict(creationTimestamp="2026-12-12T06:37:00Z", labels={RERUN_OF: "iceberg-maintenance"}), status={}))
    assert by_bot["cron"] == "iceberg-maintenance" and by_bot["finished"] is None


def test_mongo_failures_are_read_from_the_log_with_their_time():
    log = ("2026-12-12T09:43:35.123456789Z ERROR:__main__:job=realtime batch_id=7388 mongo_write=failed; events stay\n"
           "2026-12-12T09:43:36Z INFO:__main__:job=realtime batch_id=7388 rows=4\n")
    assert mongo_failures(log) == [pytest.approx(1797068615.123456)]


def test_only_listed_repairs_reach_kubernetes():
    cluster = Cluster.__new__(Cluster)
    cluster.namespace, cluster.call = "hospital-lake", lambda *a, **k: pytest.fail("must not call Kubernetes")
    for action, target in [("restart_deployment", "mongodb"), ("restart_app", "hospital-batch"),
                           ("rerun_cronjob", "minio-bootstrap"), ("delete", "web")]:
        with pytest.raises(ValueError):
            cluster.run(action, target)


# --- the installed rights match what the bot offers ---

def test_kubernetes_rights_cover_exactly_the_offered_repairs():
    text = (ROOT / "infra/k8s/gke/ops-bot.yaml").read_text(encoding="utf-8")
    documents = list(yaml.safe_load_all(text))
    rules = next(d for d in documents if d["kind"] == "Role")["rules"]
    patched = next(r for r in rules if r["resources"] == ["deployments"])
    assert set(patched["resourceNames"]) == set(DEPLOYMENTS)
    assert not any("secrets" in r["resources"] or "delete" in r["verbs"] for r in rules)
    bound = {d["spec"]["paramRef"]["name"] for d in documents
             if d["kind"] == "ValidatingAdmissionPolicyBinding" and "paramRef" in d["spec"]}
    assert bound == set(CRONJOBS)


def test_install_needs_both_settings(tmp_path):
    from scripts import k8s
    secret = tmp_path / "telegram.env"
    secret.write_text("TELEGRAM_BOT_TOKEN=abc\n", encoding="utf-8")
    with pytest.raises(ValueError, match="TELEGRAM_ALLOWED_USER_IDS") as error:
        k8s.ops_bot(secret)
    assert "abc" not in str(error.value)


def test_alert_that_reached_nobody_is_sent_again():
    bot, telegram, _ = make_bot()
    down = bot_module.TelegramError("sendMessage: HTTP 400 chat not found")

    def unreachable(method, **body):
        raise down
    bot.telegram = unreachable
    bot.tick(NOW)
    bot.tick(NOW+200)
    bot.telegram = telegram
    bot.tick(NOW+230)
    bot.tick(NOW+260)
    assert [m for m, _ in telegram.calls] == ["sendMessage"] and "Trino" in telegram.texts()[0]

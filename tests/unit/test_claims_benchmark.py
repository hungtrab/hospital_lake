"""The measurements of the stay pipeline: a steady load with known answers, and copies that never touch the real tables."""
import datetime as dt
import json

import pytest

from generators.stay_replay import load
from scripts import claims_benchmark as bench
from spark.claims import batch, stream

ROWS = [("ADMISSION", f"RDSP2604-{i}", json.dumps(dict(stay_id=f"RDSP2604-{i}", DIAG_PRINC="J18", CNES="1",
                                                       IDADE="40", COD_IDADE="4"))) for i in range(40)]
ROWS += [("DISCHARGE", f"RDSP2603-{i}", json.dumps(dict(stay_id=f"RDSP2603-{i}", DT_INTER="20260320"))) for i in range(40)]


def test_the_load_repeats_itself_and_knows_the_answer_of_every_broken_event():
    def take():
        source = load.messages(lambda day: ROWS if day.day < 8 else [], dt.date(2026, 4, 1), fault_every=10)
        return list(source)
    first = take()
    assert first == take()
    faults = [m for m in first if m[2]]
    assert {m[3] for m in faults} == set(load.FAULTS)
    assert sum(m[3] in (None, "LATE") for m in first) == 80 * 7            # every real event once, the held ones too


def test_a_rate_is_kept_and_a_delay_is_made_up_for():
    assert load.due(elapsed=10.0, rate=100, sent=900, limit=180_000) == 100
    assert load.due(elapsed=10.0, rate=100, sent=1000, limit=180_000) == 0
    assert load.due(elapsed=1801.0, rate=100, sent=179_990, limit=180_000) == 10


def test_every_object_of_a_run_is_a_copy():
    objects = bench.stream_objects("b1", spark_image="r/spark:x", api_image="r/api:x", rate=100, seconds=60)
    topic, app, job = objects
    assert topic["metadata"]["name"] != "hospital.stays" and topic["spec"]["replicas"] == 3
    env = {e["name"]: e["value"] for e in app["spec"]["driver"]["env"]}
    assert (env["CLAIMS_SUFFIX"], env["CLAIMS_TOPIC"]) == ("_b1", topic["metadata"]["name"])
    assert env["CLAIMS_CHECKPOINT_LOCATION"].endswith("/stream_b1")
    assert app["metadata"]["name"] != "claims-stream"
    for role in ("driver", "executor"):
        assert app["spec"][role]["labels"]["app"] != "claims-stream"        # not the live metrics service
    assert topic["metadata"]["name"] in json.dumps(job)

    run = bench.batch_object("b1", spark_image="r/spark:x", executors=4, files=None)
    arguments = run["spec"]["arguments"]
    assert arguments[arguments.index("--suffix") + 1] == "_b1"
    assert "/_bench/b1/" in arguments[arguments.index("--replay") + 1]
    assert run["spec"]["executor"]["instances"] == 4 and run["metadata"]["name"] != "claims-batch"
    assert run["spec"]["sparkConf"]["spark.scheduler.minRegisteredResourcesRatio"] == "1.0"


def test_a_later_step_continues_where_the_last_one_stopped():
    job = bench.load_job("b1", api_image="r/api:x", rate=50, seconds=60, skip=1200)
    command = job["spec"]["template"]["spec"]["containers"][0]["command"]
    assert command[command.index("--skip") + 1] == "1200" and command[command.index("--rate") + 1] == "50"


def test_cleaning_runs_with_the_account_that_wrote():
    container = bench.wipe_job("b1", api_image="r/api:x")["spec"]["template"]["spec"]["containers"][0]
    assert dict(secretRef=dict(name="hospital-secrets")) in container["envFrom"] and container["command"][-1] == "b1"


def test_batches_are_read_from_the_log_of_the_stream():
    log = "x INFO job=claims_stream batch_id=4 received=900 accepted=890 late=0 duplicates=1 invalid=9 newest=2026-04-02 " \
          "plan_seconds=1.0 judge_seconds=2.0 store_seconds=3.0 duration_seconds=6.5\nnoise"
    assert bench.batches(log) == [dict(batch_id=4.0, received=900.0, plan_seconds=1.0, judge_seconds=2.0,
                                       store_seconds=3.0, duration_seconds=6.5)]


@pytest.mark.parametrize("run", ["", "B1", "b1;x", "b_1", "check"])
def test_a_run_name_must_be_a_safe_ending(run):
    with pytest.raises(ValueError):
        bench.checked(run)


def test_cleaning_names_only_copies():
    real = {*batch.TABLES.values(), stream.BRONZE, stream.SILVER, stream.QUARANTINE}
    copies = bench.tables("b1")
    assert len(copies) == len(real) and not real & set(copies) and all(t.endswith("_b1") for t in copies)


def test_a_copy_of_the_stream_writes_beside_the_real_tables(monkeypatch):
    import importlib
    monkeypatch.setenv("CLAIMS_SUFFIX", "_b1")
    try:
        copy = importlib.reload(stream)
        assert (copy.BRONZE, copy.EVENTS) == ("iceberg.bronze.stay_events_raw_b1", "stay_events_b1")
        monkeypatch.setenv("CLAIMS_SUFFIX", "; DROP")
        with pytest.raises(ValueError):
            importlib.reload(stream)
    finally:
        monkeypatch.delenv("CLAIMS_SUFFIX")
        assert importlib.reload(stream).EVENTS == "stay_events"


def test_the_batch_refuses_a_copy_that_would_replace_the_replayed_events():
    with pytest.raises(SystemExit):
        batch.main(["--suffix", "_b1"])


def node(**roles):
    return dict(broker=False, minio=False, executor=False, pods=[]) | roles


def test_the_machine_to_lose_holds_only_parts_that_have_a_twin():
    good = node(broker=True, minio=True, executor=True, pods=["hospital-combined-1", "minio-1", "web-a"])
    nodes = dict(a=good, b=node(broker=True, minio=True, executor=True, pods=["mongodb-0"]),
                 c=node(broker=True, minio=True, executor=True, pods=["claims-stream-driver"]),
                 d=node(broker=True, minio=True, pods=["web-b"]))
    assert bench.victim(nodes) == "a"
    with pytest.raises(RuntimeError):
        bench.victim({k: v for k, v in nodes.items() if k != "a"})


def test_verdict_names_what_is_wrong():
    ends = {0: 10, 1: 5}
    good = dict(kafka=ends, bronze={0: (10, 10, 0, 9), 1: (5, 5, 0, 4)}, clickhouse={0: (10, 10, 0, 9), 1: (5, 5, 0, 4)},
                outcomes=dict(ACCEPTED=11, LATE=1, DUPLICATE=1, REJECTED=2), silver=(12, 12), quarantine=2,
                faults=3, wrong_faults=[], unacknowledged=0)
    assert bench.problems(good) == []
    assert bench.problems(good | dict(bronze={0: (9, 9, 0, 9), 1: (5, 5, 0, 4)}))
    assert bench.problems(good | dict(silver=(12, 11))) and bench.problems(good | dict(quarantine=1))
    assert bench.problems(good | dict(wrong_faults=[1])) and bench.problems(good | dict(unacknowledged=1))

"""Measure the stay pipeline on GKE (docs/stays.md), always on copies beside the real tables.

    stream   a steady load of real stays with broken events; --restart-at kills the stream driver on the way,
             --lose-node-at deletes a machine with a Kafka broker, a MinIO drive and a Spark executor
    steps    the same stream at one rate after the other, to see where it stops keeping up
    batch    the whole history with several executor counts
    clean    remove everything a run created

    HOSPITAL_K8S_TARGET=gke python -m scripts.claims_benchmark stream --run b1 --spark-image <ref> --api-image <ref>

A run has a short name; its topic, tables, collection and checkpoint end with that name. Nothing here reads or writes
the topic or the tables of the website. Results go to results/gke/claims-benchmark/<run>.json.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
import urllib.parse
from pathlib import Path

import yaml

from scripts.k8s_tools import BIN, ROOT

CLAIMS = ROOT / "infra/k8s/claims"
OUTPUT = ROOT / "results/gke/claims-benchmark"
NAMESPACE = "hospital-lake"
STREAM, BATCH, LOAD, CLEAN = "claims-stream-bench", "claims-batch-bench", "stay-load", "stay-load-clean"
LAKE = "s3a://warehouse/claims"
# Parts with one copy: the machine that holds one of them is not deleted.
SINGLE = ("clickhouse-", "iceberg-", "trino-", "mongodb-", "hospital-api-", "grafana-", "prometheus-", "stay-load")
STREAM_TABLES = ("iceberg.bronze.stay_events_raw", "iceberg.silver.stay_events", "iceberg.silver.stay_events_rejected")
BATCH_TABLES = ("iceberg.bronze.claims_raw", "iceberg.silver.stays", "iceberg.silver.stays_rejected",
                "iceberg.gold.stays_daily", "iceberg.gold.stays_monthly", "iceberg.gold.stays_by_diagnosis",
                "iceberg.gold.stays_by_procedure", "iceberg.gold.stays_by_hospital", "iceberg.gold.claims_quality",
                "iceberg.gold.code_names")


def checked(run: str) -> str:
    if not re.fullmatch(r"b[a-z0-9]{1,11}", run):
        raise ValueError("a run is named b and up to 11 letters or digits, e.g. b1")
    return run


def tables(run: str) -> list[str]:
    return [f"{name}_{checked(run)}" for name in STREAM_TABLES + BATCH_TABLES]


def topic(run: str) -> str:
    return f"hospital.stays.{checked(run)}"


# objects ----------------------------------------------------------------------------------------------


def _relabel(app, name):
    app["metadata"]["name"] = name
    for role in ("driver", "executor"):
        app["spec"][role]["labels"]["app"] = name
    for term in app["spec"]["executor"]["affinity"]["podAntiAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]:
        term["podAffinityTerm"]["labelSelector"]["matchLabels"]["app"] = name


def _elsewhere(node):
    return dict(nodeAffinity=dict(requiredDuringSchedulingIgnoredDuringExecution=dict(nodeSelectorTerms=[dict(
        matchExpressions=[dict(key="kubernetes.io/hostname", operator="NotIn", values=[node])])])))


def stream_objects(run, *, spark_image, api_image, rate, seconds, lose=None):
    """The topic, the copy of the stream and the load. lose: the machine that will be deleted; the driver and the
    load stay off it."""
    described, *_, app = yaml.safe_load_all((CLAIMS / "stream.yaml").read_text(encoding="utf-8"))
    described["metadata"]["name"] = topic(run)
    described["spec"]["replicas"] = 3
    _relabel(app, STREAM)
    app["spec"]["image"] = spark_image
    values = dict(CLAIMS_SUFFIX="_" + run, CLAIMS_TOPIC=topic(run),
                  CLAIMS_CHECKPOINT_LOCATION=f"{LAKE}/_bench/{run}/stream_{run}")
    driver = app["spec"]["driver"]
    driver["env"] = [e for e in driver["env"] if e["name"] not in values] + [
        dict(name=k, value=v) for k, v in values.items()]
    job = load_job(run, api_image=api_image, rate=rate, seconds=seconds)
    if lose:
        job["spec"]["template"]["spec"]["affinity"] = driver["affinity"] = _elsewhere(lose)
    return described, app, job


def _job(name, image, command):
    """One pod with the settings and the writer accounts of the stream."""
    pod = dict(restartPolicy="Never", containers=[dict(
        name="run", image=image, command=command,
        envFrom=[dict(configMapRef=dict(name="hospital-config")), dict(secretRef=dict(name="hospital-secrets"))],
        resources=dict(requests=dict(cpu="200m", memory="256Mi"), limits=dict(memory="768Mi")))])
    return dict(apiVersion="batch/v1", kind="Job", metadata=dict(name=name, namespace=NAMESPACE),
                spec=dict(backoffLimit=0, template=dict(metadata=dict(labels=dict(app=name)), spec=pod)))


def load_job(run, *, api_image, rate, seconds, skip=0):
    return _job(LOAD, api_image, ["python", "-m", "generators.stay_replay.load", "--topic", topic(run), "--rate", str(rate),
                                  "--seconds", str(seconds), "--skip", str(skip)])


def wipe_job(run, *, api_image):
    return _job(CLEAN, api_image, ["python", "-c", WIPE, checked(run)])


def batch_object(run, *, spark_image, executors, files):
    app = list(yaml.safe_load_all((CLAIMS / "batch.yaml").read_text(encoding="utf-8")))[-1]
    _relabel(app, BATCH)
    app["spec"].update(image=spark_image, arguments=["--suffix", "_" + checked(run), "--replay",
                                                     f"{LAKE}/_bench/{run}/events"] + (["--files", files] if files else []))
    app["spec"]["executor"]["instances"] = executors
    # The clock of the job starts when every executor is there, also when a machine has to be added first.
    app["spec"]["sparkConf"].update({"spark.scheduler.minRegisteredResourcesRatio": "1.0",
                                     "spark.scheduler.maxRegisteredResourcesWaitingTime": "900s"})
    return app


# checks -----------------------------------------------------------------------------------------------


def victim(nodes: dict) -> str:
    """The machine to delete: a broker, a drive and an executor on it, and nothing that exists only once."""
    fit = sorted(name for name, n in nodes.items() if n["broker"] and n["minio"] and n["executor"]
                 and not any(p.startswith(SINGLE) or p.endswith("-driver") for p in n["pods"]))
    if not fit:
        raise RuntimeError("every machine holds a part without a twin: " + json.dumps({k: v["pods"] for k, v in nodes.items()}))
    return fit[0]


def batches(log: str) -> list[dict]:
    """The micro-batches in the log of the stream."""
    names = ("batch_id", "received", "plan_seconds", "judge_seconds", "store_seconds", "duration_seconds")
    return [{name: float(re.search(rf"{name}=([\d.]+)", line)[1]) for name in names}
            for line in log.splitlines() if "job=claims_stream batch_id=" in line and "duration_seconds=" in line]


def problems(r: dict) -> list[str]:
    """What is wrong with the stored result of a run; empty means every event was stored and judged once."""
    found = []
    for store in ("bronze", "clickhouse"):
        for part, end in r["kafka"].items():
            if r[store].get(part) != (end, end, 0, end - 1):
                found.append(f"{store} partition {part}: rows, distinct, first, last {r[store].get(part)}, Kafka has {end}")
    o = r["outcomes"]
    counted = o.get("ACCEPTED", 0) + o.get("LATE", 0)
    if r["silver"] != (counted, counted):
        found.append(f"Silver rows, distinct events {r['silver']}, counted {counted}")
    if r["quarantine"] != o.get("REJECTED", 0):
        found.append(f"quarantine {r['quarantine']}, rejected {o.get('REJECTED', 0)}")
    if r["wrong_faults"]:
        found.append(f"{len(r['wrong_faults'])} broken events got another answer: {r['wrong_faults'][:5]}")
    if r["unacknowledged"]:
        found.append(f"{r['unacknowledged']} events were not confirmed by Kafka")
    return found


# cluster ----------------------------------------------------------------------------------------------


NETWORK = re.compile(r"connection|forcibly closed|i/o timeout|TLS handshake|EOF|unable to connect|"
                     r"Unable to connect|context deadline|http2|reset by peer|no route", re.I)


def kubectl(*args, body=None, check=True, timeout=120, tries=6):
    """kubectl; a dropped connection between this computer and the cluster is tried again."""
    tool = os.environ.get("KUBECTL") or str(BIN / "kubectl")
    config = os.environ.get("KUBECONFIG") or str(ROOT / "results/gke/kubeconfig")
    for attempt in range(tries):
        try:
            done = subprocess.run([tool, "--kubeconfig", config, "-n", NAMESPACE, *args], input=body,
                                  capture_output=True, encoding="utf-8", errors="replace", timeout=timeout)
        except subprocess.TimeoutExpired:
            if attempt + 1 == tries:
                raise
            continue
        if not (done.returncode and NETWORK.search(done.stderr)) or attempt + 1 == tries:
            break
        time.sleep(5 * (attempt + 1))
    if check and done.returncode:
        raise RuntimeError(f"kubectl {args[0]} {args[1] if len(args) > 1 else ''}: {done.stderr.strip()[-600:]}")
    return done.stdout


def get(*args):
    return json.loads(kubectl("get", *args, "-o", "json"))


def apply(*objects):
    kubectl("apply", "-f", "-", body=yaml.safe_dump_all(objects, sort_keys=False))


def trino(sql, timeout=300):
    out = kubectl("exec", "deploy/trino", "--", "trino", "--output-format", "TSV", "--execute", sql, timeout=timeout)
    return [line.split("\t") for line in out.splitlines() if line]


def clickhouse(sql, timeout=120):
    out = kubectl("exec", "-i", "clickhouse-0", "--", "sh", "-c", 'clickhouse-client --user "$CLICKHOUSE_USER" '
                  '--password "$CLICKHOUSE_PASSWORD" --format JSONEachRow --output_format_json_quote_64bit_integers 0',
                  body=sql, timeout=timeout)
    return [json.loads(line) for line in out.splitlines() if line]


def prometheus(query):
    raw = kubectl("get", f"--raw=/api/v1/namespaces/{NAMESPACE}/services/prometheus:9090/proxy/api/v1/query?"
                  + urllib.parse.urlencode(dict(query=query)))
    return {r["metric"].get("pod", ""): float(r["value"][1]) for r in json.loads(raw)["data"]["result"]}


def ready(pod):
    return (not pod["metadata"].get("deletionTimestamp")
            and any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", [])))


def layout(pods):
    nodes = {}
    for pod in pods:
        if pod["status"].get("phase") != "Running" or not pod["spec"].get("nodeName"):
            continue
        labels = pod["metadata"].get("labels", {})
        n = nodes.setdefault(pod["spec"]["nodeName"], dict(broker=False, minio=False, executor=False, pods=[]))
        n["pods"].append(pod["metadata"]["name"])
        n["broker"] |= labels.get("strimzi.io/broker-role") == "true"
        n["minio"] |= labels.get("app") == "minio"
        n["executor"] |= labels.get("spark-role") == "executor"
    return nodes


def parts(lost=None):
    """What runs now, for the timeline."""
    pods = get("pods")["items"]
    count = lambda test: sum(ready(p) for p in pods if test(p["metadata"].get("labels", {})))
    nodes = {n["metadata"]["name"]: any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"]["conditions"])
             for n in get("nodes")["items"]}
    result = dict(nodes=sum(nodes.values()), brokers=count(lambda l: l.get("strimzi.io/broker-role") == "true"),
                  drives=count(lambda l: l.get("app") == "minio"),
                  executors=count(lambda l: l.get("app") == STREAM and l.get("spark-role") == "executor"),
                  live_executors=count(lambda l: l.get("app") == "claims-stream" and l.get("spark-role") == "executor"))
    return result | (dict(lost_node_ready=nodes.get(lost, False)) if lost else {})


def lag():
    raw = kubectl("get", f"--raw=/api/v1/namespaces/{NAMESPACE}/pods/{STREAM}-driver:8090/proxy/metrics")
    return sum(float(line.rsplit(" ", 1)[1]) for line in raw.splitlines() if line.startswith("hospital_kafka_lag{"))


def wait(what, test, timeout, every=5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if (value := test()):
                return value
        except (RuntimeError, subprocess.TimeoutExpired, ValueError, KeyError):
            pass
        time.sleep(every)
    raise TimeoutError(f"{what}: not after {timeout} s")


def state(name):
    return get("sparkapplication", name).get("status", {}).get("applicationState", {}).get("state")


def say(**values):
    print(json.dumps(values), flush=True)


# stream -----------------------------------------------------------------------------------------------


def stream_result(run, load):
    """Read every store once and compare it with what was sent."""
    coverage = "count(*), count(DISTINCT _kafka_offset), min(_kafka_offset), max(_kafka_offset)"
    name = f"hospital.stay_events_{run}"
    bronze = {int(p): tuple(map(int, rest)) for p, *rest in trino(
        f"SELECT _kafka_partition, {coverage} FROM {STREAM_TABLES[0]}_{run} GROUP BY 1")}
    fast = {r["kafka_partition"]: (r["n"], r["d"], r["a"], r["b"]) for r in clickhouse(
        f"SELECT kafka_partition, count() n, uniqExact(kafka_offset) d, min(kafka_offset) a, max(kafka_offset) b "
        f"FROM {name} FINAL GROUP BY 1")}
    decided = {(r["kafka_partition"], r["kafka_offset"]): r for r in clickhouse(
        f"SELECT kafka_partition, kafka_offset, outcome, reasons FROM {name} FINAL WHERE outcome != 'ACCEPTED'")}
    wrong = []
    for part, offset, expected, kind in load["faults"]:
        row = decided.get((part, offset), dict(outcome="ACCEPTED", reasons=[]))
        if expected != row["outcome"] and expected not in row["reasons"]:
            wrong.append([kind, part, offset, row["outcome"], row["reasons"]])
    silver = tuple(map(int, trino(f"SELECT count(*), count(DISTINCT event_id) FROM {STREAM_TABLES[1]}_{run}")[0]))
    return dict(kafka={int(k): v for k, v in load["ends"].items()}, bronze=bronze, clickhouse=fast, silver=silver,
                outcomes={r["outcome"]: r["n"] for r in clickhouse(
                    f"SELECT outcome, count() n FROM {name} FINAL GROUP BY 1")},
                quarantine=int(trino(f"SELECT count(*) FROM {STREAM_TABLES[2]}_{run}")[0][0]),
                faults=len(load["faults"]), wrong_faults=wrong, unacknowledged=load["sent"] - load["confirmed"])


def latency(run, start=None, end=None):
    """Seconds from the arrival in Kafka to the end of the Iceberg writes, just before ClickHouse; over every event."""
    where = " AND ".join([f"sent_at >= fromUnixTimestamp64Milli({int(start * 1000)})"] * bool(start)
                         + [f"sent_at < fromUnixTimestamp64Milli({int(end * 1000)})"] * bool(end)) or "1"
    row = clickhouse(f"WITH dateDiff('millisecond', sent_at, processed_at) / 1000 AS s SELECT count() events, "
                     f"quantilesExact(0.5, 0.95, 0.99)(s) q, max(s) top FROM hospital.stay_events_{run} FINAL WHERE {where}")[0]
    if not row["events"]:
        return None
    return dict(events=row["events"], **{k: round(v, 1) for k, v in zip(("p50", "p95", "p99"), row["q"])}, max=round(row["top"], 1))


def start_stream(run, described, app):
    if clickhouse(f"EXISTS TABLE hospital.stay_events_{run}")[0]["result"]:
        raise RuntimeError(f"run {run} was used before: clean it or pick another name")
    clickhouse(f"CREATE TABLE IF NOT EXISTS hospital.stay_events_{run} AS hospital.stay_events")
    apply(described)
    wait("topic", lambda: any(c["type"] == "Ready" and c["status"] == "True" for c in
                              get("kafkatopic", topic(run))["status"]["conditions"]), 120)
    kubectl("delete", "sparkapplication", STREAM, "--ignore-not-found", "--wait")
    kubectl("delete", "job", LOAD, "--ignore-not-found", "--wait")
    apply(app)
    wait("stream", lambda: state(STREAM) == "RUNNING" and parts()["executors"] >= 2, 900)
    wait("first query of the stream", lambda: lag() is not None, 300)


def stored(run):
    return clickhouse(f"SELECT uniqExact(kafka_partition, kafka_offset) n FROM hospital.stay_events_{run}")[0]["n"]


def measure_steps(args):
    """The same stream at one rate after the other; each step starts when the one before is stored. The first step only
    warms the stream up and is left out of the trend."""
    run, faults, sent, ends, steps = args.run, [], 0, {}, []
    described, app, _ = stream_objects(run, spark_image=args.spark_image, api_image=args.api_image, rate=1, seconds=1)
    start_stream(run, described, app)
    for number, rate in enumerate([args.rates[0], *args.rates]):
        kubectl("delete", "job", LOAD, "--ignore-not-found", "--wait")
        apply(load_job(run, api_image=args.api_image, rate=rate, seconds=args.seconds, skip=sent))
        behind = []
        while not (status := get("job", LOAD).get("status", {})).get("succeeded"):
            if status.get("failed"):
                raise RuntimeError("the load failed: " + kubectl("logs", "job/" + LOAD, "--tail", "3")[-800:])
            try:
                behind.append(lag())
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            time.sleep(5)
        load = json.loads(kubectl("logs", "job/" + LOAD, "--tail", "1"))
        sent += load["sent"]
        faults += load["faults"]
        ends = {p: max(load["ends"].get(p, 0), ends.get(p, 0)) for p in {*ends, *load["ends"]}}
        wait("the stream to store the step", lambda: stored(run) >= sum(ends.values()), 1800)
        start, stop = load["began"], load["began"] + load["sending_seconds"] + 30
        steps.append(dict(warm_up=number == 0, rate=rate, sent=load["sent"], real_rate=round(load["sent"] / load["sending_seconds"], 1),
                          latency=latency(run, start, stop), largest_lag=max(behind, default=None),
                          drained_seconds=round(clickhouse(
                              f"SELECT toUnixTimestamp64Milli(max(processed_at)) ms FROM hospital.stay_events_{run} FINAL")[0]["ms"]
                              / 1000 - start - load["sending_seconds"], 1)))
        say(**steps[-1])
    log = batches(kubectl("logs", STREAM + "-driver", "--tail", "-1"))
    edge = 0
    for step in steps:                                    # the batches that held the events of the step
        part = []
        while log and edge < step["sent"]:
            part.append(log.pop(0))
            edge += part[-1]["received"]
        edge = 0
        step["batches"] = len(part)
        for name in ("received", "plan_seconds", "judge_seconds", "store_seconds", "duration_seconds"):
            step["mean_" + name] = round(sum(p[name] for p in part) / max(1, len(part)), 1)
    checks = stream_result(run, dict(ends=ends, faults=faults, sent=sent, confirmed=sent))
    return dict(run=run, seconds=args.seconds, steps=steps, checks=checks, problems=problems(checks))


def measure_stream(args):
    run, report = args.run, dict(run=args.run, rate=args.rate, seconds=args.seconds, images=[args.spark_image, args.api_image])
    lost = victim(layout(get("pods")["items"])) if args.lose_node_at else None
    described, app, job = stream_objects(run, spark_image=args.spark_image, api_image=args.api_image, rate=args.rate,
                                         seconds=args.seconds, lose=lost)
    start_stream(run, described, app)
    apply(job)
    wait("load", lambda: "job=stay_load" in kubectl("logs", "job/" + LOAD, "--tail", "5"), 300, every=2)
    began, broken_at, samples, restored = time.time(), None, [], None
    say(step="load running", run=run, lost=lost)
    finished = None
    while True:
        elapsed = time.time() - began
        at = args.restart_at or args.lose_node_at
        if at and broken_at is None and elapsed >= at:
            broken_at = time.time()
            if args.restart_at:
                kubectl("delete", "pod", STREAM + "-driver", "--wait=false")
            else:
                report["pods_lost"] = layout(get("pods")["items"])[lost]["pods"]
                deletion = subprocess.Popen([os.environ.get("GCLOUD", "gcloud"), "compute", "instances", "delete", lost,
                                             "--zone", args.zone, "--quiet"], stdout=subprocess.DEVNULL,
                                            stderr=subprocess.DEVNULL)
            say(step="restart of the driver" if args.restart_at else "machine deleted", at=round(elapsed), node=lost)
        sample = dict(t=round(time.time() - began, 1))
        for key, read in (("parts", lambda: parts(lost)), ("lag", lag), ("stored", lambda: clickhouse(
                f"SELECT count() n FROM hospital.stay_events_{run}")[0]["n"])):
            try:
                sample[key] = read()
            except (RuntimeError, subprocess.TimeoutExpired, ValueError, KeyError) as error:
                sample.setdefault("missing", {})[key] = str(error)[-120:]
        samples.append(sample)
        say(**sample)
        now = sample.get("parts")
        if lost and broken_at and not restored and now and time.time() - broken_at > 60 and now["lost_node_ready"] \
                and now["brokers"] == 3 and now["drives"] == 4 and now["executors"] >= 2 and now["live_executors"] >= 2:
            restored = time.time()
            say(step="every part is back", seconds=round(restored - broken_at))
        if finished is None:
            status = get("job", LOAD)["status"]
            if status.get("succeeded") or status.get("failed"):
                finished = time.time()
                load = json.loads(kubectl("logs", "job/" + LOAD, "--tail", "1"))
                say(step="load ended", sent=load["sent"], confirmed=load["confirmed"], failures=load["failures"])
        elif clickhouse(f"SELECT count() n FROM hospital.stay_events_{run} FINAL")[0]["n"] >= sum(load["ends"].values()) \
                and (not lost or restored):
            break
        elif time.time() - finished > 1800:
            say(step="gave up waiting")
            break
        time.sleep(10)
    report.update(load={k: v for k, v in load.items() if k != "faults"}, samples=samples, lost_node=lost,
                  catch_up_seconds=round(time.time() - finished, 1), latency=dict(all=latency(run)))
    report["checks"] = stream_result(run, load)
    report["problems"] = problems(report["checks"])
    if broken_at:
        first = clickhouse(f"SELECT min(processed_at) t, toUnixTimestamp64Milli(min(processed_at)) ms FROM "
                           f"hospital.stay_events_{run} FINAL WHERE processed_at > fromUnixTimestamp64Milli({int(broken_at * 1000) + 5000})")[0]
        report["interrupted"] = dict(after_seconds=round(broken_at - began, 1),
                                     first_result_seconds=round(first["ms"] / 1000 - broken_at, 1),
                                     parts_back_seconds=restored and round(restored - broken_at, 1))
        report["latency"].update(before=latency(run, end=broken_at - 60), after=latency(run, start=broken_at + 600))
        if lost:
            report["interrupted"]["deletion_call"] = deletion.wait(timeout=600)
    length = int(time.time() - began)
    for key, query in (("cpu_cores", f"sum by (pod) (rate(container_cpu_usage_seconds_total{{pod=~'.*bench.*|claimsstream.*',container!=''}}[{length}s]))"),
                       ("memory_gib", f"max by (pod) (max_over_time(container_memory_working_set_bytes{{pod=~'.*bench.*|claimsstream.*',container!=''}}[{length}s])) / 1073741824")):
        try:
            report[key] = {pod: round(v, 2) for pod, v in prometheus(query).items()}
        except (RuntimeError, ValueError, KeyError) as error:
            report[key] = str(error)[-200:]
    return report


# batch ------------------------------------------------------------------------------------------------


def measure_batch(args):
    cells = []
    for number, (files, executors) in enumerate((f, e) for f in args.files for e in args.executors):
        run = checked(f"{args.run}x{number}")
        kubectl("delete", "sparkapplication", BATCH, "--ignore-not-found", "--wait")
        apply(batch_object(run, spark_image=args.spark_image, executors=executors, files=files))
        seen = [0]

        def ended():
            app = get("sparkapplication", BATCH).get("status", {})
            seen[0] = max(seen[0], sum(v == "RUNNING" for v in app.get("executorState", {}).values()))
            return app.get("applicationState", {}).get("state") in ("COMPLETED", "FAILED") and app

        app = wait("batch", ended, 5400, every=10)
        log = kubectl("logs", BATCH + "-driver", "--tail", "400")
        if app["applicationState"]["state"] != "COMPLETED":
            raise RuntimeError(f"{run} failed: " + log[-1500:])
        result = json.loads(next(l for l in reversed(log.splitlines()) if l.startswith('{"job": "claims_batch"')))
        phases = {m[1].replace(f"_{run}", ""): float(m[2]) for m in re.finditer(
            r"table=iceberg\.(\S+) output_rows=\d+ duration=([\d.]+)", log)}
        cells.append(dict(run=run, files=files or "all", executors=executors, executors_seen=seen[0],
                          rows_per_second=round(result["bronze"] / result["seconds"]), **result, tables=phases))
        say(**cells[-1])
        save(args.run, dict(cells=cells, images=[args.spark_image]))
        if not args.keep:
            clean(run, args.api_image)
    return dict(cells=cells, images=[args.spark_image], problems=[])


# clean ------------------------------------------------------------------------------------------------


WIPE = """
import os, sys
from pyarrow import fs
from generators.hospital_model import object_store
from spark.common import mongo
run = sys.argv[1]
assert run.startswith("b") and run.isalnum()
store, path = object_store(), f"warehouse/claims/_bench/{run}"
if store.get_file_info(path).type != fs.FileType.NotFound: store.delete_dir(path)
config = mongo.settings("writer")
client = mongo.connect(config)
documents = client[config["database"]][f"stay_events_{run}"]
print("documents", documents.estimated_document_count())
documents.drop()
"""


def clean(run, api_image=None):
    checked(run)
    if get("sparkapplications")["items"]:
        kubectl("delete", "sparkapplication", STREAM, BATCH, "--ignore-not-found", "--wait")
    kubectl("delete", "job", LOAD, "--ignore-not-found", "--wait")
    kubectl("delete", "kafkatopic", topic(run), "--ignore-not-found", "--wait")
    clickhouse(f"DROP TABLE IF EXISTS hospital.stay_events_{run}")
    for table in tables(run):
        trino(f"DROP TABLE IF EXISTS {table}")
    if api_image:                                         # the batch has no documents and writes its files into the tables
        kubectl("delete", "job", CLEAN, "--ignore-not-found", "--wait")
        apply(wipe_job(run, api_image=api_image))
        wait("cleaning", lambda: get("job", CLEAN).get("status", {}).get("succeeded"), 180)
        say(stores=kubectl("logs", "job/" + CLEAN).strip())
        kubectl("delete", "job", CLEAN, "--wait")
    say(step="cleaned", run=run)


def save(run, report):
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"{run}.json").write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("stream", "steps", "batch", "clean", "victim"))
    parser.add_argument("--run", default="b1")
    parser.add_argument("--spark-image")
    parser.add_argument("--api-image")
    parser.add_argument("--rate", type=float, default=100)
    parser.add_argument("--rates", type=float, nargs="+", default=[25, 50, 100, 200], help="steps: events per second")
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--restart-at", type=int, default=0)
    parser.add_argument("--lose-node-at", type=int, default=0)
    parser.add_argument("--zone", default="asia-southeast1-a")
    parser.add_argument("--executors", type=int, nargs="+", default=[2, 4])
    parser.add_argument("--files", nargs="+", default=["SP-2025-*.parquet", ""])
    parser.add_argument("--keep", action="store_true", help="batch: leave the tables for a look")
    args = parser.parse_args()
    checked(args.run)
    if args.action == "victim":
        nodes = layout(get("pods")["items"])
        return say(victim=victim(nodes), pods=nodes[victim(nodes)]["pods"])
    if args.action == "clean":
        return clean(args.run, args.api_image)
    if not (args.spark_image and args.api_image):
        parser.error("name the images: --spark-image and --api-image")
    if args.restart_at and args.lose_node_at or max(args.restart_at, args.lose_node_at) >= args.seconds:
        parser.error("one interruption, inside the load")
    report = dict(stream=measure_stream, steps=measure_steps, batch=measure_batch)[args.action](args)
    save(args.run, report)
    say(result="PASS" if not report["problems"] else "FAIL", problems=report["problems"],
        **{k: report[k] for k in ("latency", "interrupted", "catch_up_seconds") if k in report})
    return bool(report["problems"])


if __name__ == "__main__":
    raise SystemExit(main())

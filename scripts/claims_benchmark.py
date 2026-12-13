"""Measure the stay pipeline on GKE (docs/stays.md), always on copies beside the real tables.

    stream   a steady load of real stays with broken events; --restart-at kills the stream driver on the way,
             --lose-node-at deletes a machine with a Kafka broker, a MinIO drive and a Spark executor
    steps    the same stream at one rate after the other, to see where it stops keeping up
    plan     everything with 3 seeds inside the cluster: the stream steps, then the batch on 1x, 5x and 10x copies
             (launch starts it as a Job, so this computer may be switched off; fetch reads the results)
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
import urllib.request
from pathlib import Path

import yaml

from scripts.k8s_tools import BIN, ROOT

CLAIMS = ROOT / "infra/k8s/claims"
OUTPUT = Path(os.environ.get("BENCH_OUTPUT") or ROOT / "results/gke/claims-benchmark")
IN_CLUSTER = os.environ.get("BENCH_IN_CLUSTER") == "1"   # the runner Job: kubectl with its service account
RESULTS = "claims-benchmark-results"                      # ConfigMap with the result of every run
RUNNER = "claims-benchmark"
COPY = "claims-copy-bench"
IMAGE_CLAIMS = "/opt/hospital-lake/infra/k8s/claims"          # the same folder inside the Spark image
MANIFESTS = "claims-benchmark-manifests"                  # the job descriptions, which the Spark image does not hold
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


def load_job(run, *, api_image, rate, seconds, skip=0, seed=0):
    return _job(LOAD, api_image, ["python", "-m", "generators.stay_replay.load", "--topic", topic(run), "--rate", str(rate),
                                  "--seconds", str(seconds), "--skip", str(skip), "--seed", str(seed)])


def wipe_job(run, *, api_image):
    return _job(CLEAN, api_image, ["python", "-c", WIPE, checked(run)])


def batch_object(run, *, spark_image, executors, files, landing=None, replay=True):
    app = list(yaml.safe_load_all((CLAIMS / "batch.yaml").read_text(encoding="utf-8")))[-1]
    _relabel(app, BATCH)
    app["spec"].update(image=spark_image, arguments=["--suffix", "_" + checked(run), "--replay",
                                                     f"{LAKE}/_bench/{run}/events"] + (["--files", files] if files else [])
                       + (["--landing", landing] if landing else []) + ([] if replay else ["--no-replay"]))
    app["spec"]["executor"]["instances"] = executors
    # The clock of the job starts when every executor is there, also when a machine has to be added first.
    app["spec"]["sparkConf"].update({"spark.scheduler.minRegisteredResourcesRatio": "1.0",
                                     "spark.scheduler.maxRegisteredResourcesWaitingTime": "900s"})
    return app


def copy_object(run, *, spark_image, copies, seed):
    app = list(yaml.safe_load_all((CLAIMS / "batch.yaml").read_text(encoding="utf-8")))[-1]
    _relabel(app, COPY)
    app["spec"].update(image=spark_image, mainApplicationFile="local:///opt/hospital-lake/spark/claims/copies.py",
                       arguments=["--target", f"{LAKE}/_bench/{checked(run)}", "--copies", str(copies), "--seed", str(seed)])
    app["spec"]["executor"]["instances"] = 4
    return app


def runner_objects(*, spark_image, api_image, stop_new_at, kill_at, seeds=3, extra=()):
    """The Job that runs the plan inside the cluster, and the rights it needs: only in this namespace, no Secrets."""
    meta = dict(name=RUNNER, namespace=NAMESPACE)
    rules = [dict(apiGroups=[""], resources=["pods", "pods/log"], verbs=["get", "list", "watch", "delete"]),
             dict(apiGroups=["apps"], resources=["deployments"], verbs=["get"]),      # kubectl exec deploy/trino
             dict(apiGroups=[""], resources=["pods/exec"], verbs=["create", "get"]),
             dict(apiGroups=[""], resources=["pods/proxy", "services/proxy"], verbs=["get"]),
             dict(apiGroups=[""], resources=["configmaps"], verbs=["get", "create", "patch"]),
             dict(apiGroups=["batch"], resources=["jobs"], verbs=["get", "list", "watch", "create", "delete", "patch"]),
             dict(apiGroups=["sparkoperator.k8s.io"], resources=["sparkapplications"],
                  verbs=["get", "list", "watch", "create", "delete", "patch"]),
             dict(apiGroups=["kafka.strimzi.io"], resources=["kafkatopics"],
                  verbs=["get", "list", "watch", "create", "delete", "patch"])]
    subject = [dict(kind="ServiceAccount", name=RUNNER, namespace=NAMESPACE)]
    command = ["python3", "-m", "scripts.claims_benchmark", "plan", "--run", "bp", "--spark-image", spark_image,
               "--api-image", api_image, "--stop-new-at", str(stop_new_at), "--kill-at", str(kill_at),
               "--seeds", str(seeds), *extra]
    pod = dict(serviceAccountName=RUNNER, restartPolicy="Never",
               volumes=[dict(name="tools", emptyDir={}), dict(name="manifests", configMap=dict(name=MANIFESTS))],
               initContainers=[dict(name="kubectl", image="bitnami/kubectl:latest",
                                    command=["cp", "/opt/bitnami/kubectl/bin/kubectl", "/tools/kubectl"],
                                    volumeMounts=[dict(name="tools", mountPath="/tools")])],
               containers=[dict(name="plan", image=spark_image, command=command, workingDir="/opt/hospital-lake",
                                env=[dict(name=k, value=v) for k, v in (("KUBECTL", "/tools/kubectl"), ("BENCH_IN_CLUSTER", "1"),
                                                                       ("BENCH_OUTPUT", "/tmp/results"), ("PYTHONUNBUFFERED", "1"))],
                                volumeMounts=[dict(name="tools", mountPath="/tools"),
                                              dict(name="manifests", mountPath=IMAGE_CLAIMS, readOnly=True)],
                                envFrom=[dict(secretRef=dict(name="ops-bot-telegram", optional=True))],
                                resources=dict(requests=dict(cpu="100m", memory="256Mi"), limits=dict(memory="1Gi")))])
    return [dict(apiVersion="v1", kind="ServiceAccount", metadata=meta),
            dict(apiVersion="rbac.authorization.k8s.io/v1", kind="Role", metadata=meta, rules=rules),
            dict(apiVersion="rbac.authorization.k8s.io/v1", kind="RoleBinding", metadata=meta, subjects=subject,
                 roleRef=dict(apiGroup="rbac.authorization.k8s.io", kind="Role", name=RUNNER)),
            dict(apiVersion="rbac.authorization.k8s.io/v1", kind="ClusterRole", metadata=dict(name="hospital-" + RUNNER),
                 rules=[dict(apiGroups=[""], resources=["nodes"], verbs=["get", "list"])]),
            dict(apiVersion="rbac.authorization.k8s.io/v1", kind="ClusterRoleBinding", metadata=dict(name="hospital-" + RUNNER),
                 subjects=subject, roleRef=dict(apiGroup="rbac.authorization.k8s.io", kind="ClusterRole",
                                                name="hospital-" + RUNNER)),
            dict(apiVersion="batch/v1", kind="Job", metadata=meta,
                 spec=dict(backoffLimit=0, activeDeadlineSeconds=max(600, int(kill_at - time.time()) + 1200),
                           template=dict(metadata=dict(labels=dict(app=RUNNER)), spec=pod)))]


def plan_items(prefix, *, seeds, sizes):
    """The stream runs first; then one whole batch curve per seed, so a stop at the hour still leaves whole curves."""
    items = [dict(kind="stream", seed=s, run=f"{prefix}s{s}") for s in range(1, seeds + 1)]
    return items + [dict(kind="batch", seed=s, copies=c, run=f"{prefix}b{s}x{c}") for s in range(1, seeds + 1) for c in sizes]


DISK_LIMIT = 85


def disk_problem(used: dict) -> str | None:
    """used: percent full per MinIO pod. The runner starts nothing more when a drive is past the limit."""
    full = [f"{pod} is {used[pod]}% full" for pod in sorted(used) if used[pod] > DISK_LIMIT]
    return full[0] if full else None


def disks():
    used = {}
    for n in range(4):
        out = kubectl("exec", f"minio-{n}", "--", "df", "-P", "/data")
        used[f"minio-{n}"] = int(out.splitlines()[-1].split()[4].rstrip("%"))
    return used


def _telegram(text):
    token, users = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("TELEGRAM_ALLOWED_USER_IDS", "")
    for user in filter(None, (u.strip() for u in users.split(","))):
        body = urllib.parse.urlencode(dict(chat_id=user, text=text)).encode()
        urllib.request.urlopen(f"https://api.telegram.org/bot{token}/sendMessage", body, timeout=20).read()


def notify(text, post=_telegram):
    """A short message to the operators on Telegram; a failed message never stops the measurements."""
    print(json.dumps(dict(message=text), ensure_ascii=False), flush=True)
    if post is None or (post is _telegram and not os.environ.get("TELEGRAM_BOT_TOKEN")):
        return
    try:
        post(text)
    except Exception as error:                           # noqa: BLE001  the message is in the log anyway
        print(json.dumps(dict(telegram_failed=str(error)[-200:])), flush=True)


def spread(values):
    values = [float(v) for v in values if v is not None]
    if not values:
        return None
    mean = sum(values) / len(values)
    std = (sum((v - mean) ** 2 for v in values) / (len(values) - 1)) ** 0.5 if len(values) > 1 else None
    return dict(n=len(values), mean=round(mean, 1), std=std if std is None else round(std, 1), values=values)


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
            where = [] if IN_CLUSTER else ["--kubeconfig", config]
            done = subprocess.run([tool, *where, "-n", NAMESPACE, *args], input=body,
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
    return {**result, **(dict(lost_node_ready=nodes.get(lost, False)) if lost else {})}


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


def recovery(run, broken_at, bucket=20):
    """How long the stream wrote nothing, and when new events were again as fast as before the failure.

    Results come from ClickHouse alone: the longest pause between two micro-batches after the failure, and the first
    20 s slice of sent events, after the failure, whose median latency is within 1.5 times the median before it.
    """
    name = f"hospital.stay_events_{run} FINAL"
    gap = clickhouse(f"SELECT toUnixTimestamp64Milli(p) ms, dateDiff('millisecond', q, p) / 1000 d FROM ("
                     f"SELECT p, lagInFrame(p, 1, p) OVER (ORDER BY p ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) q "
                     f"FROM (SELECT DISTINCT processed_at p FROM {name})) "
                     f"WHERE p > fromUnixTimestamp64Milli({int(broken_at * 1000)}) ORDER BY d DESC LIMIT 1")[0]
    ms = int(broken_at * 1000)
    base = clickhouse(f"SELECT quantileExact(0.5)(dateDiff('millisecond', sent_at, processed_at) / 1000) m FROM {name} "
                      f"WHERE sent_at BETWEEN fromUnixTimestamp64Milli({ms - 160000}) AND fromUnixTimestamp64Milli({ms - 10000})")[0]["m"]
    slices = clickhouse(f"SELECT intDiv(dateDiff('millisecond', fromUnixTimestamp64Milli({ms}), sent_at), {bucket * 1000}) k, "
                        f"quantileExact(0.5)(dateDiff('millisecond', sent_at, processed_at) / 1000) m FROM {name} "
                        f"WHERE sent_at >= fromUnixTimestamp64Milli({ms}) GROUP BY k ORDER BY k")
    normal = next(((r["k"] + 1) * bucket for r in slices if r["m"] <= 1.5 * base), None)
    return dict(stopped_seconds=round(gap["d"], 1), resumed_after_seconds=round(gap["ms"] / 1000 - broken_at, 1),
                median_before_seconds=round(base, 1), normal_after_seconds=normal)


def latency(run, start=None, end=None):
    """Seconds from the arrival in Kafka to the end of the Iceberg writes, just before ClickHouse; over every event."""
    parts = [f"sent_at >= fromUnixTimestamp64Milli({int(start * 1000)})"] if start else []
    parts += [f"sent_at < fromUnixTimestamp64Milli({int(end * 1000)})"] if end else []
    where = " AND ".join(parts) or "1"                    # the f-strings must not run for a missing bound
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


def measure_steps(args, run=None, seed=0):
    """The same stream at one rate after the other; each step starts when the one before is stored. The first step only
    warms the stream up and is left out of the trend."""
    run, faults, sent, ends, steps = run or args.run, [], 0, {}, []
    described, app, _ = stream_objects(run, spark_image=args.spark_image, api_image=args.api_image, rate=1, seconds=1)
    start_stream(run, described, app)
    for number, rate in enumerate([args.rates[0], *args.rates]):
        kubectl("delete", "job", LOAD, "--ignore-not-found", "--wait")
        apply(load_job(run, api_image=args.api_image, rate=rate, seconds=args.seconds, skip=sent, seed=seed))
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
        wait("the stream to store the step", lambda: stored(run) >= sum(ends.values()), 900)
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
        # events per second while a batch runs: what the stream can do when it never waits for input
        step["busy_rate"] = round(sum(p["received"] for p in part) / max(0.1, sum(p["duration_seconds"] for p in part)), 1)
        step["kept_up"] = step["drained_seconds"] <= 30
    checks = stream_result(run, dict(ends=ends, faults=faults, sent=sent, confirmed=sent))
    return dict(run=run, seed=seed, seconds=args.seconds, steps=steps, checks=checks, problems=problems(checks))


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
                kubectl("delete", "pod", STREAM + "-driver", "--grace-period=0", "--force", "--wait=false")  # a crash, not a stop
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
        report["interrupted"].update(recovery(run, broken_at))
        report["latency"].update(before=latency(run, start=broken_at - 160, end=broken_at - 10),
                                 after=latency(run, start=broken_at + (report["interrupted"]["normal_after_seconds"] or 600)))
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


def finished(name, timeout):
    """Wait for a Spark job; (status, log of the driver)."""
    seen = [0]

    def ended():
        app = get("sparkapplication", name).get("status", {})
        seen[0] = max(seen[0], sum(v == "RUNNING" for v in app.get("executorState", {}).values()))
        return app.get("applicationState", {}).get("state") in ("COMPLETED", "FAILED") and app

    app = wait(name, ended, timeout, every=10)
    log = kubectl("logs", name + "-driver", "--tail", "400")
    if app["applicationState"]["state"] != "COMPLETED":
        raise RuntimeError(f"{name} failed: " + log[-1500:])
    return seen[0], log


def batch_cell(run, *, spark_image, executors, files="", landing=None, replay=True, timeout=5400):
    kubectl("delete", "sparkapplication", BATCH, "--ignore-not-found", "--wait")
    apply(batch_object(run, spark_image=spark_image, executors=executors, files=files, landing=landing, replay=replay))
    seen, log = finished(BATCH, timeout)
    result = json.loads(next(l for l in reversed(log.splitlines()) if l.startswith('{"job": "claims_batch"')))
    phases = {m[1].replace(f"_{run}", ""): float(m[2]) for m in re.finditer(
        r"table=iceberg\.(\S+) output_rows=\d+ duration=([\d.]+)", log)}
    return dict(run=run, files=files or "all", executors=executors, executors_seen=seen,
                rows_per_second=round(result["bronze"] / result["seconds"]), **result, tables=phases)


def copied(run, *, spark_image, copies, seed, timeout):
    kubectl("delete", "sparkapplication", COPY, "--ignore-not-found", "--wait")
    apply(copy_object(run, spark_image=spark_image, copies=copies, seed=seed))
    _, log = finished(COPY, timeout)
    return json.loads(next(l for l in reversed(log.splitlines()) if l.startswith('{"job": "claims_copies"')))


def measure_batch(args):
    cells = []
    for number, (files, executors) in enumerate((f, e) for f in args.files for e in args.executors):
        run = checked(f"{args.run}x{number}")
        cells.append(batch_cell(run, spark_image=args.spark_image, executors=executors, files=files))
        say(**cells[-1])
        save(args.run, dict(cells=cells, images=[args.spark_image]))
        if not args.keep:
            clean(run, args.api_image)
    return dict(cells=cells, images=[args.spark_image], problems=[])


def summary(results):
    """Mean and standard deviation over the seeds: per rate for the stream, per size for the batch."""
    stream = {}
    for r in results["stream"]:
        for step in r.get("steps", []):
            if not step["warm_up"]:
                stream.setdefault(step["rate"], []).append(step)
    limits = [max([s["rate"] for s in r["steps"] if not s["warm_up"] and s["kept_up"]], default=0)
              for r in results["stream"] if r.get("steps")]
    batch = {}
    for cell in results["batch"]:
        if "seconds" in cell:
            batch.setdefault(cell["copies"], []).append(cell)
    return dict(
        stream={str(rate): dict(p95_seconds=spread([s["latency"]["p95"] for s in steps if s["latency"]]),
                                p50_seconds=spread([s["latency"]["p50"] for s in steps if s["latency"]]),
                                busy_rate=spread([s["busy_rate"] for s in steps]),
                                drained_seconds=spread([s["drained_seconds"] for s in steps]),
                                kept_up=sum(s["kept_up"] for s in steps), runs=len(steps))
                for rate, steps in sorted(stream.items())},
        stream_highest_rate_kept_up=spread(limits),
        batch={f"{copies}x": dict(rows=cells[0]["bronze"], seconds=spread([c["seconds"] for c in cells]),
                                  rows_per_second=spread([c["rows_per_second"] for c in cells]),
                                  **{phase: spread([c["tables"].get(name) for c in cells]) for phase, name in
                                     (("bronze_seconds", "bronze.claims_raw"), ("silver_seconds", "silver.stays"))})
               for copies, cells in sorted(batch.items())},
        failed=[r for r in results["stream"] + results["batch"] if "error" in r])


def plan(args):
    """Everything, in order, until the hour to stop starting work; every run is removed again, also after an error."""
    results, prefix, stop = dict(stream=[], batch=[], skipped=[]), args.run, None
    items = plan_items(prefix, seeds=args.seeds, sizes=args.sizes)
    notify(f"Benchmark bắt đầu: {len(items)} lần chạy (stream {args.seeds}, batch {len(items) - args.seeds}). "
           f"Không chạy thêm sau {time.strftime('%H:%M', time.gmtime(args.stop_new_at + 7 * 3600))}, "
           f"dừng hẳn lúc {time.strftime('%H:%M', time.gmtime(args.kill_at + 7 * 3600))} giờ VN.")
    for item in items:
        if stop is None and time.time() > args.stop_new_at:
            stop = "hết giờ"
        if stop is None:
            try:
                stop = disk_problem(disks())
            except RuntimeError as error:
                stop = "không đọc được ổ MinIO: " + str(error)[-200:]
        if stop:
            results["skipped"].append(item["run"])
            continue
        say(step="start", **item)
        left = max(60, int(args.kill_at - time.time()))
        try:
            if item["kind"] == "stream":
                outcome = measure_steps(args, run=item["run"], seed=item["seed"])
            else:
                copy = None
                if item["copies"] > 1:
                    copy = copied(item["run"], spark_image=args.spark_image, copies=item["copies"], seed=item["seed"],
                                  timeout=left)
                    left = max(60, int(args.kill_at - time.time()))
                outcome = batch_cell(item["run"], spark_image=args.spark_image, executors=args.batch_executors,
                                     landing=copy and f"{LAKE}/_bench/{item['run']}/rd", replay=False, timeout=left)
                outcome.update(copies=item["copies"], seed=item["seed"], copy=copy)
        except Exception as error:                       # recorded; the next run still starts clean
            outcome = dict(item, error=f"{type(error).__name__}: {str(error)[-600:]}")
        say(step="done", run=item["run"], error=outcome.get("error"), problems=outcome.get("problems"))
        notify(f"{item['run']} ({item['kind']}, seed {item['seed']}"
               + (f", {item['copies']}x" if item["kind"] == "batch" else "") + "): "
               + (f"LỖI {outcome['error'][:300]}" if outcome.get("error") else
                  f"{outcome['seconds']:.0f} s, {outcome['bronze']:,} dòng" if item["kind"] == "batch" else
                  "PASS" if not outcome.get("problems") else f"SAI {outcome['problems'][:2]}"))
        results[item["kind"]].append(outcome)
        try:
            clean(item["run"], args.api_image)
        except Exception as error:
            say(step="cleaning failed", run=item["run"], error=str(error)[-400:])
        save(prefix, dict(results, summary=summary(results), finished=False))
    if stop:
        notify(f"Dừng sớm: {stop}. Bỏ qua {len(results['skipped'])} lần chạy.")
    report = dict(results, summary=summary(results), finished=True, images=[args.spark_image, args.api_image])
    done = report["summary"]
    notify("Benchmark xong. Batch (giây, trung bình ± lệch): " + ", ".join(
        f"{size}: {v['seconds']['mean']} ± {v['seconds']['std']}" for size, v in done["batch"].items())
        + f". Stream theo kịp tới: {(done['stream_highest_rate_kept_up'] or {}).get('values')} sự kiện/giây."
        + f" Lỗi: {len(done['failed'])}.")
    report["problems"] = [f"{r['run']}: {p}" for r in results["stream"] for p in r.get("problems", [])] + \
        [f"{r['run']}: {r['error']}" for r in report["summary"]["failed"]]
    return report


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
        kubectl("delete", "sparkapplication", STREAM, BATCH, COPY, "--ignore-not-found", "--wait")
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
    if IN_CLUSTER:                                        # the pod's files go with the pod
        data = json.dumps({k: v for k, v in report.items() if k != "checks"}, separators=(",", ":"))
        try:
            kubectl("patch", "configmap", RESULTS, "--type", "merge", "-p", json.dumps(dict(data={f"{run}.json": data})))
        except RuntimeError:
            apply(dict(apiVersion="v1", kind="ConfigMap", metadata=dict(name=RESULTS, namespace=NAMESPACE),
                       data={f"{run}.json": data}))


def launch(args):
    extra = ["--run", args.run, "--sizes", *map(str, args.sizes), "--rates", *map(str, args.rates),
             "--seconds", str(args.seconds), "--batch-executors", str(args.batch_executors)]
    apply(dict(apiVersion="v1", kind="ConfigMap", metadata=dict(name=MANIFESTS, namespace=NAMESPACE),
               data={name: (CLAIMS / name).read_text(encoding="utf-8") for name in ("stream.yaml", "batch.yaml")}))
    *rights, job = runner_objects(spark_image=args.spark_image, api_image=args.api_image, stop_new_at=args.stop_new_at,
                                  kill_at=args.kill_at, seeds=args.seeds, extra=extra)
    apply(*rights)
    kubectl("delete", "job", RUNNER, "--ignore-not-found", "--wait")
    apply(job)
    say(step="launched", job=RUNNER, follow=f"kubectl -n {NAMESPACE} logs -f job/{RUNNER}")


def fetch(args):
    data = get("configmap", RESULTS)["data"]
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, text in data.items():
        (OUTPUT / name).write_text(json.dumps(json.loads(text), indent=1) + "\n", encoding="utf-8")
    say(fetched=sorted(data), folder=str(OUTPUT))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("stream", "steps", "batch", "plan", "launch", "fetch", "clean", "victim"))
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
    parser.add_argument("--seeds", type=int, default=3)
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 5, 10], help="plan: copies of the data")
    parser.add_argument("--batch-executors", type=int, default=4)
    parser.add_argument("--stop-new-at", type=float, default=0, help="plan: no new run after this time (Unix seconds)")
    parser.add_argument("--kill-at", type=float, default=0, help="plan: a run still going at this time is stopped")
    args = parser.parse_args()
    checked(args.run)
    if args.action == "victim":
        nodes = layout(get("pods")["items"])
        return say(victim=victim(nodes), pods=nodes[victim(nodes)]["pods"])
    if args.action == "clean":
        return clean(args.run, args.api_image)
    if args.action == "fetch":
        return fetch(args)
    if args.action in ("plan", "launch") and not args.stop_new_at < args.kill_at:
        parser.error("plan needs --stop-new-at before --kill-at")
    if not (args.spark_image and args.api_image):
        parser.error("name the images: --spark-image and --api-image")
    if args.restart_at and args.lose_node_at or max(args.restart_at, args.lose_node_at) >= args.seconds:
        parser.error("one interruption, inside the load")
    if args.action == "launch":
        return launch(args)
    report = dict(stream=measure_stream, steps=measure_steps, batch=measure_batch, plan=plan)[args.action](args)
    save(args.run, report)
    say(result="PASS" if not report["problems"] else "FAIL", problems=report["problems"],
        **{k: report[k] for k in ("latency", "interrupted", "catch_up_seconds") if k in report})
    return bool(report["problems"])


if __name__ == "__main__":
    raise SystemExit(main())

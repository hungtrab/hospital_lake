"""Why the website reads two serving stores: time its two kinds of question on ClickHouse and on MongoDB.

Copies of the live events go into a separate table and collection (*_bcm) at 1x, 5x and 10x; each copy gets
new stay and event identifiers. In a pod inside the cluster, next to the website, the tool then times

  counts  the live counts:  outcome totals, and events per specialty and event type,
  lookup  one stay:         every stored event of one stay_id (the stay page),

30 times each after 3 warm-up runs, and reads how many rows or documents each store examined. ClickHouse is
timed as deployed (sorted by Kafka position), with a bloom-filter index on stay_id, and as a second table
sorted by stay_id; MongoDB as deployed (index on stay_id) and counting from an index on outcome. The live table
and collection are only read.

  python -m scripts.serving_benchmark run --api-image <api image> [--scales 1,5,10]
  python -m scripts.serving_benchmark clean
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from scripts.claims_benchmark import NAMESPACE, _job, apply, clickhouse, get, kubectl, say, wait

TABLE, SORTED, JOB = "hospital.stay_events_bcm", "hospital.stay_events_bcs", "serving-bench"
OUTPUT = os.environ.get("BENCH_OUTPUT", "results/gke/claims-benchmark")

# Runs in the pod: python -c MEASURE <copies>. Uses the writer accounts of the stream.
MEASURE = r'''
import json, os, statistics, sys, time, urllib.parse, urllib.request, base64
from spark.common import mongo
copies, runs, warm = int(sys.argv[1]), 30, 3
config = mongo.settings("writer")
client = mongo.connect(config, timeout_ms=600000)
db = client[config["database"]]
live, bcm = db["stay_events"], db["stay_events_bcm"]
have = bcm.estimated_document_count()
base = live.estimated_document_count()
start = round(have / base) if have else 0
t0 = time.time()
for n in range(start, copies):
    tag = "" if n == 0 else f"#c{n}"
    stage = [{"$set": {"_id": {"$concat": ["$_id", tag]}, "stay_id": {"$concat": ["$stay_id", tag]}}}] if tag else []
    live.aggregate(stage + [{"$merge": {"into": "stay_events_bcm", "whenMatched": "keepExisting"}}], allowDiskUse=True)
bcm.create_index("stay_id")
bcm.create_index("outcome")
copy_seconds = round(time.time() - t0, 1)

url = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123").rstrip("/")
auth = "Basic " + base64.b64encode(f"{os.environ['CLICKHOUSE_USER']}:{os.environ.get('CLICKHOUSE_PASSWORD', '')}".encode()).decode()
def ch(sql):
    req = urllib.request.Request(url + "/?" + urllib.parse.urlencode({"wait_end_of_query": 1, "use_query_cache": 0}),
                                 data=sql.encode(), headers={"Authorization": auth})
    with urllib.request.urlopen(req, timeout=300) as r:
        body = r.read()
        summary = json.loads(r.headers.get("X-ClickHouse-Summary") or "{}")
    return body, int(summary.get("read_rows", 0))

EV = "hospital.stay_events_bcm AS e FINAL"
ES = "hospital.stay_events_bcs AS e FINAL"
OUTCOMES = bcm.distinct("outcome")
ids = [d["stay_id"] for d in bcm.aggregate([{"$sample": {"size": runs}}, {"$project": {"stay_id": 1}}])]
cases = {
    ("counts", "clickhouse"): lambda i: ch(f"SELECT outcome, count() FROM {EV} GROUP BY outcome FORMAT JSON")[1],
    ("counts", "mongodb"): lambda i: len(list(bcm.aggregate([{"$group": {"_id": "$outcome", "n": {"$sum": 1}}}]))),
    ("by_specialty", "clickhouse"): lambda i: ch(f"SELECT specialty, event_type, count() FROM {EV} "
                                                 "GROUP BY specialty, event_type FORMAT JSON")[1],
    ("by_specialty", "mongodb"): lambda i: len(list(bcm.aggregate(
        [{"$group": {"_id": {"s": "$payload.ESPEC", "t": "$event_type"}, "n": {"$sum": 1}}}]))),
    ("lookup", "clickhouse"): lambda i: ch(f"SELECT * FROM {EV} WHERE stay_id = '{ids[i]}' ORDER BY e.sent_at LIMIT 20 "
                                           "SETTINGS use_skip_indexes = 0 FORMAT JSON")[1],
    ("lookup", "clickhouse_index"): lambda i: ch(f"SELECT * FROM {EV} WHERE stay_id = '{ids[i]}' ORDER BY e.sent_at "
                                                 "LIMIT 20 SETTINGS use_skip_indexes = 1 FORMAT JSON")[1],
    ("lookup", "mongodb"): lambda i: len(list(bcm.find({"stay_id": ids[i]}).limit(5))),
    # The best each store can do at the other's job: ClickHouse sorted by stay, MongoDB counting from an index.
    ("counts", "clickhouse_by_stay"): lambda i: ch(f"SELECT outcome, count() FROM {ES} GROUP BY outcome FORMAT JSON")[1],
    ("by_specialty", "clickhouse_by_stay"): lambda i: ch(f"SELECT specialty, event_type, count() FROM {ES} "
                                                         "GROUP BY specialty, event_type FORMAT JSON")[1],
    ("lookup", "clickhouse_by_stay"): lambda i: ch(f"SELECT * FROM {ES} WHERE stay_id = '{ids[i]}' ORDER BY e.sent_at "
                                                   "LIMIT 20 FORMAT JSON")[1],
    ("counts", "mongodb_index"): lambda i: len({o: db.command("count", "stay_events_bcm", query={"outcome": o})["n"] for o in OUTCOMES}),
}
def examined(query, store):
    if not store.startswith("mongodb"):
        return None
    if store == "mongodb_index":
        s = db.command("explain", {"count": "stay_events_bcm", "query": {"outcome": OUTCOMES[0]}},
                       verbosity="executionStats")["executionStats"]
    elif query == "lookup":
        s = db.command("explain", {"find": "stay_events_bcm", "filter": {"stay_id": ids[0]}, "limit": 5},
                       verbosity="executionStats")["executionStats"]
    else:
        group = {"_id": "$outcome"} if query == "counts" else {"_id": {"s": "$payload.ESPEC", "t": "$event_type"}}
        group["n"] = {"$sum": 1}
        s = db.command("explain", {"aggregate": "stay_events_bcm", "pipeline": [{"$group": group}], "cursor": {}},
                       verbosity="executionStats")
        s = s.get("executionStats") or s["stages"][0]["$cursor"]["executionStats"]
    return dict(docs_examined=s["totalDocsExamined"], keys_examined=s["totalKeysExamined"])
results = []
for (query, store), call in cases.items():
    for i in range(warm):
        call(i)
    times, read = [], []
    for i in range(runs):
        t = time.perf_counter(); r = call(i); times.append((time.perf_counter() - t) * 1000); read.append(r)
    q = statistics.quantiles(times, n=20)
    results.append(dict(query=query, store=store, p50_ms=round(statistics.median(times), 2), p95_ms=round(q[18], 2),
                        mean_ms=round(statistics.mean(times), 2), read_rows=None if store.startswith("mongodb") else round(statistics.mean(read)),
                        **(examined(query, store) or {})))
stats = db.command("collStats", "stay_events_bcm")
print(json.dumps(dict(copies=copies, copy_seconds=copy_seconds, mongodb=dict(
    documents=stats["count"], storage_bytes=stats["storageSize"], index_bytes=stats["totalIndexSize"],
    data_bytes=stats["size"]), results=results)))
'''


def prepare_clickhouse(copies):
    """Table with the live layout plus a bloom filter on stay_id; add copies up to `copies`."""
    if not clickhouse(f"EXISTS TABLE {TABLE}")[0]["result"]:
        clickhouse(f"CREATE TABLE {TABLE} AS hospital.stay_events")
        clickhouse(f"ALTER TABLE {TABLE} ADD INDEX stay_bf stay_id TYPE bloom_filter GRANULARITY 1")
    base = clickhouse("SELECT count() n FROM hospital.stay_events FINAL")[0]["n"]
    have = round(clickhouse(f"SELECT count() n FROM {TABLE}")[0]["n"] / base)
    columns = [r["name"] for r in clickhouse("SELECT name FROM system.columns WHERE database = 'hospital' AND "
                                             "table = 'stay_events' ORDER BY position")]
    for n in range(have, copies):
        tag = f"#c{n}" if n else ""
        expr = {"stay_id": f"concat(stay_id, '{tag}')", "event_id": f"concat(event_id, '{tag}')",
                "kafka_offset": f"kafka_offset + {n} * 1000000000"}
        select = ", ".join(expr.get(c, c) for c in columns)
        clickhouse(f"INSERT INTO {TABLE} SELECT {select} FROM hospital.stay_events FINAL", timeout=600)
    clickhouse(f"OPTIMIZE TABLE {TABLE} FINAL", timeout=900)
    # The same rows sorted by stay: the best ClickHouse layout for the stay page.
    clickhouse(f"DROP TABLE IF EXISTS {SORTED}")
    clickhouse(f"CREATE TABLE {SORTED} AS {TABLE} ENGINE = ReplacingMergeTree(processed_at) "
               "ORDER BY (stay_id, kafka_partition, kafka_offset)")
    clickhouse(f"ALTER TABLE {SORTED} DROP INDEX IF EXISTS stay_bf")
    clickhouse(f"INSERT INTO {SORTED} SELECT * FROM {TABLE}", timeout=900)
    clickhouse(f"OPTIMIZE TABLE {SORTED} FINAL", timeout=900)
    sorted_bytes = clickhouse(f"SELECT sum(bytes_on_disk) b FROM system.parts WHERE database = 'hospital' AND "
                              "table = 'stay_events_bcs' AND active")[0]["b"]
    return dict(sorted_bytes=sorted_bytes, **clickhouse(f"SELECT sum(rows) rows, sum(bytes_on_disk) bytes, sum(secondary_indices_compressed_bytes) index_bytes "
                      f"FROM system.parts WHERE database = 'hospital' AND table = 'stay_events_bcm' AND active")[0])


def measure(copies, api_image):
    kubectl("delete", "job", JOB, "--ignore-not-found", "--wait")
    job = _job(JOB, api_image, ["python", "-c", MEASURE, str(copies)])
    job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"] = "1Gi"
    apply(job)
    status = wait("measuring", lambda: (lambda s: "failed" if s.get("failed") else s.get("succeeded"))(
        get("job", JOB).get("status", {})), 3600)
    if status != 1:
        raise RuntimeError(f"measure job {status}: " + kubectl("logs", "job/" + JOB, check=False)[-2000:])
    out = kubectl("logs", "job/" + JOB).strip().splitlines()[-1]
    kubectl("delete", "job", JOB, "--wait")
    return json.loads(out)


def clean(api_image):
    clickhouse(f"DROP TABLE IF EXISTS {TABLE}")
    clickhouse(f"DROP TABLE IF EXISTS {SORTED}")
    kubectl("delete", "job", JOB, "--ignore-not-found", "--wait")
    drop = ("from spark.common import mongo\nc = mongo.settings('writer')\nd = mongo.connect(c)[c['database']]"
            "\nprint('documents', d['stay_events_bcm'].estimated_document_count())\nd['stay_events_bcm'].drop()")
    apply(_job(JOB, api_image, ["python", "-c", drop]))
    wait("cleaning", lambda: get("job", JOB).get("status", {}).get("succeeded"), 300)
    say(stores=kubectl("logs", "job/" + JOB).strip())
    kubectl("delete", "job", JOB, "--wait")
    say(step="cleaned", table=TABLE)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("run", "clean"))
    parser.add_argument("--api-image", required=True)
    parser.add_argument("--scales", default="1,5,10")
    args = parser.parse_args(argv)
    if args.command == "clean":
        clean(args.api_image)
        return 0
    report = dict(namespace=NAMESPACE, started=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), scales=[])
    for copies in sorted(int(s) for s in args.scales.split(",")):
        say(step="clickhouse copies", copies=copies)
        fast = prepare_clickhouse(copies)
        say(step="measuring", copies=copies, clickhouse=fast)
        result = measure(copies, args.api_image)
        result["clickhouse"] = dict(rows=fast["rows"], storage_bytes=fast["bytes"], index_bytes=fast["index_bytes"],
                                    sorted_by_stay_bytes=fast["sorted_bytes"])
        report["scales"].append(result)
        say(result=result)
        with open(os.path.join(OUTPUT, "serving.json"), "w", encoding="utf-8") as f:
            json.dump(report, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())

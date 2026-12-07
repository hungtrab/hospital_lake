"""Time one visit's journey: MongoDB lookup vs the Trino query the website used before.
Runs inside the hospital-api pod (same code, same network path)."""
import json, os, statistics, sys, time
sys.path.insert(0, '/app')
from dashboard.hospital.server import Application
from spark.common import mongo
from spark.common.trino import query

config = mongo.settings('reader')
client = mongo.connect(config)
events = client[config['database']][mongo.COLLECTION]
top = list(events.aggregate([{'$match': {'event_type': 'ADMISSION'}}, {'$sample': {'size': 5}},
                             {'$project': {'encounter_id': 1}}]))
encounters = [d['encounter_id'] for d in top]


class ViaMongo:
    mongo_events = lambda self: events
    sql = lambda self, q: query(os.environ['TRINO_URL'], q, timeout=60)


class ViaTrino(ViaMongo):
    mongo_events = lambda self: None


result = {}
for name, obj in (('mongodb', ViaMongo()), ('trino', ViaTrino())):
    times, sizes = [], []
    for enc in encounters:
        start = time.monotonic()
        rows = Application.timeline(obj, enc)
        times.append(time.monotonic() - start)
        sizes.append(len(rows))
    result[name] = dict(median_s=round(statistics.median(times), 4), max_s=round(max(times), 4), events=sizes)
same = all(Application.timeline(ViaMongo(), e) == Application.timeline(ViaTrino(), e) for e in encounters[:2])
print(json.dumps(dict(encounters=len(encounters), same_rows=same, **result)))

"""A steady, fast load of real stays with broken events in between, for measurements.

    python -m generators.stay_replay.load --topic hospital.stays.b1 --rate 100 --seconds 1800

Never sends to the topic of the website. The order is fixed, so two runs send the same events. The last line of the
output is JSON: what Kafka confirmed over time, the end offsets, and for every broken event its Kafka position and the
answer the stream must give.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import itertools
import json
import os
import time
from collections.abc import Callable, Iterator

from generators.stay_replay.sender import FAULTS, LATE_AFTER, broken, envelope

Message = tuple[str, str, str | None, str | None]           # key, value, expected answer, kind of fault


def messages(load: Callable, first: dt.date, fault_every: int = 100, seed: int = 0) -> Iterator[Message]:
    """Every real event once; after each `fault_every` of them one broken event. The first event of a day is held back
    and sent days later, as the late one."""
    day, sent, number, held, recent = first, 0, 0, [], {}
    while rows := load(day):
        salt = f"{seed}:" if seed else ""                 # seed 0: the order of the website's sender
        rows = sorted(rows, key=lambda r: (hashlib.sha1((salt + r[1]).encode()).digest(), r[0]))
        events = [envelope(kind, day, json.loads(payload)) for kind, _, payload in rows]
        held.append((day, events[0]))
        for event in events[1:]:
            yield event["payload"]["stay_id"], json.dumps(event, ensure_ascii=False), None, None
            recent[event["event_type"]] = event
            sent += 1
            if sent % fault_every:
                continue
            number += 1
            kind = FAULTS[number % len(FAULTS)]
            if kind == "LATE":
                if day - held[0][0] >= dt.timedelta(days=LATE_AFTER):
                    late = held.pop(0)[1]
                    yield late["payload"]["stay_id"], json.dumps(late, ensure_ascii=False), kind, kind
                continue
            model = recent.get("DISCHARGE" if kind == "DISCHARGE_BEFORE_ADMISSION" else "ADMISSION")
            if model is None:
                continue
            if kind == "DUPLICATE":
                yield model["payload"]["stay_id"], json.dumps(model, ensure_ascii=False), kind, kind
            else:
                value, expected = broken(model, kind, number)
                yield f"{model['payload']['stay_id']}-fault{number}", value, expected, kind
        day += dt.timedelta(days=1)
    for _, event in held:
        yield event["payload"]["stay_id"], json.dumps(event, ensure_ascii=False), None, None


def due(elapsed: float, rate: float, sent: int, limit: int) -> int:
    return max(0, min(limit, int(elapsed * rate)) - sent)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--topic", required=True)
    parser.add_argument("--rate", type=float, default=100)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--seed", type=int, default=0, help="another seed sends the same events in another order")
    parser.add_argument("--skip", type=int, default=0, help="events an earlier step of the same run has sent")
    parser.add_argument("--first", type=dt.date.fromisoformat, default=dt.date(2026, 4, 1))
    args = parser.parse_args()
    if not args.topic.startswith("hospital.stays."):
        parser.error("this load is only for the topic of a measurement, hospital.stays.<run>")
    from kafka import KafkaProducer

    from dashboard.claims.server import replay_days

    producer = KafkaProducer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"].split(","), acks="all",
                             retries=1000, linger_ms=20, delivery_timeout_ms=600_000, request_timeout_ms=30_000,
                             max_in_flight_requests_per_connection=1, enable_idempotence=True)
    source = messages(replay_days(os.environ.get("REPLAY_URI", "s3a://warehouse/claims/_replay/events")), args.first,
                      seed=args.seed)
    source = itertools.islice(source, args.skip, None)
    limit, sent, confirmed, failed = int(args.rate * args.seconds), 0, [0], []
    ends: dict[int, int] = {}
    faults, timeline = [], []

    def done(record):
        confirmed[0] += 1
        ends[record.partition] = max(ends.get(record.partition, 0), record.offset + 1)

    upcoming = next(source)                               # reads the first day before the clock starts
    began = time.time()
    started, shown = time.monotonic(), 0.0
    while sent < limit:
        elapsed = time.monotonic() - started
        for _ in range(due(elapsed, args.rate, sent, limit)):
            key, value, expected, kind = upcoming
            future = producer.send(args.topic, key=key.encode(), value=value.encode())
            future.add_callback(done).add_errback(lambda error: failed.append(str(error)))
            if expected:
                faults.append((future, expected, kind))
            sent, upcoming = sent + 1, next(source)
        if elapsed - shown >= 10:
            shown = elapsed
            timeline.append([round(elapsed, 1), sent, confirmed[0]])
            print(f"job=stay_load seconds={elapsed:.0f} sent={sent} confirmed={confirmed[0]}", flush=True)
        time.sleep(0.05)
    sending = time.monotonic() - started
    producer.flush(timeout=900)
    time.sleep(1)                                         # callbacks run in the thread of the producer
    ledger = [[f.value.partition, f.value.offset, expected, kind] for f, expected, kind in faults if f.succeeded()]
    print(json.dumps(dict(job="stay_load", began=began, sending_seconds=round(sending, 1), sent=sent,
                          confirmed=confirmed[0], failed=failed[:5], failures=len(failed), ends=ends,
                          timeline=timeline, faults=ledger), separators=(",", ":")), flush=True)
    return 1 if failed or confirmed[0] != sent else 0


if __name__ == "__main__":
    raise SystemExit(main())

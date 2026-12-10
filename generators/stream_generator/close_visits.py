"""Discharge the visits that an earlier producer run left open.

Producer runs before producer.py learned to discharge its open visits on exit
left their patients in the live census. This reads tab-separated lines
``encounter_id, patient_id, department`` on stdin and sends one DISCHARGE event
per visit to Kafka, through the normal stream path; nothing is deleted.
`python -m scripts.k8s close-run --run-id ID` selects the lines from
iceberg.silver.realtime_encounters. The event ID is derived from the encounter
ID, so a repeated run cannot discharge a visit twice.

    python -m generators.stream_generator.close_visits --dry-run < open_visits.tsv
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Iterable, Iterator, Tuple

from generators.batch_generator.schemas import DEPARTMENTS
from generators.stream_generator.event_models import envelope

LOG = logging.getLogger(__name__)
NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "hospital-lake/close-visits")


def discharges(lines: Iterable[str], now: datetime) -> Iterator[Tuple[str, bytes]]:
    """(Kafka key, DISCHARGE envelope) for every input line; malformed input fails loudly."""
    for number, line in enumerate(lines, 1):
        line = line.rstrip("\r\n")
        if not line:
            continue
        fields = line.split("\t")
        if len(fields) != 3 or not all(fields):
            raise ValueError(f"line {number}: expected encounter_id, patient_id and department")
        encounter_id, patient_id, department = fields
        if department not in DEPARTMENTS:
            raise ValueError(f"line {number}: unknown department {department!r}")
        payload = {"patient_id": patient_id, "encounter_id": encounter_id, "department": department}
        yield patient_id, envelope(str(uuid.uuid5(NAMESPACE, encounter_id)), "DISCHARGE", now, payload)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"))
    parser.add_argument("--topic", default=(os.environ.get("KAFKA_TOPICS") or "hospital.events").split(",")[0].strip())
    parser.add_argument("--dry-run", action="store_true", help="print the events instead of sending them")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    messages = list(discharges(sys.stdin, datetime.now(timezone.utc)))
    if args.dry_run:
        for _, value in messages:
            sys.stdout.write(value.decode() + "\n")
        return 0
    if not args.bootstrap_servers:
        parser.error("--bootstrap-servers or KAFKA_BOOTSTRAP_SERVERS is required (or use --dry-run)")
    from generators.stream_generator.producer import kafka_sender

    send, producer, failures = kafka_sender(args.bootstrap_servers, args.topic)
    try:
        for key, value in messages:
            send(key, value)
    finally:
        producer.flush()
        producer.close()
    LOG.info(json.dumps({"component": "close_visits", "topic": args.topic, "discharged": len(messages),
                         "delivery_failures": dict(failures)}, sort_keys=True))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())

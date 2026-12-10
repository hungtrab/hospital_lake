from datetime import datetime, timedelta

from dashboard.hospital.server import room_rows

NOW = datetime(2026, 12, 10, 12, 0)


class Events:
    def __init__(self, items):
        self.items, self.pipeline = items, None

    def aggregate(self, pipeline, **_):
        self.pipeline = pipeline
        return self.items


def item(kind, minutes_ago, closed=0, **extra):
    return {'closed': closed, 'last': {'encounter_id': 'E-' + kind, 'patient_id': 'P-1', 'event_type': kind,
                                       'event_time': NOW - timedelta(minutes=minutes_ago), 'department': 'ICU', **extra}}


def test_open_bed_and_transfer_keep_their_bed():
    rows = room_rows(Events([item('BED_ASSIGNED', 30, bed='ICU-B001'), item('TRANSFER', 10, bed='ICU-B001', to_bed='ICU-B002')]), NOW)
    assert [(r[2], r[6]) for r in rows] == [('BED_ASSIGNED', 'ICU-B001'), ('TRANSFER', 'ICU-B002')]


def test_consultation_counts_only_while_running():
    running = item('CONSULTATION_STARTED', 5, room='OP-01', seconds=900)
    finished = item('CONSULTATION_STARTED', 30, room='OP-02', seconds=900)
    finished['last']['encounter_id'] = 'E-2'
    rows = room_rows(Events([running, finished]), NOW)
    assert [r[5] for r in rows] == ['OP-01']


def test_released_bed_is_not_a_location():
    assert room_rows(Events([item('BED_RELEASED', 5)]), NOW) == []


def test_pipeline_drops_closed_encounters():
    events = Events([])
    room_rows(events, NOW)
    assert {'$match': {'closed': 0}} in events.pipeline

"""Current room or bed of every open visit, read from the MongoDB event store."""
from datetime import datetime, timedelta

from dashboard.hospital.server import room_rows

NOW = datetime(2026, 12, 10, 12, 0)


def matches(doc, query):
    for key, want in query.items():
        value = doc.get(key)
        if not isinstance(want, dict):
            if value != want:
                return False
            continue
        for operator, operand in want.items():
            if not {'$in': lambda: value in operand, '$ne': lambda: value != operand,
                    '$lte': lambda: value <= operand, '$gt': lambda: value > operand}[operator]():
                return False
    return True


class Events:
    """The documents, with the three calls room_rows uses; ``read`` is what find() returned."""

    def __init__(self, docs):
        self.docs, self.read = docs, []

    def aggregate(self, pipeline, **_):
        match, group, last = pipeline
        assert group == {'$group': {'_id': '$encounter_id',
                                    'closed': {'$max': {'$eq': ['$event_type', 'DISCHARGE']}}}}
        assert last == {'$match': {'closed': False}}
        closed = {}
        for doc in self.docs:
            if matches(doc, match['$match']):
                key = doc['encounter_id']
                closed[key] = closed.get(key, False) or doc['event_type'] == 'DISCHARGE'
        return [{'_id': key, 'closed': False} for key, value in closed.items() if not value]

    def distinct(self, field, query, **_):
        return list({doc[field] for doc in self.docs if matches(doc, query)})

    def find(self, query, projection=None):
        self.read = [doc for doc in self.docs if matches(doc, query)]
        return Cursor(self.read)


class Cursor(list):
    def max_time_ms(self, _):
        return self


def event(kind, minutes_ago, encounter='E-1', key=None, **payload):
    return dict(_id=key or f'{encounter}-{kind}-{minutes_ago}', encounter_id=encounter, patient_id='P-1',
                event_type=kind, event_time=NOW - timedelta(minutes=minutes_ago), department='ICU', payload=payload)


def rows(*docs):
    return room_rows(Events(list(docs)), NOW)


def test_open_bed_and_transfer_keep_their_bed():
    found = rows(event('ADMISSION', 40, 'A'), event('BED_ASSIGNED', 30, 'A', bed_id='ICU-B001'),
                 event('BED_ASSIGNED', 20, 'B', bed_id='ICU-B001'),
                 event('TRANSFER', 10, 'B', bed_id='ICU-B001', to_bed_id='ICU-B002'))
    assert [(r[0], r[2], r[6]) for r in found] == [('A', 'BED_ASSIGNED', 'ICU-B001'), ('B', 'TRANSFER', 'ICU-B002')]


def test_consultation_counts_only_while_running():
    found = rows(event('CONSULTATION_STARTED', 5, 'A', room_id='OP-01', consultation_seconds=900),
                 event('CONSULTATION_STARTED', 30, 'B', room_id='OP-02', consultation_seconds=900),
                 event('CONSULTATION_STARTED', 6, 'C', room_id='OP-03', consultation_seconds='bad'))
    assert [r[5] for r in found] == ['OP-01']


def test_released_bed_is_not_a_location():
    assert rows(event('BED_ASSIGNED', 9, bed_id='ICU-B001'), event('BED_RELEASED', 5, bed_id='ICU-B001')) == []


def test_closed_visits_are_skipped_whatever_the_order_of_their_events():
    assert rows(event('ADMISSION', 90, 'A'), event('DISCHARGE', 60, 'A'), event('BED_ASSIGNED', 50, 'A', bed_id='X'),
                event('CONSULTATION_STARTED', 5, 'B', consultation_seconds=900), event('OUTPATIENT_COMPLETED', 1, 'B'),
                event('OUTPATIENT_COMPLETED', 90, 'C'), event('ADMISSION', 80, 'C')) == []


def test_same_time_is_decided_by_the_event_priority():
    found = rows(event('ADMISSION', 10, key='z'), event('BED_ASSIGNED', 10, key='a', bed_id='ICU-B007'))
    assert [r[6] for r in found] == ['ICU-B007']


def test_events_after_now_do_not_count():
    assert len(rows(event('ADMISSION', 10), event('DISCHARGE', -3))) == 1


def test_finished_visits_are_not_read():
    # The collection grows with every visit ever made; a refresh must read the open ones only.
    finished = [doc for i in range(50) for doc in (
        event('CONSULTATION_STARTED', 50, f'F{i}', consultation_seconds=900), event('OUTPATIENT_COMPLETED', 40, f'F{i}'),
        event('ADMISSION', 90, f'G{i}'), event('DISCHARGE', 70, f'G{i}'))]
    events = Events(finished + [event('ADMISSION', 10, 'OPEN')])
    assert [r[0] for r in room_rows(events, NOW)] == ['OPEN']
    assert [doc['encounter_id'] for doc in events.read] == ['OPEN']

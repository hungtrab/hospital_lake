"""Quarantined data that a person must fix, grouped for the "Needs attention" page.

Only two kinds of quarantine reasons are listed (critic/tv4_lake_criteria.md section 11):

* catalog: a code the catalog does not know (department, lab test, unit,
  encounter type, ...). One group per code and offending value, so 1,240 rows
  with department "ICU2" are one line; the fix is a new mapping.
* logic: records that contradict each other (an encounter owned by two
  patients, an admission after discharge, ...). One group per code, with the
  count and one example record: on the GKE demo 27,936 batch encounters end
  before they start, which is one problem for a person, not 27,936 lines.
  Listing the records of a group is part of the deferred fix workflow.

Garbage (unreadable JSON, impossible vital signs), rows quarantined only
because their parent was, and late events are not listed: no person can fix
them row by row, or the system handles them.

Three tables are read; a table that does not exist yet is reported in
``unavailable`` instead of failing the page.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

# Catalog reason codes and the field whose value identifies the group.
CATALOG = {
    'UNKNOWN_DEPARTMENT': 'department',
    'INVALID_ENCOUNTER_TYPE': 'encounter_type',
    'INVALID_STATUS': 'status',
    'INVALID_BED_EVENT_TYPE': 'event_type',
    'UNKNOWN_LAB_TEST': 'test_code',
    'LAB_TEST_NAME_MISMATCH': 'test_code',
    'UNSUPPORTED_LAB_UNIT': 'test_code',
    'UNSUPPORTED_EVENT_TYPE': 'event_type',
    'UNSUPPORTED_VERSION': 'version',
}
LOGIC = ('ENCOUNTER_PATIENT_CONFLICT', 'EVENT_AFTER_DISCHARGE', 'ENCOUNTER_PATIENT_MISMATCH',
         'STATUS_DISCHARGE_MISMATCH', 'DISCHARGE_BEFORE_ADMISSION', 'KEY_EXISTS_IN_BATCH')
CODES = (*CATALOG, *LOGIC)
# Groups last seen within this window count as new (the navigation badge). Counted over the
# groups returned; each source returns its newest groups first.
RECENT = timedelta(hours=24)
# Rows returned per source; the totals still cover every group.
LIMIT = 200

COLUMNS = ['category', 'error_code', 'value', 'source', 'entity', 'rows', 'first_seen', 'last_seen',
           'example', 'total_groups', 'total_rows']


def _in(codes):
    return ', '.join(f"'{code}'" for code in codes)


def _value(document, path_prefix):
    """SQL for the offending value of a quarantined row: a field for catalog codes, NULL for logic codes."""
    cases = []
    for code, field in CATALOG.items():
        value = f"json_extract_scalar({document}, '{path_prefix}{field}')"
        if code == 'UNSUPPORTED_LAB_UNIT':
            value = (f"concat(coalesce({value}, ''), ' / ', "
                     f"coalesce(json_extract_scalar({document}, '{path_prefix}unit'), ''))")
        if path_prefix == '$.payload.' and field in ('event_type', 'version'):
            value = f"json_extract_scalar({document}, '$.{field}')"  # envelope fields of a Kafka event
        cases.append(f"WHEN '{code}' THEN {value}")
    return f"CASE code {' '.join(cases)} ELSE NULL END"


def _grouped(inner, value, source, entity, seen, example, source_sql=None):
    """One row per reason code and offending value (and entity, when the table has that column).

    value None: the table holds logic codes only, so groups are per code.
    source_sql: a column expression naming the source per row, instead of the fixed ``source``."""
    group = ('2' + (', 3' if value else '') + (', 4' if source_sql else '')
             + (', 5' if entity == 'entity' else ''))
    return f"""SELECT CASE WHEN code IN ({_in(LOGIC)}) THEN 'logic' ELSE 'catalog' END,
        code, {value or 'CAST(NULL AS varchar)'}, {source_sql or repr(source)}, {entity}, count(*),
        to_iso8601(min({seen})), to_iso8601(max({seen})), min({example}),
        count(*) OVER (), sum(count(*)) OVER ()
    FROM ({inner})
    WHERE code IN ({_in(CODES)})
    GROUP BY {group}
    ORDER BY max({seen}) DESC, count(*) DESC
    LIMIT {LIMIT}"""


# Stream: bad envelopes and payloads (reasons joined by '|'), Kafka bytes kept as raw_payload.
STREAM_QUARANTINE = _grouped(
    """SELECT code, from_utf8(raw_payload) AS doc, _ingested_at, _event_id
    FROM iceberg.bronze.stream_events_quarantine
    CROSS JOIN UNNEST(split(error_reason, '|')) AS r(code)""",
    _value('doc', '$.payload.'),
    'stream', "'events'", '_ingested_at', '_event_id')

# Stream: valid events that contradict the encounter state.
STREAM_REJECTED = _grouped(
    """SELECT error_reason AS code, encounter_id, event_time
    FROM iceberg.silver.realtime_rejected""",
    None, 'stream', "'events'", 'event_time', 'encounter_id')

# Silver quarantine: the batch run rewrites the batch rows of an entity, the nightly recompute
# its stream rows (_source; NULL is batch). raw_record is the Bronze-shaped row as JSON.
BATCH_QUARANTINE = _grouped(
    """SELECT code, entity, raw_record, record_key, _processed_at, _source
    FROM iceberg.silver.quarantine
    CROSS JOIN UNNEST(reason_codes) AS r(code)""",
    _value('raw_record', '$.'),
    'batch', 'entity', '_processed_at', 'record_key', source_sql="coalesce(_source, 'batch')")

SOURCES = (('iceberg.bronze.stream_events_quarantine', STREAM_QUARANTINE),
           ('iceberg.silver.realtime_rejected', STREAM_REJECTED),
           ('iceberg.silver.quarantine', BATCH_QUARANTINE))


def _time(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def collect(sql, now=None, log=None):
    """Groups of quarantined rows that need a person, newest first, with totals and the new count."""
    now = now or datetime.now(timezone.utc)
    groups, unavailable = [], []
    total_groups = total_rows = 0
    for table, statement in SOURCES:
        try:
            rows = sql(statement)
        except Exception:  # noqa: BLE001 - a missing table (no batch or stream run yet) hides one source
            if log:
                log.warning('data issues: %s unavailable', table)
            unavailable.append(table)
            continue
        groups.extend(dict(zip(COLUMNS, row)) for row in rows)
        if rows:  # window totals: every group of this source, not only the LIMIT shown
            total_groups += int(rows[0][COLUMNS.index('total_groups')])
            total_rows += int(rows[0][COLUMNS.index('total_rows')])
    for item in groups:
        del item['total_groups'], item['total_rows']
        last = _time(item['last_seen'])
        item['recent'] = bool(last and now - last <= RECENT)
    groups.sort(key=lambda g: (_time(g['last_seen']) or datetime.min.replace(tzinfo=timezone.utc)), reverse=True)
    return dict(groups=groups, total_groups=total_groups, total_rows=total_rows,
                recent_groups=sum(g['recent'] for g in groups), shown=len(groups),
                unavailable=unavailable, queried_at=now.isoformat())

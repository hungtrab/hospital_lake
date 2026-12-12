"""Shape raw stream events like the batch Bronze tables, for the nightly recompute.

Input is ``iceberg.bronze.stream_events_raw`` (one Kafka message per row, the
JSON envelope in ``raw_payload``). Output is one DataFrame per Silver entity
with exactly the columns of the matching ``bronze.*_raw`` table, so the
existing Bronze -> Silver rules clean the stream part the same way they clean
the batch part (docs/superpowers/specs/2026-12-12-nightly-recompute-design.md).

The result is a pure function of the raw rows and the cutoff: every night
rebuilds the whole stream part, so late events are picked up by the next run.

Rules that are not plain field copies:
- a visit becomes an encounter once it has an ADMISSION (inpatient/icu, or a
  handover) or a CONSULTATION_STARTED (outpatient) before the cutoff; until
  then the visit and its clinical rows are deferred to a later night;
- a visit without ADMISSION is ``outpatient``; its department comes from the
  specialty through ``SPECIALTY_DEPARTMENTS`` (unknown names stay as written);
- a handover ADMISSION (``handover_from = 'legacy'``) keeps the legacy
  admission time, so the stream row can replace the batch row of that visit;
- an admission undone on the website (a DISCHARGE with
  ``correction = 'admission_entered_in_error'``) drops the visit, its clinical
  rows and a patient seen only in it; an undone transfer drops itself and the
  transfer it reverses;
- diagnosis, urgency and the kind and department of a visit without admission come from the payload
  when the simulator copies a real admission (``generators/hospital_model.py``);
- ``sim_*`` keep the simulated clock: its times give the stay at any demo speed, ``sim_speed`` is the
  speed at the start of the visit;
- glucose in mmol/L is converted to mg/dL, the unit Silver accepts;
- patients already in batch Silver (returning patients, handovers) are not
  emitted: the batch row stays the patient's record.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from spark.common.normalization import SPECIALTY_DEPARTMENTS

ENVELOPE = ("event_id STRING, event_type STRING, event_time STRING, source STRING, version INT, "
            "payload MAP<STRING, STRING>")
GLUCOSE_MMOL_TO_MG = 18.016
BED_EVENT_TYPES = {"BED_ASSIGNED": "assigned", "TRANSFER": "transferred", "BED_RELEASED": "released"}
ADMISSION_ERROR = "admission_entered_in_error"
TRANSFER_ERROR = "transfer_entered_in_error"
LINEAGE = ("_source", "_ingested_at", "_batch_id", "_event_id", "_schema_version")
ENTITY_NAMES = ("patients", "encounters", "lab_results", "bed_events", "medications", "vitals")


@dataclass(frozen=True)
class StreamFrames:
    patients: object
    encounters: object  # Bronze columns, lineage, then the boolean _handover
    lab_results: object
    bed_events: object
    medications: object
    vitals: object
    handover_ids: object  # one column: encounter_id
    report: dict
    cached: tuple = ()

    def unpersist(self):
        """Free the cached intermediate frames; Spark would reuse them for a later read of the same table."""
        for frame in self.cached:
            frame.unpersist()


def _text(name):
    from pyspark.sql import functions as F

    value = F.trim(F.col("payload")[name])
    return F.when(value != "", value)


def _number(name, kind):
    from pyspark.sql import functions as F

    return F.expr(f"try_cast(trim(payload['{name}']) AS {kind})")


def _timestamp(column):
    """ISO-8601 or Trino's 'yyyy-MM-dd HH:mm:ss.ffffff UTC'; null when unreadable."""
    from pyspark.sql import functions as F

    return F.call_function("try_to_timestamp", F.regexp_replace(F.trim(column), " UTC$", ""))


def parse_events(raw, cutoff: datetime):
    """(events, counts): envelopes before the cutoff, one row per event_id."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    envelope = F.from_json(F.col("raw_payload").cast("string"), ENVELOPE)
    parsed = (raw.select(envelope.alias("e"), "_ingested_at", "_kafka_partition", "_kafka_offset")
              .select(F.trim("e.event_id").alias("event_id"),
                      F.upper(F.trim("e.event_type")).alias("event_type"),
                      _timestamp(F.col("e.event_time")).alias("event_time"),
                      F.col("e.version").alias("_schema_version"), F.col("e.payload").alias("payload"),
                      "_ingested_at", "_kafka_partition", "_kafka_offset"))
    readable = F.col("event_id").isNotNull() & F.col("event_type").isNotNull() & F.col("event_time").isNotNull()
    before = parsed.where(readable & (F.col("event_time") < F.lit(cutoff)))
    first = Window.partitionBy("event_id").orderBy("_ingested_at", "_kafka_partition", "_kafka_offset")
    events = (before.withColumn("_n", F.row_number().over(first)).where(F.col("_n") == 1)
              .select("event_id", "event_type", "event_time", "_schema_version", "payload", "_ingested_at",
                      _text("patient_id").alias("patient_id"), _text("encounter_id").alias("encounter_id"),
                      _text("correction").alias("correction"))
              .cache())
    counts = parsed.agg(F.count("*").alias("raw_rows"),
                        F.count(F.when(~readable | F.col("event_time").isNull(), 1)).alias("unparseable_events"),
                        F.count(F.when(readable & (F.col("event_time") >= F.lit(cutoff)), 1))
                        .alias("after_cutoff_events")).first().asDict()
    kept = events.count()
    counts["duplicate_events"] = before.count() - kept
    counts["events"] = kept
    return events, counts


def _specialty_department(column):
    from pyspark.sql import functions as F

    known = F.coalesce(*[F.when(column == F.lit(name), F.lit(ward))
                         for name, ward in sorted(SPECIALTY_DEPARTMENTS.items())])
    return F.coalesce(known, column)


def _lineage(batch_id, event_id="event_id"):
    from pyspark.sql import functions as F

    return [F.lit("stream").alias("_source"), F.col("_ingested_at"), F.lit(batch_id).alias("_batch_id"),
            F.col(event_id).alias("_event_id"), F.col("_schema_version").cast("int").alias("_schema_version")]


def _encounters(events, corrected, batch_id):
    from pyspark.sql import functions as F

    simulated = (_timestamp(_text("sim_time")).alias("sim_time"), _number("sim_speed", "int").alias("sim_speed"))

    def first(kind, *fields):
        return F.min(F.when(F.col("event_type") == kind, F.struct(
            "event_time", "event_id", "_schema_version", "_ingested_at", *simulated, *fields)))

    def ended(kind):
        return F.min(F.when(F.col("event_type") == kind, F.struct("event_time", simulated[0])))

    visits = (events.where(F.col("encounter_id").isNotNull())
              .join(corrected, "encounter_id", "left_anti")
              .groupBy("encounter_id", "patient_id")
              .agg(first("ADMISSION", _text("encounter_type").alias("encounter_type"),
                         _text("department").alias("department"), _text("handover_from").alias("handover_from"),
                         _text("legacy_admission_time").alias("legacy")).alias("adm"),
                   first("CONSULTATION_STARTED").alias("consult"),
                   ended("DISCHARGE").alias("discharge"), ended("OUTPATIENT_COMPLETED").alias("done"),
                   F.min(_text("specialty")).alias("specialty"),
                   F.min(_text("diagnosis_code")).alias("diagnosis_code"),
                   F.min(_text("urgent")).alias("urgent"), F.min(_text("visit_type")).alias("visit_type"),
                   F.min(_text("care_department")).alias("care_department")))
    admitted = F.col("adm").isNotNull()
    handover = admitted & (F.col("adm.handover_from") == "legacy")
    common = ("event_time", "event_id", "_schema_version", "_ingested_at", "sim_time", "sim_speed")
    anchor = F.when(admitted, F.struct(*[F.col(f"adm.{name}").alias(name) for name in common])) \
        .otherwise(F.col("consult"))
    end = F.when(admitted, F.col("discharge")).otherwise(F.col("done"))
    shaped = (visits.withColumn("_anchor", anchor)
              .withColumn("_end", end)
              .select(
                  "encounter_id", "patient_id",
                  F.when(admitted, F.lower("adm.encounter_type"))
                  .otherwise(F.coalesce(F.lower("visit_type"), F.lit("outpatient")))
                  .alias("encounter_type"),
                  F.when(admitted, F.col("adm.department"))
                  .otherwise(F.coalesce(F.col("care_department"), _specialty_department(F.col("specialty"))))
                  .alias("department"),
                  F.when(handover, _timestamp(F.col("adm.legacy"))).otherwise(F.col("_anchor.event_time"))
                  .alias("admission_time"),
                  F.col("_end.event_time").alias("discharge_time"),
                  F.when(F.col("_end").isNotNull(), F.lit("discharged")).otherwise(F.lit("admitted")).alias("status"),
                  "diagnosis_code", F.expr("try_cast(urgent AS BOOLEAN)").alias("urgent"),
                  F.when(handover, _timestamp(F.col("adm.legacy"))).otherwise(F.col("_anchor.sim_time"))
                  .alias("sim_admission_time"),
                  F.col("_end.sim_time").alias("sim_discharge_time"), F.col("_anchor.sim_speed").alias("sim_speed"),
                  F.col("_anchor._ingested_at").alias("_ingested_at"),
                  F.col("_anchor.event_id").alias("_anchor_event"),
                  F.col("_anchor._schema_version").alias("_schema_version"),
                  handover.alias("_handover"),
                  F.col("_anchor").isNull().alias("_deferred")))
    return shaped


def stream_frames(raw, cutoff: datetime, batch_patient_ids) -> StreamFrames:
    """Bronze-shaped frames for every Silver entity from the raw stream before ``cutoff``."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cutoff = cutoff.astimezone(timezone.utc)
    batch_id = f"stream-{cutoff.date().isoformat()}"
    events, report = parse_events(raw, cutoff)
    kind = F.col("event_type")

    corrected = (events.where((kind == "DISCHARGE") & (F.col("correction") == ADMISSION_ERROR))
                 .select("encounter_id").distinct())
    shaped = _encounters(events, corrected, batch_id).cache()
    # A visit waits only if no event group of its id has a start; a stray event naming another
    # patient must not hold back the visit's clinical rows (Silver flags the mismatch instead).
    deferred = (shaped.groupBy("encounter_id").agg(F.max((~F.col("_deferred")).cast("int")).alias("_started"))
                .where(F.col("_started") == 0).select("encounter_id"))
    skipped = corrected.unionByName(deferred).distinct()
    encounters = shaped.where(~F.col("_deferred")).select(
        "encounter_id", "patient_id", "encounter_type", "department", "admission_time", "discharge_time", "status",
        "diagnosis_code", "urgent", "sim_admission_time", "sim_discharge_time", "sim_speed",
        F.lit("stream").alias("_source"), "_ingested_at", F.lit(batch_id).alias("_batch_id"),
        F.col("_anchor_event").alias("_event_id"), F.col("_schema_version").cast("int").alias("_schema_version"),
        "_handover")

    clinical = events.join(skipped, "encounter_id", "left_anti")

    # Patients: the registration if there is one, else the first event naming the patient.
    order = Window.partitionBy("patient_id").orderBy(
        F.when(kind == "PATIENT_REGISTERED", 0).otherwise(1), "event_time", "event_id")
    in_corrected = events.join(corrected.withColumn("_c", F.lit(1)), "encounter_id", "left")
    only_corrected = (in_corrected.where(F.col("patient_id").isNotNull()).groupBy("patient_id")
                      .agg((F.count(F.col("_c")) == F.count("*")).alias("_only"))
                      .where("_only").select("patient_id"))
    patients = (events.where(F.col("patient_id").isNotNull())
                .withColumn("_n", F.row_number().over(order)).where(F.col("_n") == 1)
                .join(F.broadcast(only_corrected), "patient_id", "left_anti")
                .join(batch_patient_ids.select("patient_id").distinct(), "patient_id", "left_anti")
                .select("patient_id", F.upper(_text("gender")).alias("gender"),
                        F.coalesce(_number("birth_year", "int"),
                                   (F.year("event_time") - _number("age_years", "int")).cast("int"))
                        .alias("birth_year"),
                        _text("city").alias("city"), _text("full_name").alias("full_name"),
                        _text("national_id").alias("national_id"), F.col("event_time").alias("created_at"),
                        *_lineage(batch_id)))

    code = F.upper(_text("test_code"))
    mmol = (code == "GLU") & (F.lower(_text("unit")) == "mmol/l")

    def converted(name):
        value = _number(name, "double")
        return F.when(mmol, F.round(value * F.lit(GLUCOSE_MMOL_TO_MG), 2)).otherwise(value).alias(name)

    lab_results = clinical.where(kind == "LAB_RESULT").select(
        F.col("event_id").alias("lab_result_id"), "patient_id", "encounter_id", _text("test_code").alias("test_code"),
        _text("test_name").alias("test_name"), converted("result_value"),
        F.when(mmol, F.lit("mg/dL")).otherwise(_text("unit")).alias("unit"),
        converted("reference_low"), converted("reference_high"),
        F.lit(None).cast("boolean").alias("is_abnormal"), F.col("event_time").alias("measured_at"),
        *_lineage(batch_id))

    vitals = clinical.where(kind == "VITAL_MEASUREMENT").select(
        F.col("event_id").alias("measurement_id"), "patient_id", "encounter_id",
        _number("heart_rate", "int").alias("heart_rate"), _number("spo2", "double").alias("spo2"),
        _number("systolic_bp", "int").alias("systolic_bp"), _number("diastolic_bp", "int").alias("diastolic_bp"),
        _number("temperature", "double").alias("temperature"), F.col("event_time").alias("measured_at"),
        *_lineage(batch_id))

    medications = clinical.where(kind == "MEDICATION_ORDER").select(
        F.col("event_id").alias("medication_id"), "patient_id", "encounter_id", _text("drug_name").alias("drug_name"),
        _number("dose", "double").alias("dose"), _text("dose_unit").alias("dose_unit"),
        _text("route").alias("route"), F.col("event_time").alias("start_time"),
        F.lit(None).cast("timestamp").alias("end_time"), *_lineage(batch_id))

    # An undone transfer is followed, in that visit's transfer order, by its correction.
    transfer_order = Window.partitionBy("encounter_id").orderBy("event_time", "event_id")
    beds = clinical.where(kind.isin(*BED_EVENT_TYPES))
    transfers = beds.where(kind == "TRANSFER").withColumn(
        "_undone", F.coalesce(F.lead("correction").over(transfer_order) == TRANSFER_ERROR, F.lit(False)))
    kept_transfers = transfers.where(~F.col("_undone") & ~F.coalesce(F.col("correction") == TRANSFER_ERROR,
                                                                      F.lit(False))).drop("_undone")
    bed_type = F.coalesce(*[F.when(kind == name, F.lit(value)) for name, value in sorted(BED_EVENT_TYPES.items())])
    bed_events = beds.where(kind != "TRANSFER").unionByName(kept_transfers).select(
        "event_id", "patient_id", "encounter_id", _text("department").alias("department"),
        F.when(kind == "TRANSFER", _text("to_bed_id")).otherwise(_text("bed_id")).alias("bed_id"),
        bed_type.alias("event_type"), "event_time", *_lineage(batch_id))

    handover_ids = encounters.where("_handover").select("encounter_id").distinct()
    frames = dict(patients=patients, encounters=encounters, lab_results=lab_results, bed_events=bed_events,
                  medications=medications, vitals=vitals)
    report.update({f"rows_{name}": frame.count() for name, frame in frames.items()})
    report.update(
        dropped_corrections=corrected.count() + events.where(F.col("correction") == TRANSFER_ERROR).count(),
        deferred_encounters=deferred.count(),
        handover_encounters=handover_ids.count(),
        cutoff=cutoff.isoformat(), batch_id=batch_id)
    return StreamFrames(handover_ids=handover_ids, report=report, cached=(events, shaped), **frames)

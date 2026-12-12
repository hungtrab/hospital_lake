"""Bronze -> Silver: full recomputation of validated, normalized entity tables.

Run from the repo root: python -m spark.batch.bronze_to_silver [--entities patients encounters]

Each run rebuilds Silver from everything in Bronze, so reruns and re-ingested
Bronze batches give the same Silver rows. Per entity:

1. exact duplicates (identical source columns, e.g. the same file ingested in
   two Bronze batches) collapse to one row, keeping the earliest ``_batch_id``;
2. ``prepare`` normalizes values and adds ``_chk_*`` helper columns
   (foreign-key lookups, canonical values);
3. ``spark/common/data_quality.assess_dataframe`` applies required columns and
   rules; conflicting rows that share a key are quarantined, never resolved;
4. valid rows are projected by ``output`` and overwrite ``silver.<entity>``;
   rejected rows overwrite this entity's partition of ``silver.quarantine``.

Adding an entity (e.g. lab_results): write ``prepare``/``rules``/``output``
functions, append a ``SilverEntity`` to ``ENTITIES`` after its dependencies,
and add its DDL to ``sql/iceberg/create_silver_tables.sql``. ``prepare``
receives already-built Silver frames for ``depends_on`` entities.

Silver has two parts, told apart by ``_source``. ``--part batch`` (the
default) cleans the batch Bronze tables and overwrites only rows whose
``_source`` is 'batch' or NULL (rows written before the column existed).
``--part stream --cutoff <ISO time>`` cleans ``bronze.stream_events_raw`` up to
the cutoff (``spark/batch/stream_silver_input.py``) and overwrites only rows
whose ``_source`` is 'stream'; the nightly recompute runs it. In the stream
part ``gender`` and ``birth_year`` may be NULL (the live simulator does not
send them), and an encounter id that the batch part already holds is
quarantined as KEY_EXISTS_IN_BATCH, except for visits handed over from the
legacy system: their stream row replaces the batch row, and the batch part
skips them from then on. Clinical ids of the stream part are stream event ids,
which never match batch ids, so they are not checked against the batch part.

``--entities`` limits a run to some entities but does not rebuild their
dependents: after rebuilding ``patients`` alone, ``encounters`` still reflects
the previous patient set. Run all entities (the default) after upstream changes.
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from typing import Callable, Dict, Mapping, Optional, Sequence, Tuple

from spark.common.data_quality import REASON_COLUMN, assess_dataframe
from spark.common.normalization import (
    ENCOUNTER_STATUSES,
    ENCOUNTER_TYPES,
    GENDERS,
    canonical_department,
    canonical_lab_unit,
    lab_dictionary_value,
)

LOGGER = logging.getLogger(__name__)
DDL_PATH = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "create_silver_tables.sql"
BRONZE_METADATA = ("_source", "_ingested_at", "_batch_id", "_event_id", "_schema_version")
HELPER_PREFIX = "_chk_"
QUARANTINE_TABLE = "quarantine"
PARTS = ("batch", "stream")
# Set once every row of a table carries _source (see label_old_rows).
SOURCE_LABELLED = "hospital.source-labelled"
STREAM_RAW_TABLE = "stream_events_raw"


@dataclass(frozen=True)
class SilverEntity:
    name: str
    key: str
    required: Tuple[str, ...]
    prepare: Callable  # (frame, silver: Mapping[str, DataFrame]) -> DataFrame
    rules: Callable  # (frame) -> Dict[reason_code, boolean Column that must be true]
    output: Callable  # (frame) -> list of output Columns, in DDL order
    depends_on: Tuple[str, ...] = ()

    @property
    def bronze_table(self) -> str:
        return f"{self.name}_raw"


@dataclass(frozen=True)
class SilverResult:
    valid: object
    quarantine: object
    report: dict


# --- patients ----------------------------------------------------------------

def _patients_prepare(frame, silver):
    return frame


def _patients_rules(frame):
    from pyspark.sql import functions as F

    return {
        "INVALID_GENDER": F.upper(F.trim("gender")).isin(*GENDERS),
        "IMPLAUSIBLE_BIRTH_YEAR": F.col("birth_year").between(F.lit(1900), F.year("created_at")),
    }


def _patients_output(frame):
    from pyspark.sql import functions as F

    city = F.trim("city")
    return [
        F.col("patient_id"),
        F.upper(F.trim("gender")).alias("gender"),
        F.col("birth_year"),
        F.when(city != "", city).alias("city"),
        F.col("full_name"),
        F.col("national_id"),
        F.col("created_at"),
    ]


# --- encounters --------------------------------------------------------------

def _encounters_prepare(frame, silver):
    from pyspark.sql import functions as F

    known = silver["patients"].select("patient_id").distinct().withColumn("_chk_patient_known", F.lit(True))
    return (frame.join(known, "patient_id", "left")
            .withColumn("_chk_department", canonical_department(F.col("department"))))


def _encounters_rules(frame):
    from pyspark.sql import functions as F

    status = F.lower(F.trim("status"))
    discharge = F.col("discharge_time")
    return {
        "UNKNOWN_PATIENT": F.col("_chk_patient_known"),
        "UNKNOWN_DEPARTMENT": F.col("_chk_department").isNotNull(),
        "INVALID_ENCOUNTER_TYPE": F.lower(F.trim("encounter_type")).isin(*ENCOUNTER_TYPES),
        "INVALID_STATUS": status.isin(*ENCOUNTER_STATUSES),
        "DISCHARGE_BEFORE_ADMISSION": discharge.isNull() | (discharge >= F.col("admission_time")),
        "STATUS_DISCHARGE_MISMATCH": (((status == "discharged") & discharge.isNotNull())
                                      | ((status == "admitted") & discharge.isNull())),
    }


def _encounters_output(frame):
    from pyspark.sql import functions as F

    def optional(name, kind):
        return F.col(name) if name in frame.columns else F.lit(None).cast(kind)

    sim_start, sim_end = optional("sim_admission_time", "timestamp"), optional("sim_discharge_time", "timestamp")
    speed = optional("sim_speed", "int")
    # The stay on the hospital's own clock: the demo can run it fast or pause it. A fast visit closed
    # by a manual action has no simulated end, so its stay is unknown.
    simulated = sim_start.isNotNull() & sim_end.isNotNull() & (sim_end >= sim_start)
    stay_seconds = (F.when(simulated, F.unix_seconds(sim_end) - F.unix_seconds(sim_start))
                    .when(F.coalesce(speed, F.lit(1)) <= 1,
                          F.unix_seconds("discharge_time") - F.unix_seconds("admission_time")))
    return [
        F.col("encounter_id"),
        F.col("patient_id"),
        F.lower(F.trim("encounter_type")).alias("encounter_type"),
        F.col("_chk_department").alias("department"),
        F.col("admission_time"),
        F.col("discharge_time"),
        F.lower(F.trim("status")).alias("status"),
        (stay_seconds / F.lit(3600.0)).alias("length_of_stay_hours"),
        # Sources without a diagnosis (the stream before these fields existed) leave both empty.
        F.upper(F.trim(optional("diagnosis_code", "string"))).alias("diagnosis_code"),
        optional("urgent", "boolean").alias("urgent"),
        sim_start.alias("sim_admission_time"),
        speed.alias("sim_speed"),
    ]


# --- clinical entities (TV2) --------------------------------------------------

CLINICAL_COLUMNS = {
    "lab_results": ("lab_result_id", "patient_id", "encounter_id", "test_code", "test_name",
                    "result_value", "unit", "reference_low", "reference_high", "is_abnormal", "measured_at"),
    "bed_events": ("event_id", "patient_id", "encounter_id", "department", "bed_id", "event_type", "event_time"),
    "medications": ("medication_id", "patient_id", "encounter_id", "drug_name", "dose", "dose_unit",
                    "route", "start_time", "end_time"),
    "vitals": ("measurement_id", "patient_id", "encounter_id", "heart_rate", "spo2", "systolic_bp",
               "diastolic_bp", "temperature", "measured_at"),
}


def _clinical_prepare(frame, silver):
    from pyspark.sql import functions as F

    known = silver["encounters"].select(
        "encounter_id", F.col("patient_id").alias("_chk_encounter_patient"),
    ).withColumn("_chk_encounter_known", F.lit(True))
    return frame.join(known, "encounter_id", "left")


def _clinical_rules(frame):
    from pyspark.sql import functions as F

    return {
        "UNKNOWN_ENCOUNTER": F.col("_chk_encounter_known"),
        "ENCOUNTER_PATIENT_MISMATCH": (F.col("_chk_encounter_known").isNull()
                                       | (F.col("patient_id") == F.col("_chk_encounter_patient"))),
    }


def _finite(name):
    from pyspark.sql import functions as F

    value = F.col(name)
    return value.isNotNull() & ~F.isnan(value) & (F.abs(value) != F.lit(float("inf")))


def _lab_prepare(frame, silver):
    from pyspark.sql import functions as F

    code = F.upper(F.trim("test_code"))
    return (_clinical_prepare(frame, silver)
            .withColumn("_chk_test_code", code)
            .withColumn("_chk_test_name", lab_dictionary_value(code, 0))
            .withColumn("_chk_expected_unit", lab_dictionary_value(code, 1))
            .withColumn("_chk_unit", canonical_lab_unit(F.col("unit"))))


def _lab_rules(frame):
    from pyspark.sql import functions as F

    name = F.lower(F.trim(F.regexp_replace("test_name", r"[ \t\r\n]+", " ")))
    known = F.col("_chk_test_name").isNotNull()
    return dict(_clinical_rules(frame),
                UNKNOWN_LAB_TEST=known,
                LAB_TEST_NAME_MISMATCH=(~known | (name == F.lower("_chk_test_name"))),
                UNSUPPORTED_LAB_UNIT=(~known | (F.col("_chk_unit").isNotNull()
                                               & (F.col("_chk_unit") == F.col("_chk_expected_unit")))),
                INVALID_LAB_VALUE=_finite("result_value"),
                INVALID_REFERENCE_RANGE=(_finite("reference_low") & _finite("reference_high")
                                         & (F.col("reference_low") <= F.col("reference_high"))))


def _lab_output(frame):
    from pyspark.sql import functions as F

    abnormal = ((F.col("result_value") < F.col("reference_low"))
                | (F.col("result_value") > F.col("reference_high")))
    normalized = {"test_code": "_chk_test_code", "test_name": "_chk_test_name", "unit": "_chk_unit"}
    return [abnormal.alias(name) if name == "is_abnormal"
            else F.col(normalized[name]).alias(name) if name in normalized else F.col(name)
            for name in CLINICAL_COLUMNS["lab_results"]]


def _bed_prepare(frame, silver):
    from pyspark.sql import functions as F

    return _clinical_prepare(frame, silver).withColumn("_chk_department", canonical_department(F.col("department")))


def _bed_rules(frame):
    from pyspark.sql import functions as F

    return dict(_clinical_rules(frame),
                UNKNOWN_DEPARTMENT=F.col("_chk_department").isNotNull(),
                INVALID_BED_EVENT_TYPE=F.lower(F.trim("event_type")).isin("assigned", "transferred", "released"))


def _bed_output(frame):
    from pyspark.sql import functions as F

    return [F.col("_chk_department").alias("department") if name == "department"
            else F.lower(F.trim(name)).alias(name) if name == "event_type" else F.col(name)
            for name in CLINICAL_COLUMNS["bed_events"]]


def _medication_rules(frame):
    from pyspark.sql import functions as F

    return dict(_clinical_rules(frame), INVALID_DOSE=_finite("dose") & (F.col("dose") > 0),
                END_BEFORE_START=F.col("end_time").isNull() | (F.col("end_time") >= F.col("start_time")))


def _medication_output(frame):
    from pyspark.sql import functions as F

    return [F.lower(F.trim(name)).alias(name) if name == "route"
            else F.trim(name).alias(name) if name in ("drug_name", "dose_unit") else F.col(name)
            for name in CLINICAL_COLUMNS["medications"]]


def _vital_rules(frame):
    from pyspark.sql import functions as F

    # Synthetic-data quality bounds, not clinical advice; preserve the same units.
    return dict(_clinical_rules(frame),
                INVALID_HEART_RATE=F.col("heart_rate") > 0,
                INVALID_SPO2=_finite("spo2") & F.col("spo2").between(0.0, 100.0),
                INVALID_BLOOD_PRESSURE=((F.col("systolic_bp") > 0) & (F.col("diastolic_bp") > 0)
                                        & (F.col("systolic_bp") >= F.col("diastolic_bp"))),
                INVALID_TEMPERATURE=_finite("temperature") & F.col("temperature").between(25.0, 45.0))


def _vital_output(frame):
    from pyspark.sql import functions as F

    return [F.col(name) for name in CLINICAL_COLUMNS["vitals"]]


ENTITIES: Tuple[SilverEntity, ...] = (
    SilverEntity(
        name="patients", key="patient_id",
        required=("patient_id", "gender", "birth_year", "created_at"),
        prepare=_patients_prepare, rules=_patients_rules, output=_patients_output,
    ),
    SilverEntity(
        name="encounters", key="encounter_id",
        required=("encounter_id", "patient_id", "encounter_type", "department",
                  "admission_time", "status"),
        prepare=_encounters_prepare, rules=_encounters_rules, output=_encounters_output,
        depends_on=("patients",),
    ),
    SilverEntity(
        name="lab_results", key="lab_result_id",
        required=("lab_result_id", "patient_id", "encounter_id", "test_code", "test_name", "unit", "measured_at"),
        prepare=_lab_prepare, rules=_lab_rules, output=_lab_output, depends_on=("encounters",),
    ),
    SilverEntity(
        name="bed_events", key="event_id",
        required=("event_id", "patient_id", "encounter_id", "department", "bed_id", "event_type", "event_time"),
        prepare=_bed_prepare, rules=_bed_rules, output=_bed_output, depends_on=("encounters",),
    ),
    SilverEntity(
        name="medications", key="medication_id",
        required=("medication_id", "patient_id", "encounter_id", "drug_name", "dose_unit", "route", "start_time"),
        prepare=_clinical_prepare, rules=_medication_rules, output=_medication_output, depends_on=("encounters",),
    ),
    SilverEntity(
        name="vitals", key="measurement_id",
        required=("measurement_id", "patient_id", "encounter_id", "measured_at"),
        prepare=_clinical_prepare, rules=_vital_rules, output=_vital_output, depends_on=("encounters",),
    ),
)
ENTITY_NAMES = tuple(entity.name for entity in ENTITIES)


# --- core transform (pure: no catalog reads or writes) -----------------------

def collapse_exact_duplicates(bronze):
    """One row per distinct source record; earliest Bronze batch kept as lineage."""
    from pyspark.sql import functions as F

    source_columns = [name for name in bronze.columns if name not in BRONZE_METADATA]
    return (bronze.groupBy(*source_columns)
            .agg(F.min("_batch_id").alias("_bronze_batch_id"))
            .select(*source_columns, "_bronze_batch_id"))


def part_filter(part: str):
    """Rows of one Silver part: 'batch' also owns NULL (rows written before _source existed)."""
    from pyspark.sql import functions as F

    if part not in PARTS:
        raise ValueError(f"part must be one of {PARTS}")
    source = F.col("_source")
    return source == F.lit("stream") if part == "stream" else source.isNull() | (source == F.lit("batch"))


def label_old_rows(spark, table: str) -> bool:
    """Once per table: mark rows written before _source existed as 'batch'.

    Overwriting one part by filter needs every data file to hold one part and to
    carry statistics for _source; files written before the column existed have
    none, and Iceberg refuses to drop them by filter. This one-time UPDATE
    rewrites them; the table property records that it is done.
    """
    properties = {row[0]: row[1] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if properties.get(SOURCE_LABELLED) == "true":
        return False
    spark.sql(f"UPDATE {table} SET _source = 'batch' WHERE _source IS NULL")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{SOURCE_LABELLED}'='true')")
    LOGGER.info(json.dumps(dict(job="bronze_to_silver", step="label_old_rows", table=table)))
    return True


def replace_handed_over(spark, table: str, handover: Sequence[str]) -> int:
    """Delete the batch rows of handed-over visits whose stream row is now valid in ``table``.

    Runs after the stream overwrite, in its own commit (an overwrite by filter cannot drop
    single rows from a data file): a failure in between leaves a visit twice until the next
    run, never missing. A handover whose stream row was quarantined keeps its batch row.
    """
    from pyspark.sql import functions as F

    if not handover:
        return 0
    ids = spark.createDataFrame([(value,) for value in handover], "encounter_id STRING")
    valid = spark.table(table).where(part_filter("stream")).join(F.broadcast(ids), "encounter_id", "left_semi")
    doomed = sorted(row.encounter_id for row in spark.table(table).where(part_filter("batch"))
                    .join(F.broadcast(valid.select("encounter_id")), "encounter_id", "left_semi")
                    .select("encounter_id").distinct().collect())
    for start in range(0, len(doomed), 1000):
        literals = ", ".join("'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
                             for value in doomed[start:start + 1000])
        spark.sql(f"DELETE FROM {table} WHERE (_source IS NULL OR _source = 'batch') "
                  f"AND encounter_id IN ({literals})")
    return len(doomed)


def stream_entity(entity: SilverEntity, batch_keys=None) -> SilverEntity:
    """The entity's rules for the stream part.

    ``batch_keys``: a one-column frame of keys the batch part already holds; a
    stream row with such a key is quarantined as KEY_EXISTS_IN_BATCH.
    """
    from pyspark.sql import functions as F

    rules, required, prepare = entity.rules, entity.required, entity.prepare
    if entity.name == "patients":
        required = tuple(name for name in required if name not in ("gender", "birth_year"))

        def rules(frame):
            checks = _patients_rules(frame)
            return {"INVALID_GENDER": F.col("gender").isNull() | checks["INVALID_GENDER"],
                    "IMPLAUSIBLE_BIRTH_YEAR": F.col("birth_year").isNull() | checks["IMPLAUSIBLE_BIRTH_YEAR"]}
    if batch_keys is not None:
        flag = batch_keys.select(entity.key).distinct().withColumn("_chk_key_in_batch", F.lit(True))

        def prepare(frame, silver, base=entity.prepare):
            return base(frame, silver).join(flag, entity.key, "left")

        def rules(frame, base=rules):
            return dict(base(frame), KEY_EXISTS_IN_BATCH=F.col("_chk_key_in_batch").isNull())
    return replace(entity, required=required, rules=rules, prepare=prepare)


def transform_entity(entity: SilverEntity, bronze, silver: Mapping[str, object],
                     processed_at: datetime, part: str = "batch") -> SilverResult:
    from pyspark.sql import functions as F

    started = monotonic()
    missing = [name for name in entity.depends_on if name not in silver]
    if missing:
        raise ValueError(f"{entity.name}: missing Silver dependencies {missing}")
    source_columns = [name for name in bronze.columns if name not in BRONZE_METADATA]
    bronze_rows = bronze.count()
    collapsed = collapse_exact_duplicates(bronze)
    distinct_rows = collapsed.count()

    prepared = entity.prepare(collapsed, silver)
    result = assess_dataframe(
        prepared, required_columns=entity.required, rules=entity.rules(prepared),
        duplicate_keys=(entity.key,), job_name=f"bronze_to_silver.{entity.name}", logger=LOGGER,
    )
    processed = F.lit(processed_at).cast("timestamp").alias("_processed_at")
    source = F.lit(part).alias("_source")
    valid = result.valid_rows.select(*entity.output(result.valid_rows),
                                     F.col("_bronze_batch_id"), processed, source)
    quarantine = result.quarantine_rows.select(
        F.lit(entity.name).alias("entity"),
        F.col(entity.key).cast("string").alias("record_key"),
        F.col(REASON_COLUMN).alias("reason_codes"),
        F.to_json(F.struct(*source_columns), {"ignoreNullFields": "false"}).alias("raw_record"),
        F.col("_bronze_batch_id"),
        processed,
        source,
    )
    metrics = result.metrics
    report = {
        "job": "bronze_to_silver", "entity": entity.name, "part": part,
        "run_id": processed_at.astimezone(timezone.utc).isoformat(),
        "bronze_rows": bronze_rows,
        "exact_duplicate_rows": bronze_rows - distinct_rows,
        "input_rows": metrics.input_rows,
        "invalid_rows": metrics.invalid_rows,
        "duplicate_key_rows": metrics.duplicate_rows,
        "output_rows": metrics.valid_rows,
        "quarantine_rows": metrics.invalid_rows + metrics.duplicate_rows,
        "duration_seconds": round(monotonic() - started, 3),
    }
    return SilverResult(valid, quarantine, report)


# --- catalog I/O --------------------------------------------------------------

def ddl_statements(catalog: str = "iceberg"):
    sql = "\n".join(line for line in DDL_PATH.read_text(encoding="utf-8").splitlines()
                    if not line.lstrip().startswith("--"))
    return [statement.strip().replace("iceberg.silver", f"{catalog}.silver")
            for statement in sql.split(";") if statement.strip()]


def select_entities(names: Sequence[str]) -> Tuple[SilverEntity, ...]:
    unknown = set(names) - set(ENTITY_NAMES)
    if not names or unknown or len(set(names)) != len(names):
        raise ValueError(f"entities must be a non-empty unique subset of {ENTITY_NAMES}")
    return tuple(entity for entity in ENTITIES if entity.name in names)


def run(spark, entity_names: Sequence[str] = ENTITY_NAMES, catalog: str = "iceberg",
        part: str = "batch", cutoff: Optional[datetime] = None) -> list:
    """Rebuild one part of Silver; the other part's rows are kept."""
    from pyspark.sql import functions as F

    from spark.common.schema_evolution import add_missing_columns

    selected = select_entities(entity_names)
    if (part == "stream") != (cutoff is not None):
        raise ValueError("a cutoff is required for the stream part and only for it")
    mine = part_filter(part)
    for statement in ddl_statements(catalog):
        spark.sql(statement)
    for name in (*ENTITY_NAMES, QUARANTINE_TABLE):
        add_missing_columns(spark, f"{catalog}.silver.{name}", {"_source": "STRING"})
        label_old_rows(spark, f"{catalog}.silver.{name}")
    add_missing_columns(spark, f"{catalog}.silver.encounters", dict(
        diagnosis_code="STRING", urgent="BOOLEAN", sim_admission_time="TIMESTAMP", sim_speed="INT"))
    processed_at = datetime.now(timezone.utc).replace(microsecond=0)
    frames = handover = None
    if part == "stream":
        from spark.batch.stream_silver_input import stream_frames

        raw = spark.read.option("vectorization-enabled", "false").table(f"{catalog}.bronze.{STREAM_RAW_TABLE}")
        batch_patients = spark.table(f"{catalog}.silver.patients").where(part_filter("batch")).select("patient_id")
        frames = stream_frames(raw, cutoff, batch_patients)
        handover = [row.encounter_id for row in frames.handover_ids.collect()]
        LOGGER.info(json.dumps(dict(job="bronze_to_silver", step="stream_adapter", **frames.report),
                                   sort_keys=True, default=str))
    silver: Dict[str, object] = {}
    reports = []
    for entity in selected:
        for dependency in entity.depends_on:
            if dependency not in silver:
                silver[dependency] = spark.table(f"{catalog}.silver.{dependency}")
        target = f"{catalog}.silver.{entity.name}"
        if not spark.catalog.tableExists(target):
            raise ValueError(f"Missing {target}; add its DDL to {DDL_PATH.name}")
        if part == "stream":
            bronze = getattr(frames, entity.name).drop("_handover")
            rules = entity
            if entity.name == "encounters":
                keys = bronze.select("encounter_id").distinct()
                held = (spark.table(target).where(part_filter("batch")).select("encounter_id")
                        .join(F.broadcast(keys), "encounter_id", "left_semi")
                        .where(~F.col("encounter_id").isin(*handover) if handover else F.lit(True)))
                rules = stream_entity(entity, held)
            else:
                rules = stream_entity(entity)
            result = transform_entity(rules, bronze, silver, processed_at, part)
        else:
            # Bronze also holds files written by Trino (the website's example batch) with
            # DELTA_LENGTH_BYTE_ARRAY pages, which Iceberg's vectorized Parquet reader rejects.
            bronze = (spark.read.option("vectorization-enabled", "false")
                      .table(f"{catalog}.bronze.{entity.bronze_table}"))
            if entity.name == "encounters":
                # Visits handed over to the live system belong to the stream part.
                taken = spark.table(target).where(part_filter("stream")).select("encounter_id")
                bronze = bronze.join(taken, "encounter_id", "left_anti")
            result = transform_entity(entity, bronze, silver, processed_at, part)
        # Clustered (non-fanout) writes keep one Parquet writer open at a time.
        result.valid.writeTo(target).option("fanout-enabled", "false").overwrite(mine)
        (result.quarantine.writeTo(f"{catalog}.silver.{QUARANTINE_TABLE}")
         .option("fanout-enabled", "false").overwrite(mine & (F.col("entity") == F.lit(entity.name))))
        if part == "stream" and entity.name == "encounters":
            replaced = replace_handed_over(spark, target, handover)
            result.report.update(handover_encounters=len(handover), handover_batch_rows_deleted=replaced)
        silver[entity.name] = spark.table(target)
        LOGGER.info(json.dumps(result.report, sort_keys=True))
        reports.append(result.report)
    if frames is not None:
        frames.unpersist()
    return reports


def main(argv=None) -> int:
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--entities", nargs="+", choices=ENTITY_NAMES, default=list(ENTITY_NAMES))
    parser.add_argument("--part", choices=PARTS, default="batch")
    parser.add_argument("--cutoff", type=datetime.fromisoformat,
                        help="stream part only: keep events before this time (ISO 8601, UTC if no zone)")
    args = parser.parse_args(argv)
    if args.cutoff is not None and args.cutoff.tzinfo is None:
        args.cutoff = args.cutoff.replace(tzinfo=timezone.utc)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    spark = create_spark_session("bronze_to_silver", SparkConfig.from_env())
    try:
        run(spark, args.entities, part=args.part, cutoff=args.cutoff)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

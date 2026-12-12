-- One row per Kafka record of hospital.stays with what the stream decided about it.
-- A retried micro-batch writes the same (partition, offset) again; FINAL keeps the last.
CREATE TABLE IF NOT EXISTS hospital.stay_events (
    kafka_partition UInt16,
    kafka_offset UInt64,
    event_id String,
    event_type LowCardinality(String),
    event_day Nullable(Date),
    outcome LowCardinality(String),
    reasons Array(LowCardinality(String)),
    stay_id String,
    hospital String,
    specialty LowCardinality(String),
    urgent Nullable(Bool),
    sex LowCardinality(String),
    age Nullable(UInt8),
    admitted_on Nullable(Date),
    diagnosis String,
    diagnosis_group LowCardinality(String),
    stay_days Nullable(UInt16),
    procedure_code String,
    icu_days Nullable(UInt16),
    cost Nullable(Float64),
    ending LowCardinality(String),
    died Nullable(Bool),
    sent_at DateTime64(3, 'UTC'),
    processed_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(processed_at)
ORDER BY (kafka_partition, kafka_offset);

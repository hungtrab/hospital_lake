"""One SparkApplication executing the existing batch stages on shared input storage."""
from __future__ import annotations
import argparse
import datetime as dt
import json
import os
import re
import time
from pathlib import Path

from generators.batch_generator.generate import main as generate
from spark.common.bronze import bootstrap_bronze
from spark.common.config import SparkConfig
from spark.common.iceberg import create_spark_session
from spark.batch.ingest_bronze import ingest_bronze
from spark.batch.bronze_to_silver import ENTITY_NAMES, run as silver
from spark.batch.silver_to_gold import main as gold
from spark.batch.generate_distributed import generate_distributed, generate_history


def upload_landing(spark, local_dir, landing_uri, batch_id):
    """Copy the driver-generated files to object storage and return their URI."""
    if not re.fullmatch(r's3a://[a-z0-9.-]+(/[A-Za-z0-9_./-]*)?', landing_uri):
        raise ValueError('landing-uri must look like s3a://bucket/prefix')
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    target = f"{landing_uri.rstrip('/')}/{batch_id}"
    destination = jvm.org.apache.hadoop.fs.Path(target)
    filesystem = destination.getFileSystem(conf)
    if filesystem.exists(destination):
        filesystem.delete(destination, True)  # same batch id regenerates identical files
    # S3A needs a fully qualified file: source to compute relative paths of a directory copy.
    source = jvm.org.apache.hadoop.fs.Path(Path(local_dir).resolve().as_uri())
    filesystem.copyFromLocalFile(False, True, source, destination)
    print(json.dumps(dict(job='batch_pipeline', phase='landing', target=target)), flush=True)
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--patients', type=int, default=1000)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--batch-id', default='k8s-demo-1000-42')
    parser.add_argument('--input-root', type=Path, default=Path('/state/generated'))
    parser.add_argument('--landing-uri', default=os.environ.get('BATCH_LANDING_URI', ''),
                        help='object-storage landing zone (s3a://...); executors on other nodes '
                             'read the generated files from there instead of a shared volume')
    parser.add_argument('--shard-patients', type=int, default=0,
                        help='generate in parallel on executors, this many patients per shard '
                             '(needs --landing-uri); 0 keeps single-process generation on the driver')
    parser.add_argument('--first-shard', type=int, default=0,
                        help='distributed generation: start at this shard number so a follow-up batch '
                             'adds new patient IDs (the shard count of the previous batch: its patients / shard size, rounded up)')
    parser.add_argument('--real-admissions', default='',
                        help='history from real admissions: the prepared rows (s3a://.../admissions, see '
                             'generators/real_admissions); replaces --patients, needs --landing-uri and --history-end')
    parser.add_argument('--history-start', type=dt.date.fromisoformat, default=dt.date(2025, 1, 1))
    parser.add_argument('--history-end', type=dt.date.fromisoformat, help='last local day of the history')
    parser.add_argument('--days-per-shard', type=int, default=14)
    parser.add_argument('--scale', type=int, default=1, help='repeat every day this many times (load tests)')
    parser.add_argument('--start-at', choices=('generate', 'silver'), default='generate',
                        help='silver: skip generation and Bronze; rebuild Silver/Gold from all Bronze batches')
    parser.add_argument('--stop-after', choices=('bronze', 'gold'), default='gold',
                        help='bronze: load landing + Bronze only (Silver/Gold run later)')
    parser.add_argument('--shuffle-partitions', type=int, default=0, help='override spark.sql.shuffle.partitions')
    parser.add_argument('--silver-entities', nargs='+', choices=ENTITY_NAMES, default=list(ENTITY_NAMES),
                        help='rebuild only these Silver tables (the others are read as they are), then Gold')
    args = parser.parse_args()
    if args.shard_patients and not args.landing_uri:
        parser.error('--shard-patients needs --landing-uri (executors write to object storage)')
    if args.real_admissions and (not args.landing_uri or not args.history_end or args.shard_patients):
        parser.error('--real-admissions needs --landing-uri and --history-end, and no --shard-patients')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', args.batch_id):
        parser.error('batch-id must contain only letters, digits, underscores or hyphens')
    start = time.monotonic()
    phases = {}

    def phase(name, since):
        now = time.monotonic()
        phases[name] = round(now - since, 3)
        return now

    if args.start_at == 'silver' and args.stop_after == 'bronze':
        parser.error('--start-at silver and --stop-after bronze leave nothing to run')
    if args.stop_after == 'bronze' and set(args.silver_entities) != set(ENTITY_NAMES):
        parser.error('--silver-entities needs Silver to run; drop --stop-after bronze')
    path = args.input_root/args.batch_id
    if not args.shard_patients and not args.real_admissions and args.start_at == 'generate':
        generate(['--patients', str(args.patients), '--seed', str(args.seed), '--output-dir', str(path)])
    mark = phase('generate_seconds', start)  # single-threaded on the driver, not Spark
    config = SparkConfig.from_env()
    spark = create_spark_session('HospitalBatchPipeline', config)
    if args.shuffle_partitions:
        spark.conf.set('spark.sql.shuffle.partitions', str(args.shuffle_partitions))
    try:
        bootstrap_bronze(spark, 'bronze', config.warehouse)
        if args.start_at == 'silver':
            bronze = []
        elif args.shard_patients or args.real_admissions:
            mark = phase('session_seconds', mark)
            if args.real_admissions:
                generated = generate_history(spark, admissions=args.real_admissions, first=args.history_start,
                                             last=args.history_end, days_per_shard=args.days_per_shard,
                                             seed=args.seed, scale=args.scale, landing_uri=args.landing_uri,
                                             batch_id=args.batch_id)
            else:
                generated = generate_distributed(spark, patients=args.patients, shard_patients=args.shard_patients,
                                                 seed=args.seed, landing_uri=args.landing_uri, batch_id=args.batch_id,
                                                 first_shard=args.first_shard)
            source = generated['target']
            phases['landing_bytes'] = generated['bytes']
            mark = phase('distributed_generate_seconds', mark)
        else:
            source = upload_landing(spark, path, args.landing_uri, args.batch_id) if args.landing_uri else path
            mark = phase('session_and_landing_seconds', mark)
        if args.start_at == 'generate':
            bronze = ingest_bronze(spark, source, args.batch_id)
        mark = phase('bronze_seconds', mark)
        if args.stop_after == 'bronze':
            input_rows = sum(r['input_rows'] for r in bronze)
            print(json.dumps(dict(job='batch_pipeline', status='PASS', stopped_after='bronze', batch_id=args.batch_id,
                                  patients=args.patients, input_rows=input_rows,
                                  duration_seconds=round(time.monotonic()-start, 3), **phases)), flush=True)
            return
        silver(spark, args.silver_entities)
        mark = phase('silver_seconds', mark)
        executors = max(len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0)
        gold([])  # Reuses the existing session; final stage stops it on completion.
        phase('gold_seconds', mark)
        input_rows = sum(r['input_rows'] for r in bronze)
        spark_seconds = phases['bronze_seconds'] + phases['silver_seconds'] + phases['gold_seconds']
        print(json.dumps(dict(job='batch_pipeline', status='PASS', batch_id=args.batch_id, start_at=args.start_at,
            silver_entities=args.silver_entities,
            patients=args.patients, input_rows=input_rows, executors=executors,
            duration_seconds=round(time.monotonic()-start, 3), **phases,
            spark_rows_per_second=round(input_rows/spark_seconds, 1) if spark_seconds and input_rows else None)))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

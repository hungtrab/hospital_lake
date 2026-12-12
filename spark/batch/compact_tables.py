"""Measured Iceberg file compaction.

``compact`` checks rows and checksum before and after, so it needs a quiet table
(writers stopped). ``compact_live`` is for the tables the stream only appends to;
it runs while the stream keeps committing and checks each rewrite commit against
its parent snapshot instead (the nightly recompute calls it; ``--live`` runs it alone).
"""
from __future__ import annotations
import argparse
import json
import re
import time
from contextlib import contextmanager
from pathlib import Path
from spark.common.iceberg import create_spark_session

# Stream tables written only by insert-only MERGE (Spark plans it as an append), so
# their files can be rewritten while the stream runs. realtime_encounters is updated
# in place by the stream and is left to `compact` with writers stopped.
STREAM_APPEND_TABLES = ('iceberg.bronze.stream_events_raw', 'iceberg.bronze.stream_events_quarantine',
                        'iceberg.silver.realtime_events', 'iceberg.silver.realtime_rejected')


@contextmanager
def _row_reader(spark):
    """Read Parquet row by row inside the block, then restore the session's setting.

    Iceberg's vectorized reader rejects some valid Parquet encodings, such as the
    DELTA_LENGTH_BYTE_ARRAY strings Trino's OPTIMIZE writes. Rewriting those files with
    Spark makes them readable by the default reader again.
    """
    setting = 'spark.sql.iceberg.vectorization.enabled'
    previous = spark.conf.get(setting, None)
    spark.conf.set(setting, 'false')
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset(setting)
        else:
            spark.conf.set(setting, previous)


def _check_table(table):
    if not re.fullmatch(r'iceberg\.(bronze|silver|gold)\.[A-Za-z_][A-Za-z0-9_]*', table):
        raise ValueError('table must be a simple iceberg.bronze/silver/gold identifier')


def _files(spark, table):
    return spark.sql(f'SELECT count(*) files, coalesce(sum(file_size_in_bytes),0) bytes '
                     f'FROM {table}.files WHERE content=0').first().asDict()


def _rows(spark, table, snapshot_id):
    from pyspark.sql import functions as F
    frame = spark.read.option('snapshot-id', str(snapshot_id)).format('iceberg').load(table)
    row = frame.agg(F.count('*').alias('n'), F.sum(F.xxhash64(*frame.columns).cast('decimal(38,0)'))
                    .alias('checksum')).first()
    return row['n'], str(row['checksum'])


def current_snapshot_id(spark, table):
    """The table's current snapshot id, or None for a table without commits."""
    row = spark.sql(f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor '
                    f'ORDER BY made_current_at DESC LIMIT 1').first()
    return None if row is None else row['snapshot_id']


def verify_rewrites(spark, table, since):
    """Check every rewrite commit after snapshot ``since``: same rows and checksum as its parent.

    Appends committed by the stream in between are not compared, so the check holds
    while writers run. Returns the number of rewrite commits checked.
    """
    _check_table(table)
    after = '' if since is None else (f'AND committed_at > (SELECT committed_at FROM {table}.snapshots '
                                      f'WHERE snapshot_id = {int(since)})')
    rewrites = spark.sql(f"SELECT snapshot_id, parent_id FROM {table}.snapshots "
                         f"WHERE operation = 'replace' {after} ORDER BY committed_at").collect()
    for rewrite in rewrites:
        if _rows(spark, table, rewrite['snapshot_id']) != _rows(spark, table, rewrite['parent_id']):
            raise RuntimeError(f'{table}: rewrite {rewrite["snapshot_id"]} changed rows or checksum')
    return len(rewrites)


def compact_live(spark, table, target_mb=128, rewrite_all=False):
    """Merge the small files of an append-only table while its writers keep appending.

    A partition with a single file is left alone unless ``rewrite_all`` is set; use it once to
    re-encode files another engine wrote.
    """
    _check_table(table)
    if not 8 <= target_mb <= 1024:
        raise ValueError('target-mb must be between 8 and 1024')
    if not spark.catalog.tableExists(table):  # a fresh cluster before the stream first ran
        return dict(job='iceberg_compaction', table=table, skipped='table does not exist')
    start = time.monotonic()
    before = _files(spark, table)
    since = current_snapshot_id(spark, table)
    with _row_reader(spark):
        result = spark.sql(f"""CALL iceberg.system.rewrite_data_files(
          table => '{table[len('iceberg.'):]}',
          options => map('target-file-size-bytes','{target_mb*1024*1024}','min-input-files','2',
                         'rewrite-all','{str(rewrite_all).lower()}'))""").collect()
        verified = verify_rewrites(spark, table, since)
    return dict(job='iceberg_compaction', table=table, before=before, after=_files(spark, table),
                rewrite=[row.asDict() for row in result], verified_rewrites=verified,
                duration_seconds=round(time.monotonic() - start, 4))


def compact(spark, table, target_mb=128):
    _check_table(table)
    if not 8 <= target_mb <= 1024:
        raise ValueError('target-mb must be between 8 and 1024')
    def measure():
        from pyspark.sql import functions as F
        files=spark.sql(f'SELECT count(*) files, coalesce(sum(file_size_in_bytes),0) bytes '
                        f'FROM {table}.files WHERE content=0').first().asDict()
        # Count a non-partition data column to exercise data reads. Disable
        # Iceberg aggregate pushdown so this is not merely a metadata lookup.
        frame=spark.table(table)
        spark.catalog.clearCache()
        start=time.monotonic()
        rows=frame.agg(F.count('*').alias('n'), F.sum(F.xxhash64(*frame.columns).cast('decimal(38,0)'))
                       .alias('checksum')).first().asDict()
        rows['checksum']=str(rows['checksum'])
        return dict(**files,**rows,query_seconds=round(time.monotonic()-start,4))
    spark.conf.set('spark.sql.iceberg.aggregate-push-down.enabled','false')
    before=measure()
    start=time.monotonic()
    result=spark.sql(f"""CALL iceberg.system.rewrite_data_files(
      table => '{table[len('iceberg.') :]}',
      options => map('target-file-size-bytes','{target_mb*1024*1024}',
                     'min-input-files','2','rewrite-all','true'))""").collect()
    duration=time.monotonic()-start
    after=measure()
    if (before['n'],before['checksum']) != (after['n'],after['checksum']):
        raise RuntimeError('rows/checksum changed; stop writers and investigate before accepting compaction')
    return dict(job='iceberg_compaction',table=table,before=before,after=after,
                rewrite=[row.asDict() for row in result],duration_seconds=round(duration,4))


def parse_args(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--table',action='append',dest='tables',
                        help='repeat for several tables (default: iceberg.bronze.stream_events_raw; '
                             'with --live: every append-only stream table)')
    parser.add_argument('--live',action='store_true',
                        help='the stream may keep running; only for its append-only tables')
    parser.add_argument('--rewrite-all',action='store_true',
                        help='with --live: also rewrite partitions that already have one file '
                             '(without --live every file is always rewritten)')
    parser.add_argument('--target-mb',type=int,default=128)
    parser.add_argument('--report',type=Path)
    args=parser.parse_args(argv)
    if args.live and set(args.tables or ()) - set(STREAM_APPEND_TABLES):
        parser.error('--live only compacts '+', '.join(STREAM_APPEND_TABLES))
    args.tables=args.tables or (list(STREAM_APPEND_TABLES) if args.live else ['iceberg.bronze.stream_events_raw'])
    return args


def main():
    args=parse_args()
    spark=create_spark_session('IcebergCompaction')
    try:
        reports=[]
        for table in args.tables:
            report=(compact_live(spark,table,args.target_mb,args.rewrite_all) if args.live
                    else compact(spark,table,args.target_mb))
            reports.append(report)
            print(json.dumps(report),flush=True)
        if args.report:
            args.report.parent.mkdir(parents=True,exist_ok=True)
            args.report.write_text(json.dumps(reports if len(reports)>1 else reports[0],indent=2)+'\n')
    finally:
        spark.stop()


if __name__=='__main__':
    main()

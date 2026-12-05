"""Delete unreferenced Iceberg metadata files through the S3 API (no Hadoop S3A needed).

Every commit writes a new <n>-<uuid>.metadata.json that embeds the snapshot
history, so a table committed every minute leaves thousands of ever larger
metadata files. After snapshot expiry (spark/batch/iceberg_maintenance.py) and
with write.metadata.delete-after-commit set, the files that predate the
metadata log stay behind as orphans. This is remove_orphan_files limited to
<table>/metadata/, for Spark images without hadoop-aws.

Referenced = Trino $metadata_log_entries.file (current + logged previous
metadata.json) | $snapshots.manifest_list | $all_manifests.path. A file is
deleted only if it is not referenced, its name matches an Iceberg metadata
pattern, and it is older than --min-age-hours (default 72). Dry run unless
--delete. With --delete the table's row count and snapshot count are read
before and after, and any difference fails the run.

Stop writers first, or keep --min-age-hours well above the longest commit.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import time
import urllib.request
from urllib.parse import urlsplit
from xml.sax.saxutils import escape

TABLE_RE = re.compile(r"iceberg\.(bronze|silver|gold)\.([A-Za-z_][A-Za-z0-9_]*)")
METADATA_NAME = re.compile(
    r"^(\d{5}-[0-9a-f-]{36}\.metadata\.json"          # table metadata versions
    r"|snap-\d+-\d+-[0-9a-f-]{36}\.avro"               # manifest lists
    r"|[0-9a-f-]{36}-m\d+\.avro)$")                    # manifests


def strip_scheme(path: str) -> str:
    """s3://bucket/key and s3a://bucket/key -> bucket/key (pyarrow S3 paths)."""
    return re.sub(r"^s3a?://", "", path)


def candidates(objects, referenced, *, now, min_age_hours):
    """objects: iterable of (path, size, mtime_epoch). Returns the deletable ones."""
    cutoff = now - min_age_hours * 3600
    keep = {strip_scheme(p) for p in referenced}
    chosen = []
    for path, size, mtime in objects:
        name = path.rsplit("/", 1)[-1]
        if path in keep or not METADATA_NAME.match(name) or mtime is None or mtime > cutoff:
            continue
        chosen.append((path, size))
    return chosen


def _sign(key, message):
    return hmac.new(key, message.encode(), hashlib.sha256).digest()


def delete_request(endpoint, bucket, keys, access_key, secret_key, region, now=None):
    """A signed (SigV4) S3 DeleteObjects request: deletes only, writes no object.

    pyarrow's delete_file re-creates the parent "directory" marker with a PUT,
    which a nearly full MinIO rejects, so cleanup uses this plain API call.
    """
    body = ("<Delete><Quiet>true</Quiet>" + "".join(f"<Object><Key>{escape(k)}</Key></Object>" for k in keys)
            + "</Delete>").encode()
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
    digest = hashlib.sha256(body).hexdigest()
    md5 = base64.b64encode(hashlib.md5(body).digest()).decode()
    host = urlsplit(endpoint).netloc
    headers = {"content-md5": md5, "host": host, "x-amz-content-sha256": digest, "x-amz-date": stamp}
    signed = ";".join(sorted(headers))
    canonical = "\n".join(["POST", "/" + bucket, "delete=",
                           "".join(f"{k}:{headers[k]}\n" for k in sorted(headers)), signed, digest])
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = _sign(_sign(_sign(_sign(("AWS4" + secret_key).encode(), stamp[:8]), region), "s3"), "aws4_request")
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    request = urllib.request.Request(endpoint.rstrip("/") + "/" + bucket + "?delete=", data=body, method="POST")
    for name, value in headers.items():
        if name != "host":
            request.add_header(name, value)
    request.add_header("Content-Type", "application/xml")
    request.add_header("Authorization", f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
                                        f"SignedHeaders={signed}, Signature={signature}")
    return request


def make_deleter(endpoint, access_key, secret_key, region, opener=urllib.request.urlopen, batch=1000):
    def delete(paths):
        deleted = 0
        by_bucket = {}
        for path in paths:
            bucket, key = path.split("/", 1)
            by_bucket.setdefault(bucket, []).append(key)
        for bucket, keys in by_bucket.items():
            for start in range(0, len(keys), batch):
                chunk = keys[start:start + batch]
                with opener(delete_request(endpoint, bucket, chunk, access_key, secret_key, region), timeout=120) as response:
                    text = response.read().decode()
                if "<Error>" in text:
                    raise RuntimeError("DeleteObjects reported errors: " + text[:500])
                deleted += len(chunk)
        return deleted
    return delete


def references(query, table):
    schema, name = TABLE_RE.fullmatch(table).groups()
    quoted = lambda suffix: f'iceberg.{schema}."{name}${suffix}"'
    logged = [row[0] for row in query(f"SELECT file FROM {quoted('metadata_log_entries')} ORDER BY timestamp DESC")]
    lists = [row[0] for row in query(f"SELECT manifest_list FROM {quoted('snapshots')}")]
    manifests = [row[0] for row in query(f"SELECT path FROM {quoted('all_manifests')}")]
    if not logged:
        raise RuntimeError(f"{table}: no metadata log entries; refusing to clean")
    return logged[0], set(logged) | set(lists) | set(manifests)


def table_state(query, table):
    schema, name = TABLE_RE.fullmatch(table).groups()
    rows = query(f"SELECT count(*) FROM iceberg.{schema}.{name}")[0][0]
    snapshots = query(f'SELECT count(*) FROM iceberg.{schema}."{name}$snapshots"')[0][0]
    return dict(rows=int(rows), snapshots=int(snapshots))


def discover(query):
    tables = []
    for schema in ("bronze", "silver", "gold"):
        try:
            rows = query(f"SHOW TABLES FROM iceberg.{schema}")
        except RuntimeError:
            continue
        tables += [f"iceberg.{schema}.{row[0]}" for row in rows if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", row[0])]
    return tables


def clean(fs, query, table, *, min_age_hours, delete, deleter=None, now=None):
    from pyarrow import fs as pafs

    current, referenced = references(query, table)
    directory = strip_scheme(current).rsplit("/", 1)[0]
    if not directory.endswith("/metadata"):
        raise RuntimeError(f"{table}: unexpected metadata location {current}")
    infos = fs.get_file_info(pafs.FileSelector(directory, recursive=False))
    objects = [(i.path, i.size or 0, i.mtime.timestamp() if i.mtime else None)
               for i in infos if i.type == pafs.FileType.File]
    if strip_scheme(current) not in {path for path, _, _ in objects}:
        raise RuntimeError(f"{table}: current metadata {current} not found in listing; refusing to clean")
    chosen = candidates(objects, referenced, now=now or time.time(), min_age_hours=min_age_hours)
    if any(path == strip_scheme(current) for path, _ in chosen):
        raise RuntimeError(f"{table}: current metadata selected for deletion; refusing")
    report = dict(table=table, listed=len(objects), listed_bytes=sum(s for _, s, _ in objects),
                  referenced=len(referenced), candidates=len(chosen), candidate_bytes=sum(s for _, s in chosen),
                  deleted=0, dry_run=not delete)
    if delete and chosen:
        before = table_state(query, table)
        report["deleted"] = deleter([path for path, _ in chosen])
        after = table_state(query, table)
        report.update(before=before, after=after)
        if before != after:
            raise RuntimeError(f"{table}: table state changed after cleanup: {before} -> {after}")
    return report


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--table", action="append", dest="tables", help="iceberg.<ns>.<table>; default: all")
    parser.add_argument("--min-age-hours", type=float, default=72.0)
    parser.add_argument("--delete", action="store_true", help="delete the candidates (default: dry run)")
    parser.add_argument("--trino-url", default=os.environ.get("TRINO_URL", "http://trino:8080"))
    args = parser.parse_args(argv)
    for table in args.tables or ():
        if not TABLE_RE.fullmatch(table):
            parser.error(f"--table {table!r} must look like iceberg.silver.realtime_events")
    if args.min_age_hours < 24:
        parser.error("--min-age-hours must be at least 24")
    return args


def main(argv=None):
    from pyarrow import fs as pafs
    from spark.common.trino import query as trino_query

    args = parse_args(argv)
    endpoint = urlsplit(os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
    fs = pafs.S3FileSystem(access_key=os.environ["MINIO_ACCESS_KEY"], secret_key=os.environ["MINIO_SECRET_KEY"],
                           endpoint_override=endpoint.netloc, scheme=endpoint.scheme or "http",
                           region=os.environ.get("MINIO_REGION", "us-east-1"))
    query = lambda sql: trino_query(args.trino_url, sql, timeout=600)
    deleter = make_deleter(os.environ.get("MINIO_ENDPOINT", "http://minio:9000"), os.environ["MINIO_ACCESS_KEY"],
                           os.environ["MINIO_SECRET_KEY"], os.environ.get("MINIO_REGION", "us-east-1"))
    totals = dict(tables=0, candidates=0, candidate_bytes=0, deleted=0)
    for table in args.tables or discover(query):
        report = clean(fs, query, table, min_age_hours=args.min_age_hours, delete=args.delete, deleter=deleter)
        print(json.dumps(report, sort_keys=True), flush=True)
        totals["tables"] += 1
        for key in ("candidates", "candidate_bytes", "deleted"):
            totals[key] += report[key]
    print(json.dumps(dict(job="iceberg_metadata_cleanup_summary", dry_run=not args.delete, **totals)), flush=True)


if __name__ == "__main__":
    main()

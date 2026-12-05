"""Safety rules of scripts/iceberg_metadata_cleanup.py with fake S3/Trino (no services)."""
import io
import types
import unittest

from scripts import iceberg_metadata_cleanup as job

UUID = "07625226-0693-40bb-94b3-cdcc2a5c2045"
NOW = 2_000_000_000.0
OLD = NOW - 100 * 3600
NEW = NOW - 1 * 3600
BASE = "warehouse/silver/realtime_events/metadata/"


class CandidateTests(unittest.TestCase):
    def test_only_old_unreferenced_metadata_files(self):
        objects = [
            (BASE + f"06048-{UUID}.metadata.json", 10, OLD),       # current: referenced
            (BASE + f"06000-{UUID}.metadata.json", 20, OLD),       # orphan, old
            (BASE + f"06047-{UUID}.metadata.json", 30, NEW),       # orphan but too new
            (BASE + f"snap-1-1-{UUID}.avro", 40, OLD),             # orphan manifest list
            (BASE + f"{UUID}-m0.avro", 50, OLD),                   # referenced manifest
            (BASE + "notes.txt", 60, OLD),                         # not Iceberg metadata
            (BASE + f"00001-{UUID}.metadata.json", 70, None),      # unknown age
        ]
        referenced = {"s3://" + BASE + f"06048-{UUID}.metadata.json", "s3a://" + BASE + f"{UUID}-m0.avro"}
        chosen = job.candidates(objects, referenced, now=NOW, min_age_hours=72)
        self.assertEqual(chosen, [(BASE + f"06000-{UUID}.metadata.json", 20), (BASE + f"snap-1-1-{UUID}.avro", 40)])

    def test_args_refuse_short_age_and_bad_tables(self):
        for bad in (["--min-age-hours", "6"], ["--table", "iceberg.silver.x;DROP"], ["--table", "other.silver.x"]):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                job.parse_args(bad)
        self.assertFalse(job.parse_args([]).delete)


class DeleteRequestTests(unittest.TestCase):
    def test_signed_delete_objects_request_is_deterministic(self):
        request = job.delete_request("http://minio:9000", "warehouse", ["a/b<1>.json", "c.avro"],
                                     "AK", "SK", "us-east-1", now=NOW)
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.full_url, "http://minio:9000/warehouse?delete=")
        body = request.data.decode()
        self.assertIn("<Key>a/b&lt;1&gt;.json</Key>", body)
        self.assertIn("<Quiet>true</Quiet>", body)
        auth = request.get_header("Authorization")
        self.assertTrue(auth.startswith("AWS4-HMAC-SHA256 Credential=AK/20330518/us-east-1/s3/aws4_request"))
        self.assertIn("SignedHeaders=content-md5;host;x-amz-content-sha256;x-amz-date", auth)
        again = job.delete_request("http://minio:9000", "warehouse", ["a/b<1>.json", "c.avro"],
                                   "AK", "SK", "us-east-1", now=NOW)
        self.assertEqual(auth, again.get_header("Authorization"))

    def test_deleter_batches_and_fails_on_reported_errors(self):
        sent = []

        def opener(request, timeout):
            sent.append(request.data.decode().count("<Object>"))
            body = b"<DeleteResult></DeleteResult>" if len(sent) < 3 else b"<DeleteResult><Error><Key>x</Key></Error></DeleteResult>"
            return io.BytesIO(body)

        delete = job.make_deleter("http://minio:9000", "AK", "SK", "us-east-1", opener=opener, batch=2)
        self.assertEqual(delete(["warehouse/a", "warehouse/b", "warehouse/c", "warehouse/d"]), 4)
        self.assertEqual(sent, [2, 2])
        with self.assertRaises(RuntimeError):
            delete(["warehouse/e"])


class FakeFs:
    def __init__(self, paths):
        self.paths = paths

    def get_file_info(self, selector):
        from pyarrow import fs as pafs
        return [types.SimpleNamespace(path=p, size=s, mtime=types.SimpleNamespace(timestamp=lambda m=m: m),
                                      type=pafs.FileType.File) for p, s, m in self.paths]


def fake_query(current, rows_after=5):
    state = {"rows": 5}

    def query(sql):
        if "metadata_log_entries" in sql:
            return [["s3://" + current]]
        if "$snapshots" in sql and "count" in sql:
            return [[3]]
        if "$snapshots" in sql or "all_manifests" in sql:
            return []
        if "count(*)" in sql:
            value = state["rows"]
            state["rows"] = rows_after
            return [[value]]
        raise AssertionError(sql)
    return query


class CleanTests(unittest.TestCase):
    def setUp(self):
        try:
            import pyarrow  # noqa: F401
        except ImportError:
            self.skipTest("pyarrow is required")

    def test_dry_run_reports_and_deletes_nothing(self):
        current = BASE + f"06048-{UUID}.metadata.json"
        fs = FakeFs([(current, 1, OLD), (BASE + f"06000-{UUID}.metadata.json", 9, OLD)])
        report = job.clean(fs, fake_query(current), "iceberg.silver.realtime_events", min_age_hours=72,
                           delete=False, deleter=lambda paths: self.fail("dry run deleted"), now=NOW)
        self.assertEqual((report["candidates"], report["candidate_bytes"], report["deleted"]), (1, 9, 0))

    def test_refuses_when_current_metadata_is_not_listed(self):
        current = BASE + f"06048-{UUID}.metadata.json"
        fs = FakeFs([(BASE + f"06000-{UUID}.metadata.json", 9, OLD)])
        with self.assertRaises(RuntimeError):
            job.clean(fs, fake_query(current), "iceberg.silver.realtime_events", min_age_hours=72, delete=True,
                      deleter=lambda paths: len(paths), now=NOW)

    def test_fails_loudly_if_table_state_changes(self):
        current = BASE + f"06048-{UUID}.metadata.json"
        fs = FakeFs([(current, 1, OLD), (BASE + f"06000-{UUID}.metadata.json", 9, OLD)])
        with self.assertRaises(RuntimeError):
            job.clean(fs, fake_query(current, rows_after=4), "iceberg.silver.realtime_events", min_age_hours=72,
                      delete=True, deleter=lambda paths: len(paths), now=NOW)


if __name__ == "__main__":
    unittest.main()

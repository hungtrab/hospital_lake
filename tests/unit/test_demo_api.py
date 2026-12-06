from datetime import datetime, timezone

import pytest

from dashboard.hospital import demo_api


@pytest.mark.parametrize("sql", [
    "SELECT 1", "with x as (select 1) select * from x", "SHOW TABLES FROM iceberg.silver",
    "describe iceberg.gold.icu_occupancy", "SELECT 'drop table x' AS text", "SELECT * FROM system.tables",
])
def test_read_only_sql_is_accepted(sql):
    assert demo_api.check_read_only(sql + ";") == sql


@pytest.mark.parametrize("sql", [
    "DROP TABLE iceberg.bronze.patients_raw", "INSERT INTO t VALUES (1)", "SELECT 1; DROP TABLE t",
    "ALTER TABLE t ADD COLUMN c int", "", "x" * 4001, "SELECT * FROM t; SELECT 2",
    "CALL iceberg.system.expire_snapshots('a')", "SET SESSION x = 1",
])
def test_writes_and_multiple_statements_are_rejected(sql):
    with pytest.raises(ValueError):
        demo_api.check_read_only(sql)


def test_literals():
    assert demo_api._literal(None) == "NULL"
    assert demo_api._literal("O'Brien") == "'O''Brien'"
    assert demo_api._literal(True) == "TRUE" and demo_api._literal(3) == "3"
    assert demo_api._literal(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)) == \
        "TIMESTAMP '2026-01-02 03:04:05.000000 UTC'"


def test_example_batch_is_isolated_and_dirty():
    batch_id, data = demo_api.example_batch(now=1_765_000_000, seed_slot=7)
    assert batch_id == "web-demo-1765000000-000007"
    patients = [r["patient_id"] for r in data["patients"]]
    assert len(patients) == 15 and all(p.startswith("P9") for p in patients)
    assert all(r["encounter_id"].startswith("E9") for r in data["encounters"])
    assert all(r["full_name"] and r["national_id"].startswith("000") for r in data["patients"])
    again_id, again = demo_api.example_batch(now=1_765_000_000, seed_slot=7)
    assert again == data  # deterministic per second


def test_preview_rejects_arbitrary_names():
    for name in ("bronze.patients_raw; DROP", "system.runtime", "silver", "gold.x y"):
        with pytest.raises(ValueError):
            demo_api.preview(None, name)


def test_clickhouse_reads_at_most_max_rows(monkeypatch):
    seen = {}

    class Response:
        def __init__(self, n): self.lines = [b'["n"]\n', b'["UInt64"]\n'] + [b"[%d]\n" % i for i in range(n)]
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def readline(self, limit=-1):
            seen["read"] = seen.get("read", 0) + 1
            return self.lines[seen["read"] - 1] if seen["read"] <= len(self.lines) else b""

    def fake_open(request, timeout):
        seen["url"] = request.full_url
        return Response(10_000)
    monkeypatch.setattr(demo_api.urllib.request, "urlopen", fake_open)
    client = type("C", (), dict(url="http://ch:8123", user="u", password="p"))()
    result = demo_api.clickhouse_table(client, "SELECT number AS n FROM numbers(10000) --")
    assert result["columns"] == ["n"] and len(result["rows"]) == 200 and result["truncated"]
    assert seen["read"] == 203  # stopped reading the stream
    query = demo_api.urllib.parse.parse_qs(demo_api.urllib.parse.urlsplit(seen["url"]).query)
    assert query["max_execution_time"] == ["20"] and query["query"][0].endswith("--\nFORMAT JSONCompactEachRowWithNamesAndTypes")


class _Stream:
    def __init__(self, lines): self.lines = list(lines)
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def readline(self, limit=-1): return self.lines.pop(0)[:limit] if self.lines else b""
    def read(self, limit=-1): return b"".join(self.lines)[:limit]


def _client():
    return type("C", (), dict(url="http://ch:8123", user="u", password="p"))()


def test_clickhouse_refuses_oversized_rows(monkeypatch):
    big = b'["' + b"x" * (demo_api.MAX_BYTES + 10) + b'"]\n'
    monkeypatch.setattr(demo_api.urllib.request, "urlopen", lambda r, timeout: _Stream([b'["a"]\n', b'["String"]\n', big]))
    with pytest.raises(ValueError, match="larger than"):
        demo_api.clickhouse_table(_client(), "SELECT groupArray(number) FROM numbers(50000000)")


def test_clickhouse_mid_stream_error_is_an_error(monkeypatch):
    lines = [b'["n"]\n', b'["UInt64"]\n', b"[1]\n", b'Code: 395. DB::Exception: boom\n']
    monkeypatch.setattr(demo_api.urllib.request, "urlopen", lambda r, timeout: _Stream(lines))
    with pytest.raises(ValueError, match="boom"):
        demo_api.clickhouse_table(_client(), "SELECT throwIf(number = 1, 'boom') FROM numbers(3)")


def test_trino_refuses_oversized_pages_and_cancels(monkeypatch):
    calls = []

    def fake_open(request, timeout):
        calls.append(request.get_method())
        if request.get_method() == "DELETE":
            return _Stream([b""])
        if len(calls) == 1:
            return _Stream([b'{"nextUri": "http://trino:8080/v1/statement/q/1", "columns": [{"name": "a"}], "data": []}'])
        return _Stream([b"x" * (demo_api.MAX_BYTES + 10)])
    monkeypatch.setattr(demo_api.urllib.request, "urlopen", fake_open)
    with pytest.raises(ValueError, match="larger than"):
        demo_api.trino_table("http://trino:8080", "SELECT array_agg(x) FROM t")
    assert calls[-1] == "DELETE"


def test_trino_console_user_is_read_only_in_access_rules():
    import json, pathlib
    rules = json.loads(pathlib.Path("infra/docker/trino/rules.json").read_text())
    console = [r for r in rules["catalogs"] if r.get("user") == "hospital-demo-console"]
    assert {r.get("allow") for r in console} <= {"read-only", "none"}
    assert {r.get("catalog") for r in console if r.get("allow") == "read-only"} == {"lakehouse", "system"}
    catalog = pathlib.Path("infra/docker/trino/catalog/lakehouse.properties").read_text()
    assert "iceberg.security=read-only" in catalog
    assert rules["system_session_properties"][0] == {"user": "hospital-demo-console", "allow": False}
    assert rules["catalog_session_properties"][0] == {"user": "hospital-demo-console", "allow": False}

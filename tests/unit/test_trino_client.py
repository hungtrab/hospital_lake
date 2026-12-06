import io
import json

import pytest

from spark.common import trino


class _Response(io.BytesIO):
    def __enter__(self): return self
    def __exit__(self, *a): return False


def test_query_cancels_on_timeout(monkeypatch):
    calls = []

    def fake_open(request, timeout):
        calls.append((request.get_method(), request.full_url))
        if request.get_method() == "DELETE":
            return _Response(b"")
        if len(calls) == 1:
            return _Response(json.dumps({"nextUri": "http://trino:8080/v1/statement/executing/q/1"}).encode())
        raise TimeoutError("timed out")
    monkeypatch.setattr(trino.urllib.request, "urlopen", fake_open)
    with pytest.raises(TimeoutError):
        trino.query("http://trino:8080", "SELECT 1", timeout=5)
    assert calls[-1] == ("DELETE", "http://trino:8080/v1/statement/executing/q/1")


def test_query_returns_rows_without_cancelling(monkeypatch):
    pages = [{"nextUri": "http://trino:8080/v1/statement/executing/q/1", "data": [[1]]}, {"data": [[2]]}]
    calls = []

    def fake_open(request, timeout):
        calls.append(request.get_method())
        return _Response(json.dumps(pages[len(calls) - 1]).encode())
    monkeypatch.setattr(trino.urllib.request, "urlopen", fake_open)
    assert trino.query("http://trino:8080", "SELECT 1") == [[1], [2]]
    assert "DELETE" not in calls

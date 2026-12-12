"""Command line of the history from real admissions and its shard tasks."""
import datetime as dt

import pytest

from spark.batch import generate_distributed, run_pipeline


class _Spark:
    """Runs the shard function in this process."""

    class sparkContext:
        class _Jobs(list):
            def map(self, function):
                return _Spark.sparkContext._Jobs(function(item) for item in self)

            def collect(self):
                return list(self)

        @classmethod
        def parallelize(cls, items, slices):
            assert slices == len(items)
            return cls._Jobs(items)


def test_every_shard_knows_the_end_of_the_whole_history(monkeypatch):
    seen = []
    monkeypatch.setattr(generate_distributed, "_clear_target", lambda spark, target: None)
    monkeypatch.setattr(generate_distributed, "write_history_shard",
                        lambda task, target: seen.append((task, target)) or dict(rows=5, bytes=7, seconds=1.0))
    report = generate_distributed.generate_history(
        _Spark, admissions="s3a://w/a", first=dt.date(2025, 1, 1), last=dt.date(2025, 1, 20), days_per_shard=14, seed=3,
        scale=2, landing_uri="s3a://w/landing/", batch_id="h1")
    assert [(task["first"], task["last"], task["history_end"], task["scale"]) for task, _ in seen] == [
        ("2025-01-01", "2025-01-14", "2025-01-20", 2), ("2025-01-15", "2025-01-20", "2025-01-20", 2)]
    assert {target for _, target in seen} == {"s3a://w/landing/h1"} and report["rows"] == 10


@pytest.mark.parametrize("arguments", [
    ["--real-admissions", "s3a://w/a", "--history-end", "2026-12-11"],                                    # no landing
    ["--real-admissions", "s3a://w/a", "--landing-uri", "s3a://w/l"],                                     # no end
    ["--real-admissions", "s3a://w/a", "--landing-uri", "s3a://w/l", "--history-end", "2026-12-11", "--shard-patients", "5"],
])
def test_incomplete_history_arguments_stop_before_spark(monkeypatch, arguments):
    monkeypatch.delenv("BATCH_LANDING_URI", raising=False)
    monkeypatch.setattr("sys.argv", ["run_pipeline", *arguments])
    monkeypatch.setattr(run_pipeline, "create_spark_session", lambda *a, **k: pytest.fail("Spark started"))
    with pytest.raises(SystemExit):
        run_pipeline.main()

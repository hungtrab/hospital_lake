"""--silver-entities: rebuild only some Silver tables, then Gold (resume of a stopped rebuild)."""
import json
import subprocess
import sys
from unittest import mock

import pytest

from spark.batch import bronze_to_silver, run_pipeline


def _run(monkeypatch, argv):
    calls = {}
    monkeypatch.setattr(sys, "argv", ["run_pipeline", *argv])
    monkeypatch.setattr(run_pipeline, "SparkConfig", mock.MagicMock())
    monkeypatch.setattr(run_pipeline, "create_spark_session", lambda *a, **k: mock.MagicMock())
    monkeypatch.setattr(run_pipeline, "bootstrap_bronze", lambda *a, **k: None)
    monkeypatch.setattr(run_pipeline, "silver", lambda spark, names: calls.setdefault("silver", list(names)))
    monkeypatch.setattr(run_pipeline, "gold", lambda args: calls.setdefault("gold", True))
    run_pipeline.main()
    return calls


def test_only_selected_silver_tables_are_rebuilt_then_gold(monkeypatch, capsys):
    calls = _run(monkeypatch, ["--start-at", "silver", "--silver-entities", "bed_events", "medications", "vitals"])
    assert calls == {"silver": ["bed_events", "medications", "vitals"], "gold": True}
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert summary["silver_entities"] == ["bed_events", "medications", "vitals"]


def test_default_rebuilds_every_silver_table(monkeypatch, capsys):
    assert _run(monkeypatch, ["--start-at", "silver"])["silver"] == list(bronze_to_silver.ENTITY_NAMES)


@pytest.mark.parametrize("module", ["spark.batch.run_pipeline", "scripts.k8s"])
def test_unknown_table_is_rejected(module):
    action = ["batch"] if module == "scripts.k8s" else []
    result = subprocess.run([sys.executable, "-m", module, *action, "--silver-entities", "nope"],
                            capture_output=True, text=True)
    assert result.returncode == 2 and "invalid choice" in result.stderr


def test_k8s_choices_match_silver_entities():
    help_text = subprocess.run([sys.executable, "-m", "scripts.k8s", "--help"], capture_output=True, text=True).stdout
    for name in bronze_to_silver.ENTITY_NAMES:
        assert name in help_text

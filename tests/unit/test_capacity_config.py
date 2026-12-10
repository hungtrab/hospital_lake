"""The bed numbers in .env.example must match the data they describe."""
from pathlib import Path

from generators.stream_generator.provincial import HOSPITALS
from scripts.grafana_smoke import env_file
from spark.batch.silver_to_gold import parse_beds_per_1000
from spark.common.normalization import CANONICAL_DEPARTMENTS

ROOT = Path(__file__).resolve().parents[2]
SETTINGS = env_file(ROOT / ".env.example")


def test_realtime_icu_beds_match_the_simulated_hospital():
    hospital = HOSPITALS[SETTINGS["SIM_PROFILE"]]
    assert int(SETTINGS["REALTIME_ICU_BEDS"]) == hospital.beds["ICU"]


def test_gold_beds_cover_every_canonical_department():
    ratios = parse_beds_per_1000(SETTINGS["GOLD_BEDS_PER_1000_PATIENTS"])
    assert set(ratios) == set(CANONICAL_DEPARTMENTS)
    assert not SETTINGS.get("GOLD_BED_CAPACITIES")   # fixed capacities would override the ratios

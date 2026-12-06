import pyarrow.parquet as pq
import pytest

from generators.batch_generator.generate import main as generate
from spark.batch.generate_distributed import shard_plan


def test_shard_plan_covers_every_patient_once():
    plan = shard_plan(2_500, 1_000, 42)
    assert [(t["offset"], t["patients"], t["prefix"]) for t in plan] == [
        (0, 1000, "0000"), (1000, 1000, "0001"), (2000, 500, "0002")]
    assert len({t["seed"] for t in plan}) == 3
    with pytest.raises(ValueError):
        shard_plan(100_000, 10, 1)  # more than 9,999 shards


def test_shards_do_not_collide(tmp_path):
    ids = {"patients": [], "encounters": [], "lab_results": [], "medications": []}
    for task in shard_plan(400, 200, 7):
        out = tmp_path / str(task["shard"])
        generate(["--patients", str(task["patients"]), "--seed", str(task["seed"]),
                  "--patient-offset", str(task["offset"]), "--id-prefix", task["prefix"], "--output-dir", str(out)])
        for entity, column in (("patients", "patient_id"), ("encounters", "encounter_id"),
                               ("lab_results", "lab_result_id"), ("medications", "medication_id")):
            ids[entity] += pq.read_table(out / f"{entity}.parquet", columns=[column]).column(0).to_pylist()
    assert len(set(ids["patients"])) == 400 and min(ids["patients"]) == "P00000001"
    # Injected duplicates repeat an ID inside a shard; distinct IDs never cross shards.
    for entity in ("encounters", "lab_results", "medications"):
        shard0 = {i for i in ids[entity] if i[1:5] == "0000"}
        shard1 = {i for i in ids[entity] if i[1:5] == "0001"}
        assert shard0 and shard1 and not shard0 & shard1

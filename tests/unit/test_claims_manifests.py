import pytest

from scripts import k8s


@pytest.mark.parametrize("step", k8s.CLAIMS_STEPS)
def test_every_step_runs_its_own_job_with_the_given_image(step):
    *others, job = k8s.claims_objects(step, "registry/spark:abc")
    assert job["kind"] == "SparkApplication" and job["metadata"]["name"] == f"claims-{step}"
    assert job["spec"]["image"] == "registry/spark:abc"
    assert (k8s.ROOT / job["spec"]["mainApplicationFile"].removeprefix("local:///opt/hospital-lake/")).is_file()
    assert [other["kind"] for other in others] == (["KafkaTopic", "Service"] if step == "stream" else [])


def test_the_evening_job_runs_the_same_fold_as_the_manual_step():
    schedule = k8s.claims_schedule("registry/spark:abc")
    *_, job = k8s.claims_objects("fold", "registry/spark:abc")
    assert schedule["kind"] == "ScheduledSparkApplication" and schedule["spec"]["concurrencyPolicy"] == "Forbid"
    assert schedule["spec"]["template"] == job["spec"]

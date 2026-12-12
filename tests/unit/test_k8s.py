import json
from unittest.mock import patch

import pytest

from scripts import k8s


def observation(state, submission='new', executors=2):
    return json.dumps({'status': {'applicationState': {'state': state},
                                  'submissionID': submission,
                                  'executorState': {f'exec-{n}': 'RUNNING' for n in range(executors)}}})


def test_scale_waits_for_replacement_submission_and_requested_executors():
    responses=[observation('RUNNING','old',2), observation('RUNNING','new',2),
               observation('RUNNING','new',4)]
    with patch.object(k8s,'kubectl',side_effect=responses) as get, patch.object(k8s.time,'sleep'):
        k8s.wait_application('hospital-stream','RUNNING',previous_submission='old',expected_executors=4)
    assert get.call_count==3


def test_submission_retries_are_not_terminal_but_failed_is():
    with patch.object(k8s,'kubectl',side_effect=[observation('SUBMISSION_FAILED'),observation('RUNNING')]), \
            patch.object(k8s.time,'sleep'):
        k8s.wait_application('hospital-stream','RUNNING')
    with patch.object(k8s,'kubectl',return_value=observation('FAILED')):
        with pytest.raises(RuntimeError,match='FAILED'):
            k8s.wait_application('hospital-stream','RUNNING')


def test_stale_status_does_not_wait_forever():
    with patch.object(k8s,'kubectl',return_value=observation('RUNNING','old')), \
            patch.object(k8s.time,'monotonic',side_effect=[0,0,2]),patch.object(k8s.time,'sleep'):
        with pytest.raises(TimeoutError):
            k8s.wait_application('hospital-stream','RUNNING',timeout=1,previous_submission='old')


def test_defaulted_fields_do_not_force_an_unnecessary_resubmission():
    desired={'executor':{'instances':2},'deps':{'packages':['one']}}
    actual={'executor':{'instances':2,'cores':1},'deps':{'packages':['one']},'other':'default'}
    assert k8s.spec_matches(actual,desired)
    assert not k8s.spec_matches(actual,dict(desired,executor={'instances':4}))


def test_batch_like_jobs_point_at_scripts_in_the_image():
    # The Spark image copies spark/ and sql/ to /opt/hospital-lake (infra/docker/spark/Dockerfile).
    assert set(k8s.SPARK_JOBS) == {'mongo-backfill', 'compact', 'compact-live', 'gold', 'ml', 'nightly'}
    for script in k8s.SPARK_JOBS.values():
        assert (k8s.ROOT / script).is_file(), script


def test_views_are_sent_to_trino_on_stdin():
    with patch.object(k8s, 'kubectl') as kubectl:
        k8s.trino_views()
    args, kwargs = kubectl.call_args
    assert args == ('exec', '-i', 'deploy/trino', '--', 'trino')
    assert 'CREATE OR REPLACE VIEW iceberg.gold.department_daily_unified' in kwargs['body']


def test_close_run_discharges_only_open_visits_of_that_run():
    rows = 'ES261205123013-000000005\tPS261205123013-00000005\tICU\n'
    with patch.object(k8s, 'kubectl', side_effect=[rows, None]) as kubectl:
        k8s.close_run('261205123013')
    query = kubectl.call_args_list[0].args[-1]
    assert "encounter_id LIKE 'ES261205123013-%'" in query
    assert "seen_admission AND event_type <> 'DISCHARGE'" in query
    args, kwargs = kubectl.call_args_list[1]
    assert args[:3] == ('exec', '-i', 'deploy/hospital-api')
    assert args[-1] == 'generators.stream_generator.close_visits'
    assert kwargs['body'] == rows


def test_close_run_rejects_unsafe_run_ids_and_skips_empty_runs():
    for run_id in (None, '', "x' OR 1=1 --", 'a%', 'a' * 25):
        with pytest.raises(SystemExit):
            k8s.close_run(run_id)
    with patch.object(k8s, 'kubectl', return_value='') as kubectl:
        k8s.close_run('261205123013')
    assert kubectl.call_count == 1


def test_handover_selects_one_patient_group_and_pipes_to_the_simulator():
    visits = 'V\tE0000000000007\tP00000007\ticu\tICU\t2026-08-30 10:00:00.000000 UTC\n'
    patients = 'P\tP00000007\nP\tP00000007\n'
    with patch.object(k8s, 'kubectl', side_effect=[visits, patients, None]) as kubectl:
        k8s.handover()
    first, second = (c.args[-1] for c in kubectl.call_args_list[:2])
    assert 'discharge_time IS NULL' in first and k8s.HANDOVER_SHARD in first
    assert 'silver.patients' in second and k8s.HANDOVER_SHARD in second
    args, kwargs = kubectl.call_args_list[2]
    assert args[:3] == ('exec', '-i', 'deploy/hospital-api')
    assert args[-1] == 'generators.stream_generator.handover'
    assert kwargs['body'].splitlines()[0].startswith('V\tE0000000000007')


def test_nightly_schedule_for_gke_drops_node_volumes_and_pins_the_image():
    obj = k8s.nightly_schedule(gke_target=True, executors=3, image_ref='registry/spark:abc123')
    template = obj['spec']['template']
    assert (obj['kind'], obj['spec']['schedule']) == ('ScheduledSparkApplication', '17 1 * * *')
    assert template['image'] == 'registry/spark:abc123'
    assert 'volumes' not in template and 'volumeMounts' not in template['driver']
    assert template['executor']['instances'] == 3


def test_nightly_schedule_for_kind_keeps_the_local_image_and_volume():
    obj = k8s.nightly_schedule(gke_target=False, executors=2, image_ref='hospital-lake/spark:completion')
    assert obj['spec']['template']['volumes'][0]['name'] == 'spark-state'


def configured(**chosen):
    """hospital-config as a GKE deploy writes it, with the example settings underneath."""
    settings = {**k8s.env_file(k8s.ROOT / '.env.example'), 'HOSPITAL_WEB_USER': 'u', 'HOSPITAL_WEB_PASSWORD': 'p',
                'HOSPITAL_SERVICE_TOKEN': 's', 'HOSPITAL_ADMIN_TOKEN': 'a', **chosen}
    maps = {}
    with patch.object(k8s, 'configmap', lambda name, data: maps.update({name: data})), \
            patch.object(k8s, 'apply'), patch.object(k8s, 'TARGET', 'gke'), patch.object(k8s.gke, 'htpasswd', return_value='h'):
        k8s.configure(settings)
    return maps['hospital-config']


def test_a_deploy_uses_the_first_catalog_unless_the_settings_name_another():
    config = configured()
    assert config['ICEBERG_CATALOG_URI'] == 'http://iceberg-rest:8181'
    assert config['REALTIME_CHECKPOINT_LOCATION'] == k8s.gke.CHECKPOINT_URI
    assert config['KAFKA_STARTING_OFFSETS'] == 'earliest'


def test_a_deploy_keeps_the_lakehouse_named_in_the_settings():
    config = configured(LAKEHOUSE='next')
    assert config['ICEBERG_CATALOG_URI'] == 'http://iceberg-next:8181'
    assert config['ICEBERG_WAREHOUSE'] == 's3://warehouse/next/'
    assert config['REALTIME_CHECKPOINT_LOCATION'] == 's3a://warehouse/next/_checkpoints/realtime'
    assert config['BATCH_LANDING_URI'] == 's3a://warehouse/next/_landing'
    assert config['KAFKA_STARTING_OFFSETS'] == 'latest'    # the topic still holds the events of the first one
    with pytest.raises(SystemExit):
        configured(LAKEHOUSE='../x')

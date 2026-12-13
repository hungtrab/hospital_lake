"""StreamMetrics HTTP endpoint and Kafka end-offset probe with a fake py4j gateway (no JVM, no Kafka)."""
import json
import unittest
import urllib.error
import urllib.request
from types import SimpleNamespace

from spark.common.stream_metrics import StreamMetrics

PROGRESS = dict(batchId=4, timestamp="2026-12-13T10:00:00.000Z", durationMs={"triggerExecution": 1500},
                numInputRows=30, inputRowsPerSecond=3.0, processedRowsPerSecond=20.0, stateOperators=[],
                sources=[dict(endOffset=json.dumps({"hospital.events": {"0": 90, "1": 40}}))])


class JavaMap(dict):
    """Enough of java.util.Map / HashMap for the probe: put and entrySet."""

    def put(self, key, value):
        self[key] = value

    def entrySet(self):
        return [SimpleNamespace(getKey=lambda k=k: k, getValue=lambda v=v: v) for k, v in self.items()]


class TopicPartition(tuple):
    def __new__(cls, topic, partition):
        return super().__new__(cls, (topic, partition))

    def topic(self):
        return self[0]

    def partition(self):
        return self[1]


class Future:
    def __init__(self, value):
        self.value = value

    def get(self):
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


class FakeAdmin:
    def __init__(self, partitions, ends, error=None):
        self.partitions, self.ends, self.error = partitions, ends, error
        self.closed = False
        self.described = None

    def describeTopics(self, topics):
        self.described = list(topics)
        descriptions = JavaMap({topic: SimpleNamespace(partitions=lambda t=topic: [
            SimpleNamespace(partition=lambda p=p: p) for p in range(self.partitions[t])]) for topic in topics})
        value = self.error or descriptions
        return SimpleNamespace(allTopicNames=lambda: Future(value))

    def listOffsets(self, requested):
        offsets = JavaMap({key: SimpleNamespace(offset=lambda o=self.ends[key]: o) for key in requested})
        return SimpleNamespace(all=lambda: Future(offsets))

    def close(self):
        self.closed = True


def fake_spark(admin):
    properties = {}

    class Properties:
        def setProperty(self, key, value):
            properties[key] = value

    jvm = SimpleNamespace(
        java=SimpleNamespace(util=SimpleNamespace(Properties=Properties, ArrayList=list_with_add, HashMap=JavaMap)),
        org=SimpleNamespace(apache=SimpleNamespace(kafka=SimpleNamespace(
            clients=SimpleNamespace(admin=SimpleNamespace(
                AdminClient=SimpleNamespace(create=lambda props: admin),
                OffsetSpec=SimpleNamespace(latest=lambda: "latest"))),
            common=SimpleNamespace(TopicPartition=TopicPartition)))))
    return SimpleNamespace(_jvm=jvm, properties=properties)


class list_with_add(list):  # java.util.ArrayList
    def add(self, value):
        self.append(value)


def streams(*queries):
    return SimpleNamespace(streams=SimpleNamespace(active=list(queries)))


class StreamMetricsEndpointTests(unittest.TestCase):
    def start(self, admin, queries=1):
        spark = fake_spark(admin)
        metrics = StreamMetrics(spark, "kafka:29092", "hospital.events, hospital.other", port=0, queries=queries)
        self.addCleanup(metrics.close)
        return metrics, spark

    def get(self, metrics, path):
        port = metrics.server.server_address[1]
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as response:
            return response.headers["Content-Type"], response.read().decode()

    def test_admin_client_uses_short_timeouts(self):
        _, spark = self.start(FakeAdmin({}, {}))
        self.assertEqual(spark.properties, {"bootstrap.servers": "kafka:29092", "request.timeout.ms": "5000",
                                            "default.api.timeout.ms": "5000"})

    def test_before_any_refresh_the_stream_is_reported_inactive(self):
        metrics, _ = self.start(FakeAdmin({}, {}))
        _, body = self.get(metrics, "/metrics")
        self.assertIn("hospital_stream_active 0", body)
        self.assertIn("hospital_kafka_probe_success 0", body)

    def test_refresh_reports_lag_against_the_log_end_offsets(self):
        ends = {TopicPartition("hospital.events", 0): 100, TopicPartition("hospital.events", 1): 40,
                TopicPartition("hospital.other", 0): 7}
        admin = FakeAdmin({"hospital.events": 2, "hospital.other": 1}, ends)
        metrics, _ = self.start(admin)
        metrics.refresh(streams(SimpleNamespace(name="bronze", id=1, lastProgress=PROGRESS)))
        self.assertEqual(admin.described, ["hospital.events", "hospital.other"])     # names are trimmed
        content_type, body = self.get(metrics, "/metrics")
        self.assertTrue(content_type.startswith("text/plain"))
        self.assertIn("hospital_stream_active 1", body)
        self.assertIn("hospital_kafka_probe_success 1", body)
        self.assertIn('hospital_kafka_lag{query="bronze",topic="hospital.events",partition="0"} 10.0', body)
        self.assertIn('hospital_kafka_lag{query="bronze",topic="hospital.events",partition="1"} 0.0', body)
        self.assertIn('hospital_stream_last_completed_timestamp_seconds{query="bronze"}', body)

    def test_progress_endpoint_returns_the_last_progress_as_json(self):
        metrics, _ = self.start(FakeAdmin({"hospital.events": 1, "hospital.other": 1},
                                          {TopicPartition("hospital.events", 0): 1,
                                           TopicPartition("hospital.other", 0): 1}))
        metrics.refresh(streams(SimpleNamespace(name=None, id="abc", lastProgress=PROGRESS)))
        content_type, body = self.get(metrics, "/progress")
        self.assertEqual(content_type, "application/json")
        self.assertEqual(json.loads(body)["abc"]["batchId"], 4)       # unnamed query: keyed by id

    def test_unknown_paths_are_404(self):
        metrics, _ = self.start(FakeAdmin({}, {}))
        with self.assertRaises(urllib.error.HTTPError) as error:
            self.get(metrics, "/")
        self.assertEqual(error.exception.code, 404)

    def test_a_failed_kafka_probe_keeps_progress_but_drops_lag(self):
        admin = FakeAdmin({}, {}, error=RuntimeError("broker down"))
        metrics, _ = self.start(admin)
        with self.assertLogs("spark.common.stream_metrics", "ERROR"):
            metrics.refresh(streams(SimpleNamespace(name="bronze", id=1, lastProgress=PROGRESS)))
        _, body = self.get(metrics, "/metrics")
        self.assertIn("hospital_kafka_probe_success 0", body)
        self.assertIn('hospital_stream_batch_id{query="bronze"} 4.0', body)
        self.assertNotIn("hospital_kafka_lag{", body)

    def test_close_stops_the_server_and_the_admin_client(self):
        admin = FakeAdmin({}, {})
        spark = fake_spark(admin)
        metrics = StreamMetrics(spark, "kafka:29092", "t", port=0)
        port = metrics.server.server_address[1]
        metrics.close()
        self.assertTrue(admin.closed)
        with self.assertRaises(OSError):
            urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2)


if __name__ == "__main__":
    unittest.main()

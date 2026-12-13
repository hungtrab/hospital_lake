"""Reads the state of the GKE namespace and runs the few allowed repairs.

Plain HTTPS against the Kubernetes API with the pod's ServiceAccount
(infra/k8s/gke/ops-bot.yaml holds its rights), and Prometheus for the stream metrics.
"""
from __future__ import annotations

import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from ops.telegram_bot.checks import CRONJOBS, DEPLOYMENTS, FOLD, STORES, STREAM_APP, STREAM_QUERY

ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount"
SPARK = "/apis/sparkoperator.k8s.io/v1beta2"
STATE_MAP = "ops-bot-state"
RESTARTED = "hospital-lake/restarted-at"
RERUN_OF = "hospital-lake/rerun-of"
MONGO_FAILURE = "mongo_write=failed"


def seconds(value):
    if not value:
        return None
    # Kubernetes logs carry nanoseconds, which fromisoformat rejects.
    head, _, fraction = value.rstrip("Z").partition(".")
    return datetime.fromisoformat(f"{head}.{(fraction or '0')[:6].ljust(6, '0')}").replace(tzinfo=timezone.utc).timestamp()


def owner(item, kind):
    return next((o["name"] for o in item["metadata"].get("ownerReferences", []) if o["kind"] == kind), None)


def replicas(item):
    return dict(ready=item.get("status", {}).get("readyReplicas", 0), want=item["spec"].get("replicas", 1))


def application(item):
    status = item.get("status", {})
    return dict(name=item["metadata"]["name"], schedule=owner(item, "ScheduledSparkApplication"),
                state=status.get("applicationState", {}).get("state", ""),
                started=seconds(status.get("lastSubmissionAttemptTime")), finished=seconds(status.get("terminationTime")))


def job(item):
    ended = next((c for c in item.get("status", {}).get("conditions", [])
                  if c["type"] in ("Complete", "Failed") and c["status"] == "True"), None)
    return dict(cron=owner(item, "CronJob") or item["metadata"].get("labels", {}).get(RERUN_OF),
                started=seconds(item["metadata"]["creationTimestamp"]),
                finished=seconds(ended["lastTransitionTime"]) if ended else None,
                failed=bool(ended) and ended["type"] == "Failed")


def mongo_failures(log):
    """Times of the micro-batches that did not reach MongoDB, from timestamped log lines."""
    return [seconds(line.split(" ", 1)[0]) for line in log.splitlines() if MONGO_FAILURE in line]


class Cluster:
    def __init__(self):
        self.base = "https://kubernetes.default.svc"
        self.namespace = os.environ.get("NAMESPACE", "hospital-lake")
        self.prometheus = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")
        self.tls = ssl.create_default_context(cafile=f"{ACCOUNT}/ca.crt")

    def call(self, path, method="GET", body=None, kind="application/merge-patch+json", raw=False):
        with open(f"{ACCOUNT}/token", encoding="utf-8") as handle:  # read again: the kubelet rotates it
            headers = {"Authorization": f"Bearer {handle.read().strip()}"}
        data = None
        if body is not None:
            headers["Content-Type"] = kind
            data = json.dumps(body).encode()
        request = urllib.request.Request(self.base + path, data, headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=15, context=self.tls) as response:
                answer = response.read()
        except urllib.error.HTTPError as error:
            try:
                reason = json.load(error).get("message", "")
            except ValueError:
                reason = ""
            raise OSError(f"HTTP {error.code} {reason}"[:400]) from None
        return answer.decode(errors="replace") if raw else json.loads(answer)

    def path(self, api, resource):
        return f"{api}/namespaces/{self.namespace}/{resource}"

    def items(self, api, resource):
        return self.call(self.path(api, resource))["items"]

    def query(self, expression):
        url = f"{self.prometheus}/api/v1/query?" + urllib.parse.urlencode({"query": expression})
        with urllib.request.urlopen(url, timeout=10) as response:
            result = json.load(response)["data"]["result"]
        return float(result[0]["value"][1]) if result else None

    def stream(self):
        """None when Prometheus does not answer: that is its own problem, not the stream's."""
        try:
            lag = self.query(f"sum(hospital_kafka_lag{{query='{STREAM_QUERY}'}})")
            last = self.query(f"max(hospital_stream_last_completed_timestamp_seconds{{query='{STREAM_QUERY}'}})")
        except (OSError, ValueError, KeyError):
            return None
        return None if lag is None else dict(lag=lag, last_completed=last)

    def suspended(self, cronjob):
        return bool(self.call(self.path("/apis/batch/v1", f"cronjobs/{cronjob}"))["spec"].get("suspend"))

    def read_stream_log(self, state, now):
        since = max(60, int(now - state.get("log_read_at", now - 86400)) + 30)
        try:
            log = self.call(self.path("/api/v1", f"pods/{STREAM_APP}-driver/log")
                            + f"?timestamps=true&sinceSeconds={since}&limitBytes=20000000", raw=True)
        except OSError:
            return  # the driver is being replaced; the next check reads the same period again
        state["log_read_at"] = now
        state["mongo_failed_at"] = max([state.get("mongo_failed_at") or 0, *mongo_failures(log)]) or None

    def snapshot(self, state, now):
        """`state` is the bot's saved state: it keeps the last MongoDB failure and how far the log was read."""
        deployments = {d["metadata"]["name"]: replicas(d) for d in self.items("/apis/apps/v1", "deployments")}
        stores = {s["metadata"]["name"]: replicas(s) for s in self.items("/apis/apps/v1", "statefulsets")}
        for pods in self.items("/apis/core.strimzi.io/v1beta2", "strimzipodsets"):
            stores["kafka"] = dict(ready=pods.get("status", {}).get("readyPods", 0), want=len(pods["spec"]["pods"]))
        apps = [application(a) for a in self.items(SPARK, "sparkapplications")]
        self.read_stream_log(state, now)
        return dict(deployments={k: v for k, v in deployments.items() if k in DEPLOYMENTS},
                    stores={k: v for k, v in stores.items() if k in STORES}, apps=apps,
                    jobs=[job(j) for j in self.items("/apis/batch/v1", "jobs")],
                    suspended=[name for name in CRONJOBS if self.suspended(name)],
                    stream=self.stream(), mongo_failed_at=state.get("mongo_failed_at"))

    # --- repairs (the admission policies in ops-bot.yaml allow exactly these changes) ---

    def run(self, action, target):
        restarted = {"annotations": {RESTARTED: datetime.now(timezone.utc).isoformat(timespec="seconds")}}
        if action == "restart_deployment" and target in DEPLOYMENTS:
            self.call(self.path("/apis/apps/v1", f"deployments/{target}"), "PATCH",
                      {"spec": {"template": {"metadata": restarted}}})
        elif action == "restart_app" and (target == STREAM_APP or target.startswith(FOLD)):
            # A changed spec makes the Spark operator submit the application again.
            self.call(self.path(SPARK, f"sparkapplications/{target}"), "PATCH", {"spec": {"driver": restarted}})
        elif action == "rerun_cronjob" and target in CRONJOBS:
            cron = self.call(self.path("/apis/batch/v1", f"cronjobs/{target}"))
            self.call(self.path("/apis/batch/v1", "jobs"), "POST", kind="application/json", body={
                "apiVersion": "batch/v1", "kind": "Job",
                "metadata": {"name": f"{target}-bot-{int(time.time())}", "labels": {RERUN_OF: target}},
                "spec": {**cron["spec"]["jobTemplate"]["spec"], "ttlSecondsAfterFinished": 86400}})
        else:
            raise ValueError(f"action not allowed: {action} {target}")

    # --- saved state ---

    def load(self):
        data = self.call(self.path("/api/v1", f"configmaps/{STATE_MAP}")).get("data") or {}
        return json.loads(data.get("state", "{}"))

    def save(self, state):
        self.call(self.path("/api/v1", f"configmaps/{STATE_MAP}"), "PATCH",
                  {"data": {"state": json.dumps(state, sort_keys=True)}})

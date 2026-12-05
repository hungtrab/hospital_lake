"""The Kubernetes web gateway enforces the same rules as dashboard/hospital/worker.mjs.

Runs the real nginx image (hospital-lake/web:gke) in front of a header-echo
backend on a private Docker network. Opt in: RUN_WEB_GATEWAY_TESTS=1, after
`docker build -f infra/deploy/web.Dockerfile -t hospital-lake/web:gke .`.
"""
import base64
import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("RUN_WEB_GATEWAY_TESTS") != "1",
                                reason="set RUN_WEB_GATEWAY_TESTS=1")
IMAGE = os.environ.get("WEB_GATEWAY_IMAGE", "hospital-lake/web:gke")
ECHO = r'''
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def reply(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode() if n else ""
        data = json.dumps(dict(method=self.command, path=self.path, body=body,
                               headers={k.lower(): v for k, v in self.headers.items()})).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    do_GET = do_POST = reply
HTTPServer(("0.0.0.0", 8088), H).serve_forever()
'''


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, text=True, capture_output=True).stdout.strip()


@pytest.fixture(scope="module")
def gateway():
    suffix = uuid.uuid4().hex[:8]
    network, backend, web = f"hl-gw-{suffix}", f"hospital-api-{suffix}", f"hl-web-{suffix}"
    with tempfile.TemporaryDirectory() as tmp:
        auth = Path(tmp)/"auth"
        auth.mkdir()
        hashed = subprocess.run(["openssl", "passwd", "-apr1", "demo-pass"], check=True, text=True,
                                capture_output=True).stdout.strip()
        (auth/"htpasswd").write_text(f"admin:{hashed}\n")
        (Path(tmp)/"echo.py").write_text(ECHO)
        os.chmod(tmp, 0o755)
        docker("network", "create", network)
        try:
            docker("run", "-d", "--name", backend, "--network", network, "--network-alias", "hospital-api",
                   "-v", f"{tmp}/echo.py:/echo.py:ro", "python:3.12-slim", "python", "/echo.py")
            docker("run", "-d", "--name", web, "--network", network, "--add-host", "grafana:127.0.0.1",
                   "-p", "127.0.0.1::8080", "-e", "HOSPITAL_SERVICE_TOKEN=svc-token-1",
                   "-e", "HOSPITAL_ADMIN_TOKEN=admin-token-2", "-v", f"{auth}:/etc/nginx/auth:ro", IMAGE)
            port = docker("port", web, "8080/tcp").rsplit(":", 1)[1]
            base = f"http://127.0.0.1:{port}"
            for _ in range(120):  # gateway up and the echo backend answering
                try:
                    if call(base, "/api/status")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.5)
            else:
                raise RuntimeError(docker("logs", web, check=False))
            yield base
        finally:
            docker("rm", "-f", web, backend, check=False)
            docker("network", "rm", network, check=False)


def call(base, path, method="GET", *, login=True, origin=None, body=None):
    headers = {}
    if login:
        headers["Authorization"] = "Basic " + base64.b64encode(b"admin:demo-pass").decode()
    if origin:
        headers["Origin"] = origin
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


def test_login_is_required_except_health(gateway):
    assert call(gateway, "/healthz", login=False)[0] == 200
    for path in ("/", "/index.html", "/api/status", "/api/overview", "/api/manual"):
        assert call(gateway, path, login=False)[0] == 401, path
    # nginx evaluates the allow-list/Origin rules (rewrite phase) before the login
    # (access phase), so these answer 404/403 instead of 401; none reaches the API.
    assert call(gateway, "/api/simulation", login=False)[0] == 404
    assert call(gateway, "/api/simulation", "POST", login=False, origin=gateway, body={"enabled": True})[0] == 401


def test_static_site_has_security_headers(gateway):
    status, headers, body = call(gateway, "/")
    assert status == 200 and b"<html" in body.lower()
    assert "frame-ancestors 'none'" in headers["Content-Security-Policy"]
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert call(gateway, "/", method="POST", body={})[0] == 403


def test_read_api_gets_service_token_but_never_admin_or_login(gateway):
    status, _, body = call(gateway, "/api/overview?charts=1")
    seen = json.loads(body)
    assert status == 200 and seen["path"] == "/api/overview?charts=1"
    assert seen["headers"]["x-backend-token"] == "svc-token-1"
    assert seen["headers"].get("x-admin-token", "") == ""
    assert "authorization" not in seen["headers"]
    assert call(gateway, "/api/overview", method="POST", body={})[0] == 403


def test_control_requires_same_origin_and_carries_admin_token(gateway):
    assert call(gateway, "/api/simulation", method="POST", body={"enabled": True})[0] == 403
    assert call(gateway, "/api/simulation", method="POST", origin="https://evil.example",
                body={"enabled": True})[0] == 403
    status, _, body = call(gateway, "/api/simulation", method="POST", origin=gateway, body={"enabled": True})
    seen = json.loads(body)
    assert status == 200 and seen["method"] == "POST" and json.loads(seen["body"]) == {"enabled": True}
    assert seen["headers"]["x-admin-token"] == "admin-token-2"
    assert seen["headers"]["x-backend-token"] == "svc-token-1"


def test_allow_list_and_body_limit(gateway):
    assert call(gateway, "/api/simulation")[0] == 404          # GET is not a control call
    assert call(gateway, "/api/manual")[0] == 200              # listing is readable
    assert call(gateway, "/api/secret-admin")[0] == 404
    assert call(gateway, "/api/manual", method="POST", origin=gateway,
                body={"note": "x" * 2048})[0] == 413

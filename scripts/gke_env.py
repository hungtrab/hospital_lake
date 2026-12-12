"""Create the private GKE settings file with random secrets (once).

    python -m scripts.gke_env --project <project-id> --web-ip <static-ip> [--start-date YYYY-MM-DD]

Writes results/gke/gke.env with mode 600 and never overwrites an existing file,
so the secrets of a running cluster are not replaced by accident. Prints only
the variable names, never the values.
"""
from __future__ import annotations

import argparse
import ipaddress
import os
import re
import secrets
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECRETS = ("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "CLICKHOUSE_PASSWORD", "CLICKHOUSE_ADMIN_PASSWORD",
           "CLICKHOUSE_GRAFANA_PASSWORD", "MONGO_ADMIN_PASSWORD", "MONGO_WRITER_PASSWORD",
           "MONGO_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD", "HOSPITAL_SERVICE_TOKEN",
           "HOSPITAL_ADMIN_TOKEN", "HOSPITAL_WEB_PASSWORD")


def settings(project: str, web_ip: str, start_date: str) -> dict:
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
        raise ValueError("--project must be a Google Cloud project id")
    host = str(ipaddress.IPv4Address(web_ip)).replace(".", "-") + ".sslip.io"
    date.fromisoformat(start_date)
    values = {"GKE_PROJECT": project, "GKE_ZONE": "asia-southeast1-a", "GKE_CLUSTER": "hospital-lake-gke",
              "GKE_WEB_IP_NAME": "hospital-lake-web", "GKE_WEB_HOST": host,
              "GRAFANA_ADMIN_USER": "admin", "HOSPITAL_WEB_USER": "admin",
              "SIM_PROFILE": "bach-mai-v1", "SIM_DAILY_VISITS": "5315", "SIM_START_DATE": start_date}
    values.update({name: secrets.token_hex(24) for name in SECRETS})  # 48 characters each
    return values


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--project", required=True)
    parser.add_argument("--web-ip", required=True, help="the reserved global address hospital-lake-web")
    parser.add_argument("--start-date", default=date.today().isoformat(),
                        help="first simulated day; the simulator adds new patients for 30 days")
    parser.add_argument("--out", type=Path, default=ROOT / "results/gke/gke.env")
    args = parser.parse_args(argv)
    if args.out.exists():
        print(f"{args.out} exists; not changed")
        return 0
    values = settings(args.project, args.web_ip, args.start_date)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.writelines(f"{key}={value}\n" for key, value in values.items())
    print(f"wrote {args.out} (mode 600): " + " ".join(values))
    print(f"website: https://{values['GKE_WEB_HOST']}/  login: admin / HOSPITAL_WEB_PASSWORD in that file")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

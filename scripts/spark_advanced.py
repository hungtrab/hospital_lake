"""Run a spark/analytics job in Compose and save its JSON report (and plans) under results/spark."""
import argparse
import json
import os
import shlex
import subprocess
from pathlib import Path

JOBS = {
    "gold": (["spark/analytics/advanced_gold.py"], "advanced_gold"),
    "bucketing": (["spark/analytics/bucketing_experiment.py", "--output-dir", "/tmp/spark-advanced"],
                  "bucketing_experiment_full"),
}


def reports(stdout):
    return [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]


def save(report, job, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    if job == "bucketing":
        plans = report.pop("plans")
        report["job"] = "bucketing_experiment"
        for variant, plan in plans.items():
            (output_dir/f"bucketing-{variant}-plan.txt").write_text(plan)
        path = output_dir/"bucketing.json"
    else:
        path = output_dir/"advanced-gold.json"
    path.write_text(json.dumps(report, indent=2) + "\n")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=sorted(JOBS))
    parser.add_argument("--output-dir", type=Path, default=Path("results/spark"))
    args = parser.parse_args(argv)
    script, report_job = JOBS[args.job]
    command = [*shlex.split(os.environ.get("COMPOSE", "docker compose")), "run", "--rm", "--build",
               "analytics", *script]
    result = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=True)
    report = next((row for row in reversed(reports(result.stdout)) if row.get("job") == report_job), None)
    if report is None:
        raise RuntimeError(f"{args.job}: no {report_job} report in the job output")
    path = save(report, args.job, args.output_dir)
    print(json.dumps({k: v for k, v in report.items() if k not in ("plain", "bucketed", "settings")},
                     default=str), flush=True)
    print(f"evidence: {path}", flush=True)


if __name__ == "__main__":
    main()

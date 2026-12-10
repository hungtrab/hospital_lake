"""Beds per 1,000 patients for GOLD_BEDS_PER_1000_PATIENTS, measured on the batch generator.

Generates a dataset in memory, finds each department's busiest calendar month
(mean beds in use) and sizes the department so that month averages the target
occupancy. Outpatient visits do not occupy a bed.

    python -m scripts.bed_ratios --patients 20000 --target 0.9
"""
import argparse
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

from generators.batch_generator.generate import GeneratorConfig, generate_clean

CONFIG = Path(__file__).resolve().parents[1] / "generators" / "batch_generator" / "config.yaml"


def next_month(moment):
    return (moment.replace(day=1, hour=0, minute=0, second=0, microsecond=0) + timedelta(days=32)).replace(day=1)


def busiest_month_beds(encounters, start, end):
    """Mean beds in use per department in its busiest calendar month."""
    hours = defaultdict(float)
    for kind, department, admitted, discharged in zip(encounters["encounter_type"], encounters["department"],
                                                     encounters["admission_time"], encounters["discharge_time"]):
        if kind == "outpatient":
            continue
        moment, stop = admitted, discharged or end
        while moment < stop:
            boundary = min(next_month(moment), stop)
            hours[(moment.strftime("%Y-%m"), department)] += (boundary - moment).total_seconds() / 3600
            moment = boundary
    month_hours = {}
    moment = start
    while moment < end:
        boundary = min(next_month(moment), end)
        month_hours[moment.strftime("%Y-%m")] = (boundary - moment).total_seconds() / 3600
        moment = boundary
    peak = defaultdict(float)
    for (month, department), used in hours.items():
        peak[department] = max(peak[department], used / month_hours[month])
    return dict(peak)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--patients", type=int, default=20000)
    parser.add_argument("--target", type=float, default=0.9, help="occupancy of the busiest month")
    args = parser.parse_args(argv)
    if args.patients < 1 or not 0 < args.target <= 1:
        parser.error("--patients must be positive and --target in (0, 1]")
    cfg = GeneratorConfig.from_yaml(CONFIG, patients=args.patients)
    peak = busiest_month_beds(generate_clean(cfg)["encounters"], cfg.start_date, cfg.end_date)
    ratios = {department: round(beds * 1000 / args.patients / args.target, 1) for department, beds in sorted(peak.items())}
    print("GOLD_BEDS_PER_1000_PATIENTS=" + ",".join(f"{d}={r}" for d, r in ratios.items()))


if __name__ == "__main__":
    main()

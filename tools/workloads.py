"""Report medians from fresh processes for generated query workloads."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "target"


def run(name):
    exe = TARGET / "release" / "examples" / name
    output = subprocess.check_output([exe], cwd=ROOT, text=True)
    for line in output.splitlines():
        fields = dict(item.split("=", 1) for item in line.split())
        label = name
        if "nested" in fields:
            label += "_nested" if fields.pop("nested") == "true" else "_flat"
        yield label, {key: float(value) for key, value in fields.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=7)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("Choose at least one round")
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "--example", "verbs", "--example", "skew"],
        cwd=ROOT, env=dict(os.environ, CARGO_TARGET_DIR=str(TARGET)), check=True,
    )
    samples = {}
    for example in ("verbs", "skew"):
        for _ in range(args.rounds):
            for label, metrics in run(example):
                samples.setdefault(label, []).append(metrics)
    result = {}
    for label, rows in samples.items():
        if len(rows) != args.rounds:
            raise ValueError(f"Incomplete workload {label}")
        result[label] = {
            key: statistics.median(row[key] for row in rows) for key in rows[0]
        }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

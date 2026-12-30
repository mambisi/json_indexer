"""Measure release metrics locally. This script never posts them."""
import argparse
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("movies", type=Path)
parser.add_argument("--workers", type=int, default=8)
parser.add_argument("--parallel-open", action="store_true",
                    help="Load with the build worker limit and also report the serial time.")
parser.add_argument("--rounds", type=int, default=7)
args = parser.parse_args()
if args.rounds < 1 or not 2 <= args.workers <= 256:
    parser.error("Choose at least one round and 2 to 256 workers")
subprocess.run(["cargo", "build", "--release", "--locked", "--example", "race"],
               cwd=root, env=dict(os.environ, CARGO_TARGET_DIR=str(root / "target")), check=True)
exe = root / "target/release/examples/race"
mac = sys.platform == "darwin"
timer = ["/usr/bin/time", "-l"] if mac else ["/usr/bin/time", "-f", "%M maximum resident set size"]


def measure(path, workers, mode, *extra):
    result = subprocess.run(timer + [exe, path, str(workers), mode, *extra],
                            capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr)
    values = {}
    for line in result.stdout.splitlines():
        key, value = line.split("=")
        values[key] = float(value)
    if mode == "1x" and workers > 1:
        rss = re.search(r"(\d+)\s+maximum resident set size", result.stderr)
        values["peak_rss_mb"] = int(rss[1]) / (1048576 if mac else 1024)
    return values


def verify(snapshot):
    """Compare every ID and returned document with an untimed full scan."""
    movies = json.loads(args.movies.read_bytes())
    recent = [row for row in movies if row["release_date"] > 1_500_000_000]
    expected = [
        movies,
        [row for row in movies if row["title"].startswith("Jumanji")],
        [row for row in movies if row["title"] == "Jumanji"],
        recent,
        [row for row in recent if row["title"].startswith("J")],
        sorted(movies, key=lambda row: row["release_date"], reverse=True)[:10],
    ]
    for mode, path in [("verify", args.movies), ("verify-open", snapshot)]:
        for workers in [1, args.workers]:
            actual = json.loads(subprocess.check_output([exe, path, str(workers), mode]))
            if len(actual) != len(expected):
                raise ValueError(f"{mode}: missing query results")
            for i, (hits, rows) in enumerate(zip(actual, expected)):
                want = [[row["id"], row] for row in rows]
                if i != len(expected) - 1:  # Only the last query requests ordering.
                    hits.sort(key=lambda hit: hit[0])
                    want.sort(key=lambda hit: hit[0])
                if want != hits:
                    raise ValueError(f"{mode}, {workers} workers: query {i} differs from scan")


def run(snapshot):
    stats = measure(args.movies, args.workers, "1x")
    stats["build_1x_st_ms"] = measure(args.movies, 1, "1x")["build_1x_ms"]
    stats.update(measure(args.movies, args.workers, "10x"))
    restored = measure(snapshot, args.workers if args.parallel_open else 1, "open")
    for key in ["open_1x_ms", "index_size_mb"]:
        stats[key] = restored[key]
    stats.update(measure(args.movies, args.workers, "concurrent"))
    if len(stats) != 13:
        raise ValueError(f"Incomplete metrics: {stats}")
    if args.parallel_open:
        stats["open_1x_st_ms"] = measure(snapshot, 1, "open")["open_1x_ms"]
    return stats


with tempfile.TemporaryDirectory(prefix="index-snapshot-") as directory:
    snapshot = Path(directory) / "movies.jic"
    measure(args.movies, args.workers, "save", snapshot)
    verify(snapshot)
    runs = [run(snapshot) for _ in range(args.rounds)]
    print(json.dumps({key: round(median(r[key] for r in runs), 6) for key in runs[0]}, indent=2))

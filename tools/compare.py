"""Compare release builds on the original project's sample, without editing it."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("original", type=Path, help="directory containing indexer 0.2.8")
parser.add_argument("--rounds", type=int, default=7)
parser.add_argument("--oracle", action="store_true", help="also check the parser against serde_json")
args = parser.parse_args()
if args.rounds < 1:
    parser.error("Choose at least one round")
original = args.original.resolve()
movies = original / "sample" / "movies.json"
rows = json.loads(movies.read_text(encoding="utf-8"))
expected = {
    "equality": sorted(r["id"] for r in rows if r["title"] == "Shazam!"),
    "prefix": sorted(r["id"] for r in rows if r["title"].startswith("Jumanji")),
    "range": sorted(r["id"] for r in rows if r["release_date"] > 1450000000),
}


def cargo(directory, *cmd):
    env = dict(os.environ, CARGO_TARGET_DIR=str(directory / "target"))
    subprocess.run(["cargo", *cmd], cwd=directory, env=env, check=True)


def run(exe, threads, baseline, verify=False):
    env = dict(os.environ, RAYON_NUM_THREADS=str(threads))
    env.pop("VERIFY_IDS", None)
    if verify:
        env["VERIFY_IDS"] = "1"
    if sys.platform == "darwin":
        timer = ["/usr/bin/time", "-l"]
    else:
        timer = ["/usr/bin/time", "-f", "%M maximum resident set size"]
    cmd = timer + [str(exe), str(movies), str(threads)]
    process = subprocess.run(cmd, check=True, capture_output=True, text=True, env=env)
    lines = process.stdout.splitlines()
    result = {}
    seen = set()
    for line in lines:
        if line.startswith("ids "):
            _, name, ids = line.split(" ", 2)
            if sorted(ids.split(",")) != expected[name]:
                raise ValueError(f"{exe.name} returned different IDs for {name}")
            seen.add(name)
        elif "build_ms=" in line:
            if int(re.search(r"rows=(\d+)", line)[1]) != len(rows):
                raise ValueError("Wrong document count")
            result["build_ms"] = float(re.search(r"build_ms=([\d.]+)", line)[1])
        elif "count_ns=" in line:
            name = line.split()[0]
            if int(re.search(r"hits=(\d+)", line)[1]) != len(expected[name]):
                raise ValueError("Wrong result count")
            result[name] = float(re.search(r"count_ns=([\d.]+)", line)[1])
            if not baseline:
                result[name+"_collect"] = float(re.search(r"collect_borrowed_ns=([\d.]+)", line)[1])
    if verify and seen != set(expected):
        raise ValueError("Missing validation results")
    peak = int(re.search(r"(\d+)\s+maximum resident set size", process.stderr)[1])
    result["peak_MiB"] = peak / (1048576 if sys.platform == "darwin" else 1024)
    return result


with tempfile.TemporaryDirectory(prefix="json-index-baseline-") as tmp:
    old = Path(tmp)
    (old / "src").mkdir()
    (old / "examples").mkdir()
    for name in ["Cargo.toml", "Cargo.lock", "README.md", "src/lib.rs"]:
        shutil.copyfile(original / name, old / name)
    shutil.copyfile(ROOT / "tools/original.rs", old / "examples/original.rs")
    # proc-macro2 1.0.44 requests a removed feature on this toolchain.
    cargo(old, "update", "-p", "proc-macro2", "--precise", "1.0.103")
    cargo(old, "build", "--release", "--locked", "--example", "original")
    cargo(ROOT, "build", "--release", "--locked", "--example", "movies")
    programs = {"original": old / "target/release/examples/original",
                "codex": ROOT / "target/release/examples/movies"}
    cases = [(name, n) for n in (1, 4) for name in programs]
    measurements = {case: [] for case in cases}
    for name, n in cases:
        run(programs[name], n, name == "original", verify=True)
    print("Verified sorted result IDs against Python's JSON parser",
          {name: len(v) for name, v in expected.items()})
    for i in range(args.rounds):
        for name, n in (cases if i % 2 == 0 else reversed(cases)):
            measurements[name, n].append(run(programs[name], n, name == "original"))
    print(f"Medians of {args.rounds} fresh processes. Queries in ns. Original count materializes owned results.")
    for (name, n), runs in measurements.items():
        stats = {k: round(median(r[k] for r in runs), 3) for k in runs[0]}
        print(f"{name} workers={n} {stats}")
    if args.oracle:
        # Keep the reference parser entirely outside the library's dependency graph.
        shutil.copyfile(ROOT / "tools/oracle.rs", old / "examples/oracle.rs")
        with (old / "Cargo.toml").open("a", encoding="utf-8") as manifest:
            manifest.write("\n[dev-dependencies]\njson_index_codex = { path = "
                           + json.dumps(str(ROOT), ensure_ascii=False) + " }\n")
        cargo(old, "run", "--release", "--example", "oracle")

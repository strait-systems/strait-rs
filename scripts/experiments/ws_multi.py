#!/usr/bin/env python3
"""Build/test once, then alternate local WebSocket load layouts without overlapping compilation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile

REPO = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--duration-ms", type=int, default=300)
    parser.add_argument("--hot-burst", type=int, default=32)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 4 or not 20 <= args.duration_ms <= 1000 or not 1 <= args.hot_burst <= 128:
        parser.error("rounds: 1..4; duration-ms: 20..1000")
    root = (args.output or Path(tempfile.mkdtemp(prefix="strait-ws-multi-"))).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if (root / "metadata.json").exists():
        parser.error("use a fresh output directory")
    files = ["Cargo.lock", "Cargo.toml", "examples/ws_multi_profile.rs",
             "examples/support/pair_allocations.rs", "src/connector/session/transport.rs",
             "src/connector/session/transport/thread.rs", "src/connector/session/queue.rs"]
    metadata = dict(platform=platform.uname()._asdict(),
                    rustc=subprocess.check_output(["rustc", "-Vv"], text=True),
                    revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                    source_sha256={name: hashlib.sha256((REPO / name).read_bytes()).hexdigest() for name in files},
                    rounds=args.rounds, duration_ms=args.duration_ms, hot_burst=args.hot_burst,
                    logical_cpu_count=os.cpu_count(), placement="unpinned", tls=False)
    (root / "metadata.json").write_text(json.dumps(metadata, indent=2))
    for label, command in [
        ("correctness", ["cargo", "test", "--locked", "--example", "ws_multi_profile"]),
        ("build", ["cargo", "build", "--locked", "--release", "--example", "ws_multi_profile"]),
    ]:
        with (root / f"{label}.log").open("w") as log:
            subprocess.run(command, cwd=REPO, stdout=log, stderr=subprocess.STDOUT, check=True)
    binary = REPO / "target/release/examples/ws_multi_profile"
    results = []

    def run(label, scenario, layout, writers, size, turn=32, turn_us=50, work_ns=0, instrumented=False):
        command = [str(binary), scenario, layout, str(writers), str(args.duration_ms),
                   str(size), str(turn), str(turn_us), str(work_ns), str(args.hot_burst)]
        env = dict(os.environ)
        env.pop("STRAIT_PROFILE_ALLOCATIONS", None)
        if instrumented:
            env["STRAIT_PROFILE_ALLOCATIONS"] = "1"
        with (root / f"{label}.log").open("w") as out, (root / f"{label}.stderr").open("w") as err:
            completed = subprocess.run(command, cwd=REPO, env=env, stdout=out, stderr=err, timeout=60)
        lines = (root / f"{label}.log").read_text().splitlines()
        summary = next((json.loads(line) for line in reversed(lines) if line.startswith("{")), None)
        results.append(dict(label=label, command=command, returncode=completed.returncode,
                            instrumented=instrumented, result=summary))
        (root / "results.json").write_text(json.dumps(results, indent=2))

    for round_id in range(args.rounds):
        order = ("shared", "dedicated") if round_id % 2 == 0 else ("dedicated", "shared")
        for scenario in ("hot", "mixed", "burst"):
            for size in (100, 4096):
                for layout in order:
                    run(f"r{round_id}-{scenario}-{size}-{layout}", scenario, layout, 1, size)
        for turn, turn_us in ((8, 10), (128, 200)):
            for layout in order:
                run(f"r{round_id}-turn{turn}-{layout}", "mixed", layout, 1, 4096, turn, turn_us)
        for layout in order:
            run(f"r{round_id}-writers4-{layout}", "burst", layout, 4, 4096)
            run(f"r{round_id}-work1000-{layout}", "burst", layout, 1, 4096, work_ns=1000)
    for layout in ("shared", "dedicated"):
        run(f"allocation-{layout}", "burst", layout, 1, 4096, instrumented=True)
    # Intentional overload; nonzero status and retained partial results are expected.
    run("overload", "hot", "shared", 1, 4096, work_ns=1_000_000)
    print(json.dumps(dict(output=str(root), runs=len(results),
                         successful_runs=sum(r["returncode"] == 0 for r in results),
                         failed_runs=[r["label"] for r in results if r["returncode"] != 0])))


if __name__ == "__main__":
    main()

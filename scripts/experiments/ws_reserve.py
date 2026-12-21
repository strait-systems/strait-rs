#!/usr/bin/env python3
"""Offline, isolated tungstenite reserve A/B experiment; never patches project Cargo files."""
import argparse
import difflib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

REPO = Path(__file__).resolve().parents[2]


def run(command, log, env=None):
    with log.open("w") as output:
        subprocess.run(command, cwd=REPO, env=env, stdout=output, stderr=subprocess.STDOUT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 10:
        parser.error("rounds must be between 1 and 10")
    root = args.output or Path(tempfile.mkdtemp(prefix="strait-ws-reserve-"))
    root.mkdir(parents=True, exist_ok=True)
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--offline", "--format-version", "1"], cwd=REPO))
    package = next(p for p in metadata["packages"] if p["name"] == "tungstenite" and p["version"] == "0.28.0")
    source = Path(package["manifest_path"]).parent
    patched = root / "tungstenite-patched"
    shutil.copytree(source, patched)  # Fail rather than reuse an unknown modified tree.
    frame = patched / "src/protocol/frame/mod.rs"
    original = frame.read_text()
    needle = "self.in_buffer.reserve(len);"
    if original.count(needle) != 1:
        raise RuntimeError("unexpected source; aborting experiment")
    candidate = original.replace(needle, "self.in_buffer.reserve(len.saturating_sub(self.in_buffer.len()));")
    frame.write_text(candidate)
    (root / "reserve.patch").write_text("".join(difflib.unified_diff(
        original.splitlines(keepends=True), candidate.splitlines(keepends=True), fromfile="stock/frame/mod.rs", tofile="patched/frame/mod.rs")))
    for variant in ("stock", "patched"):
        project = root / variant
        (project / "src/support").mkdir(parents=True)
        (project / "tests").mkdir()
        manifest = f'[package]\nname="reserve-{variant}"\nversion="0.0.0"\nedition="2024"\n[dependencies]\ntungstenite="=0.28.0"\nbytes="=1.12.1"\nrtrb="=0.4.0"\n'
        if variant == "patched":
            manifest += '[patch.crates-io]\ntungstenite={path="../tungstenite-patched"}\n'
        (project / "Cargo.toml").write_text(manifest)
        probe = (REPO / "examples/ws_payload_profile.rs").read_text().replace("tokio_tungstenite::tungstenite", "tungstenite")
        (project / "src/main.rs").write_text(probe)
        shutil.copy(REPO / "examples/support/pair_allocations.rs", project / "src/support/pair_allocations.rs")
        for fixture in ("ws_buffer_ownership", "ws_receive_boundaries"):
            text = (REPO / f"tests/{fixture}.rs").read_text().replace("tokio_tungstenite::tungstenite", "tungstenite")
            (project / f"tests/{fixture}.rs").write_text(text)
        base = ["cargo", "--offline"]
        run(base + ["test", "--manifest-path", str(project / "Cargo.toml")], root / f"{variant}-tests.log")
        run(base + ["build", "--release", "--manifest-path", str(project / "Cargo.toml")], root / f"{variant}-build.log")
    # No compilation overlaps the timed runs. Each binary also alternates native/copy.
    for round_id in range(args.rounds):
        for window in (0, 64, 10000):
            for order, variant in enumerate(("stock", "patched", "patched", "stock")):
                binary = root / variant / f"target/release/reserve-{variant}"
                env = dict(os.environ)
                env.pop("STRAIT_PROFILE_ALLOCATIONS", None)
                run([str(binary), str(window)], root / f"r{round_id}-w{window}-{order}-{variant}.log", env)
    for variant in ("stock", "patched"):
        for window in (0, 64, 10000):
            env = dict(os.environ, STRAIT_PROFILE_ALLOCATIONS="1")
            run([str(root / variant / f"target/release/reserve-{variant}"), str(window)], root / f"allocation-w{window}-{variant}.log", env)
    print(root)


if __name__ == "__main__":
    main()

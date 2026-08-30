#!/usr/bin/env python3
"""Build a transferable nextest archive for one local-oracle feature family."""

from __future__ import annotations

import argparse
import shlex
import subprocess
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]

FEATURES = {
    "duckdb_oracle": {
        "standard": None,
        "s3": "sqlite,object-store-s3",
    },
    "duckdb_file_oracle": {
        "standard": "duckdb",
        "s3": "duckdb,object-store-s3",
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=sorted(FEATURES))
    parser.add_argument("feature_family", choices=("standard", "s3"))
    parser.add_argument("archive_file", type=Path)
    parser.add_argument(
        "--target-dir",
        type=Path,
        help="Use an isolated Cargo target directory for the archive build.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    archive_file = args.archive_file
    if not archive_file.is_absolute():
        archive_file = ROOT_DIR / archive_file
    archive_file.parent.mkdir(parents=True, exist_ok=True)

    command = [
        "cargo",
        "nextest",
        "archive",
        "--locked",
        "-p",
        "datafusion-ducklake-provider",
    ]
    if args.target_dir is not None:
        target_dir = args.target_dir
        if not target_dir.is_absolute():
            target_dir = ROOT_DIR / target_dir
        command.extend(["--target-dir", str(target_dir)])
    features = FEATURES[args.suite][args.feature_family]
    if features:
        command.extend(["--no-default-features", "--features", features])
    command.extend(
        [
            "--test",
            args.suite,
            "--archive-file",
            str(archive_file),
        ]
    )

    print("+ " + shlex.join(command), flush=True)
    return subprocess.run(command, cwd=ROOT_DIR).returncode


if __name__ == "__main__":
    raise SystemExit(main())

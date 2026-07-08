#!/usr/bin/env python3
"""Summarize DuckLake test timing JSON artifacts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_TIMING_DIR = ROOT_DIR / "target/ducklake-test-timings"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=DEFAULT_TIMING_DIR)
    parser.add_argument("--limit", type=int, default=20)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.dir.is_dir():
        print(f"No timing directory found: {args.dir}")
        return 0
    timings = []
    for path in sorted(args.dir.glob("*.json")):
        try:
            timings.append(json.loads(path.read_text(encoding="utf-8")))
        except json.JSONDecodeError as exc:
            print(f"Skipping invalid timing file {path}: {exc}")
    timings.sort(key=lambda item: item.get("elapsed_seconds", 0), reverse=True)
    if not timings:
        print(f"No timing files found in {args.dir}")
        return 0
    print("Slowest DuckLake test steps:")
    for timing in timings[: args.limit]:
        elapsed = timing.get("elapsed_seconds", 0)
        status = timing.get("status", "?")
        name = timing.get("name", "<unknown>")
        log_path = timing.get("log_path", "")
        print(f"{elapsed:9.3f}s status={status} {name} {log_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

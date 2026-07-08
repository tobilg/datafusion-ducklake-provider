#!/usr/bin/env python3
"""Run datafusion-ducklake-provider test profiles with bounded parallelism."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
TIMING_DIR = ROOT_DIR / "target/ducklake-test-timings"
LOG_DIR = ROOT_DIR / "target/ducklake-test-logs"
ORACLE_SHARDS = [
    "read",
    "schema_evolution",
    "write_maintenance",
    "inlining",
    "delete_update",
    "metadata_views",
    "s3",
]


@dataclass(frozen=True)
class Step:
    name: str
    command: str
    kind: str = "test"


@dataclass(frozen=True)
class Profile:
    setup: list[Step]
    parallel: list[Step]
    teardown: list[Step]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile",
        required=True,
        choices=[
            "quick",
            "coverage-only",
            "upstream-direct",
            "local-oracle",
            "postgres-minio",
            "quack-live",
            "remote-oracle",
            "release-full",
        ],
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=int(os.environ.get("DUCKLAKE_TEST_PARALLELISM", "2")),
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        default=os.environ.get("DUCKLAKE_TEST_FAIL_FAST", "0") == "1",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        default=os.environ.get("DUCKLAKE_TEST_VERBOSE", "0") == "1",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List the steps for the selected profile without running them.",
    )
    return parser.parse_args()


def env_flag(name: str, default: str = "1") -> bool:
    return os.environ.get(name, default) == "1"


def min_percent() -> str:
    return os.environ.get("DUCKLAKE_UPSTREAM_ORACLE_MIN_PERCENT", "90")


def duckdb_bin() -> str:
    return os.environ.get("DUCKDB_BIN", "duckdb")


def preflight_step(name: str, sql: str) -> Step:
    return Step(
        name,
        f'{duckdb_bin()} -no-init -batch -c "{sql}"',
        kind="preflight",
    )


def oracle_shard_steps() -> list[Step]:
    steps = []
    for suite in ("duckdb_oracle", "duckdb_file_oracle"):
        for shard in ORACLE_SHARDS:
            steps.append(
                Step(
                    f"{suite}/{shard}",
                    f"scripts/run-oracle-shard.sh {suite} {shard}",
                    kind="oracle-shard",
                )
            )
    return steps


def build_profile(name: str) -> Profile:
    if name == "quick":
        return Profile(
            setup=[],
            parallel=[
                Step("workspace check", "cargo check --workspace", kind="compile"),
                Step("catalog unit tests", "cargo test -p ducklake-catalog"),
                Step(
                    "storage sqlite tests",
                    "cargo test -p ducklake-storage --features sqlite",
                ),
                Step(
                    "provider sqlite smoke",
                    "cargo test -p datafusion-ducklake-provider --features sqlite --test select",
                ),
                Step("cli sqlite tests", "cargo test -p datafusion-ducklake-cli"),
                Step("package layout", "scripts/check-package-layout.sh", kind="check"),
            ],
            teardown=[],
        )

    if name == "coverage-only":
        return Profile(
            setup=[],
            parallel=[],
            teardown=[
                Step(
                    "upstream corpus manifest",
                    "env DUCKLAKE_UPSTREAM_TEST_REQUIRED=${DUCKLAKE_UPSTREAM_TEST_REQUIRED:-1} "
                    "scripts/check-ducklake-upstream-test-corpus.sh",
                    kind="coverage",
                ),
                Step(
                    "upstream oracle coverage",
                    f"scripts/check-upstream-oracle-coverage.py --min-percent {min_percent()}",
                    kind="coverage",
                ),
            ],
        )

    if name == "upstream-direct":
        return Profile(
            setup=[],
            parallel=[
                Step(
                    "direct upstream sqllogictest replay",
                    "scripts/run-upstream-sqllogic-tests.sh",
                    kind="upstream-direct",
                )
            ],
            teardown=[],
        )

    if name == "local-oracle":
        return Profile(
            setup=[
                preflight_step(
                    "preflight DuckDB ducklake extension",
                    "INSTALL ducklake; LOAD ducklake;",
                )
            ],
            parallel=oracle_shard_steps(),
            teardown=[],
        )

    if name == "postgres-minio":
        return Profile(
            setup=[],
            parallel=[
                Step(
                    "Postgres/MinIO live oracle",
                    "scripts/run-postgres-minio-tests.sh",
                    kind="remote",
                )
            ],
            teardown=[],
        )

    if name == "quack-live":
        return Profile(
            setup=[],
            parallel=[
                Step("Quack live oracle", "scripts/run-quack-live-tests.sh", kind="remote")
            ],
            teardown=[],
        )

    if name == "remote-oracle":
        return Profile(
            setup=[],
            parallel=[
                Step("Postgres/MinIO live oracle", "scripts/run-postgres-minio-tests.sh", kind="remote"),
                Step("Quack live oracle", "scripts/run-quack-live-tests.sh", kind="remote"),
            ],
            teardown=[],
        )

    if name == "release-full":
        setup = []
        parallel = []
        teardown = []
        if env_flag("DUCKLAKE_UPSTREAM_ORACLE_CORPUS_CHECK"):
            setup.append(
                Step(
                    "upstream corpus manifest",
                    "env DUCKLAKE_UPSTREAM_TEST_REQUIRED=${DUCKLAKE_UPSTREAM_TEST_REQUIRED:-1} "
                    "scripts/check-ducklake-upstream-test-corpus.sh",
                    kind="coverage",
                )
            )
        if env_flag("DUCKLAKE_UPSTREAM_ORACLE_LOCAL"):
            setup.append(
                preflight_step(
                    "preflight DuckDB ducklake extension",
                    "INSTALL ducklake; LOAD ducklake;",
                )
            )
            if env_flag("DUCKLAKE_READ_AUDIT_DIRECT_SQLLOGIC"):
                parallel.append(
                    Step(
                        "direct upstream sqllogictest replay",
                        "scripts/run-upstream-sqllogic-tests.sh",
                        kind="upstream-direct",
                    )
                )
            parallel.extend(oracle_shard_steps())
        if env_flag("DUCKLAKE_UPSTREAM_ORACLE_POSTGRES_MINIO"):
            parallel.append(
                Step("Postgres/MinIO live oracle", "scripts/run-postgres-minio-tests.sh", kind="remote")
            )
        if env_flag("DUCKLAKE_UPSTREAM_ORACLE_QUACK_LIVE"):
            parallel.append(Step("Quack live oracle", "scripts/run-quack-live-tests.sh", kind="remote"))
        if env_flag("DUCKLAKE_UPSTREAM_ORACLE_COVERAGE_CHECK"):
            teardown.append(
                Step(
                    "upstream oracle coverage",
                    f"scripts/check-upstream-oracle-coverage.py --min-percent {min_percent()}",
                    kind="coverage",
                )
            )
        return Profile(setup=setup, parallel=parallel, teardown=teardown)

    raise ValueError(f"unknown profile: {name}")


def safe_name(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_")


def run_step(step: Step, verbose: bool) -> dict:
    TIMING_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    started = time.time()
    started_at = datetime.now(timezone.utc).isoformat()
    log_path = LOG_DIR / f"{safe_name(step.name)}.log"
    print(f"==> {step.name}")
    with log_path.open("w", encoding="utf-8") as log_file:
        log_file.write(f"$ {step.command}\n")
        log_file.flush()
        process = subprocess.Popen(
            ["bash", "-lc", step.command],
            cwd=ROOT_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert process.stdout is not None
        for line in process.stdout:
            log_file.write(line)
            if verbose:
                print(line, end="")
        status = process.wait()
    elapsed = time.time() - started
    timing = {
        "name": step.name,
        "kind": step.kind,
        "command": step.command,
        "status": status,
        "elapsed_seconds": round(elapsed, 3),
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "log_path": str(log_path.relative_to(ROOT_DIR)),
    }
    timing_path = TIMING_DIR / f"{safe_name(step.name)}.json"
    timing_path.write_text(json.dumps(timing, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if status == 0:
        print(f"==> {step.name}: passed in {elapsed:.1f}s")
    else:
        print(f"==> {step.name}: failed in {elapsed:.1f}s; log={log_path}", file=sys.stderr)
        print_log_tail(log_path)
    return timing


def print_log_tail(path: Path, lines: int = 80) -> None:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return
    print(f"--- tail {path} ---", file=sys.stderr)
    for line in content[-lines:]:
        print(line, file=sys.stderr)
    print(f"--- end tail {path} ---", file=sys.stderr)


def run_serial(steps: list[Step], verbose: bool) -> list[dict]:
    results = []
    for step in steps:
        result = run_step(step, verbose)
        results.append(result)
        if result["status"] != 0:
            break
    return results


def run_parallel(steps: list[Step], jobs: int, fail_fast: bool, verbose: bool) -> list[dict]:
    if not steps:
        return []
    jobs = max(1, min(jobs, len(steps)))
    results = []
    pending = list(steps)
    running: dict[concurrent.futures.Future, Step] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as executor:
        while pending and len(running) < jobs:
            step = pending.pop(0)
            running[executor.submit(run_step, step, verbose)] = step
        while running:
            done, _ = concurrent.futures.wait(
                running,
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            for future in done:
                step = running.pop(future)
                try:
                    result = future.result()
                except BaseException as exc:  # pragma: no cover - defensive runner path
                    result = {
                        "name": step.name,
                        "kind": step.kind,
                        "command": step.command,
                        "status": 1,
                        "elapsed_seconds": 0,
                        "error": repr(exc),
                    }
                    print(f"==> {step.name}: runner failed: {exc!r}", file=sys.stderr)
                results.append(result)
                if fail_fast and result["status"] != 0:
                    pending.clear()
            while pending and len(running) < jobs:
                step = pending.pop(0)
                running[executor.submit(run_step, step, verbose)] = step
    return results


def print_steps(profile: Profile) -> None:
    for label, steps in (
        ("setup", profile.setup),
        ("parallel", profile.parallel),
        ("teardown", profile.teardown),
    ):
        print(f"[{label}]")
        for step in steps:
            print(f"{step.name}\t{step.command}")


def main() -> int:
    args = parse_args()
    if args.jobs < 1:
        print("--jobs must be >= 1", file=sys.stderr)
        return 2
    profile = build_profile(args.profile)
    if args.list:
        print_steps(profile)
        return 0

    all_results = []
    setup_results = run_serial(profile.setup, args.verbose)
    all_results.extend(setup_results)
    if any(result["status"] != 0 for result in setup_results):
        return 1

    parallel_results = run_parallel(profile.parallel, args.jobs, args.fail_fast, args.verbose)
    all_results.extend(parallel_results)
    if any(result["status"] != 0 for result in parallel_results):
        return 1

    teardown_results = run_serial(profile.teardown, args.verbose)
    all_results.extend(teardown_results)
    return 1 if any(result["status"] != 0 for result in teardown_results) else 0


if __name__ == "__main__":
    raise SystemExit(main())

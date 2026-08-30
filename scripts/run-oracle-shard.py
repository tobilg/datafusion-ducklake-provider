#!/usr/bin/env python3
"""Run a behavior-family shard of a DuckLake oracle integration suite."""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
TEST_DIR = ROOT_DIR / "crates/datafusion-ducklake/tests"

SUITES = {
    "duckdb_oracle": {
        "source": TEST_DIR / "duckdb_oracle.rs",
        "features": None,
    },
    "duckdb_file_oracle": {
        "source": TEST_DIR / "duckdb_file_oracle.rs",
        "features": "duckdb",
    },
}

SHARDS = {
    "read",
    "schema_evolution",
    "write_maintenance",
    "inlining",
    "delete_update",
    "metadata_views",
    "s3",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=sorted(SUITES))
    parser.add_argument("shard", choices=sorted(SHARDS | {"list", "all"}))
    parser.add_argument(
        "--runner",
        default=os.environ.get("DUCKLAKE_TEST_RUNNER", "auto"),
        choices=("auto", "nextest", "cargo"),
        help="Test runner to use. 'auto' prefers cargo-nextest when installed.",
    )
    parser.add_argument(
        "--nextest-profile",
        default=os.environ.get("DUCKLAKE_NEXTEST_PROFILE", "oracle-local"),
    )
    parser.add_argument(
        "--archive-file",
        type=Path,
        default=os.environ.get("DUCKLAKE_NEXTEST_ARCHIVE_FILE"),
        help="Run from this nextest archive instead of compiling the suite.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        default=os.environ.get("DUCKLAKE_TEST_VERBOSE", "0") == "1",
    )
    return parser.parse_args()


def suite_test_names(source: Path) -> list[str]:
    tests = []
    pending_test_attr = False
    for line in source.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped in {"#[test]", "#[tokio::test]"} or stripped.startswith(
            "#[tokio::test("
        ):
            pending_test_attr = True
            continue
        if not pending_test_attr:
            continue
        match = re.match(r"(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(", stripped)
        if match:
            tests.append(match.group(1))
            pending_test_attr = False
        elif stripped and not stripped.startswith("#["):
            pending_test_attr = False
    return tests


def classify_test(name: str) -> str:
    if contains_any(name, ["s3", "minio", "object_store", "registered_object_store"]):
        return "s3"
    if contains_any(
        name,
        [
            "catalog_provider",
            "view",
            "metadata",
            "storage_helper",
            "settings",
            "snapshot",
            "table_info",
            "list_files",
            "current_snapshot",
            "ui_catalog",
            "comment",
            "audit",
            "rowid",
            "paths",
            "database_size",
            "table_cardinality",
            "unknown_metadata",
            "default_path",
            "factory_creates_provider",
            "factory_selects_metadata_schema",
        ],
    ):
        return "metadata_views"
    if contains_any(
        name,
        [
            "inlining",
            "inlined",
            "inline",
            "data_inlining",
            "flush_inlined",
            "truncate_inlined",
        ],
    ):
        return "inlining"
    if contains_any(
        name,
        [
            "schema_evolution",
            "field_ids",
            "type_promotion",
            "alter_",
            "add_column",
            "drop_column",
            "rename_column",
            "rename_table",
            "promote_type",
            "timestamptz",
            "struct_evolution",
            "struct_in_",
            "many_schema_versions",
            "mixed_alter",
            "multi_alter",
            "set_default",
            "default_",
            "_default",
        ],
    ):
        return "schema_evolution"
    if contains_any(
        name,
        [
            "delete",
            "update",
            "deletion",
            "table_deletions",
            "deletion_vector",
        ],
    ):
        return "delete_update"
    if contains_any(
        name,
        [
            "append",
            "insert",
            "transaction",
            "concurrent",
            "compaction",
            "cleanup",
            "expire",
            "rewrite",
            "merge_adjacent",
            "orphan",
            "truncate",
            "constraint",
            "not_null",
            "global_stats",
            "table_stats",
            "merge_",
        ],
    ):
        return "write_maintenance"
    return "read"


def contains_any(value: str, needles: list[str]) -> bool:
    return any(needle in value for needle in needles)


def features_for_suite(suite: str, shard: str) -> str | None:
    suite_config = SUITES[suite]
    features = suite_config["features"]
    if shard == "s3":
        if features:
            return f"{features},object-store-s3"
        return "sqlite,object-store-s3"
    return features


def command_prefix_for_suite(suite: str, shard: str) -> list[str]:
    command = ["cargo"]
    features = features_for_suite(suite, shard)
    if features:
        command.extend(["test", "-p", "datafusion-ducklake-provider", "--no-default-features", "--features", features])
    else:
        command.extend(["test", "-p", "datafusion-ducklake-provider"])
    command.extend(["--test", suite])
    return command


def nextest_prefix_for_suite(
    suite: str,
    shard: str,
    profile: str,
    archive_file: Path | None = None,
) -> list[str]:
    if archive_file is not None:
        return [
            "cargo",
            "nextest",
            "run",
            "--archive-file",
            str(archive_file),
            "--profile",
            profile,
        ]
    command = ["cargo", "nextest", "run", "-p", "datafusion-ducklake-provider"]
    features = features_for_suite(suite, shard)
    if features:
        command.extend(["--no-default-features", "--features", features])
    command.extend(["--test", suite, "--profile", profile])
    return command


def choose_runner(requested: str) -> str:
    if requested == "auto":
        return "nextest" if shutil.which("cargo-nextest") else "cargo"
    if requested == "nextest" and not shutil.which("cargo-nextest"):
        print("cargo-nextest is not installed; falling back to cargo test", file=sys.stderr)
        return "cargo"
    return requested


def run_nextest(
    suite: str,
    shard: str,
    tests: list[str],
    profile: str,
    verbose: bool,
    archive_file: Path | None = None,
) -> int:
    regex = "^(?:" + "|".join(re.escape(test) for test in tests) + ")$"
    command = nextest_prefix_for_suite(suite, shard, profile, archive_file)
    command.extend(["-E", f"test(/{regex}/)"])
    if verbose:
        print("+ " + " ".join(command))
    return subprocess.run(command, cwd=ROOT_DIR).returncode


def run_cargo(suite: str, shard: str, tests: list[str], verbose: bool) -> int:
    status = 0
    for test in tests:
        command = command_prefix_for_suite(suite, shard)
        command.extend([test, "--", "--exact", "--nocapture"])
        if verbose:
            print("+ " + " ".join(command))
        completed = subprocess.run(command, cwd=ROOT_DIR)
        if completed.returncode != 0:
            status = completed.returncode
            break
    return status


def main() -> int:
    args = parse_args()
    tests = suite_test_names(SUITES[args.suite]["source"])
    tests_by_shard: dict[str, list[str]] = {shard: [] for shard in SHARDS}
    for test in tests:
        tests_by_shard[classify_test(test)].append(test)

    if args.shard == "list":
        for shard in sorted(SHARDS):
            print(f"{shard}\t{len(tests_by_shard[shard])}")
        print(f"all\t{len(tests)}")
        return 0

    selected = tests if args.shard == "all" else tests_by_shard[args.shard]
    if not selected:
        print(f"No tests selected for {args.suite}/{args.shard}")
        return 0

    print(
        f"==> oracle shard {args.suite}/{args.shard}: "
        f"{len(selected)} tests"
    )
    runner = choose_runner(args.runner)
    if runner == "nextest":
        archive_file = args.archive_file
        if archive_file is not None:
            if not archive_file.is_absolute():
                archive_file = ROOT_DIR / archive_file
            if not archive_file.is_file():
                print(f"nextest archive does not exist: {archive_file}", file=sys.stderr)
                return 2
        return run_nextest(
            args.suite,
            args.shard,
            selected,
            args.nextest_profile,
            args.verbose,
            archive_file,
        )
    if args.archive_file is not None:
        print("--archive-file requires the nextest runner", file=sys.stderr)
        return 2
    return run_cargo(args.suite, args.shard, selected, args.verbose)


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Check upstream DuckLake oracle coverage against the classified corpus.

This intentionally measures DuckLake-spec compatibility coverage, not raw
DataFusion parsing of DuckDB sqllogictest syntax. The direct replay runner keeps
that lower-level SQL-shim metric separate.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_TEST_ROOT = ROOT_DIR / "external-projects/ducklake/test"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        default=os.environ.get("DUCKLAKE_UPSTREAM_TEST_ROOT", str(DEFAULT_TEST_ROOT)),
        help="Path to external-projects/ducklake/test",
    )
    parser.add_argument(
        "--min-percent",
        type=float,
        default=float(os.environ.get("DUCKLAKE_UPSTREAM_ORACLE_MIN_PERCENT", "90")),
        help="Minimum applicable upstream oracle file coverage percentage",
    )
    parser.add_argument(
        "--json",
        type=Path,
        help="Write coverage JSON to this path, or '-' for stdout",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Only print failures",
    )
    return parser.parse_args()


def load_manifest(test_root: Path) -> dict:
    command = [
        str(ROOT_DIR / "scripts/ducklake-upstream-test-manifest.py"),
        "--root",
        str(test_root),
        "--json",
        "-",
    ]
    completed = subprocess.run(
        command,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if completed.returncode != 0:
        sys.stderr.write(completed.stderr)
        raise SystemExit(completed.returncode)
    return json.loads(completed.stdout)


def assertion_count(manifest: dict, key: str, field: str) -> int:
    return int(manifest[key][field])


def build_coverage(manifest: dict, min_percent: float) -> dict:
    gaps = manifest["coverage_gaps"]["tests"]
    reference_only_gaps = [
        gap for gap in gaps if gap["gap_kind"] == "reference_only"
    ]
    uncovered_applicable_gaps = [
        gap for gap in gaps if gap["gap_kind"] != "reference_only"
    ]
    applicable_files = manifest["total"] - len(reference_only_gaps)
    covered_applicable_files = applicable_files - len(uncovered_applicable_gaps)
    percent = (
        100.0
        if applicable_files == 0
        else covered_applicable_files * 100.0 / applicable_files
    )

    shared_semantic_assertions = (
        assertion_count(manifest, "executable_provider_read", "query_blocks")
        + assertion_count(manifest, "catalog_provider_read", "query_blocks")
        + assertion_count(manifest, "executable_write_maintenance", "oracle_assertions")
        + assertion_count(manifest, "executable_fail_closed", "assertions")
        + assertion_count(manifest, "executable_unsupported_surface", "assertions")
        + assertion_count(manifest, "executable_metadata_helper", "oracle_assertions")
    )
    duckdb_file_specific = assertion_count(
        manifest, "duckdb_file_provider_read", "query_blocks"
    )
    live_backend_specific = assertion_count(
        manifest, "executable_live_backend", "assertions"
    )

    profiles = {
        "sqlite-local": {
            "semantic_assertions": shared_semantic_assertions,
            "profile_specific_assertions": 0,
            "total_assertions": shared_semantic_assertions,
            "required_gate": "scripts/test-local-oracle.sh",
        },
        "duckdb-file": {
            "semantic_assertions": shared_semantic_assertions,
            "profile_specific_assertions": duckdb_file_specific,
            "total_assertions": shared_semantic_assertions + duckdb_file_specific,
            "required_gate": "scripts/test-local-oracle.sh",
        },
        "postgres-minio": {
            "semantic_assertions": shared_semantic_assertions,
            "profile_specific_assertions": live_backend_specific,
            "total_assertions": shared_semantic_assertions + live_backend_specific,
            "required_gate": "scripts/test-live-postgres-minio.sh",
        },
        "quack-live": {
            "semantic_assertions": shared_semantic_assertions,
            "profile_specific_assertions": live_backend_specific,
            "total_assertions": shared_semantic_assertions + live_backend_specific,
            "required_gate": "scripts/test-live-quack.sh",
        },
    }

    return {
        "min_percent": min_percent,
        "passed": percent >= min_percent,
        "total_files": manifest["total"],
        "reference_only_files": len(reference_only_gaps),
        "applicable_files": applicable_files,
        "covered_applicable_files": covered_applicable_files,
        "uncovered_applicable_files": len(uncovered_applicable_gaps),
        "coverage_percent": percent,
        "executable_assertion_inventory": {
            "shared_semantic_assertions": shared_semantic_assertions,
            "duckdb_file_provider_read_assertions": duckdb_file_specific,
            "live_backend_assertions": live_backend_specific,
            "all_profile_assertion_inventory": sum(
                profile["total_assertions"] for profile in profiles.values()
            ),
        },
        "profiles": profiles,
        "uncovered_applicable_tests": uncovered_applicable_gaps,
        "reference_only_reasons": manifest["coverage_gaps"][
            "counts_by_reference_only_reason"
        ],
    }


def print_coverage(coverage: dict) -> None:
    print("DuckLake upstream oracle coverage")
    print(
        "  applicable files: "
        f"{coverage['covered_applicable_files']}/{coverage['applicable_files']} "
        f"({coverage['coverage_percent']:.2f}%)"
    )
    print(f"  minimum required: {coverage['min_percent']:.2f}%")
    print(f"  reference-only files: {coverage['reference_only_files']}")
    print(f"  uncovered applicable files: {coverage['uncovered_applicable_files']}")
    inventory = coverage["executable_assertion_inventory"]
    print("  executable assertion inventory:")
    print(f"    shared semantic assertions: {inventory['shared_semantic_assertions']}")
    print(
        "    DuckDB-file provider-read assertions: "
        f"{inventory['duckdb_file_provider_read_assertions']}"
    )
    print(f"    live-backend assertions: {inventory['live_backend_assertions']}")
    for profile, profile_coverage in coverage["profiles"].items():
        print(
            f"  {profile}: {profile_coverage['total_assertions']} executable "
            f"assertions, gate={profile_coverage['required_gate']}"
        )

    if coverage["uncovered_applicable_tests"]:
        print("  uncovered applicable tests:")
        for test in coverage["uncovered_applicable_tests"]:
            print(
                "    "
                f"{test['path']} [{test['lane']}/{test['category']}]: "
                f"{test['gap_kind']}"
            )


def main() -> int:
    args = parse_args()
    test_root = Path(args.root).resolve()
    if not (test_root / "sql").is_dir():
        print(
            f"DuckLake upstream test corpus is incomplete: missing {test_root / 'sql'}",
            file=sys.stderr,
        )
        return 1

    coverage = build_coverage(load_manifest(test_root), args.min_percent)
    if not args.quiet:
        print_coverage(coverage)

    if args.json:
        serialized = json.dumps(coverage, indent=2, sort_keys=True)
        if str(args.json) == "-":
            print(serialized)
        else:
            args.json.write_text(serialized + "\n", encoding="utf-8")

    if not coverage["passed"]:
        print(
            "DuckLake upstream oracle coverage check failed: "
            f"{coverage['coverage_percent']:.2f}% < {coverage['min_percent']:.2f}% "
            f"({coverage['uncovered_applicable_files']} applicable files uncovered)",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

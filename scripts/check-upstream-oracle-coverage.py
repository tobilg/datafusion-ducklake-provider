#!/usr/bin/env python3
"""Check upstream DuckLake oracle coverage against the classified corpus.

This intentionally measures DuckLake-spec compatibility coverage, not raw
DataFusion parsing of DuckDB sqllogictest syntax. The direct replay runner keeps
that lower-level SQL-shim metric separate.

The gate applies to the upstream files listed in
`scripts/ducklake-upstream-baseline.txt`. Files added upstream after that
baseline are reported separately and only gated by `--new-min-percent`, so a
corpus refresh does not silently lower the gated percentage.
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
        help="Minimum applicable upstream oracle file coverage percentage for baseline files",
    )
    parser.add_argument(
        "--new-min-percent",
        type=float,
        default=float(os.environ.get("DUCKLAKE_UPSTREAM_ORACLE_NEW_MIN_PERCENT", "0")),
        help="Minimum applicable oracle coverage percentage for upstream files added after the baseline",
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


def scope_coverage(tests: list[dict], gaps: list[dict], min_percent: float) -> dict:
    paths = {test["path"] for test in tests}
    scoped_gaps = [gap for gap in gaps if gap["path"] in paths]
    reference_only_gaps = [
        gap for gap in scoped_gaps if gap["gap_kind"] == "reference_only"
    ]
    uncovered_applicable_gaps = [
        gap for gap in scoped_gaps if gap["gap_kind"] != "reference_only"
    ]
    applicable_files = len(paths) - len(reference_only_gaps)
    covered_applicable_files = applicable_files - len(uncovered_applicable_gaps)
    percent = (
        100.0
        if applicable_files == 0
        else covered_applicable_files * 100.0 / applicable_files
    )
    return {
        "min_percent": min_percent,
        "passed": percent >= min_percent,
        "total_files": len(paths),
        "reference_only_files": len(reference_only_gaps),
        "applicable_files": applicable_files,
        "covered_applicable_files": covered_applicable_files,
        "uncovered_applicable_files": len(uncovered_applicable_gaps),
        "coverage_percent": percent,
        "uncovered_applicable_tests": uncovered_applicable_gaps,
    }


def build_coverage(manifest: dict, min_percent: float, new_min_percent: float) -> dict:
    gaps = manifest["coverage_gaps"]["tests"]
    tests = manifest["tests"]
    baseline = manifest["baseline"]
    if baseline["files"] == 0:
        # Without a baseline list, gate the whole corpus instead of passing vacuously.
        gated_tests, new_tests = tests, []
    else:
        gated_tests = [test for test in tests if test["baseline"]]
        new_tests = [test for test in tests if not test["baseline"]]
    gated = scope_coverage(gated_tests, gaps, min_percent)
    new = scope_coverage(new_tests, gaps, new_min_percent)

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
        **gated,
        "passed": gated["passed"] and new["passed"],
        "corpus_files": manifest["total"],
        "baseline": {
            "source": baseline["source"],
            "files": baseline["files"],
            "present": baseline["present"],
            "removed_upstream": baseline["removed_upstream"],
        },
        "new_upstream": new,
        "executable_assertion_inventory": {
            "shared_semantic_assertions": shared_semantic_assertions,
            "duckdb_file_provider_read_assertions": duckdb_file_specific,
            "live_backend_assertions": live_backend_specific,
            "all_profile_assertion_inventory": sum(
                profile["total_assertions"] for profile in profiles.values()
            ),
        },
        "profiles": profiles,
        "reference_only_reasons": manifest["coverage_gaps"][
            "counts_by_reference_only_reason"
        ],
    }


def print_coverage(coverage: dict) -> None:
    print("DuckLake upstream oracle coverage")
    baseline = coverage["baseline"]
    print(
        f"  corpus files: {coverage['corpus_files']} "
        f"(baseline {baseline['present']}/{baseline['files']} present from "
        f"{baseline['source']}, {coverage['new_upstream']['total_files']} added upstream)"
    )
    print(
        "  baseline applicable files: "
        f"{coverage['covered_applicable_files']}/{coverage['applicable_files']} "
        f"({coverage['coverage_percent']:.2f}%)"
    )
    print(f"  minimum required: {coverage['min_percent']:.2f}%")
    new = coverage["new_upstream"]
    print(
        "  new upstream applicable files: "
        f"{new['covered_applicable_files']}/{new['applicable_files']} "
        f"({new['coverage_percent']:.2f}%, minimum {new['min_percent']:.2f}%, "
        f"{new['reference_only_files']} reference-only)"
    )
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
        print("  uncovered baseline applicable tests:")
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

    coverage = build_coverage(
        load_manifest(test_root), args.min_percent, args.new_min_percent
    )
    if not args.quiet:
        print_coverage(coverage)

    if args.json:
        serialized = json.dumps(coverage, indent=2, sort_keys=True)
        if str(args.json) == "-":
            print(serialized)
        else:
            args.json.write_text(serialized + "\n", encoding="utf-8")

    if coverage["coverage_percent"] < coverage["min_percent"]:
        print(
            "DuckLake upstream oracle coverage check failed: "
            f"{coverage['coverage_percent']:.2f}% < {coverage['min_percent']:.2f}% "
            f"({coverage['uncovered_applicable_files']} baseline applicable files uncovered)",
            file=sys.stderr,
        )
        return 1
    new = coverage["new_upstream"]
    if not new["passed"]:
        print(
            "DuckLake upstream oracle coverage check failed for new upstream files: "
            f"{new['coverage_percent']:.2f}% < {new['min_percent']:.2f}% "
            f"({new['uncovered_applicable_files']} new applicable files uncovered)",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Prepare all workspace crates for a new, shared release version."""

from __future__ import annotations

import argparse
import difflib
import json
import os
import re
import shlex
import subprocess
import sys
from datetime import date
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parent.parent
CHANGELOG = Path("CHANGELOG.md")
LOCKFILE = Path("Cargo.lock")
COMPATIBILITY_DOC = Path("docs/compatibility.md")
VERSIONED_DOCS = (
    Path("docs/quickstart.md"),
    Path("docs/user-guide.md"),
)
CRATE_DEPENDENCIES = {
    Path("crates/ducklake-catalog/Cargo.toml"): (),
    Path("crates/ducklake-storage/Cargo.toml"): ("ducklake-catalog",),
    Path("crates/datafusion-ducklake/Cargo.toml"): (
        "ducklake-catalog",
        "ducklake-storage",
    ),
    Path("crates/datafusion-ducklake-cli/Cargo.toml"): (
        "datafusion-ducklake-provider",
    ),
}
RELEASE_CRATES = (
    "ducklake-catalog",
    "ducklake-storage",
    "datafusion-ducklake-provider",
    "datafusion-ducklake-cli",
)
SEMVER_RE = re.compile(
    r"^(0|[1-9][0-9]*)\."
    r"(0|[1-9][0-9]*)\."
    r"(0|[1-9][0-9]*)"
    r"(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)


class ReleasePreparationError(RuntimeError):
    """A release input or repository invariant is invalid."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Update all workspace crate versions, internal dependency requirements, "
            "Cargo.lock, the changelog, and versioned documentation."
        )
    )
    parser.add_argument(
        "version",
        help="new SemVer, with or without the tag-style leading 'v' (for example 0.2.0)",
    )
    parser.add_argument(
        "--date",
        default=date.today().isoformat(),
        dest="release_date",
        help="release date written to CHANGELOG.md (default: today)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the planned text changes without writing files or refreshing Cargo.lock",
    )
    parser.add_argument(
        "--allow-dirty",
        action="store_true",
        help="allow preparation in a worktree that already has changes",
    )
    return parser.parse_args()


def normalize_version(raw: str) -> str:
    version = raw[1:] if raw.startswith("v") else raw
    if not SEMVER_RE.fullmatch(version):
        raise ReleasePreparationError(
            f"invalid release version {raw!r}; expected X.Y.Z or X.Y.Z-prerelease"
        )
    return version


def parse_release_date(raw: str) -> str:
    try:
        return date.fromisoformat(raw).isoformat()
    except ValueError as error:
        raise ReleasePreparationError(
            f"invalid release date {raw!r}; expected YYYY-MM-DD"
        ) from error


def semver_parts(version: str) -> tuple[tuple[int, int, int], tuple[str, ...] | None]:
    match = SEMVER_RE.fullmatch(version)
    if match is None:
        raise ReleasePreparationError(f"existing crate version is not SemVer: {version}")
    core = (int(match[1]), int(match[2]), int(match[3]))
    prerelease = tuple(match[4].split(".")) if match[4] else None
    return core, prerelease


def compare_prerelease(left: tuple[str, ...], right: tuple[str, ...]) -> int:
    for left_part, right_part in zip(left, right):
        if left_part == right_part:
            continue
        left_numeric = left_part.isdigit()
        right_numeric = right_part.isdigit()
        if left_numeric and right_numeric:
            return -1 if int(left_part) < int(right_part) else 1
        if left_numeric != right_numeric:
            return -1 if left_numeric else 1
        return -1 if left_part < right_part else 1
    return (len(left) > len(right)) - (len(left) < len(right))


def compare_semver(left: str, right: str) -> int:
    left_core, left_pre = semver_parts(left)
    right_core, right_pre = semver_parts(right)
    if left_core != right_core:
        return -1 if left_core < right_core else 1
    if left_pre is None and right_pre is None:
        return 0
    if left_pre is None:
        return 1
    if right_pre is None:
        return -1
    return compare_prerelease(left_pre, right_pre)


def run_git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=ROOT_DIR,
        check=False,
        capture_output=True,
        text=True,
    )


def require_clean_worktree() -> None:
    result = run_git("status", "--porcelain", "--untracked-files=normal")
    if result.returncode != 0:
        raise ReleasePreparationError(
            f"could not inspect the Git worktree: {result.stderr.strip()}"
        )
    if result.stdout.strip():
        raise ReleasePreparationError(
            "the worktree already has changes; commit/stash them or pass --allow-dirty"
        )


def read_file(path: Path) -> str:
    try:
        return (ROOT_DIR / path).read_text(encoding="utf-8")
    except OSError as error:
        raise ReleasePreparationError(f"could not read {path}: {error}") from error


def package_version(path: Path, text: str) -> str:
    package_match = re.search(r"(?m)^\[package\]\s*$", text)
    if package_match is None:
        raise ReleasePreparationError(f"{path} has no [package] section")
    next_section = re.search(r"(?m)^\[", text[package_match.end() :])
    section_end = (
        package_match.end() + next_section.start() if next_section is not None else len(text)
    )
    section = text[package_match.end() : section_end]
    version_match = re.search(r'(?m)^version\s*=\s*"([^"]+)"\s*$', section)
    if version_match is None:
        raise ReleasePreparationError(f"{path} has no package version")
    return version_match[1]


def replace_package_version(path: Path, text: str, old: str, new: str) -> str:
    pattern = re.compile(rf'(?m)^version\s*=\s*"{re.escape(old)}"\s*$')
    updated, count = pattern.subn(f'version = "{new}"', text, count=1)
    if count != 1:
        raise ReleasePreparationError(
            f"expected one package version {old} in {path}, found {count}"
        )
    return updated


def replace_dependency_version(
    path: Path, text: str, dependency: str, old: str, new: str
) -> str:
    pattern = re.compile(
        rf'(?m)^({re.escape(dependency)}\s*=\s*\{{[^\n]*?version\s*=\s*")'
        rf'{re.escape(old)}("[^\n]*\}}\s*)$'
    )
    updated, count = pattern.subn(rf'\g<1>{new}\g<2>', text, count=1)
    if count != 1:
        raise ReleasePreparationError(
            f"expected {dependency} = {{ version = \"{old}\", ... }} once in {path}"
        )
    return updated


def update_lockfile(text: str, old: str, new: str) -> str:
    updated = text
    for crate in RELEASE_CRATES:
        pattern = re.compile(
            rf'(\[\[package\]\]\nname = "{re.escape(crate)}"\nversion = ")'
            rf'{re.escape(old)}("\n)'
        )
        updated, count = pattern.subn(rf'\g<1>{new}\g<2>', updated, count=1)
        if count != 1:
            raise ReleasePreparationError(
                f"expected one {crate} {old} package entry in {LOCKFILE}, found {count}"
            )
    return updated


def lockfile_versions(text: str) -> dict[str, str]:
    versions: dict[str, str] = {}
    for crate in RELEASE_CRATES:
        pattern = re.compile(
            rf'\[\[package\]\]\nname = "{re.escape(crate)}"\nversion = "([^"]+)"\n'
        )
        matches = pattern.findall(text)
        if len(matches) != 1:
            raise ReleasePreparationError(
                f"expected one {crate} package entry in {LOCKFILE}, found {len(matches)}"
            )
        versions[crate] = matches[0]
    return versions


def tag_date(version: str) -> str | None:
    result = run_git("show", "-s", "--format=%cs", f"v{version}")
    if result.returncode != 0:
        return None
    value = result.stdout.strip()
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        return None


def update_changelog(text: str, old: str, new: str, release_date: str) -> str:
    """Date the section that holds the notes of the new release.

    The notes are under a `## Unreleased` heading, or under a heading of the
    new version that has no date yet (`## X.Y.Z` or `## X.Y.Z - Unreleased`).
    The heading becomes `## X.Y.Z - <date>`; no empty `## Unreleased`
    heading is left above it.
    """
    escaped_new = re.escape(new)
    marker = re.compile(
        rf"(?m)^## (?:Unreleased|{escaped_new}(?:[ \t]+-[ \t]+Unreleased)?)[ \t]*$"
    )
    matches = list(marker.finditer(text))
    if len(matches) != 1:
        raise ReleasePreparationError(
            f"expected exactly one '## Unreleased' or undated '## {new}' heading in "
            f"{CHANGELOG}, found {len(matches)}; put the release notes under one"
        )

    heading = matches[0]
    next_heading = re.search(r"(?m)^## ", text[heading.end() :])
    section_end = heading.end() + next_heading.start() if next_heading else len(text)
    if not text[heading.end() : section_end].strip():
        raise ReleasePreparationError(
            f"the '{heading.group(0).strip()}' changelog section is empty"
        )
    dated = re.compile(rf"(?m)^## {escaped_new}[ \t]+-[ \t]+(?!Unreleased[ \t]*$)\S")
    if dated.search(text):
        raise ReleasePreparationError(f"CHANGELOG.md already contains a dated {new} section")

    updated = (
        text[: heading.start()] + f"## {new} - {release_date}" + text[heading.end() :]
    )

    stale_heading = f"## {old} - Unreleased"
    if stale_heading in updated:
        previous_date = tag_date(old)
        if previous_date is None:
            raise ReleasePreparationError(
                f"{CHANGELOG} still marks {old} as Unreleased, but tag v{old} "
                "has no discoverable release date"
            )
        updated = updated.replace(
            stale_heading, f"## {old} - {previous_date}", 1
        )
    return updated


def compatibility_release_row(line: str, old: str, new: str) -> str:
    newline = "\n" if line.endswith("\n") else ""
    cells = line.rstrip("\n").split("|")
    if len(cells) < 4:
        raise ReleasePreparationError(
            f"could not parse the {old} release row in {COMPATIBILITY_DOC}"
        )
    cells[1] = cells[1].replace(f"`{old}`", f"`{new}`", 1)
    cells[-2] = " Current release line. "
    return "|".join(cells) + newline


def update_compatibility_doc(text: str, old: str, new: str) -> str:
    lines = text.splitlines(keepends=True)
    row_pattern = re.compile(rf"^\|\s*`{re.escape(old)}`\s*\|")
    indexes = [index for index, line in enumerate(lines) if row_pattern.match(line)]
    if len(indexes) != 1:
        raise ReleasePreparationError(
            f"expected one {old} release row in {COMPATIBILITY_DOC}, found {len(indexes)}"
        )
    index = indexes[0]
    new_row = compatibility_release_row(lines[index], old, new)
    if lines[index].rstrip().endswith("Current release line. |"):
        lines[index] = lines[index].replace(
            "Current release line. |", "Previous release line. |"
        )
    lines.insert(index, new_row)
    return "".join(lines)


def update_versioned_doc(path: Path, text: str, old: str, new: str) -> str:
    count = text.count(old)
    if count == 0:
        raise ReleasePreparationError(f"expected at least one {old} reference in {path}")
    return text.replace(old, new)


def planned_changes(
    original: dict[Path, str], old: str, new: str, release_date: str
) -> dict[Path, str]:
    updated: dict[Path, str] = {}
    for path, dependencies in CRATE_DEPENDENCIES.items():
        text = replace_package_version(path, original[path], old, new)
        for dependency in dependencies:
            text = replace_dependency_version(path, text, dependency, old, new)
        updated[path] = text

    updated[LOCKFILE] = update_lockfile(original[LOCKFILE], old, new)
    updated[CHANGELOG] = update_changelog(
        original[CHANGELOG], old, new, release_date
    )
    updated[COMPATIBILITY_DOC] = update_compatibility_doc(
        original[COMPATIBILITY_DOC], old, new
    )
    for path in VERSIONED_DOCS:
        updated[path] = update_versioned_doc(path, original[path], old, new)
    return updated


def print_dry_run(changes: dict[Path, str], original: dict[Path, str]) -> None:
    for path, updated in changes.items():
        diff = difflib.unified_diff(
            original[path].splitlines(keepends=True),
            updated.splitlines(keepends=True),
            fromfile=str(path),
            tofile=str(path),
        )
        sys.stdout.writelines(diff)
    print("Would verify the prepared workspace with cargo metadata --locked.")


def verify_release_metadata(expected_version: str) -> None:
    locked_versions = lockfile_versions(read_file(LOCKFILE))
    lock_mismatches = {
        crate: version
        for crate, version in locked_versions.items()
        if version != expected_version
    }
    if lock_mismatches:
        raise ReleasePreparationError(
            f"Cargo.lock version verification failed; expected {expected_version}, "
            f"found {lock_mismatches}"
        )

    command = [
        *shlex.split(os.environ.get("CARGO", "cargo")),
        "metadata",
        "--locked",
        "--no-deps",
        "--format-version",
        "1",
    ]
    result = subprocess.run(
        command,
        cwd=ROOT_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise ReleasePreparationError(
            "cargo metadata --locked could not verify the prepared release:\n"
            + result.stderr.rstrip()
        )
    try:
        metadata = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise ReleasePreparationError("cargo metadata returned invalid JSON") from error

    versions = {
        package["name"]: package["version"]
        for package in metadata["packages"]
        if package["name"] in RELEASE_CRATES
    }
    missing = [crate for crate in RELEASE_CRATES if crate not in versions]
    mismatched = {
        crate: versions[crate]
        for crate in RELEASE_CRATES
        if crate in versions and versions[crate] != expected_version
    }
    if missing or mismatched:
        raise ReleasePreparationError(
            f"cargo metadata version verification failed; missing={missing}, "
            f"mismatched={mismatched}"
        )


def main() -> int:
    args = parse_args()
    try:
        version = normalize_version(args.version)
        release_date = parse_release_date(args.release_date)
        if not args.dry_run and not args.allow_dirty:
            require_clean_worktree()

        paths = tuple(CRATE_DEPENDENCIES) + (
            CHANGELOG,
            LOCKFILE,
            COMPATIBILITY_DOC,
            *VERSIONED_DOCS,
        )
        original = {path: read_file(path) for path in paths}
        current_versions = {
            path: package_version(path, original[path]) for path in CRATE_DEPENDENCIES
        }
        distinct_versions = set(current_versions.values())
        if len(distinct_versions) != 1:
            raise ReleasePreparationError(
                f"workspace crate versions do not match: {current_versions}"
            )
        current = distinct_versions.pop()
        if compare_semver(version, current) <= 0:
            raise ReleasePreparationError(
                f"new version {version} must be greater than current version {current}"
            )

        changes = planned_changes(original, current, version, release_date)
        if args.dry_run:
            print_dry_run(changes, original)
            return 0

        try:
            for path, updated in changes.items():
                (ROOT_DIR / path).write_text(updated, encoding="utf-8")
            verify_release_metadata(version)
        except Exception:
            for path, contents in original.items():
                (ROOT_DIR / path).write_text(contents, encoding="utf-8")
            raise

        print(f"Prepared release {version} from {current} ({release_date}).")
        for path in changes:
            print(f"  updated {path}")
        print("Review the diff, run the release gates, and commit the preparation.")
        return 0
    except ReleasePreparationError as error:
        print(f"prepare-release: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

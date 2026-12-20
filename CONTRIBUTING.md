# Contributing

For project orientation, start with `docs/README.md`, then use
`docs/quickstart.md` for a first local run and `docs/testing.md` for the test
profile that matches your change.

## Backends are separate build configurations

Each metadata backend (`sqlite`, `duckdb`, `postgres`, `quack`) is an optional,
feature-gated build. They are additive and compile together — `cargo build
--all-features` produces a binary with all four — but a lot of code is only
compiled or only *used* under a specific feature. As a result:

- A single-feature build (e.g. the default `sqlite`) legitimately contains code
  that is dead/unused/uninhabited *for that build* but live for another backend.
- The crate's own integration tests assume specific feature sets.

## Linting

CI runs clippy in three configurations:

```sh
# 1. No backends at all (the common, backend-agnostic code).
cargo clippy -p ducklake-storage    --no-default-features --all-targets -- -D warnings
cargo clippy -p datafusion-ducklake-provider --no-default-features --all-targets -- -D warnings

# 2. Each storage backend on its own, library and tests, with no unused code.
for f in sqlite duckdb postgres quack; do
  cargo clippy -p ducklake-storage --no-default-features --features "$f" --all-targets -- \
    -D warnings \
    -A clippy::too_many_arguments \
    -A clippy::large_enum_variant
done

# 3. Every backend + all test/example targets. This is the primary lint.
cargo clippy --workspace --all-features --all-targets -- \
  -D warnings \
  -A dead_code \
  -A clippy::too_many_arguments \
  -A clippy::large_enum_variant
```

With all features on there is no cross-feature dead code, so the allow-list stays
minimal: `dead_code` covers a couple of methods that are unreachable when a
higher-priority backend wins the `cfg` dispatch; the two `clippy` allows are
accepted design choices in this codebase.

The per-backend run catches `cfg` gates that compile code into a build that
never uses it. Gate code on the backends that call it. Add `test` to a gate
only when tests in every backend's build use the item.

### Do NOT run `cargo clippy --fix` on a single feature set

`clippy --fix` only sees the code compiled under the *active* features. Run under
one backend it will "fix" things that look unused there but are used by other
backends — e.g. stripping cross-feature re-exports or renaming a parameter to
`_name` — which silently **breaks the other backend builds**. If you must use
`--fix`, review every change and re-check each backend:

```sh
for f in sqlite duckdb postgres quack; do
  cargo check -p ducklake-storage --no-default-features --features "$f" || break
done
```

## Dependencies

Dependency advisories, licenses, bans, and sources are gated by
[`cargo-deny`](https://github.com/EmbarkStudios/cargo-deny) via `deny.toml`:

```sh
cargo deny check
```

## Formatting

```sh
cargo fmt --all
```

## Documentation Checks

Public documentation should avoid stale internal planning terms, removed test
wrappers, and old feature names. CI runs:

```sh
scripts/check-docs.sh
```

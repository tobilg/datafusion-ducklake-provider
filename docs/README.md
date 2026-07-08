# Documentation

Start here when you are new to `datafusion-ducklake-provider`.

| Document | Use it for |
|---|---|
| [Quickstart](quickstart.md) | Create a tiny DuckLake table through DataFusion, optionally compare with a DuckDB-created fixture, and read it in a few minutes. |
| [User Guide](user-guide.md) | Application setup, backend registration, object stores, reads, writes, maintenance, and examples. |
| [DuckLake CLI](cli.md) | Install and use `ducklake-cli` for interactive and scriptable SQL sessions. |
| [SQL Reference](sql-reference.md) | DuckLake-specific `ATTACH`/`DETACH`, settings, DDL/DML compatibility, maintenance calls, and table functions. |
| [Architecture](architecture.md) | Crate boundaries, read/write/maintenance paths, backend responsibilities, object-store handling, and testing architecture. |
| [Compatibility Matrix](compatibility.md) | Backend, object-store, SQL, type, test-coverage, and dependency compatibility. |
| [Known Limitations](known-limitations.md) | Unsupported or intentionally fail-closed behavior for the current release line. |
| [Testing](testing.md) | Local and CI test profiles, service setup, logs, timings, and release gates. |
| [Integration Test Reference](integration-tests.md) | Detailed upstream DuckLake corpus classification and live/backend oracle coverage notes. |
| [Troubleshooting](troubleshooting.md) | Common local setup, backend, object-store, Quack, and test-runner problems. |

Release history lives in the root [CHANGELOG](../CHANGELOG.md). Historical
implementation notes remain in [release-notes.md](release-notes.md) until their
useful compatibility details are folded into the user-facing references above.

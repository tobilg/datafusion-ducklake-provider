#!/usr/bin/env python3
"""Build a compatibility manifest for DuckDB DuckLake upstream sqllogictests."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path


LANE_DESCRIPTIONS = {
    "provider_read_oracle": (
        "DuckDB-generated catalog/data fixtures that should be compared through "
        "DataFusion SELECT/read behavior."
    ),
    "write_maintenance_oracle": (
        "DuckLake write, delete, update, compaction, cleanup, and transaction "
        "behavior to mirror through DataFusion write APIs or DuckDB oracle fixtures."
    ),
    "live_backend_oracle": (
        "Tests requiring external services or live protocol backends such as "
        "object storage, secrets, or Quack."
    ),
    "duckdb_extension_reference": (
        "DuckDB extension SQL surface used as behavioral reference, but not a "
        "direct DataFusion provider test."
    ),
    "mixed_oracle_candidate": (
        "Regression tests that need per-file triage before they can be assigned "
        "to a narrower executable lane."
    ),
    "unsupported_or_fail_closed": (
        "Spec surfaces that currently remain fail-closed or require a dedicated "
        "future feature before compatibility execution."
    ),
}


CATEGORY_LANES = {
    "add_files": "provider_read_oracle",
    "alter": "provider_read_oracle",
    "attach": "duckdb_extension_reference",
    "audit": "duckdb_extension_reference",
    "autoloading": "duckdb_extension_reference",
    "benchmark": "duckdb_extension_reference",
    "catalog": "provider_read_oracle",
    "checkpoint": "duckdb_extension_reference",
    "cleanup": "write_maintenance_oracle",
    "clickbench": "duckdb_extension_reference",
    "cloud": "live_backend_oracle",
    "comments": "duckdb_extension_reference",
    "compaction": "write_maintenance_oracle",
    "concurrent": "write_maintenance_oracle",
    "constraints": "duckdb_extension_reference",
    "create_table_inline_partition_sort": "write_maintenance_oracle",
    "data_inlining": "provider_read_oracle",
    "default": "provider_read_oracle",
    "delete": "write_maintenance_oracle",
    "deletion_inlining": "write_maintenance_oracle",
    "ducklake_basic.test": "provider_read_oracle",
    "encryption": "unsupported_or_fail_closed",
    "functions": "duckdb_extension_reference",
    "general": "provider_read_oracle",
    "geo": "unsupported_or_fail_closed",
    "initialize": "duckdb_extension_reference",
    "insert": "write_maintenance_oracle",
    "issues": "mixed_oracle_candidate",
    "list_files": "duckdb_extension_reference",
    "macros": "duckdb_extension_reference",
    "merge": "write_maintenance_oracle",
    "metadata": "provider_read_oracle",
    "migration": "duckdb_extension_reference",
    "partitioning": "provider_read_oracle",
    "quack": "live_backend_oracle",
    "remove_orphans": "write_maintenance_oracle",
    "reserved_names": "duckdb_extension_reference",
    "retry": "write_maintenance_oracle",
    "rewrite_data_files": "write_maintenance_oracle",
    "rowid": "duckdb_extension_reference",
    "schema_evolution": "provider_read_oracle",
    "secrets": "live_backend_oracle",
    "settings": "duckdb_extension_reference",
    "snapshot_info": "duckdb_extension_reference",
    "sorted_table": "duckdb_extension_reference",
    "stats": "provider_read_oracle",
    "table_changes": "provider_read_oracle",
    "time_travel": "provider_read_oracle",
    "tpch": "duckdb_extension_reference",
    "transaction": "write_maintenance_oracle",
    "types": "provider_read_oracle",
    "update": "write_maintenance_oracle",
    "view": "duckdb_extension_reference",
    "virtualcolumns": "provider_read_oracle",
}

FILE_LANE_OVERRIDES = {
    "catalog/create_then_drop_macro.test": "duckdb_extension_reference",
    "catalog/drop_entry_same_schema.test": "duckdb_extension_reference",
    "catalog/drop_schema_after_drop_dependents.test": "duckdb_extension_reference",
    "catalog/drop_schema_transaction_local_entries.test": "duckdb_extension_reference",
    "catalog/drop_schema_with_table_macro.test": "duckdb_extension_reference",
    "catalog/macro_special_characters.test": "duckdb_extension_reference",
    "concurrent/concurrent_view_bind.test": "provider_read_oracle",
    "constraints/not_null.test": "write_maintenance_oracle",
    "constraints/not_null_drop_column.test": "write_maintenance_oracle",
    "constraints/unsupported.test": "unsupported_or_fail_closed",
    "add_files/add_file_footer_size.test": "write_maintenance_oracle",
    "add_files/add_files_complex_nested_stats_mre.test": "write_maintenance_oracle",
    "add_files/add_files_table_changes.test": "write_maintenance_oracle",
    "add_files/add_rollback.test": "write_maintenance_oracle",
    "alter/add_column_transaction_local.test": "write_maintenance_oracle",
    "alter/comment_then_drop_same_transaction.test": "write_maintenance_oracle",
    "alter/issue_1141.test": "duckdb_extension_reference",
    "alter/issue_944.test": "duckdb_extension_reference",
    "alter/promote_type_all.test": "duckdb_extension_reference",
    "alter/rename_column_with_case_insensitive_name.test": "duckdb_extension_reference",
    "alter/rename_entity.test": "write_maintenance_oracle",
    "alter/rename_table_within_transaction.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_constraints.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_encryption.test": "unsupported_or_fail_closed",
    "data_inlining/data_inlining_large.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_prepare.test": "duckdb_extension_reference",
    "data_inlining/data_inlining_table_changes.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_variant.test": "write_maintenance_oracle",
    "data_inlining/flush_concurrent_insert.test": "write_maintenance_oracle",
    "data_inlining/inlined_data_table_leak.test": "write_maintenance_oracle",
    "data_inlining/inlining_global_options.test": "write_maintenance_oracle",
    "data_inlining/inlining_issue_on_empty_inline.test": "write_maintenance_oracle",
    "data_inlining/inlining_unsupported_systems.test": "duckdb_extension_reference",
    "deletion_inlining/test_deletion_inlining_encryption.test": "unsupported_or_fail_closed",
    "deletion_inlining/test_deletion_inlining_encryption_merge.test": "unsupported_or_fail_closed",
    "data_inlining/table_stats.test": "write_maintenance_oracle",
    "compaction/compaction_encrypted.test": "unsupported_or_fail_closed",
    "default/all_types_column_default_stats.test": "write_maintenance_oracle",
    "general/data_path_tag.test": "duckdb_extension_reference",
    "general/database_size.test": "duckdb_extension_reference",
    "general/default_path.test": "duckdb_extension_reference",
    "general/detach_ducklake.test": "duckdb_extension_reference",
    "general/generated_columns.test": "unsupported_or_fail_closed",
    "general/missing_parquet.test": "duckdb_extension_reference",
    "general/paths.test": "duckdb_extension_reference",
    "general/prepared_statement.test": "duckdb_extension_reference",
    "general/recursive_metadata_catalog.test": "duckdb_extension_reference",
    "general/table_cardinality.test": "duckdb_extension_reference",
    "issues/corrupted_catalog_fault_isolation.test": "duckdb_extension_reference",
    "issues/issue_1027_hive_path_scan.test": "provider_read_oracle",
    "issues/issue_1074.test": "provider_read_oracle",
    "issues/issue_1135.test": "provider_read_oracle",
    "issues/issue_852_schema_cache_growth.test": "duckdb_extension_reference",
    "issues/issue_852_stats_cache_growth.test": "duckdb_extension_reference",
    "issues/issue_865_update_wrong_result.test": "provider_read_oracle",
    "issues/issue_sqlite_snapshot_time.test": "provider_read_oracle",
    "issues/late_materialization.test": "provider_read_oracle",
    "issues/options_unknown_metadata_key.test": "duckdb_extension_reference",
    "issues/view_tosql_performance.test": "provider_read_oracle",
    "metadata/ducklake_duckdb_tables.test": "duckdb_extension_reference",
    "metadata/ducklake_settings.test": "duckdb_extension_reference",
    "metadata/ducklake_settings_s3.test": "duckdb_extension_reference",
    "metadata/ducklake_settings_postgres.test": "duckdb_extension_reference",
    "metadata/ducklake_settings_sqlite.test": "duckdb_extension_reference",
    "metadata/ducklake_ui_catalog_query.test": "duckdb_extension_reference",
    "metadata/appender_variant_stats.test": "write_maintenance_oracle",
    "metadata/hide_metadata_catalog.test": "duckdb_extension_reference",
    "partitioning/multi_key_merge.test": "write_maintenance_oracle",
    "partitioning/multi_key_partition.test": "write_maintenance_oracle",
    "partitioning/multi_table_partition.test": "write_maintenance_oracle",
    "partitioning/partition_nop.test": "write_maintenance_oracle",
    "partitioning/partition_rename_in_transaction.test": "write_maintenance_oracle",
    "partitioning/partition_tpch.test_slow": "duckdb_extension_reference",
    "schema_evolution/field_ids.test": "write_maintenance_oracle",
    "secrets/ducklake_secrets.test": "duckdb_extension_reference",
    "stats/cardinality.test": "duckdb_extension_reference",
    "stats/global_stats.test": "write_maintenance_oracle",
    "stats/global_stats_transactions.test": "write_maintenance_oracle",
    "stats/table_stats_without_column_stats.test": "write_maintenance_oracle",
    "stats/variant_mixed_type_stats.test": "write_maintenance_oracle",
    "stats/variant_shredded_stats.test": "write_maintenance_oracle",
    "stats/variant_stats_special_chars.test": "write_maintenance_oracle",
    "table_changes/ducklake_lower_timestamp.test": "write_maintenance_oracle",
    "table_changes/ducklake_table_changes.test": "write_maintenance_oracle",
    "table_changes/ducklake_table_changes_view_crash.test": "write_maintenance_oracle",
    "table_changes/ducklake_table_deletions_projection_order.test": "write_maintenance_oracle",
    "table_changes/ducklake_table_insertions.test": "write_maintenance_oracle",
    "table_changes/window_partition_row_loss.test": "write_maintenance_oracle",
    "types/json_alter_table.test": "duckdb_extension_reference",
    "types/unsupported.test": "unsupported_or_fail_closed",
    "types/variant.test": "write_maintenance_oracle",
    "add_files/add_files_type_check_variant.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_variant_types.test": "write_maintenance_oracle",
    "data_inlining/data_inlining_variant_unencodable.test": "write_maintenance_oracle",
    "data_inlining/variant_inlining_version_gate.test": "write_maintenance_oracle",
    "default/variant_and_expression_defaults.test": "write_maintenance_oracle",
    "retry/inlined_variant_commit_retry.test": "write_maintenance_oracle",
    "stats/variant_float_and_nested_shredded_stats.test": "write_maintenance_oracle",
    "stats/variant_stats_large_counts.test": "write_maintenance_oracle",
    "stats/variant_stats_quote_rewrite.test": "write_maintenance_oracle",
    "stats/variant_stats_quoted_field.test": "write_maintenance_oracle",
}

KNOWN_PROVIDER_READ_BLOCKERS = {}

KNOWN_TRANSACTION_LOCAL_BLOCKERS = {}

KNOWN_WRITE_MAINTENANCE_BLOCKERS = {}

REFERENCE_ONLY_REASON_DESCRIPTIONS = {
    "added_after_baseline_pending_triage": (
        "Added upstream after the coverage baseline; it is classified as DuckDB "
        "extension reference behavior until it is triaged into an executable lane."
    ),
    "covered_by_focused_regressions": (
        "DuckLake behavior is already exercised through narrower local/oracle "
        "regressions; the full upstream file remains a DuckDB-extension SQL "
        "surface reference."
    ),
    "duckdb_attach_session_surface_non_goal": (
        "DuckDB ATTACH/DETACH/autoload/checkpoint/session mechanics are outside "
        "the DataFusion registration and provider API integration model."
    ),
    "duckdb_catalog_sql_surface_non_goal": (
        "DuckDB catalog SQL, macro, or dependency-management behavior is outside "
        "the provider compatibility surface unless it affects persisted DuckLake "
        "metadata read/write parity."
    ),
    "duckdb_secret_manager_surface_non_goal": (
        "DuckDB CREATE SECRET and implicit DuckLake ATTACH lookup behavior is "
        "outside the provider compatibility surface; DataFusion callers pass "
        "backend and object-store connection options explicitly."
    ),
    "catalog_migration_non_goal": (
        "Catalog migration is explicitly owned by DuckDB and is outside this "
        "provider's compatibility surface."
    ),
    "metadata_helper_backlog": (
        "DuckLake metadata helper/function behavior should be expanded through "
        "storage helper or catalog-provider oracle batches."
    ),
    "sorted_table_backlog": (
        "Sorted-table write/maintenance semantics are only partially covered; "
        "the local tranche covers simple-column SET/RESET SORTED BY metadata "
        "across catalog backends plus SQLite sorted append, flush-inlined-data, "
        "merge-adjacent compaction, simple sort-key drop/reset guards, and "
        "renamed simple sort keys, while the upstream category still contains "
        "expression, macro, transaction, spatial, schema-version, and broader "
        "cross-backend sorted-write cases."
    ),
    "large_workload_reference": (
        "Large workload coverage is useful for release/performance confidence but "
        "is not the fastest path to closing format semantics."
    ),
    "duckdb_extension_cache_or_fault_reference": (
        "DuckDB extension cache/fault-isolation behavior is a reference for "
        "robustness, not a direct DataFusion provider compatibility lane."
    ),
    "virtual_column_rowid_backlog": (
        "DuckLake virtual-column rowid behavior is partially covered; these files "
        "remain backlog for broader virtual-column SQL surface coverage."
    ),
    "duckdb_runtime_setting_surface_non_goal": (
        "DuckDB runtime settings are outside this provider's compatibility "
        "surface unless they affect persisted DuckLake metadata/data or "
        "DataFusion provider configuration; DataFusion callers use "
        "provider/session APIs and object-store configuration explicitly."
    ),
    "duckdb_extension_function_surface_non_goal": (
        "DuckDB extension functions such as Spatial are outside this provider's "
        "compatibility surface unless the user registers equivalent DataFusion "
        "UDFs; unsupported sort "
        "expressions fail closed before committing writes."
    ),
    "duckdb_identifier_surface_reference": (
        "DuckDB identifier/reserved-name SQL surface is a parser/reference concern "
        "unless it changes persisted DuckLake metadata semantics."
    ),
    "type_evolution_reference_backlog": (
        "Type/evolution behavior is in scope, but this full upstream file still "
        "needs a behavior-preserving local adapter."
    ),
    "view_sql_surface_backlog": (
        "View behavior is partially covered through catalog-provider adapters; "
        "remaining files need broader DuckDB view SQL normalization."
    ),
}

REFERENCE_ONLY_REASON_BY_CATEGORY = {
    "alter": "covered_by_focused_regressions",
    "attach": "duckdb_attach_session_surface_non_goal",
    "autoloading": "duckdb_attach_session_surface_non_goal",
    "benchmark": "large_workload_reference",
    "catalog": "duckdb_catalog_sql_surface_non_goal",
    "checkpoint": "duckdb_attach_session_surface_non_goal",
    "clickbench": "large_workload_reference",
    "data_inlining": "covered_by_focused_regressions",
    "general": "duckdb_attach_session_surface_non_goal",
    "initialize": "duckdb_attach_session_surface_non_goal",
    "issues": "duckdb_extension_cache_or_fault_reference",
    "macros": "duckdb_catalog_sql_surface_non_goal",
    "metadata": "metadata_helper_backlog",
    "migration": "catalog_migration_non_goal",
    "partitioning": "large_workload_reference",
    "reserved_names": "duckdb_identifier_surface_reference",
    "rowid": "virtual_column_rowid_backlog",
    "secrets": "duckdb_secret_manager_surface_non_goal",
    "settings": "duckdb_runtime_setting_surface_non_goal",
    "snapshot_info": "metadata_helper_backlog",
    "sorted_table": "sorted_table_backlog",
    "tpch": "large_workload_reference",
    "types": "type_evolution_reference_backlog",
    "view": "view_sql_surface_backlog",
}

REFERENCE_ONLY_REASON_OVERRIDES = {
    "general/missing_parquet.test": "covered_by_focused_regressions",
    "general/prepared_statement.test": "duckdb_attach_session_surface_non_goal",
    "issues/issue_852_schema_cache_growth.test": "duckdb_extension_cache_or_fault_reference",
    "issues/issue_852_stats_cache_growth.test": "duckdb_extension_cache_or_fault_reference",
    "issues/corrupted_catalog_fault_isolation.test": "duckdb_extension_cache_or_fault_reference",
    "metadata/ducklake_settings_postgres.test": "covered_by_focused_regressions",
    "rowid/ducklake_row_id.test": "covered_by_focused_regressions",
    "rowid/ducklake_row_id_update.test": "covered_by_focused_regressions",
    "settings/max_retry_count.test": "covered_by_focused_regressions",
    "settings/per_thread_output.test": "covered_by_focused_regressions",
    "snapshot_info/ducklake_last_commit.test": "duckdb_attach_session_surface_non_goal",
    "sorted_table/data_inlining_flush_sorted_alter_table.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_basic.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_basic_expression.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_expression_deletes_999.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_expression_deletes_999_transaction.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_macro_errors.test": "duckdb_catalog_sql_surface_non_goal",
    "sorted_table/data_inlining_flush_sorted_macro_expression_transaction.test": "duckdb_catalog_sql_surface_non_goal",
    "sorted_table/data_inlining_flush_sorted_renamed.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_reset.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_sequential_updates.test": "covered_by_focused_regressions",
    "sorted_table/data_inlining_flush_sorted_transaction_renamed.test": "covered_by_focused_regressions",
    "sorted_table/drop_sorted_column.test": "covered_by_focused_regressions",
    "sorted_table/flush_sorted_rename_quoted.test": "covered_by_focused_regressions",
    "sorted_table/insert_sorted_basic.test": "covered_by_focused_regressions",
    "sorted_table/insert_sorted_default_direction.test": "covered_by_focused_regressions",
    "sorted_table/insert_sorted_expression.test": "covered_by_focused_regressions",
    "sorted_table/insert_sorted_macro_expression.test": "duckdb_catalog_sql_surface_non_goal",
    "sorted_table/insert_sorted_sort_on_insert_option.test": "covered_by_focused_regressions",
    "sorted_table/insert_sorted_transaction.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_basic.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_case_insensitivity.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_drop_recreate.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_expression.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_macro_expression.test": "duckdb_catalog_sql_surface_non_goal",
    "sorted_table/merge_adjacent_sorted_macro_expression_transaction.test": "duckdb_catalog_sql_surface_non_goal",
    "sorted_table/merge_adjacent_sorted_nested_expression.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_repeated.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_reset.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_renamed.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_spatial_hilbert.test": "duckdb_extension_function_surface_non_goal",
    "sorted_table/merge_adjacent_sorted_transaction_alter_table_unrelated.test": "covered_by_focused_regressions",
    "sorted_table/merge_adjacent_sorted_transaction_renamed.test": "covered_by_focused_regressions",
    "sorted_table/reset_sorted_by_schema_version.test": "covered_by_focused_regressions",
    "sorted_table/schema_version_mixed_operations.test": "covered_by_focused_regressions",
    "sorted_table/schema_version_same_transaction.test": "covered_by_focused_regressions",
    "sorted_table/set_default_preserves_sort_key.test": "covered_by_focused_regressions",
    "sorted_table/set_sorted_by_rollback_basic.test": "covered_by_focused_regressions",
    "sorted_table/set_sorted_by_rollback_mixed.test": "covered_by_focused_regressions",
    "types/json_alter_table.test": "covered_by_focused_regressions",
    "view/ducklake_rename_view_incorect.test": "duckdb_catalog_sql_surface_non_goal",
    "view/ducklake_view_table_conflict.test": "covered_by_focused_regressions",
}

EXECUTABLE_FAIL_CLOSED_CASES = {
    "general/generated_columns.test": {
        "assertions": 1,
        "notes": (
            "DuckDB rejects generated columns for DuckLake tables. The "
            "DataFusion DuckLake SQL compatibility path rejects generated "
            "column CREATE TABLE syntax before DataFusion can drop the "
            "generated-expression metadata and verifies no DuckLake table "
            "metadata is committed."
        ),
    },
    "constraints/unsupported.test": {
        "assertions": 2,
        "notes": (
            "DuckDB rejects DuckLake primary-key and CHECK constraints before "
            "catalog commit. The DataFusion DuckLake SQL compatibility path "
            "rejects equivalent CREATE TABLE constraints and verifies no "
            "DuckLake table metadata is committed."
        ),
    },
    "encryption/encryption.test": {
        "assertions": 3,
        "notes": (
            "Encryption is intentionally fail-closed: local provider tests reject "
            "encrypted catalog metadata plus encrypted data-file and delete-file "
            "metadata before scan/write execution."
        ),
    },
    "encryption/partitioning_encryption.test": {
        "assertions": 1,
        "notes": (
            "Full encrypted partitioned-file support is deferred; local provider "
            "coverage verifies encrypted partitioned catalogs fail closed at the "
            "catalog metadata gate."
        ),
    },
    "data_inlining/data_inlining_encryption.test": {
        "assertions": 1,
        "notes": (
            "Encrypted inlined data is intentionally fail-closed: local provider "
            "coverage rejects the encrypted catalog before reading inlined or "
            "flushed encrypted Parquet data."
        ),
    },
    "deletion_inlining/test_deletion_inlining_encryption.test": {
        "assertions": 1,
        "notes": (
            "Encrypted deletion-inlining catalogs are intentionally fail-closed: "
            "local provider coverage rejects an encrypted catalog that also has "
            "inlined-delete metadata before scan planning proceeds."
        ),
    },
    "deletion_inlining/test_deletion_inlining_encryption_merge.test": {
        "assertions": 1,
        "notes": (
            "Encrypted flushed/merged deletion-inlining delete files are "
            "intentionally fail-closed: local provider coverage rejects an "
            "encrypted delete-file metadata row on an inlined-delete table."
        ),
    },
    "compaction/compaction_encrypted.test": {
        "assertions": 1,
        "notes": (
            "Encrypted compaction is intentionally fail-closed: local provider "
            "coverage rejects an encrypted DuckLake catalog before merge-adjacent "
            "planning can read source files or write compacted replacements."
        ),
    },
    "types/unsupported.test": {
        "assertions": 6,
        "notes": (
            "DuckDB rejects these unsupported CREATE TABLE type shapes before "
            "catalog commit. The DataFusion provider cannot parse DuckDB-only "
            "DDL forms, so local coverage mutates equivalent unsupported "
            "DuckLake column_type metadata, including a nested struct child, "
            "and verifies table planning fails closed before any read."
        ),
    },
}

EXECUTABLE_UNSUPPORTED_SURFACE_CASES = {
    "geo/ducklake_geometry.test": {
        "assertions": 4,
        "notes": (
            "DuckDB GEOMETRY SQL/WKT display is covered by DataFusion binary "
            "WKB provider regressions. Local coverage verifies top-level geometry "
            "file/table extra_stats and merge-adjacent preservation."
        ),
    },
    "geo/ducklake_geometry_add_files.test": {
        "assertions": 2,
        "notes": (
            "DuckDB ducklake_add_data_files GEOMETRY SQL is covered by a "
            "catalog-backed geometry Parquet registration regression. Local coverage "
            "verifies WKB materialization and geometry extra_stats for the "
            "registered file."
        ),
    },
    "geo/ducklake_geometry_stats.test": {
        "assertions": 2,
        "notes": (
            "DuckDB stats(g) output is covered by direct DuckLake "
            "extra_stats assertions. Local coverage verifies Z, M, and ZM WKB "
            "bounds and geometry type tracking in file/table stats."
        ),
    },
    "geo/ducklake_geometry_inlining.test": {
        "assertions": 2,
        "notes": (
            "DuckDB GEOMETRY insertion inlining is covered by a provider read "
            "of catalog-backed inlined geometry rows. Local coverage verifies "
            "COUNT(*) and WKB byte materialization from ducklake_inlined_data."
        ),
    },
    "geo/ducklake_geometry_merge.test": {
        "assertions": 3,
        "notes": (
            "DuckDB MERGE/GEOMETRY behavior is covered by provider UPDATE over "
            "WKB binary geometry. Local coverage verifies affected-row count, "
            "updated WKB materialization, and replacement-file geometry "
            "extra_stats."
        ),
    },
    "geo/ducklake_geometry_nested_list.test": {
        "assertions": 2,
        "notes": (
            "DuckDB list-of-GEOMETRY behavior is covered by a DataFusion List<Binary> "
            "append, verifying geometry extra_stats for the list element field."
        ),
    },
    "geo/ducklake_geometry_nested_map.test": {
        "assertions": 2,
        "notes": (
            "DuckDB map-to-GEOMETRY behavior is covered by a DataFusion Map value "
            "append, verifying geometry extra_stats for the map value field."
        ),
    },
    "geo/ducklake_geometry_nested_struct.test": {
        "assertions": 2,
        "notes": (
            "DuckDB struct-with-GEOMETRY behavior is covered by a DataFusion "
            "Struct<Binary> append, verifying geometry extra_stats for the "
            "nested struct child."
        ),
    },
}

EXECUTABLE_METADATA_HELPER_CASES = {
    "audit/test_base_audit.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored set_commit_message rows are compared with the "
            "storage-level list_snapshots helper for author, commit_message, "
            "and commit_extra_info. Transaction-local require_commit_message "
            "and rollback behavior remain reference behavior."
        ),
    },
    "comments/comments.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored table and view comments are compared with the "
            "storage-level list_tags helper after resolving active ducklake_tag "
            "rows to visible catalog objects. Rollback and error-message checks "
            "remain DuckDB reference behavior."
        ),
    },
    "comments/comment_on_column.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored column comments are compared with the storage-level "
            "list_tags helper after resolving active ducklake_column_tag rows "
            "to visible table columns. Transaction-local rollback remains "
            "DuckDB reference behavior."
        ),
    },
    "comments/comment_preserves_other_tags.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored comment updates plus an unrelated table tag are "
            "compared with the storage-level list_tags helper, proving "
            "non-comment object tags remain active beside active comments. "
            "The upstream non-comment column-tag mutation remains reference "
            "behavior because the current C++ implementation only loads "
            "comment tags for columns."
        ),
    },
    "comments/comment_duplicate_same_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored committed transactions with repeated table, column, "
            "and view COMMENT statements are compared with the storage-level "
            "list_tags helper, proving only the latest committed comment value "
            "is active."
        ),
    },
    "comments/comment_schema_version.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored comment and comment-clear operations are compared "
            "with storage-level list_tags plus schema_versions, including NULL "
            "active comment tag values after COMMENT ... IS NULL."
        ),
    },
    "comments/comment_mixed_operations.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored comments interleaved with ALTER TABLE operations "
            "are compared with storage-level list_tags plus schema_versions for "
            "the committed final state."
        ),
    },
    "comments/comment_same_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored committed transactions that combine COMMENT with "
            "ALTER TABLE or CREATE VIEW are compared with storage-level "
            "list_tags plus schema_versions. Uncommitted visibility remains "
            "reference behavior."
        ),
    },
    "comments/drop_view_expires_tags.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored DROP VIEW after COMMENT ON VIEW is compared with "
            "the storage-level list_tags helper to prove no dropped-view tag "
            "remains active. The raw expired-row count remains reference "
            "behavior."
        ),
    },
    "comments/rename_view_preserves_comment.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored ALTER VIEW RENAME after COMMENT ON VIEW is compared "
            "with storage-level list_tags resolution, proving the active tag "
            "resolves to the renamed view."
        ),
    },
    "comments/rename_view_preserves_comment_in_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored CREATE VIEW, COMMENT ON VIEW, and ALTER VIEW RENAME "
            "inside one committed transaction are compared with storage-level "
            "list_tags resolution."
        ),
    },
    "list_files/ducklake_list_files.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB ducklake_list_files output is compared with the storage-level "
            "list_table_files helper for latest and versioned snapshots, including "
            "data-file/delete-file size and footer metadata."
        ),
    },
    "functions/ducklake_table_info.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB ducklake_table_info output is compared with the storage-level "
            "list_table_info helper for active table data-file and delete-file "
            "counts and sizes."
        ),
    },
    "metadata/ducklake_duckdb_tables.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB duckdb_tables table_name, estimated_size, and column_count "
            "output for a DuckLake catalog is compared with the storage-level "
            "list_table_info helper's active table stats and top-level column "
            "count. Metadata-catalog hiding remains DuckDB reference behavior."
        ),
    },
    "general/table_cardinality.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB duckdb_tables estimated_size output for CTAS-created and "
            "later-appended DuckLake tables is compared with the storage-level "
            "list_table_info helper's active record_count."
        ),
    },
    "stats/cardinality.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream one-thousand-row table shape and "
            "DataFusion EXPLAIN VERBOSE verifies the DuckLake provider exposes "
            "the catalog record_count as scan cardinality statistics."
        ),
    },
    "general/data_path_tag.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB duckdb_databases data_path tag output is compared with the "
            "storage-level catalog_settings helper for the initial attach and "
            "a reattach that relies on the persisted DuckLake metadata data_path. "
            "DuckDB's attach-time OVERRIDE_DATA_PATH tag behavior remains "
            "reference behavior."
        ),
    },
    "general/default_path.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored no-DATA_PATH attach metadata is compared with "
            "storage-level catalog_settings, and the materialized file layout "
            "is checked for the default .files data path under main/test and "
            "s1/test. Special-character object creation remains reference "
            "behavior."
        ),
    },
    "general/paths.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored schema, table, and data-file path metadata is "
            "compared with the storage-level list_catalog_paths helper, "
            "including relative-path flags for default and custom schemas. "
            "Special-character object creation remains reference behavior."
        ),
    },
    "general/database_size.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB PRAGMA_database_size non-zero output for a DuckLake catalog "
            "with materialized files is compared with the storage-level "
            "catalog_database_size_bytes helper that sums active data and delete "
            "file sizes."
        ),
    },
    "metadata/hide_metadata_catalog.test": {
        "oracle_assertions": 1,
        "notes": (
            "The user-facing DuckLake table metadata from DuckDB duckdb_tables "
            "is compared with the storage-level list_table_info helper for a "
            "catalog attached without explicit METADATA_CATALOG. DuckDB-only "
            "metadata catalog hiding/listing behavior remains reference behavior."
        ),
    },
    "metadata/ducklake_ui_catalog_query.test": {
        "oracle_assertions": 1,
        "notes": (
            "The committed row count of DuckDB's UI-oriented information_schema "
            "plus duckdb_tables query is compared with a storage-level visible "
            "schema/table/top-level-column count for the same DuckDB-authored "
            "catalog. DuckDB system catalog SQL remains reference behavior."
        ),
    },
    "functions/ducklake_snapshots.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB ducklake_snapshots output is compared with the storage-level "
            "list_snapshots helper for catalog-visible snapshot ids, schema "
            "versions, and commit metadata counts. Full DuckDB changes-map and "
            "transaction-local cases remain reference behavior."
        ),
    },
    "snapshot_info/ducklake_current_commit.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB ducklake_current_snapshot output is compared with the "
            "storage-level current_snapshot_id helper after committed catalog "
            "changes. Transaction-local current-snapshot checks remain reference "
            "behavior."
        ),
    },
    "settings/per_table_settings.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored scoped parquet_compression metadata is compared with "
            "the storage-level list_options helper for GLOBAL, SCHEMA, and TABLE "
            "scope resolution. Parquet writer compression behavior remains "
            "reference behavior."
        ),
    },
    "settings/parquet_row_group_size_bytes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored parquet_row_group_size_bytes metadata is compared "
            "with the storage-level list_options helper after a fresh DuckDB "
            "attach, including DuckDB's 10KB-to-10000 normalization. Physical "
            "Parquet row-group behavior remains reference behavior."
        ),
    },
    "settings/parquet_compression.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored persisted parquet_compression, parquet_version, "
            "parquet_compression_level, and parquet_row_group_size metadata is "
            "compared with the storage-level list_options helper after a fresh "
            "DuckDB attach. Physical Parquet compression/encoding behavior and "
            "invalid-option error wording remain reference behavior."
        ),
    },
    "issues/options_unknown_metadata_key.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored unknown ducklake_metadata keys are compared with "
            "the storage-level list_options helper, including NULL descriptions "
            "for unrecognized option names."
        ),
    },
    "metadata/ducklake_settings.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-file ducklake_settings output is compared with the "
            "storage-level catalog_settings helper for catalog type, non-NULL "
            "extension-version shape, and data-path presence."
        ),
    },
    "metadata/ducklake_settings_sqlite.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB SQLite-catalog ducklake_settings output is compared with "
            "the storage-level catalog_settings helper for catalog type, "
            "non-NULL extension-version shape, and data-path presence."
        ),
    },
    "metadata/ducklake_settings_s3.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB-authored SQLite metadata with an S3/MinIO data path is "
            "compared with the storage-level catalog_settings helper for the "
            "persisted data-path shape. DuckDB's settings() SQL helper remains "
            "reference behavior."
        ),
    },
}

DIRECT_SQLLOGIC_PROFILE_CASES = {
    "sqlite-local": {
        "features": "sqlite",
        "notes": "Direct block-level replay against a local SQLite metadata catalog.",
    },
    "duckdb-file": {
        "features": "duckdb",
        "notes": "Direct block-level replay against a DuckDB-file metadata catalog.",
    },
    "postgres-minio": {
        "features": "postgres,object-store-s3",
        "notes": (
            "Direct block-level replay against Postgres metadata and an "
            "S3-compatible data path when live services are available."
        ),
    },
    "quack-live": {
        "features": "quack",
        "notes": "Direct block-level replay against a live Quack metadata server.",
    },
}

EXECUTABLE_PROVIDER_READ_CASES = {
    "add_files/add_empty_file.test": {
        "query_blocks": 1,
        "notes": "external empty Parquet registration leaves table rows unchanged",
    },
    "add_files/add_file_specific_schema.test": {
        "query_blocks": 1,
        "notes": "external-file registration into a non-main DuckLake schema",
    },
    "add_files/add_file_partitioned.test": {
        "query_blocks": 3,
        "notes": "partitioned external-file import reads, including multi-column date partition paths",
    },
    "add_files/add_files.test": {
        "query_blocks": 6,
        "notes": "external Parquet registration, name mapping, drop/re-add column reads",
    },
    "add_files/add_files_compaction.test": {
        "query_blocks": 2,
        "notes": "rowid-preserving provider reads before and after DuckDB merge-adjacent compaction over manually added files; maintenance/table-function assertions skipped",
    },
    "add_files/add_files_extra_columns.test": {
        "query_blocks": 1,
        "notes": "ignore_extra_columns external-file reads",
    },
    "add_files/add_files_hive.test": {
        "query_blocks": 4,
        "notes": "hive-partitioned external-file imports, rename, append, and type-promotion reads",
    },
    "add_files/add_files_hive_many_columns.test": {
        "query_blocks": 1,
        "notes": "many-column hive external-file import data read",
    },
    "add_files/add_files_hive_mismatch.test": {
        "query_blocks": 2,
        "notes": "hive external-file import after rejected type-mismatch setup",
    },
    "add_files/add_files_hive_partition_cast.test": {
        "query_blocks": 13,
        "notes": "hive partition value casting for scalar data reads; metadata and interval-expression SQL are skipped",
    },
    "add_files/add_files_list.test": {
        "query_blocks": 1,
        "notes": "external-file registration from a list of file paths",
    },
    "add_files/add_files_missing_columns.test": {
        "query_blocks": 1,
        "notes": "allow_missing external-file column defaulting",
    },
    "add_files/add_files_missing_fields.test": {
        "query_blocks": 1,
        "notes": "allow_missing external-file nested-field defaulting",
    },
    "add_files/add_files_nested.test": {
        "query_blocks": 2,
        "notes": "external-file nested struct field-name mapping",
    },
    "add_files/add_files_overlapping_globs.test": {
        "query_blocks": 8,
        "notes": "deduplicated external-file imports from overlapping glob/list inputs",
    },
    "add_files/add_files_rename.test": {
        "query_blocks": 2,
        "notes": "external-file name mapping across table-column rename",
    },
    "add_files/add_removed_files.test": {
        "query_blocks": 1,
        "notes": "re-adding previously removed data files into a recreated table",
    },
    "add_files/add_old_list.test": {
        "query_blocks": 1,
        "notes": "external-file import of a legacy Avro list physical layout",
    },
    "add_files/add_file_with_three_level_list.test": {
        "query_blocks": 2,
        "notes": "external-file import of a three-level-list Parquet fixture with ENUM-annotated varchar leaves",
    },
    "add_files/add_columns_named_array_element.test": {
        "query_blocks": 4,
        "notes": "external-file import with top-level columns literally named array and element plus a list column",
    },
    "add_files/add_files_nested_list_struct_nulls.test": {
        "query_blocks": 3,
        "notes": "external-file imports with nullable scalar data plus nested list/struct row-count reads; metadata-stat assertions stay in the DuckDB oracle layer",
    },
    "add_files/add_files_transaction_local.test": {
        "query_blocks": 1,
        "notes": "committed read after DuckDB transaction-local external-file import; uncommitted read stays skipped",
    },
    "add_files/add_files_type_check_decimal.test": {
        "query_blocks": 3,
        "notes": "external-file decimal widening and rejection setup",
    },
    "add_files/add_files_type_check_float.test": {
        "query_blocks": 2,
        "notes": "external-file float/double widening and rejection setup",
    },
    "add_files/add_files_type_check_integer.test": {
        "query_blocks": 9,
        "notes": "external-file signed/unsigned integer widening matrix",
    },
    "add_files/add_files_type_check_nested.test": {
        "query_blocks": 3,
        "notes": "external-file list/struct/map physical type checks and reads",
    },
    "add_files/add_files_type_check_string_blob.test": {
        "query_blocks": 3,
        "notes": "external-file varchar/blob/json physical type reads",
    },
    "add_files/add_files_type_check_uuid.test": {
        "query_blocks": 1,
        "notes": "external-file UUID physical type read validated with DuckDB-compatible UUID version extraction",
    },
    "add_files/add_files_type_check_timestamp.test": {
        "query_blocks": 7,
        "notes": "external-file date/time/timestamp precision and timestamptz type checks",
    },
    "alter/add_column.test": {
        "query_blocks": 3,
        "notes": "top-level add-column default backfill and filtering after committed DDL",
    },
    "alter/add_column_default_stats.test": {
        "query_blocks": 3,
        "notes": "committed reads after ADD COLUMN DEFAULT transactions; metadata stats assertions skipped",
    },
    "alter/add_column_nested.test": {
        "query_blocks": 1,
        "notes": "nested/list/struct column additions after committed DDL",
    },
    "alter/alter_timestamptz_promotion.test": {
        "query_blocks": 1,
        "notes": "timestamp to timestamptz schema-promotion reads",
    },
    "alter/test_insert_select_alter_column_persistence.test": {
        "query_blocks": 2,
        "notes": "INSERT SELECT into an ALTER-added timestamptz column remains readable after detach/reattach",
    },
    "alter/drop_column.test": {
        "query_blocks": 1,
        "notes": "top-level dropped-column field-id reconstruction",
    },
    "alter/drop_column_nested.test": {
        "query_blocks": 1,
        "notes": "nested/list/struct column drop plus replacement reads",
    },
    "alter/expire_snapshot_bug.test": {
        "query_blocks": 4,
        "notes": "committed table reads after DuckDB snapshot expiration around table renames",
    },
    "alter/mixed_alter.test": {
        "query_blocks": 1,
        "notes": "mixed rename/add/drop schema evolution with committed provider reads",
    },
    "alter/mixed_alter2.test": {
        "query_blocks": 2,
        "notes": "multi-step mixed schema evolution with unqualified provider reads after USE",
    },
    "alter/many_schema_versions_low_memory.test_slow": {
        "query_blocks": 10,
        "notes": "committed table reads after many schema-version DDL changes and DuckDB memory-pressure setup, including empty-table reads for untouched tables; DuckDB cache-eviction settings stay in the oracle setup",
    },
    "alter/multi_alter_same_column_transaction.test": {
        "query_blocks": 4,
        "notes": "committed provider reads after multiple ALTER operations on the same column in one transaction; DuckDB FROM-first SELECT query is covered by an explicit equivalent",
    },
    "alter/promote_type.test": {
        "query_blocks": 1,
        "notes": "integer schema-promotion cast over older data files",
    },
    "alter/rename_column.test": {
        "query_blocks": 2,
        "notes": "top-level column rename retains field-id reads",
    },
    "alter/rename_table.test": {
        "query_blocks": 4,
        "notes": "committed provider reads before and after DuckDB table renames",
    },
    "alter/rename_table_case.test": {
        "query_blocks": 2,
        "notes": "case-insensitive provider reads after DuckDB table rename",
    },
    "alter/rename_table_dbt_workload.test": {
        "query_blocks": 2,
        "notes": "committed provider reads after a dbt-style transactional table swap via renames",
    },
    "alter/set_default_duplicate_in_transaction.test": {
        "query_blocks": 2,
        "notes": "committed provider reads after repeated SET DEFAULT operations on the same column in one transaction",
    },
    "alter/struct_evolution.test": {
        "query_blocks": 7,
        "notes": "nested struct add/drop/rename/type changes with default backfill",
    },
    "alter/struct_evolution_alter.test": {
        "query_blocks": 10,
        "notes": "ALTER ADD/DROP/RENAME nested struct fields with committed provider reads; transaction-local reads skipped",
    },
    "alter/struct_evolution_list_alter.test": {
        "query_blocks": 7,
        "notes": "ALTER ADD/DROP/RENAME list-contained struct fields with committed provider reads; transaction-local reads skipped",
    },
    "alter/struct_evolution_map_alter.test": {
        "query_blocks": 4,
        "notes": "ALTER ADD/DROP/RENAME map value struct fields with committed provider reads; transaction-local reads skipped",
    },
    "alter/struct_evolution_nested.test": {
        "query_blocks": 5,
        "notes": "deep nested struct/list evolution with default backfill",
    },
    "alter/struct_evolution_nested_alter.test": {
        "query_blocks": 5,
        "notes": "ALTER-based deep nested struct evolution with committed provider reads; transaction-local reads skipped",
    },
    "alter/struct_evolution_reuse.test": {
        "query_blocks": 2,
        "notes": "field-id reuse prevention after nested struct field drop and re-add",
    },
    "alter/struct_in_list_evolution.test": {
        "query_blocks": 8,
        "notes": "list-contained struct evolution reads with DuckDB subscript-dot assertions covered by explicit DataFusion struct-field equivalents",
    },
    "alter/struct_in_map_evolution.test": {
        "query_blocks": 5,
        "notes": "map value struct evolution reads after add, promote, and drop operations",
    },
    "catalog/drop_table.test": {
        "query_blocks": 2,
        "notes": "committed reads around dropped/recreated tables",
    },
    "catalog/schema.test": {
        "query_blocks": 5,
        "notes": "schema-qualified committed table reads",
    },
    "data_inlining/basic_data_inlining.test": {
        "query_blocks": 5,
        "notes": "basic committed inlined-row scans, filters, projection, and aggregate reads; transaction-local and virtual-column checks skipped",
    },
    "data_inlining/data_inlining_alter.test": {
        "query_blocks": 4,
        "notes": "inlined-row reads across add-column, drop-column, and type-promotion schema evolution",
    },
    "data_inlining/data_inlining_alter_geometry.test": {
        "query_blocks": 6,
        "notes": "inlined-row reads across adding, dropping, and re-adding a nullable GEOMETRY column plus CTAS from evolved inlined rows; metadata table counts skipped",
    },
    "data_inlining/data_inlining_types.test": {
        "query_blocks": 2,
        "notes": "inlined scalar and all-types fixture reads, including UUID, geometry WKB display, timestamp infinities, and nested value formatting",
    },
    "data_inlining/data_inlining_delete.test": {
        "query_blocks": 3,
        "notes": "inlined-row delete visibility after committed DuckDB mutations",
    },
    "data_inlining/data_inlining_transaction_local_alter.test": {
        "query_blocks": 3,
        "notes": "committed provider reads after transaction-local inlined inserts combined with ADD COLUMN operations",
    },
    "data_inlining/data_inlining_transaction_local_alter_type_rename.test": {
        "query_blocks": 3,
        "notes": "committed provider reads after transaction-local inlined inserts combined with column rename and type promotion",
    },
    "data_inlining/data_inlining_txn_delete_visibility.test": {
        "query_blocks": 2,
        "notes": "committed reads before and after a transaction-local delete over a file with an existing delete file",
    },
    "data_inlining/data_inlining_transaction_local_delete.test": {
        "query_blocks": 3,
        "notes": "committed provider reads after transaction-local inlined insert/delete operations",
    },
    "data_inlining/data_inlining_filter.test": {
        "query_blocks": 1,
        "notes": "inlined-row filter read through DataFusion",
    },
    "data_inlining/data_inlining_flush.test": {
        "query_blocks": 3,
        "notes": "COUNT(*) and version-pinned reads before and after DuckDB flush-inlined-data; virtual columns, table_changes, and metadata assertions skipped",
    },
    "data_inlining/data_inlining_flush_schema.test": {
        "query_blocks": 4,
        "notes": "provider reads after table/schema-targeted DuckDB flush-inlined-data calls across main and non-main schemas",
    },
    "data_inlining/data_inlining_flush_sequential_updates.test": {
        "query_blocks": 3,
        "notes": "sequential inlined updates remain visible before and after DuckDB flush-inlined-data",
    },
    "data_inlining/data_inlining_interleaved_update.test": {
        "query_blocks": 1,
        "notes": "committed table read after interleaved inlined insert/update/insert transaction; rowid and table_changes assertions skipped",
    },
    "data_inlining/data_inlining_issue504.test": {
        "query_blocks": 1,
        "notes": "ORDER BY/LIMIT read over unflushed inlined timestamptz rows",
    },
    "issues/issue_1027_hive_path_scan.test": {
        "query_blocks": 1,
        "notes": "provider scan correctness when the configured data path contains incidental key=value path segments that must not trigger hive partition inference",
    },
    "issues/issue_1074.test": {
        "query_blocks": 4,
        "notes": "versioned reads across mixed inlined and file-backed delete snapshots created by DuckDB",
    },
    "issues/issue_1135.test": {
        "query_blocks": 1,
        "notes": "filter pushdown over an ALTER ADD COLUMN DEFAULT backfilled column after DuckDB flushes file-backed data",
    },
    "issues/issue_865_update_wrong_result.test": {
        "query_blocks": 5,
        "notes": "provider reads after DuckDB creates both committed delete files and committed inlined file deletions, then updates a file-backed range",
    },
    "issues/issue_sqlite_snapshot_time.test": {
        "query_blocks": 1,
        "notes": "direct upstream-named oracle compares DuckDB SQLite SNAPSHOT_TIME attach with DataFusion SnapshotSelector::AsOf and verifies too-early timestamp failure",
    },
    "issues/late_materialization.test": {
        "query_blocks": 1,
        "notes": "Top-N filtered read over a DuckDB-created table that previously regressed late materialization",
    },
    "data_inlining/inlined_data_multi_table_fresh_connection.test": {
        "query_blocks": 4,
        "notes": "inlined rows remain readable after multi-table same-schema-version alterations and fresh reattach",
    },
    "data_inlining/inlined_data_flush_cleanup.test": {
        "query_blocks": 5,
        "notes": "latest and version-pinned reads before and after flushing superseded inlined data",
    },
    "data_inlining/data_inlining_option.test": {
        "query_blocks": 2,
        "notes": "inlined-row reads after enabling and persisting the data_inlining_row_limit catalog option",
    },
    "data_inlining/data_inlining_option_transaction_local.test": {
        "query_blocks": 2,
        "notes": "committed reads after enabling inlining around transaction-local table creation and later schema evolution",
    },
    "data_inlining/data_inlining_per_schema_alter.test": {
        "query_blocks": 1,
        "notes": "non-main-schema provider read after ALTER TABLE with per-schema inlining disabled; metadata assertions skipped",
    },
    "data_inlining/data_inlining_partitions.test": {
        "query_blocks": 6,
        "notes": "partitioned inlined reads before and after DuckDB flush-inlined-data; glob and flush-result assertions skipped",
    },
    "data_inlining/data_inlining_update.test": {
        "query_blocks": 1,
        "notes": "inlined-row update visibility after committed DuckDB mutations",
    },
    "data_inlining/data_inlining_update_inline_verification.test": {
        "query_blocks": 2,
        "notes": "committed provider reads after DuckDB inlines small updates over file-backed rows",
    },
    "data_inlining/inlining_double.test": {
        "query_blocks": 1,
        "notes": "inlined double values through unqualified table references after USE ducklake",
    },
    "data_inlining/insert_inlining_concurrent.test": {
        "query_blocks": 1,
        "notes": "committed inlined insert remains readable after threaded execution settings; drop/detach cleanup stays in the DuckDB reference layer",
    },
    "data_inlining/long_column_name_inlining.test": {
        "query_blocks": 1,
        "notes": "inlined rows with a column name longer than Postgres' identifier limit on embedded catalogs",
    },
    "data_inlining/postgres_identifier_limit.test": {
        "query_blocks": 5,
        "notes": "provider reads for long column identifiers across CREATE, CTAS, RENAME, ADD COLUMN, and inline/file toggling; glob and filename virtual-column checks skipped",
    },
    "data_inlining/inlining_enabled_after_create.test": {
        "query_blocks": 3,
        "notes": "aggregate reads after enabling inlining on an existing table through a non-ducklake catalog alias; metadata assertions skipped",
    },
    "data_inlining/inlining_reserved_column_names.test": {
        "query_blocks": 3,
        "notes": "tables whose columns use the legacy inlining names stay readable in DuckLake 1.1 catalogs, where the inlined system columns are prefixed",
    },
    "data_inlining/superseded_inlined_table_flush_drop.test": {
        "query_blocks": 1,
        "notes": "provider read after flushing superseded inlined-data tables and dropping the emptied old inlined table",
    },
    "data_inlining/partition_inlining.test": {
        "query_blocks": 8,
        "notes": "partitioned, non-partitioned, and transform-partitioned inlined reads before and after DuckDB flush-inlined-data",
    },
    "data_inlining/set_inlining_limit_after_attach.test": {
        "query_blocks": 2,
        "notes": "filename virtual-column counts after setting the inlining limit after ATTACH and mutating rows",
    },
    "default/add_column_with_default.test": {
        "query_blocks": 2,
        "notes": "committed reads after adding and changing column defaults",
    },
    "default/default_values.test": {
        "query_blocks": 2,
        "notes": "default values and empty-string/null formatting",
    },
    "default/default_expressions.test": {
        "query_blocks": 4,
        "notes": "default expression reads through unqualified table references",
    },
    "default/struct_field_default.test": {
        "query_blocks": 1,
        "notes": "nested struct-field default backfill after commit",
    },
    "ducklake_basic.test": {
        "query_blocks": 7,
        "notes": "basic create/insert/select/drop lifecycle reads through a SQLite-backed DuckLake catalog",
    },
    "general/metadata_cache.test": {
        "query_blocks": 2,
        "notes": "catalog refresh/read behavior with portable SELECT blocks",
    },
    "general/ducklake_metadata_logging.test": {
        "query_blocks": 1,
        "notes": "portable table read from the DuckLake metadata logging test; DuckDB log-table assertions stay reference-only",
    },
    "general/attach_at_snapshot.test": {
        "query_blocks": 1,
        "notes": "ATTACH SNAPSHOT_VERSION inherited by provider table registration",
    },
    "general/ducklake_read_only.test": {
        "query_blocks": 1,
        "notes": "read-only attached catalog still exposes committed empty-table provider reads; expected write failures stay in DuckDB oracle setup",
    },
    "metadata/appender_data_files.test": {
        "query_blocks": 7,
        "notes": "data-file metadata and appended Parquet file reads",
    },
    "metadata/appender_partition_values.test": {
        "query_blocks": 9,
        "notes": "partition value metadata reads with portable predicates",
    },
    "stats/count_star_optimization_basic.test": {
        "query_blocks": 14,
        "notes": "COUNT(*) reads after DuckDB inserts, deletes, truncate, and committed transaction-created tables; transaction-local reads skipped",
    },
    "stats/count_star_optimization_inlined.test": {
        "query_blocks": 11,
        "notes": "COUNT(*) reads over inlined data after schema evolution, deletes, truncate, and committed rows; transaction-local reads skipped",
    },
    "stats/count_star_optimization_file_operations.test": {
        "query_blocks": 21,
        "notes": "COUNT(*) reads after DuckDB merge-adjacent, rewrite-data-files, add-data-files, and flush-inlined-data operations, including a second SQLite catalog suffix; transaction-local reads skipped",
    },
    "stats/count_star_optimization_time_travel.test": {
        "query_blocks": 4,
        "notes": "COUNT(*) reads after DuckDB merge-adjacent compaction plus version time-travel scans; snapshot metadata query skipped",
    },
    "stats/filter_pushdown.test": {
        "query_blocks": 12,
        "notes": "filtered provider-read results over integer, date, decimal, string, OR, IN, and not-equal predicates; DuckDB EXPLAIN pruning assertions skipped",
    },
    "stats/filter_stress.test": {
        "query_blocks": 26,
        "notes": "DuckLake-vs-reference result correctness over many Parquet files for equality, date, string, NULL, boolean, Top-N, and ORDER BY predicates; DuckDB list_files/EXPLAIN/reference-only assertions skipped",
    },
    "stats/min_max_optimization_basic.test": {
        "query_blocks": 8,
        "notes": "MIN/MAX/COUNT result correctness over integers, strings, filtered predicates, all-null values, and doubles; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_compaction.test": {
        "query_blocks": 8,
        "notes": "MIN/MAX/COUNT correctness before and after DuckDB rewrite-data-files operations over deleted, mixed inlined/materialized, partial, nested, and transactional cases; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_deletes.test": {
        "query_blocks": 5,
        "notes": "MIN/MAX/COUNT correctness after DuckDB data-file and inlined deletes plus rewrite-data-files; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_time_travel.test": {
        "query_blocks": 4,
        "notes": "MIN/MAX result correctness for latest and version time-travel scans; transaction-local and DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_inlined.test": {
        "query_blocks": 3,
        "notes": "MIN/MAX/COUNT correctness over inlined rows before and after DuckDB flush-inlined-data; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_nested_leaf_rewrite_corruption.test": {
        "query_blocks": 3,
        "notes": "nested struct/list/map leaf pruning correctness after DuckDB rewrite-data-files; metadata table stats assertion skipped",
    },
    "stats/topn_file_pruning.test": {
        "query_blocks": 4,
        "notes": "Top-N result correctness over DuckDB-written timestamp files; DuckDB EXPLAIN dynamic-filter assertions skipped",
    },
    "partitioning/basic_partitioning.test": {
        "query_blocks": 7,
        "notes": "partitioned table reads after rename, append, committed transaction-created partitions, reattach, and drop",
    },
    "partitioning/bucket_pruning.test": {
        "query_blocks": 6,
        "notes": "bucket-partitioned result correctness for equality, IN, range, string, and multi-key predicates; DuckDB EXPLAIN file-count assertions skipped",
    },
    "partitioning/bucket_partitioning.test": {
        "query_blocks": 34,
        "notes": "bucket partitioning reads across scalar, nested, combined transform, update/delete/reset/repartition, add-data-files, and reattach cases; metadata/glob assertions skipped",
    },
    "partitioning/disable_hive_partitioning.test": {
        "query_blocks": 1,
        "notes": "provider read remains correct after disabling hive-style partition subdirectories; direct path scans skipped",
    },
    "partitioning/partition_insert_bug.test": {
        "query_blocks": 2,
        "notes": "external Parquet add-data-files reads when the hive partition column also exists physically in the file",
    },
    "partitioning/merge_adjacent_null_partition.test": {
        "query_blocks": 4,
        "notes": "provider reads after DuckDB merge-adjacent compaction groups NULL single-column and multi-column partitions, including add-data-files with hive NULL partition values",
    },
    "partitioning/partition_key_name_conflict.test": {
        "query_blocks": 2,
        "notes": "partition-key/data-column name conflict reads",
    },
    "partitioning/partition_null.test": {
        "query_blocks": 7,
        "notes": "null partition-value filtering and scans",
    },
    "partitioning/drop_partition_column.test": {
        "query_blocks": 2,
        "notes": "provider reads before and after resetting partitioning and dropping the partition column",
    },
    "partitioning/update_partition_function.test": {
        "query_blocks": 3,
        "notes": "committed partition-function update reads",
    },
    "partitioning/year_month_day.test": {
        "query_blocks": 1,
        "notes": "calendar-transformed partitioned table aggregate read; path glob assertion skipped",
    },
    "partitioning/partitioning_alter.test": {
        "query_blocks": 1,
        "notes": "calendar-transformed partition read after dropping a non-partition column; path glob assertion skipped",
    },
    "time_travel/basic_time_travel.test": {
        "query_blocks": 7,
        "notes": "simple version-based and NOW()-timestamp time-travel reads; timestamp variable AT forms stay skipped",
    },
    "table_changes/ducklake_table_deletions_compacted.test": {
        "query_blocks": 8,
        "notes": "provider reads after DuckDB merge-adjacent compaction and repeated deletes on the compacted data file; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions.test": {
        "query_blocks": 1,
        "notes": "provider read after DuckDB row deletes and before DuckDB table_deletions function assertions",
    },
    "table_changes/ducklake_table_deletions_inlined_flush.test": {
        "query_blocks": 1,
        "notes": "provider read after DuckDB inlined deletes, flush, and subsequent Parquet-backed deletes; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions_partial_files.test": {
        "query_blocks": 1,
        "notes": "provider read after DuckDB writes delete files across multiple data files; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions_large.test": {
        "query_blocks": 9,
        "notes": "provider aggregate reads after DuckDB deletes over more than one vector-size of rows; DuckDB table_deletions function assertions skipped",
    },
    "types/floats.test": {
        "query_blocks": 24,
        "notes": "floating-point values formatted through sqllogictest output",
    },
    "types/all_types.test": {
        "query_blocks": 1,
        "notes": "DuckDB all-types fixture read after commit, including UUID, geometry WKB display, timestamp infinities, BC dates, and nested values",
    },
    "types/json.test": {
        "query_blocks": 3,
        "notes": "JSON logical values before and after detach/reattach; DuckDB typeof assertions skipped",
    },
    "types/list.test": {
        "query_blocks": 5,
        "notes": "list values and nested formatting",
    },
    "types/map.test": {
        "query_blocks": 5,
        "notes": "map values and nested formatting",
    },
    "types/null_byte.test": {
        "query_blocks": 2,
        "notes": "string/blob null-byte escaping",
    },
    "types/struct.test": {
        "query_blocks": 5,
        "notes": "struct values and nested formatting",
    },
    "types/timestamp.test": {
        "query_blocks": 3,
        "notes": "timestamp special-value predicates over DuckDB inlined infinity values",
    },
    "virtualcolumns/ducklake_virtual_columns.test": {
        "query_blocks": 3,
        "notes": "file-backed DuckLake virtual columns after flushing inlined rows; hidden-column wildcard forms remain covered by blocker tests",
    },
    "virtualcolumns/ducklake_snapshot_id.test": {
        "query_blocks": 2,
        "notes": "committed inlined snapshot_id virtual-column reads; ducklake_sql and the adapter expand DuckDB-style virtual-column wildcard projections to physical columns, and local SQLite transaction coverage verifies pre-COMMIT transaction-local rows report NULL snapshot_id",
    },
}

CATALOG_PROVIDER_READ_CASES = {
    "concurrent/concurrent_view_bind.test": {
        "query_blocks": 4,
        "notes": (
            "custom catalog-provider replay for DuckDB-created constant views: "
            "DataFusion runs the information_schema view count concurrently to "
            "exercise persisted view binding, then reads all three stored views"
        ),
    },
    "view/dangling_view_columns.test": {
        "query_blocks": 1,
        "notes": (
            "catalog-provider replay for a chained view that becomes readable again "
            "after its dropped dependency is recreated; metadata inspection and "
            "expected-error blocks stay skipped"
        ),
    },
    "view/ducklake_rename_view.test": {
        "query_blocks": 3,
        "notes": (
            "catalog-provider replay for committed DuckDB view renames; "
            "transaction-local rename reads stay skipped"
        ),
    },
    "view/rename_view_case.test": {
        "query_blocks": 1,
        "notes": (
            "catalog-provider replay for a case-only DuckDB view rename after USE-based "
            "unqualified binding"
        ),
    },
    "view/ducklake_view.test": {
        "query_blocks": 3,
        "notes": (
            "catalog-provider replay for basic DuckDB-created views, committed "
            "view replacement, and explicit column aliases"
        ),
    },
    "view/ducklake_view_info_columns.test": {
        "query_blocks": 5,
        "notes": (
            "catalog-provider replay for information_schema.columns over DuckDB-created "
            "tables and views, including view rename/drop, a joined view, and "
            "snapshot-version catalog attachment"
        ),
    },
    "view/ducklake_view_schema.test": {
        "query_blocks": 5,
        "notes": (
            "catalog-provider replay for schema-qualified DuckDB-created views "
            "before and after committed schema drop/recreate sequences"
        ),
    },
    "view/view_alias_binding.test": {
        "query_blocks": 5,
        "notes": (
            "catalog-provider replay for DuckDB-created views with column aliases, "
            "including information_schema view listing after detach/reattach"
        ),
    },
    "view/view_missing_table_similar_entry.test": {
        "query_blocks": 1,
        "notes": (
            "catalog-provider replay for information_schema table listing with many "
            "dangling views after their referenced table is dropped"
        ),
    },
    "view/view_portable_alias.test": {
        "query_blocks": 3,
        "notes": (
            "catalog-provider replay for DuckDB-created views whose stored SQL "
            "must remain portable across detach/reattach under different aliases"
        ),
    },
    "view/view_string_literal_catalog_replace.test": {
        "query_blocks": 2,
        "notes": (
            "catalog-provider replay for table-backed views whose stored SQL contains "
            "the original catalog name inside a string literal, including reattach "
            "under a different catalog alias"
        ),
    },
    "time_travel/time_travel_views.test": {
        "query_blocks": 8,
        "notes": (
            "catalog-provider replay for DuckDB-created views read at latest and "
            "explicit view-reference snapshot versions, including schema-qualified "
            "views and stored table-reference time travel that takes precedence over "
            "the outer view snapshot"
        ),
    },
    "issues/view_tosql_performance.test": {
        "query_blocks": 6,
        "notes": (
            "catalog-provider replay for DuckDB-created simple, aliased, filtered, "
            "quoted, renamed, and subquery views; duckdb_views() SQL text assertions "
            "stay in the DuckDB reference lane"
        ),
    },
}

VARIANT_ORACLE_NOTES = (
    "DuckDB replays the upstream file into a SQLite catalog. For each table "
    "with a top-level VARIANT column, DataFusion reads the values DuckDB "
    "reads; a DataFusion CREATE TABLE AS copy carries the "
    "ducklake_file_variant_stats rows, variant extra_stats and the table stats of "
    "a DuckDB copy; and DuckDB reads the DataFusion copy as it reads the "
    "original"
)

EXECUTABLE_WRITE_MAINTENANCE_CASES = {
    "types/variant.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "data_inlining/data_inlining_variant.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "metadata/appender_variant_stats.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 16,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_mixed_type_stats.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 20,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_shredded_stats.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 44,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_stats_special_chars.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "add_files/add_files_type_check_variant.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 12,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "data_inlining/data_inlining_variant_types.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "data_inlining/data_inlining_variant_unencodable.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "data_inlining/variant_inlining_version_gate.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "default/variant_and_expression_defaults.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "retry/inlined_variant_commit_retry.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_float_and_nested_shredded_stats.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 12,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_stats_large_counts.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_stats_quote_rewrite.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "stats/variant_stats_quoted_field.test": {
        "mode": "duckdb_setup_datafusion_variant_read_write_oracle",
        "oracle_assertions": 4,
        "notes": VARIANT_ORACLE_NOTES,
    },
    "add_files/add_file_footer_size.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB imports an external Parquet file into a SQLite DuckLake catalog "
            "with ducklake_add_data_files, DataFusion reads the imported file, and "
            "the adapter compares DuckDB list-files footer-size visibility against "
            "the active ducklake_data_file.footer_size metadata"
        ),
    },
    "add_files/add_files_complex_nested_stats_mre.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB imports two external Parquet files with list and list-of-struct "
            "columns, DataFusion reads the projected table rows, and the adapter "
            "compares nested leaf file/table min-max stats through DuckDB and "
            "direct SQLite metadata reads"
        ),
    },
    "add_files/add_files_table_changes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB imports an external Parquet file, DataFusion deletes the imported "
            "row, and DuckDB verifies table_changes reports the imported insert plus "
            "the DataFusion-authored delete with stable row id"
        ),
    },
    "add_files/add_rollback.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB executes the upstream rollbacked ducklake_add_data_files transaction, "
            "then DataFusion reads the committed table state and a local file-count "
            "check proves the external source Parquet file remains present after rollback"
        ),
    },
    "alter/add_column_transaction_local.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits the upstream transaction-local insert plus ADD COLUMN shape, "
            "then DataFusion reads the committed schema and verifies the added column "
            "is visible with NULL backfill for the inserted row"
        ),
    },
    "alter/comment_then_drop_same_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits upstream COMMENT/RENAME followed by DROP operations in the "
            "same transaction for tables and views, then DataFusion verifies the "
            "surviving objects and catalog-provider view listing"
        ),
    },
    "alter/rename_entity.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits the upstream same-transaction table and view rename shape, "
            "then DataFusion verifies catalog-provider table/view listings and reads "
            "the renamed table and renamed view"
        ),
    },
    "alter/rename_table_within_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits the upstream table rename transaction, then DataFusion "
            "reads the renamed table and asserts the original table name is no longer visible"
        ),
    },
    "constraints/not_null.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream NOT NULL table, DataFusion verifies a "
            "committed invalid insert fails without metadata changes, commits "
            "DROP NOT NULL plus a valid NULL insert, and verifies SET NOT NULL "
            "fails against existing NULL rows before DuckDB reads back the "
            "committed result. SQLite-backed ducklake_sql transaction-shim "
            "coverage verifies SET NOT NULL validates transaction-local INSERT, "
            "DELETE, and UPDATE rows, commits when staged deletes/updates remove "
            "NULLs, rolls back staged metadata, and aborts the transaction after "
            "a staged NULL blocks the constraint."
        ),
    },
    "constraints/not_null_drop_column.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream NOT NULL table and performs the DROP "
            "COLUMN steps, DataFusion verifies invalid post-drop inserts fail "
            "closed without snapshot/data/delete metadata changes, and DuckDB "
            "reads back the unchanged surviving row"
        ),
    },
    "schema_evolution/field_ids.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion creates and writes the upstream INSERT, CTAS, and deeply "
            "nested CTAS table shapes, including CTAS literal casts normalized to "
            "DuckLake target types, and DuckDB parquet_schema verifies top-level, "
            "struct, list-element, and nested-struct Parquet field ids"
        ),
    },
    "cleanup/cleanup_old_files.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream lifecycle by "
            "appending files, expiring old snapshots, merge-adjacent compacting "
            "the table, dry-running cleanup_old_files over the scheduled inputs, "
            "then deleting those files while preserving the active compacted file"
        ),
    },
    "cleanup/create_drop_cleanup.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a SQLite-backed ducklake_sql transaction shim "
            "equivalent of the upstream create/insert/drop/COMMIT shape and "
            "verifies transaction-created table data files are physically cleaned "
            "immediately after DROP TABLE, before COMMIT."
        ),
    },
    "cleanup/drop_table_cleans_delete_files.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a SQLite-backed ducklake_sql transaction shim "
            "equivalent of the upstream create/insert/delete/drop/COMMIT shape "
            "and verifies transaction-created data files plus staged delete files "
            "are physically cleaned immediately after DROP TABLE, before COMMIT."
        ),
    },
    "compaction/cleanup_old_files_global_option.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of cleanup_old_files global "
            "delete_older_than metadata handling, asserting short and long "
            "interval filters plus explicit cleanup_all override"
        ),
    },
    "compaction/compaction_alter_table.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of compaction across ALTER "
            "ADD/DROP/ADD schema intervals, asserting each compacted group is "
            "written with its source schema, latest reads use the current schema, "
            "and retained snapshot reads keep their historical schemas"
        ),
    },
    "compaction/compaction_cleanup_global.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of expiration-scheduled "
            "cleanup with the global delete_older_than metadata option, asserting "
            "a week interval skips the queued file and a millisecond interval "
            "selects it"
        ),
    },
    "compaction/compaction_delete_conflict.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream merge-adjacent/delete transaction "
            "conflict matrix through independent SQLite-backed ducklake_sql "
            "transaction shims. Stale compaction/delete and delete/compaction "
            "transactions fail closed at COMMIT, concurrent compactions conflict, "
            "and insert-only stale transactions replay safely after compaction."
        ),
    },
    "compaction/merge_adjacent_file_size_filter.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes local equivalent merge-adjacent compaction paths "
            "for min_file_size/max_file_size filtering, including an empty match "
            "range and invalid size-option rejection, while preserving table rows"
        ),
    },
    "compaction/compaction_session_target_file_size.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of session target_file_size "
            "precedence for merge-adjacent compaction: a DuckDB-style session "
            "override can widen a tiny metadata target and reset returns to "
            "metadata-scoped skipping"
        ),
    },
    "compaction/compaction_schema_version_per_table.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of per-table schema-version "
            "compaction behavior, asserting an unchanged table can compact after "
            "unrelated catalog schema-version bumps and preserving the "
            "ducklake_schema_versions rows"
        ),
    },
    "compaction/compaction_size_limit.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of merge-adjacent target size "
            "grouping, asserting multiple compacted output files, preserved rows, "
            "scheduled input cleanup, and only active compacted Parquet files "
            "remaining after cleanup"
        ),
    },
    "compaction/compaction_full_file_delete.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of merge-adjacent compaction "
            "after a source file is fully covered by deletes, asserting compacted "
            "latest rows exclude the fully deleted file and delete-file metadata "
            "is consumed"
        ),
    },
    "compaction/compaction_hive_structure.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the compaction Hive-layout "
            "coverage: partitioned appends write Hive-style directories by "
            "default, merge-adjacent compaction keeps compacted outputs under "
            "the partition directories, cleanup removes old files, and rows "
            "remain readable"
        ),
    },
    "compaction/compaction_multiple_rename_column.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the multiple-column-rename "
            "compaction regression, asserting field-id remapping survives repeated "
            "renames and old schema-version reads remain correct after compaction"
        ),
    },
    "compaction/compaction_partitioned_table.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of adjacent partitioned-table "
            "merge-adjacent compaction, asserting partition-group outputs, "
            "partition metadata, time-travel reads, virtual rowids, cleanup "
            "queueing, and active compacted file retention"
        ),
    },
    "compaction/compaction_partitioned_non_adjacent.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of alternating partition "
            "inserts whose rowids are non-adjacent inside each partition group, "
            "asserting chained merge-adjacent compaction writes internal rowid "
            "columns, cleanup removes old files, partition metadata remains "
            "active, and virtual rowids stay stable"
        ),
    },
    "compaction/compaction_per_thread_output.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream merge-plus-"
            "rewrite maintenance sequence. The DuckDB per_thread_output writer "
            "option has no DataFusion equivalent, so the adapter asserts the "
            "portable behavior: merge-adjacent succeeds, a delete file is "
            "created, rewrite-data-files replaces surviving rows, and time "
            "travel remains correct"
        ),
    },
    "compaction/expire_snapshot_global_option.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of expire_snapshots global "
            "expire_older_than metadata handling, asserting short and long "
            "interval filters plus explicit versions override"
        ),
    },
    "compaction/expire_snapshots_drop_macro.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of dropped scalar and table "
            "macro snapshot expiration, asserting ducklake_macro plus dependent "
            "ducklake_macro_impl and ducklake_macro_parameters rows are pruned"
        ),
    },
    "compaction/expire_snapshots_drop_table.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of drop-table snapshot "
            "expiration with physical cleanup, asserting an expired delete file "
            "is removed first and then remaining table data/delete files plus "
            "table-scoped metadata are pruned after older snapshots expire"
        ),
    },
    "compaction/expire_snapshots_schema.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of schema/view/table snapshot "
            "expiration, asserting a dropped schema and its dropped view, table, "
            "columns, table stats, and table-column stats rows are pruned while "
            "the open-ended main schema remains"
        ),
    },
    "compaction/expire_snapshots.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream snapshot "
            "expiration lifecycle: dry-run and actual version expiration, "
            "scheduled old-file cleanup, readable surrounding snapshots, and "
            "drop-table metadata pruning after expiring remaining old snapshots"
        ),
    },
    "compaction/expire_snapshots_invalid_params.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion rejects the upstream invalid expire_snapshots parameter "
            "combination where versions and older_than are both specified"
        ),
    },
    "compaction/expire_snapshots_metadata_cleanup.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of drop-table snapshot "
            "expiration metadata cleanup, asserting table, column, table stats, "
            "table-column stats, schema-version, data-file, file-column stats, "
            "and variant stats rows are removed"
        ),
    },
    "compaction/merge_adjacent_max_files.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 2,
        "notes": (
            "DataFusion executes a local equivalent of single-table max_compacted_files "
            "merge-adjacent behavior, asserting the compaction-operation limit, "
            "invalid zero rejection, preserved table rows, and a DuckDB-vs-"
            "DataFusion oracle for the DuckDB-compatible maintenance table-"
            "function result shape"
        ),
    },
    "compaction/merge_adjacent_max_files_partitioned.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of partitioned max_compacted_files "
            "merge-adjacent behavior, asserting only one partition group is compacted "
            "while all partitioned rows remain readable"
        ),
    },
    "compaction/merge_adjacent_options.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of explicit table, explicit "
            "schema+table, and whole-catalog merge-adjacent selection across "
            "duplicate table names in main and a secondary schema"
        ),
    },
    "compaction/merge_adjacent_global_option.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of auto_compact-scoped "
            "whole-catalog merge selection, asserting table-scope true overrides "
            "schema-scope false and later schema-scope true enables remaining "
            "tables in that schema"
        ),
    },
    "compaction/merge_adjacent_tiered.test_slow": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a deterministic local equivalent of tiered "
            "merge-adjacent compaction, using synthetic catalog file sizes to "
            "exercise successive min/max candidate bands and target-size "
            "grouping without creating the upstream test's 512 input files"
        ),
    },
    "compaction/merge_adjacent_after_add_files_schema_evolution.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream external-file, update/delete/insert, "
            "schema-evolution, and flush fixture; DataFusion executes "
            "merge_adjacent_files; and DuckDB/DataFusion both verify final row "
            "counts, distinct ids, and duplicate absence"
        ),
    },
    "compaction/merge_adjacent_partial_max.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of insert-only merge-adjacent "
            "compaction without expiring snapshots, asserting the compacted file "
            "partial_max metadata and versioned time-travel reads"
        ),
    },
    "compaction/merge_adjacent_partial_file_info.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of chained merge-adjacent "
            "compaction over an already-partial source file, asserting compacted "
            "partial_max metadata and versioned time-travel reads"
        ),
    },
    "compaction/merge_files_expired_snapshots.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of merge-adjacent compaction "
            "after expiring retained snapshots on a schema-evolved table, "
            "asserting files are compacted within table schema-version intervals "
            "rather than across ALTER boundaries"
        ),
    },
    "compaction/merge_rewrite_partial_file_info.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of rewriting a previously "
            "partial compacted file and then merging it with later files, "
            "asserting the final compacted output has the expected partial_max "
            "metadata and retained snapshots remain readable"
        ),
    },
    "compaction/multi_compaction.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of repeated merge-adjacent "
            "compaction over adjacent files, asserting compacted row_id_start "
            "metadata and virtual rowid values remain stable across chained "
            "compactions"
        ),
    },
    "compaction/mix_large_small_insertions.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of mixed large and small "
            "insertions, asserting merge-adjacent compacts only small files, "
            "cleanup leaves the large files plus merged small file, and sparse "
            "virtual rowids are preserved through _ducklake_internal_row_id"
        ),
    },
    "compaction/repro_merge_adjacent_zero_output.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream zero-output "
            "merge-adjacent regression, asserting empty source files are retired "
            "without writing a replacement file and the empty table remains readable"
        ),
    },
    "compaction/rewrite_deletes_full_file_delete_after_flush.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 2,
        "notes": (
            "DataFusion executes a local equivalent of rewrite-data-files after "
            "a fully deleted flushed data file, asserting one file is processed "
            "with zero replacement files, current rows remain empty, active "
            "data/delete metadata is retired, retained snapshot reads stay "
            "correct, and a DuckDB-vs-DataFusion oracle covers the upstream "
            "COUNT/SUM(files_created) no-replacement result"
        ),
    },
    "compaction/small_insert_compaction.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of consecutive small-insert "
            "merge-adjacent compaction with an unrelated table insertion in the "
            "snapshot stream, asserting bulk compaction targets only the eligible "
            "table, cleanup removes old files, virtual rowids remain contiguous, "
            "and retained snapshot reads stay correct"
        ),
    },
    "concurrent/concurrent_insert_conflict.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes two concurrent appends into a DuckDB-created "
            "SQLite DuckLake table, retries stale append commits against a fresh "
            "snapshot, writes distinct physical data paths, and DuckDB validates "
            "the final count and sum"
        ),
    },
    "concurrent/concurrent_insert_data_inlining.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream two-writer concurrent append shape "
            "against a DuckDB-created table whose row limit keeps both rows "
            "inlined, and DuckDB validates the final count/sum while SQLite "
            "metadata confirms no active data files were created"
        ),
    },
    "concurrent/concurrent_catalog_id_false_conflict.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream two-transaction CTAS shape through "
            "independent SQLite-backed ducklake_sql transaction shims. The second "
            "transaction starts from the stale snapshot, writes a staged CTAS "
            "file, observes that the real catalog advanced after the first "
            "transaction commits and drops its table, cleans the old staged file, "
            "replays the CTAS from the latest snapshot, and commits with fresh "
            "catalog/file ids instead of reporting a false conflict."
        ),
    },
    "concurrent/concurrent_insert_delete_conflict.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes concurrent delete/insert pairs against a "
            "DuckDB-created SQLite DuckLake table, allowing snapshot conflicts "
            "to abort individual statements, and DuckDB validates that no "
            "duplicate keys are visible afterward"
        ),
    },
    "concurrent/file_level_conflict.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream partitioned delete concurrency "
            "shape locally: twenty concurrent single-file deletes followed by "
            "ten concurrent two-file deletes. Provider-level snapshot-conflict "
            "retry preserves the expected final count/sum and keeps one active "
            "partition data file plus delete metadata per partition"
        ),
    },
    "concurrent/concurrent_table_creation.test_slow": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a bounded local adapter for the upstream slow "
            "concurrent table-creation loop: four independent SessionContexts "
            "share one SQLite DuckLake catalog, each creates a table and view, "
            "inserts a distinct row, immediately queries the view, and verifies "
            "active table/view metadata. The full upstream 40-object stress loop "
            "remains intentionally reduced for normal Rust test runtime."
        ),
    },
    "data_inlining/table_stats.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates inlined rows, DataFusion derives the expected flush "
            "count from ducklake_inlined_data_tables, DuckDB flushes the rows, "
            "and DataFusion/DuckDB compare ducklake_table_stats plus latest table "
            "read-back"
        ),
    },
    "data_inlining/data_inlining_table_changes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream small insert/update/update/delete "
            "shape as inlined catalog rows, preserving row ids for UPDATE postimages, "
            "and DuckDB verifies table_changes emits the expected inlined change feed"
        ),
    },
    "data_inlining/flush_concurrent_insert.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion runs concurrent SQLite-backed provider inserts interleaved "
            "with provider-native flush_inlined_data calls, runs a final flush, "
            "and verifies the upstream no-duplicate-id invariant plus the expected "
            "20 pre-inserted and 50 concurrent rows"
        ),
    },
    "data_inlining/data_inlining_constraints.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion attempts the upstream inlined-table NOT NULL violation, "
            "asserts the failed write leaves snapshots/data/inlined metadata unchanged, "
            "then commits a valid inlined row that DuckDB reads back"
        ),
    },
    "data_inlining/data_inlining_large.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream million-row insert with a 999999 row "
            "inline limit, verifies the write spills to one Parquet data file instead "
            "of inlined metadata, and DuckDB validates count/sum/min/max read-back"
        ),
    },
    "data_inlining/inlining_global_options.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream multi-schema inlined catalog and persists "
            "the scoped auto_compact options, DataFusion executes the provider-native "
            "whole-catalog flush-inlined-data selection in each step, and SQLite "
            "metadata verifies the flushed table order and data-file ids"
        ),
    },
    "data_inlining/inlining_issue_on_empty_inline.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates and later schema-evolves the empty inlined table shape, "
            "DataFusion executes provider-native flush-inlined-data before and after "
            "that empty table appears, and SQLite metadata verifies the second flush "
            "returns no rows without creating extra data files"
        ),
    },
    "data_inlining/inlined_data_table_leak.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of dropped-table inlined-data "
            "cleanup, asserting snapshot expiration removes stale "
            "ducklake_inlined_data_tables rows and drops the physical inlined "
            "SQLite table once no retained snapshot references the table"
        ),
    },
    "default/all_types_column_default_stats.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes committed-table ADD COLUMN DEFAULT metadata "
            "commits through ducklake_sql against a SQLite-backed provider, "
            "refreshes the registered provider schema, reads back default-filled "
            "rows, and asserts DuckLake table-column stats for literal boolean "
            "and rounded wide-decimal defaults. The upstream transaction-local "
            "INSERT/ALTER/COMMIT visibility shape is covered by the local "
            "ducklake_sql transaction-shim regressions."
        ),
    },
    "partitioning/multi_key_partition.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream three-column partition spec, DataFusion "
            "inserts rows into distinct multi-key partition directories, and "
            "DuckDB/DataFusion compare final rows plus active path and "
            "ducklake_file_partition_value metadata"
        ),
    },
    "partitioning/multi_key_merge.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream two-column partition spec and adjacent "
            "partitioned files, DataFusion merge-adjacent compacts the repeated "
            "partition group, and DuckDB validates final rows plus active data "
            "file count"
        ),
    },
    "partitioning/multi_table_partition.test": {
        "mode": "storage_metadata_oracle_all_catalog_backends",
        "oracle_assertions": 1,
        "notes": (
            "SQLite, DuckDB-file, Postgres, and Quack storage commit the upstream "
            "two-table SET PARTITIONED BY transaction as one DuckLake snapshot, "
            "matching DuckDB's partition-id allocation, sorted snapshot-change "
            "list, and next_catalog_id advance. Postgres and Quack run as "
            "env-gated live regressions."
        ),
    },
    "partitioning/partition_nop.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes DuckDB-style SET/RESET PARTITIONED BY statements "
            "through ducklake_sql against a SQLite-backed DuckLake provider and "
            "asserts the upstream partition-info row-count sequence plus active "
            "empty-spec reset metadata"
        ),
    },
    "partitioning/partition_rename_in_transaction.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream transaction shape through the "
            "SQLite-backed ducklake_sql transaction shim: create schema/table, "
            "SET PARTITIONED BY, insert rows, rename the table, squash the "
            "transaction into one committed snapshot, and assert the renamed "
            "table retains ducklake_partition_column metadata."
        ),
    },
    "merge/merge_update_insert.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream stock/buy table shape with file-backed "
            "rows, DataFusion executes the equivalent matched UPDATE through "
            "ducklake_sql UPDATE ... FROM lowering plus an unmatched INSERT, and "
            "DuckDB validates the final rows"
        ),
    },
    "merge/merge_partition.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates partitioned timestamp tables, DataFusion performs the "
            "equivalent insert/update maintenance over DuckDB-authored year "
            "partition specs, and DuckDB validates the final rows"
        ),
    },
    "merge/merge_multi_partition_timestamp.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates a timestamp table partitioned by year and month, "
            "DataFusion appends the equivalent unmatched row, and DuckDB/SQLite "
            "validate final rows plus active partition-value metadata"
        ),
    },
    "merge/merge_partition_update.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates a year-partitioned timestamp table, DataFusion repeats "
            "the equivalent matched update, and DuckDB/SQLite validate latest "
            "rows plus active partition metadata rather than raw file-glob counts"
        ),
    },
    "merge/merge_timestamp.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates a UUID/timestamptz table partitioned by year and "
            "month, DataFusion inserts a typed Arrow MemTable source row to avoid "
            "DuckDB-only UUID literal syntax, and DuckDB validates row visibility"
        ),
    },
    "merge/merge_into_tpch.test_slow": {
        "oracle_assertions": 1,
        "notes": (
            "Local deterministic equivalent for the upstream slow TPCH/random "
            "MERGE stress case: DuckDB creates source and target DuckLake tables, "
            "DataFusion executes the matched update, not-matched insert, and "
            "not-matched-by-source delete effects through provider DML, and "
            "DuckDB validates final target rows. The TPCH generator, random() "
            "predicates, and DuckDB MERGE shorthand remain DuckDB SQL reference "
            "surface rather than DataFusion parser coverage."
        ),
    },
    "rewrite_data_files/test_last_snapshot_rewrite.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream repeated-delete rewrite shape, "
            "covering default threshold no-op behavior, explicit threshold "
            "rewrite, scoped rewrite_delete_threshold metadata, and final "
            "DuckDB read-back of active data/delete metadata"
        ),
    },
    "rewrite_data_files/last_snapshot_multiple_inserts.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream interleaved insert/delete shape, "
            "groups three deleted source files into one rewrite output, and "
            "uses DuckDB read-back of final row and active metadata counts"
        ),
    },
    "rewrite_data_files/test_rewrite_preserves_row_id.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion rewrites sparse surviving row IDs, appends new rows, "
            "rewrites again, and validates DuckDB virtual rowid read-back over "
            "both row_id_start and _ducklake_internal_row_id encoded files"
        ),
    },
    "rewrite_data_files/test_rewrite_large_file_with_deletes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion rewrites a DuckDB-created file larger than the scoped "
            "target_file_size after deleting half its rows, recomputes active "
            "table-column stats, and uses DuckDB aggregate plus metadata read-back"
        ),
    },
    "rewrite_data_files/insert_delete_loop.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes ten insert/delete/rewrite cycles using the "
            "default 0.95 delete threshold, asserting row counts after every "
            "delete and rewrite plus final DuckDB read-back"
        ),
    },
    "rewrite_data_files/test_rewrite_merge_adjacent.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream rewrite-then-merge maintenance "
            "sequence, rewriting the heavily deleted file and then compacting "
            "the three active files into one DuckDB-readable output"
        ),
    },
    "rewrite_data_files/test_rewrite_db.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a whole-catalog rewrite over two tables, using "
            "per-table threshold resolution and grouped source-file rewrites, "
            "with DuckDB validating final table and active metadata counts"
        ),
    },
    "rewrite_data_files/test_last_snapshot_merge_rewrite.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream interleaved insert/delete shape, "
            "treats merge-adjacent before rewrite as a no-op for delete-bearing "
            "files, rewrites the deleted files, and uses DuckDB read-back of "
            "latest plus historical counts and active metadata"
        ),
    },
    "rewrite_data_files/test_rewrite_partitioning.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream partitioned rewrite shape with "
            "equivalent UPDATE plus INSERT operations, rewrites delete-bearing "
            "files by partition, merges adjacent partition groups, and uses "
            "DuckDB read-back of final rows plus partition metadata"
        ),
    },
    "rewrite_data_files/test_rewrite_inlined_file_deletes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates an inlined-file-delete catalog, DataFusion rewrites "
            "the affected data file without expecting an inlined-delete "
            "end_snapshot column, and DuckDB validates final rows and metadata"
        ),
    },
    "rewrite_data_files/test_rewrite_inlined_file_deletes_add_files.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB imports an external Parquet file and records an inlined file "
            "delete, DataFusion rewrites the imported file into the DuckLake data "
            "path, and DuckDB validates final rows and metadata"
        ),
    },
    "rewrite_data_files/test_rewrite_concurrency.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream delete-heavy concurrency shape "
            "against a DuckDB-created file-backed table, races two "
            "rewrite-data-files operations, and validates that exactly one "
            "rewrite commits while DuckDB can read the final rows and metadata"
        ),
    },
    "rewrite_data_files/test_rewrite_transaction_conflict.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream rewrite/delete transaction conflict "
            "matrix through independent SQLite-backed ducklake_sql transaction "
            "shims. Stale rewrite/delete and delete/rewrite transactions fail "
            "closed at COMMIT, concurrent rewrites conflict, and insert-only stale "
            "transactions replay safely after rewrite-data-files maintenance."
        ),
    },
    "delete/basic_delete.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream even-id delete into a DuckDB-created "
            "two-snapshot table, with DuckDB read-back of the latest aggregate "
            "and version-2 time-travel aggregate"
        ),
    },
    "delete/delete_rollback_cleanup.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a SQLite-backed ducklake_sql transaction shim "
            "equivalent of the upstream DELETE-then-ROLLBACK shape, verifies the "
            "deleted rows are transaction-local before rollback, then verifies "
            "the committed table rows and staged delete-file Parquet paths are "
            "restored after rollback."
        ),
    },
    "delete/delete_same_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a SQLite-backed ducklake_sql transaction shim "
            "equivalent of the upstream create/insert/two-delete/COMMIT shape, "
            "squashes the transaction-local metadata snapshots into one committed "
            "DuckLake snapshot, rewrites replacement delete-file snapshot ids, "
            "and verifies final rows plus one active and one physical delete file."
        ),
    },
    "delete/delete_add_files_creates_delete_dir.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream add-data-files delete shape into a "
            "DuckDB-created table backed by an external Parquet source, writes a "
            "table-local positional delete file, and uses DuckDB read-back of "
            "the final count plus active delete-file metadata and table-directory "
            "glob coverage"
        ),
    },
    "delete/delete_join.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream DELETE ... USING joined-source "
            "shape through ducklake_sql, which materializes the source table "
            "values through DataFusion and lowers the statement to an equivalent "
            "provider-local IN-list delete against a DuckDB-created two-snapshot "
            "table, with DuckDB read-back of the final count"
        ),
    },
    "delete/delete_ignore_extra_columns.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion reads a local equivalent of the upstream positional-delete "
            "fixture whose delete Parquet file contains required file_path/pos "
            "columns plus ignored extra columns, asserting the upstream final "
            "row-count invariant"
        ),
    },
    "delete/delete_metadata.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream S3 delete-metadata "
            "shape against a registered object store, verifies active delete-file "
            "metadata and delete-file bytes, then asserts latest and pre-delete "
            "snapshot reads perform zero object-store HEAD-style requests"
        ),
    },
    "delete/deletion_vector.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream repeated-delete shape into a "
            "DuckDB-created table with the equivalent write_deletion_vectors "
            "catalog option persisted, verifies Puffin delete metadata, and uses "
            "DuckDB snapshot-version read-back for each committed checkpoint"
        ),
    },
    "delete/multi_deletes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream repeated-delete predicates into a "
            "DuckDB-created table as sequential provider commits, writes a "
            "consolidated partial positional delete file with embedded snapshot "
            "ids, and uses DuckDB read-back for versioned aggregates plus active "
            "delete-file and cleanup-queue metadata"
        ),
    },
    "delete/test_delete_partial_max_snapshot.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream repeated single-row delete shape "
            "into a DuckDB-created flushed table, then DuckDB verifies that the "
            "consolidated delete file partial_max equals the Nth delete snapshot"
        ),
    },
    "delete/truncate_table.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream committed full-table delete shape "
            "into a DuckDB-created file-backed table, commits a metadata-only "
            "truncate snapshot with no delete files, and uses DuckDB read-back "
            "for latest and versioned counts"
        ),
    },
    "delete/delete_file_stats.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream even-id delete into a DuckDB-created "
            "multi-file table, then DuckDB verifies delete-file file_size_bytes "
            "and footer_size metadata"
        ),
    },
    "delete/delete_legacy_missing_mapping_after_rename_add_files.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion reads and deletes a DuckDB-created external-file table "
            "after a column rename with mapping_id cleared, using historical-name "
            "fallback for the legacy no-field-id file and DuckDB read-back of the "
            "final rows"
        ),
    },
    "delete/empty_delete.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream no-op delete into a DuckDB-created "
            "table, asserts the zero affected-row count, and uses DuckDB read-back "
            "of the final aggregate"
        ),
    },
    "deletion_inlining/test_deletion_inlining.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream small-delete sequence into a DuckDB-created "
            "table using the DuckLake data_inlining_row_limit default, writes inlined "
            "file-deletion metadata for threshold-sized deletes, and DuckDB verifies "
            "inlined-delete rows, flushed delete-file summaries, and final counts"
        ),
    },
    "deletion_inlining/test_deletion_inlining_table_deletes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream multi-snapshot small-delete sequence "
            "into a DuckDB-created two-file table, writes inlined file deletions, "
            "and DuckDB verifies ducklake_table_deletions returns the expected "
            "deleted rows for each snapshot window"
        ),
    },
    "deletion_inlining/test_deletion_inlining_concurrent.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream same-table concurrent delete shape "
            "against a DuckDB-created table, allows individual conflicting statements "
            "to fail like the upstream statement-maybe block, and DuckDB verifies the "
            "final table remains readable with committed inlined-delete metadata"
        ),
    },
    "deletion_inlining/test_deletion_inlining_concurrent_retry.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes concurrent single-row deletes across separate "
            "DuckDB-created tables, retries snapshot-commit conflicts in the delete "
            "path, and DuckDB verifies rows 0-4 are deleted from every table"
        ),
    },
    "deletion_inlining/test_deletion_inlining_alter.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion writes inlined file and inlined-row deletes across a "
            "DuckDB-created table that DuckDB evolves with ADD COLUMN, DROP COLUMN, "
            "and ALTER TYPE operations, while DuckDB verifies latest aggregates, "
            "flush behavior, and delete-file metadata"
        ),
    },
    "deletion_inlining/test_deletion_inlining_compaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion writes an inlined file delete into a DuckDB-created table, "
            "then DuckDB runs merge-adjacent, flush-inlined-data, and rewrite-data-files "
            "maintenance over that metadata while DataFusion and DuckDB compare "
            "latest and versioned read-back"
        ),
    },
    "deletion_inlining/test_deletion_from_inlined_insertion.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates an inlined inserted row set, DataFusion deletes a matching "
            "inlined row by closing the metadata row in a table-change snapshot, then "
            "DuckDB flushes inlined data and verifies time travel, latest rows, and the "
            "snapshot-aware delete Parquet file"
        ),
    },
    "deletion_inlining/test_deletion_from_file_and_inserted_inlining.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion deletes one Parquet-backed row and one inlined inserted row "
            "from a DuckDB-created table, writes both inlined file-deletion metadata "
            "and inlined-data end_snapshot metadata, and DuckDB verifies metadata "
            "before and after flushing"
        ),
    },
    "deletion_inlining/test_deletion_from_file_and_inserted_inlining_non_sequential.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the non-sequential variant of the mixed file-row plus "
            "inlined-row delete path, preserving row ids while DuckDB validates active "
            "rows, inlined metadata, and flushed delete-file summaries"
        ),
    },
    "deletion_inlining/test_deletion_from_inlined_multiple_snapshots.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion applies repeated deletes over DuckDB-created inlined rows across "
            "multiple snapshots, DuckDB flushes the inlined rows, and DuckDB verifies "
            "delete-file snapshot ids plus time-travel visibility"
        ),
    },
    "deletion_inlining/test_deletion_multiple_tables.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion applies repeated inlined-row deletes across two DuckDB-created "
            "tables, and DuckDB verifies each table flushes to its own delete-file "
            "history with the expected final rows"
        ),
    },
    "deletion_inlining/test_deletion_inlining_partitions.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion applies threshold-sized inlined file deletions across a "
            "DuckDB-created year/month partitioned table, then DuckDB verifies "
            "partitioned read-back, recursive delete-file layout after flush, "
            "time travel, and inlined-delete cleanup"
        ),
    },
    "deletion_inlining/test_deletion_inlining_stats.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion applies two threshold-sized delete batches into a DuckDB-created "
            "table, DuckDB flushes inlined deletes after each batch, and DuckDB verifies "
            "delete-file consolidation plus table stats"
        ),
    },
    "deletion_inlining/test_deletion_inlining_large.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion applies the upstream large mixed-size delete sequence under a "
            "large data_inlining_row_limit, DuckDB flushes the inlined deletes, and "
            "DuckDB verifies latest and versioned count/sum read-back"
        ),
    },
    "deletion_inlining/test_deletion_inlining_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB executes the upstream rollback/commit transaction sequence for "
            "inlined deletes and flush-inlined-data, while DataFusion reads the "
            "committed pre-flush, rollbacked-flush, and committed-flush catalog states"
        ),
    },
    "deletion_inlining/test_multiple_files_flush.test_slow": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a bounded equivalent of the upstream slow multi-file "
            "flush shape: DuckDB creates multiple file-backed source files, DataFusion "
            "writes inlined file deletions across both files in multiple snapshots, "
            "DuckDB flushes those inlined deletes with a tiny target_file_size, and "
            "DataFusion/DuckDB compare active delete-file metadata plus latest and "
            "versioned row counts"
        ),
    },
    "insert/insert_column_list.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream insert column-list and omitted-column "
            "append shapes into a DuckDB-created table, with DuckDB read-back of "
            "the final rows; the DuckDB DEFAULT case is covered by the equivalent "
            "NULL append for this no-explicit-default table"
        ),
    },
    "insert/insert_file_size.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream large insert into a DuckDB-created "
            "table after DuckDB persists a small target_file_size option, with "
            "DuckDB read-back of the final aggregate and glob-based verification "
            "that the append was split across multiple Parquet files"
        ),
    },
    "insert/insert_session_target_file_size.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream large-insert target-size precedence "
            "shape into DuckDB-created tables, using the DataFusion-native "
            "ducklake.target_file_size session option as the DuckDB session-setting "
            "equivalent and a fresh session as the reset equivalent, with DuckDB "
            "read-back of final aggregates and file-count assertions"
        ),
    },
    "insert/insert_into_self.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream insert-into-self append sequence into "
            "a DuckDB-created table, including same-table INSERT ... SELECT and "
            "cross-join source reads, with DuckDB read-back of the final aggregate; "
            "DuckDB's INSERT ... FROM shorthand is covered by the equivalent "
            "INSERT ... SELECT form"
        ),
    },
    "insert/insert_wide_table_low_memory.test_slow": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates the upstream 100-column file-backed table with "
            "inlining disabled, DataFusion performs 600 small partial-column "
            "inserts to create one active Parquet data file per statement, and "
            "DuckDB validates final aggregates plus data-file and file-column-stat "
            "metadata scale"
        ),
    },
    "remove_orphans/remove_orphaned_files.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream orphan-removal "
            "shape against local and registered object-store files, asserting dry-run "
            "visibility, deletion of untracked files, and preservation of tracked "
            "data plus files already scheduled for cleanup"
        ),
    },
    "remove_orphans/metadata_in_data_path.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream metadata-in-data-path "
            "orphan cleanup shape, asserting cleanup_orphan_files ignores the metadata "
            "catalog file and preserves tracked Parquet data"
        ),
    },
    "remove_orphans/mixed_paths.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream mixed-path orphan "
            "cleanup shape, asserting dry-run orphan counts decrease as table-directory, "
            "other-table-directory, and schema-level Parquet paths become catalog-tracked"
        ),
    },
    "remove_orphans/orphan_after_expire.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a local equivalent of the upstream active-files-after-expire "
            "shape, asserting snapshot expiration plus merge-adjacent maintenance does not "
            "make active table files visible to orphan cleanup"
        ),
    },
    "remove_orphans/concurrent_insert_orphan_cleanup.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion runs concurrent append writers while age-guarded orphan "
            "cleanup repeatedly scans a DuckDB-created SQLite DuckLake data path, "
            "then cleanup_all removes the known orphan and DuckDB validates final "
            "row-count bounds plus duplicate absence"
        ),
    },
    "stats/table_stats_without_column_stats.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream append shape against a catalog whose "
            "ducklake_table_stats row has no matching ducklake_table_column_stats "
            "row, asserting that row_id_start is seeded from next_row_id and that "
            "the table_stats row is updated in place"
        ),
    },
    "stats/global_stats.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion appends the provider-writable scalar subset of the upstream "
            "global-stats shape into DuckDB-created tables, direct SQLite metadata "
            "reads are compared with DuckDB metadata reads, and DuckDB stats() "
            "validates min/max/null visibility for integer, date, string, tinyint, "
            "decimal, boolean, and timestamp columns"
        ),
    },
    "stats/global_stats_transactions.test": {
        "oracle_assertions": 1,
        "notes": (
            "Concurrent DataFusion append writers mirror the upstream transaction "
            "conflict shape for global integer stats, and DuckDB validates that "
            "the final stats() output sees min, max, and null presence across "
            "all committed writers"
        ),
    },
    "table_changes/ducklake_table_changes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream insert/update/update/delete change-feed "
            "shape into a DuckDB-created table, writes UPDATE replacement files with "
            "preserved DuckLake row ids, and DuckDB verifies table_changes emits "
            "insert, update_preimage, update_postimage, and delete rows with stable rowids"
        ),
    },
    "table_changes/ducklake_lower_timestamp.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream multi-snapshot insert shape into a "
            "DuckDB-created table, then DuckDB verifies table_changes count stability "
            "for both numeric snapshot bounds and timestamp lower-bound arguments"
        ),
    },
    "table_changes/ducklake_table_changes_view_crash.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion commits a DuckLake view over a DuckDB-created table, DuckDB "
            "first verifies table insertion-feed rows for the underlying table, and "
            "then verifies change-feed functions fail cleanly for the DataFusion-created "
            "view instead of treating it as a table"
        ),
    },
    "table_changes/ducklake_table_deletions_projection_order.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream repeated-delete and repeated-update shape "
            "into DuckDB-created tables, and DuckDB verifies per-row delete snapshot ids "
            "are stable across virtual-column projection orders and that updates surface "
            "as matched preimage/postimage rows instead of bare deletes"
        ),
    },
    "table_changes/ducklake_table_insertions.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream multi-snapshot insert/merge/update shape "
            "into a DuckDB-created table with inlining disabled, writes UPDATE replacement "
            "files with preserved DuckLake row ids, and DuckDB verifies "
            "ducklake_table_insertions returns the expected inserted rows across snapshot "
            "ranges before and after merge-adjacent compaction"
        ),
    },
    "table_changes/window_partition_row_loss.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream insert/update shape into a DuckDB-created "
            "table, then DuckDB verifies non-filtering window queries over insertion and "
            "table-change feeds preserve row counts before and after an inlined-data flush "
            "call"
        ),
    },
    "transaction/basic_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB executes the upstream rollbacked CREATE TABLE and rollbacked INSERT "
            "transaction shape, then DataFusion verifies the final empty table and "
            "recursive Parquet file cleanup state"
        ),
    },
    "transaction/create_conflict.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB asserts the upstream CREATE TABLE/VIEW conflict errors, including "
            "transaction-local rollbacked conflicts, then DataFusion verifies the final "
            "committed catalog-provider table/view visibility and empty replacement table"
        ),
    },
    "transaction/transaction_conflict_cleanup.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream two-transaction CREATE TABLE conflict "
            "shape through independent SQLite-backed ducklake_sql transaction shims: "
            "the losing transaction writes Parquet data, the winning transaction "
            "commits first, the losing COMMIT returns a conflict, and the staged "
            "Parquet file is physically removed without overwriting the committed "
            "catalog metadata."
        ),
    },
    "transaction/transaction_conflict_inlining.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream transaction-scoped flush-inlined-data "
            "conflict matrix through independent SQLite-backed ducklake_sql "
            "transaction shims. Concurrent catalog-wide flush calls conflict at "
            "statement time without aborting the losing transaction, while stale "
            "flush/update and update/flush transactions fail closed at COMMIT."
        ),
    },
    "transaction/transaction_conflicts.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream two-connection catalog/DML/"
            "partition conflict matrix through independent SQLite-backed "
            "ducklake_sql transaction shims. CREATE TABLE and INSERT-only stale "
            "transactions replay from the latest snapshot with fresh ids; same "
            "object CREATE, DROP, insert-after-drop, schema DROP/create races, "
            "and SET PARTITIONED BY races fail closed with transaction conflicts."
        ),
    },
    "transaction/transaction_conflicts_delete.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream overlapping and full-table DELETE "
            "conflict matrix through independent SQLite-backed ducklake_sql "
            "transaction shims. Stale staged DELETEs are non-replayable and fail "
            "closed at COMMIT, including when the winning transaction dropped or "
            "altered the table."
        ),
    },
    "transaction/transaction_conflicts_view.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream concurrent view conflict matrix "
            "through independent SQLite-backed ducklake_sql transaction shims. "
            "Disjoint CREATE VIEW transactions replay safely, same-name "
            "CREATE VIEW and CREATE TABLE/VIEW races conflict, DROP VIEW and "
            "COMMENT ON VIEW are non-replayable at stale COMMIT, and the "
            "surviving active ducklake_tag comment matches the winning transaction."
        ),
    },
    "transaction/concurrent_table_creation.test": {
        "mode": "datafusion_sqlite_catalog_regression",
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a catalog-provider CTAS equivalent of the upstream "
            "two-writer different-table no-conflict shape on a SQLite catalog. "
            "The CTAS commit path retries stale snapshot/catalog-id/file-id "
            "conflicts, then DataFusion verifies both tables and active file "
            "metadata are visible"
        ),
    },
    "transaction/multiple_column_changes.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits the upstream ALTER TYPE plus SET DEFAULT changes in one "
            "transaction, then DataFusion reads a later row that used the committed default"
        ),
    },
    "transaction/transaction_inlining.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB commits the upstream create/partition/insert transaction with "
            "inlined rows, DataFusion reads the committed inlined rows, DuckDB flushes "
            "them, and DataFusion reads the flushed files"
        ),
    },
    "transaction/transaction_insert_update_delete.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB executes the upstream mixed insert/update/delete transaction and "
            "commits it for DataFusion read-back, proving the committed catalog state "
            "matches DuckDB after the mixed DML sequence"
        ),
    },
    "transaction/transaction_schema.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB creates two DuckLake catalogs in one DuckDB metadata file using "
            "different METADATA_SCHEMA values, and DataFusion reads each one through "
            "the DuckDB-file table factory's metadata_schema option"
        ),
    },
    "transaction/update_null_column.test": {
        "oracle_assertions": 1,
        "notes": (
            "DuckDB executes the upstream boolean/null-column update shape, then "
            "DataFusion verifies the boolean filter and updated nullable string column"
        ),
    },
    "update/basic_update.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream even-id arithmetic UPDATE into a "
            "DuckDB-created table, asserts the affected-row count, and uses DuckDB "
            "read-back for latest plus version-1 time travel aggregates"
        ),
    },
    "update/update_join_duplicates.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream committed-table UPDATE ... FROM "
            "duplicate-source cases through ducklake_sql, which lowers the direct "
            "and derived single-source equality forms to provider-local IN-list "
            "updates after materializing source ids through DataFusion, with "
            "DuckDB read-back of the duplicate, DISTINCT, and all-duplicates final "
            "results. SQLite-backed ducklake_sql transaction-shim coverage also "
            "verifies a pre-BEGIN source table can update rows inserted inside "
            "the same transaction before the squashed COMMIT."
        ),
    },
    "update/update_not_null.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream committed-table NOT NULL failure "
            "shape against a DuckDB-created table, verifies failed INSERT/UPDATE "
            "attempts do not advance snapshots or commit data/delete-file metadata, "
            "then DuckDB reads back the unchanged original row plus a later valid "
            "append. SQLite-backed ducklake_sql transaction-shim coverage verifies "
            "a failed NOT NULL UPDATE aborts subsequent transaction statements "
            "until ROLLBACK."
        ),
    },
    "update/update_rollback.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes a SQLite-backed ducklake_sql transaction shim "
            "equivalent of the upstream UPDATE-then-ROLLBACK shape, verifies the "
            "updated rows are transaction-local before rollback, then verifies "
            "the committed table rows and staged data/delete Parquet paths are "
            "restored after rollback."
        ),
    },
    "update/update_same_transaction.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream create/insert/update sequence inside "
            "a SQLite-backed ducklake_sql transaction shim, verifies the updated row "
            "is visible before commit, commits, and verifies the committed row plus "
            "DuckLake merge-on-read data/delete metadata through the registered "
            "catalog provider. Broader transaction snapshot batching/conflict "
            "semantics remain tracked by the transaction blocker group."
        ),
    },
    "update/test_update_expression.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream CASE-expression UPDATE into a "
            "DuckDB-created table, asserts the affected-row count, and uses DuckDB "
            "read-back for latest plus pre-update snapshot aggregates"
        ),
    },
    "update/update_partitioning.test": {
        "oracle_assertions": 1,
        "notes": (
            "DataFusion executes the upstream partition-key-moving UPDATE into a "
            "DuckDB-created partitioned table, asserts the affected-row count, "
            "and uses DuckDB read-back for latest plus version-3 partition counts"
        ),
    },
}

DUCKDB_FILE_PROVIDER_READ_CASES = {
    "add_files/add_empty_file.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after registering an external empty Parquet file",
    },
    "add_files/add_file_partitioned.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after partitioned external-file imports, including multi-column date partition paths",
    },
    "add_files/add_file_specific_schema.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after external-file registration into a non-main DuckLake schema",
    },
    "add_files/add_files.test": {
        "query_blocks": 6,
        "notes": "DuckDB-file metadata catalog provider reads after external Parquet registration, name mapping, and drop/re-add column operations",
    },
    "add_files/add_files_compaction.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider rowid reads before and after DuckDB merge-adjacent compaction over manually added files; maintenance/table-function assertions skipped",
    },
    "add_files/add_files_extra_columns.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for ignore_extra_columns external-file imports",
    },
    "add_files/add_files_hive.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after hive-partitioned external-file imports, rename, append, and type-promotion operations",
    },
    "add_files/add_files_hive_many_columns.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after many-column hive external-file import",
    },
    "add_files/add_files_hive_mismatch.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after hive external-file imports following rejected type-mismatch setup",
    },
    "add_files/add_files_hive_partition_cast.test": {
        "query_blocks": 15,
        "notes": "DuckDB-file metadata catalog provider reads for hive partition value casting over scalar data and interval expressions; metadata SQL skipped",
    },
    "add_files/add_files_list.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after external-file registration from a list of file paths",
    },
    "add_files/add_files_missing_columns.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads with allow_missing external-file column defaulting",
    },
    "add_files/add_files_missing_fields.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads with allow_missing external-file nested-field defaulting",
    },
    "add_files/add_files_nested.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for external-file nested struct field-name mapping",
    },
    "add_files/add_files_overlapping_globs.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider reads after deduplicated external-file imports from overlapping glob/list inputs",
    },
    "add_files/add_files_rename.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for external-file name mapping across table-column rename",
    },
    "add_files/add_files_type_check_decimal.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after external-file decimal widening and rejection setup",
    },
    "add_files/add_files_type_check_float.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after external-file float/double widening and rejection setup",
    },
    "add_files/add_files_type_check_integer.test": {
        "query_blocks": 9,
        "notes": "DuckDB-file metadata catalog provider reads across the external-file signed/unsigned integer widening matrix",
    },
    "add_files/add_files_type_check_nested.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after external-file list/struct/map physical type checks",
    },
    "add_files/add_files_type_check_string_blob.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for external-file varchar/blob/json physical type checks",
    },
    "add_files/add_files_type_check_uuid.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read for an external-file UUID physical type check",
    },
    "add_files/add_files_type_check_timestamp.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads after external-file date/time/timestamp precision and timestamptz type checks",
    },
    "add_files/add_removed_files.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after re-adding previously removed data files into a recreated table",
    },
    "add_files/add_old_list.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read for a legacy Avro list physical layout import",
    },
    "add_files/add_file_with_three_level_list.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for a three-level-list Parquet fixture with ENUM-annotated varchar leaves",
    },
    "add_files/add_columns_named_array_element.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads for top-level columns literally named array and element plus a list column",
    },
    "add_files/add_files_nested_list_struct_nulls.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for nullable scalar data plus nested list/struct row counts",
    },
    "add_files/add_files_transaction_local.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after committing a transaction-local external-file import",
    },
    "alter/add_column.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads across add-column schema evolution and filtering",
    },
    "alter/add_column_default_stats.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after ADD COLUMN DEFAULT transactions; metadata stats assertions skipped",
    },
    "alter/add_column_nested.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after adding nested/list/struct columns",
    },
    "alter/alter_timestamptz_promotion.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after timestamp to timestamptz schema promotion",
    },
    "alter/test_insert_select_alter_column_persistence.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after INSERT SELECT into an ALTER-added timestamptz column and detach/reattach",
    },
    "alter/drop_column.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after top-level column drops",
    },
    "alter/drop_column_nested.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after nested/list/struct column drops and replacements",
    },
    "alter/expire_snapshot_bug.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after DuckDB snapshot expiration around table renames",
    },
    "alter/mixed_alter.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after mixed drop/add column schema evolution",
    },
    "alter/mixed_alter2.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after multi-step mixed schema evolution",
    },
    "alter/multi_alter_same_column_transaction.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after multiple ALTER operations on the same column in one transaction; DuckDB FROM-first SELECT query is covered by an explicit equivalent",
    },
    "alter/promote_type.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after integer type promotion",
    },
    "alter/rename_column.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after top-level column renames",
    },
    "alter/rename_table.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads before and after committed DuckDB table renames",
    },
    "alter/rename_table_case.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider case-insensitive reads after DuckDB table rename",
    },
    "alter/rename_table_dbt_workload.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after a dbt-style transactional table swap via renames",
    },
    "alter/set_default_duplicate_in_transaction.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after repeated SET DEFAULT operations on the same column in one transaction",
    },
    "alter/struct_evolution.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads across nested struct add/drop/type changes",
    },
    "alter/struct_evolution_alter.test": {
        "query_blocks": 10,
        "notes": "DuckDB-file metadata catalog provider reads across ALTER ADD/DROP/RENAME nested struct fields",
    },
    "alter/struct_evolution_list_alter.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads across ALTER ADD/DROP/RENAME list-contained struct fields",
    },
    "alter/struct_evolution_map_alter.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads across ALTER ADD/DROP/RENAME map value struct fields",
    },
    "alter/struct_evolution_nested.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads across deep nested struct/list evolution",
    },
    "alter/struct_evolution_nested_alter.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads across ALTER-based deep nested struct evolution",
    },
    "alter/struct_evolution_reuse.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads proving field-id reuse prevention after drop and re-add",
    },
    "alter/struct_in_list_evolution.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider reads across list-contained struct evolution and element field predicates",
    },
    "alter/struct_in_map_evolution.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads across map value struct evolution",
    },
    "catalog/schema.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads for schema-qualified tables and drop/recreate schema validity",
    },
    "catalog/drop_table.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads around dropped and recreated tables",
    },
    "catalog/quoted_identifiers.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read for quoted table/column identifiers plus quoted metadata schema and paths",
    },
    "data_inlining/basic_data_inlining.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads for committed inlined rows, filters, projections, and aggregate reads",
    },
    "data_inlining/data_inlining_alter.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads for inlined data across add-column, drop-column, and type-promotion schema evolution",
    },
    "data_inlining/data_inlining_types.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for inlined scalar and all-types fixtures, including UUID, geometry WKB display, timestamp infinities, and nested value formatting",
    },
    "data_inlining/data_inlining_delete.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for committed inlined-row delete visibility",
    },
    "data_inlining/data_inlining_transaction_local_alter.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after transaction-local inlined inserts combined with ADD COLUMN operations",
    },
    "data_inlining/data_inlining_transaction_local_alter_type_rename.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after transaction-local inlined inserts combined with column rename and type promotion",
    },
    "data_inlining/data_inlining_txn_delete_visibility.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads before and after a transaction-local delete over a file with an existing delete file",
    },
    "data_inlining/data_inlining_transaction_local_delete.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after transaction-local inlined insert/delete operations",
    },
    "data_inlining/data_inlining_filter.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for filtered inlined rows with ordering and limit",
    },
    "data_inlining/data_inlining_flush.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads before and after DuckDB flush-inlined-data calls",
    },
    "data_inlining/data_inlining_flush_schema.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after table/schema-targeted DuckDB flush-inlined-data calls across main and non-main schemas",
    },
    "data_inlining/data_inlining_flush_sequential_updates.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads proving sequential inlined updates remain visible before and after DuckDB flush-inlined-data",
    },
    "data_inlining/data_inlining_interleaved_update.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after interleaved inlined insert/update/insert transaction",
    },
    "data_inlining/data_inlining_issue504.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for ORDER BY/LIMIT over unflushed inlined timestamptz rows",
    },
    "data_inlining/data_inlining_option.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for per-catalog inlining settings and inlined table data",
    },
    "data_inlining/data_inlining_option_transaction_local.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after enabling inlining around transaction-local table creation and later schema evolution",
    },
    "data_inlining/data_inlining_per_schema_alter.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after ALTER TABLE with per-schema inlining disabled",
    },
    "data_inlining/data_inlining_partitions.test": {
        "query_blocks": 6,
        "notes": "DuckDB-file metadata catalog provider reads for partitioned inlined data before and after DuckDB flush-inlined-data",
    },
    "data_inlining/data_inlining_update.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for committed inlined-row update visibility after DuckDB mutations",
    },
    "data_inlining/data_inlining_update_inline_verification.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after DuckDB inlines small updates over file-backed rows",
    },
    "data_inlining/inlining_double.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for inlined double values through unqualified table references after USE",
    },
    "data_inlining/long_column_name_inlining.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads inlined rows with a long column name",
    },
    "data_inlining/inlined_data_multi_table_fresh_connection.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after multi-table same-schema-version inlined alterations and fresh reattach",
    },
    "data_inlining/inlined_data_flush_cleanup.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads before and after flushing superseded inlined data, including version-pinned reads",
    },
    "data_inlining/inlining_enabled_after_create.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider aggregate reads after enabling inlining on an existing table",
    },
    "data_inlining/inlining_reserved_column_names.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for tables whose columns use the legacy inlining names in DuckLake 1.1 catalogs",
    },
    "data_inlining/superseded_inlined_table_flush_drop.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after flushing superseded inlined-data tables and dropping the emptied old inlined table",
    },
    "data_inlining/partition_inlining.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider reads for partitioned, non-partitioned, and transform-partitioned inlined rows before and after DuckDB flush-inlined-data",
    },
    "data_inlining/set_inlining_limit_after_attach.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for filename virtual-column counts after setting the inlining limit after ATTACH",
    },
    "default/add_column_with_default.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads after adding and changing column defaults",
    },
    "default/default_expressions.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for default expression materialization and literal function-name defaults; time-sensitive NOW() comparison skipped",
    },
    "default/default_values.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for literal default values and empty-string/null default handling",
    },
    "default/struct_field_default.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads for nested struct-field default backfill",
    },
    "ducklake_basic.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads for the basic create/insert/select/drop lifecycle",
    },
    "general/metadata_cache.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider count reads after DuckDB-written delete files",
    },
    "general/attach_at_snapshot.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads through ATTACH SNAPSHOT_VERSION",
    },
    "general/ducklake_read_only.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads after read-only reattach of an existing catalog",
    },
    "general/metadata_parameters.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider reads from an upstream META_TYPE DUCKDB attach",
    },
    "metadata/appender_data_files.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads over DuckDB appender-written data files, null values, and stats-filtered predicates; metadata-table assertions and DuckDB EXPLAIN pruning assertions skipped",
    },
    "metadata/appender_partition_values.test": {
        "query_blocks": 9,
        "notes": "DuckDB-file metadata catalog provider reads over DuckDB appender-written single-column and multi-column partitioned data; metadata-table assertions and DuckDB EXPLAIN pruning assertions skipped",
    },
    "stats/count_star_optimization_basic.test": {
        "query_blocks": 14,
        "notes": "DuckDB-file metadata catalog provider COUNT(*) correctness after DuckDB inserts, deletes, truncate, and committed transaction-created tables; transaction-local reads skipped",
    },
    "stats/count_star_optimization_inlined.test": {
        "query_blocks": 11,
        "notes": "DuckDB-file metadata catalog provider COUNT(*) correctness over inlined data after schema evolution, deletes, truncate, and committed rows; transaction-local reads skipped",
    },
    "stats/count_star_optimization_file_operations.test": {
        "query_blocks": 21,
        "notes": "DuckDB-file metadata catalog provider COUNT(*) correctness after DuckDB merge-adjacent, rewrite-data-files, add-data-files, and flush-inlined-data operations, including a second catalog suffix; transaction-local reads skipped",
    },
    "stats/count_star_optimization_time_travel.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider COUNT(*) correctness after DuckDB merge-adjacent compaction plus version time-travel scans; snapshot metadata query skipped",
    },
    "stats/filter_pushdown.test": {
        "query_blocks": 12,
        "notes": "DuckDB-file metadata catalog provider filtered result correctness over integer, date, decimal, string, OR, IN, and not-equal predicates; DuckDB EXPLAIN pruning assertions skipped",
    },
    "stats/min_max_optimization_basic.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider MIN/MAX/COUNT result correctness over DuckDB-written integer, string, null, double, and filtered reads; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_compaction.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider MIN/MAX/COUNT correctness before and after DuckDB rewrite-data-files operations over deleted, mixed inlined/materialized, partial, nested, and transactional cases; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_deletes.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider MIN/MAX/COUNT correctness after DuckDB data-file and inlined deletes plus rewrite-data-files; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_inlined.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider MIN/MAX/COUNT result correctness over inlined rows before and after DuckDB flush-inlined-data; DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_optimization_time_travel.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider MIN/MAX correctness for latest and version time-travel scans; transaction-local and DuckDB EXPLAIN optimizer assertions skipped",
    },
    "stats/min_max_nested_leaf_rewrite_corruption.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider nested struct/list/map leaf filter correctness after DuckDB rewrite-data-files; metadata table stats assertion skipped",
    },
    "stats/topn_file_pruning.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider Top-N result correctness over DuckDB-written timestamp files; DuckDB EXPLAIN dynamic-filter assertions skipped",
    },
    "partitioning/basic_partitioning.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads for partitioned tables, table rename/drop, and committed transaction-created partitions",
    },
    "partitioning/bucket_pruning.test": {
        "query_blocks": 6,
        "notes": "DuckDB-file metadata catalog provider reads for bucket-partitioned result correctness over equality, IN, range, string, and multi-key predicates; DuckDB EXPLAIN file-count assertions skipped",
    },
    "partitioning/bucket_partitioning.test": {
        "query_blocks": 34,
        "notes": "DuckDB-file metadata catalog provider reads for bucket partitioning across scalar, nested, combined transform, update/delete/reset/repartition, add-data-files, and reattach cases; metadata/glob assertions skipped",
    },
    "partitioning/disable_hive_partitioning.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after disabling hive-style partition subdirectories; direct path scans skipped",
    },
    "partitioning/partition_insert_bug.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for external Parquet add-data-files when the hive partition column also exists physically in the file",
    },
    "partitioning/merge_adjacent_null_partition.test": {
        "query_blocks": 4,
        "notes": "DuckDB-file metadata catalog provider reads after DuckDB merge-adjacent compaction groups NULL single-column and multi-column partitions, including add-data-files with hive NULL partition values",
    },
    "partitioning/drop_partition_column.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads before and after resetting partitioning and dropping the partition column",
    },
    "partitioning/partition_key_name_conflict.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for partition-transform/data-column name conflicts",
    },
    "partitioning/partition_null.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads for null partition-value filtering and full scans",
    },
    "partitioning/update_partition_function.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads after updates to identity and transformed partition columns",
    },
    "partitioning/year_month_day.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider aggregate read over calendar-transformed partitioned data; path glob assertion skipped",
    },
    "partitioning/partitioning_alter.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after transformed partitioning and column drop; path glob assertion skipped",
    },
    "types/floats.test": {
        "query_blocks": 24,
        "notes": "DuckDB-file metadata catalog provider reads for loop-expanded float and double predicate counts, including NaN and infinities",
    },
    "types/all_types.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read for the DuckDB all-types fixture after commit, including UUID, geometry WKB display, timestamp infinities, BC dates, and nested values",
    },
    "types/json.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for JSON logical values before and after detach/reattach; DuckDB typeof assertions skipped",
    },
    "time_travel/basic_time_travel.test": {
        "query_blocks": 7,
        "notes": "DuckDB-file metadata catalog provider reads for literal version time travel and as-of-now snapshots, including dropped tables and schemas",
    },
    "table_changes/ducklake_table_deletions_compacted.test": {
        "query_blocks": 8,
        "notes": "DuckDB-file metadata catalog provider reads after DuckDB merge-adjacent compaction and repeated deletes on the compacted data file; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after DuckDB row deletes and before DuckDB table_deletions function assertions",
    },
    "table_changes/ducklake_table_deletions_inlined_flush.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after DuckDB inlined deletes, flush, and subsequent Parquet-backed deletes; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions_partial_files.test": {
        "query_blocks": 1,
        "notes": "DuckDB-file metadata catalog provider read after DuckDB writes delete files across multiple data files; DuckDB table_deletions function assertions skipped",
    },
    "table_changes/ducklake_table_deletions_large.test": {
        "query_blocks": 9,
        "notes": "DuckDB-file metadata catalog provider aggregate reads after DuckDB deletes over more than one vector-size of rows; DuckDB table_deletions function assertions skipped",
    },
    "types/list.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads for list values and list-element predicates",
    },
    "types/map.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads for map values and map-field predicates",
    },
    "types/null_byte.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for strings containing null bytes",
    },
    "types/struct.test": {
        "query_blocks": 5,
        "notes": "DuckDB-file metadata catalog provider reads for struct values and struct-field predicates",
    },
    "types/timestamp.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for timestamp special-value predicates over DuckDB inlined infinity values",
    },
    "virtualcolumns/ducklake_virtual_columns.test": {
        "query_blocks": 3,
        "notes": "DuckDB-file metadata catalog provider reads for file-backed DuckLake virtual columns after flushing inlined rows",
    },
    "virtualcolumns/ducklake_snapshot_id.test": {
        "query_blocks": 2,
        "notes": "DuckDB-file metadata catalog provider reads for committed inlined snapshot_id virtual columns; ducklake_sql and the adapter expand DuckDB-style virtual-column wildcard projections to physical columns",
    },
}

EXECUTABLE_LIVE_BACKEND_CASES = {
    "cloud/test_cloud_cases.test": {
        "assertions": 1,
        "notes": (
            "DataFusion executes a committed local equivalent of the upstream "
            "table shape: create the table, insert 0..9, apply the two deletes, "
            "and verify the committed rows match DuckDB. DuckDB's explicit "
            "START/COMMIT transaction boundary is tracked with the transaction-local "
            "blocker group rather than claimed here."
        ),
    },
    "quack/server_side_commit_atomicity.test": {
        "assertions": 1,
        "notes": (
            "Installed-DuckDB CLI Quack live coverage starts a real Quack server "
            "over a DuckDB-created DuckLake metadata catalog, seeds a colliding "
            "ducklake_snapshot_changes row, verifies the provider append fails, "
            "and asserts no orphan snapshot, row, or Parquet file remains."
        ),
    },
}


BASELINE_FILE = Path(__file__).resolve().with_name("ducklake-upstream-baseline.txt")


def load_baseline(path: Path = BASELINE_FILE) -> set[str]:
    """Upstream test files the oracle coverage gate is measured against.

    Files added upstream after the baseline are classified like any other test
    but are reported separately, so a corpus refresh does not silently lower
    the gated coverage percentage.
    """
    if not path.is_file():
        return set()
    return {
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }


def category_for(relative_path: str) -> str:
    if "/" in relative_path:
        return relative_path.split("/", 1)[0]
    return relative_path


def iter_test_files(test_root: Path) -> list[Path]:
    sql_root = test_root / "sql"
    return sorted(
        path
        for path in sql_root.rglob("*")
        if path.is_file() and (path.name.endswith(".test") or path.name.endswith(".test_slow"))
    )


def reference_only_reason(
    relative_path: str, category: str, lane: str, in_baseline: bool
) -> str | None:
    if lane != "duckdb_extension_reference":
        return None
    reason = REFERENCE_ONLY_REASON_OVERRIDES.get(
        relative_path,
        REFERENCE_ONLY_REASON_BY_CATEGORY.get(category),
    )
    if reason is None and not in_baseline:
        return "added_after_baseline_pending_triage"
    return reason


def build_manifest(test_root: Path, direct_include_new: bool = False) -> dict:
    sql_root = test_root / "sql"
    baseline = load_baseline()
    tests = []
    unknown_categories = set()
    executable_seen = set()
    catalog_provider_seen = set()
    write_maintenance_seen = set()
    live_backend_seen = set()
    duckdb_file_seen = set()
    fail_closed_seen = set()
    unsupported_surface_seen = set()
    metadata_helper_seen = set()
    blocker_seen = set()
    write_maintenance_blocker_seen = set()
    transaction_local_blocker_seen = set()
    for path in iter_test_files(test_root):
        rel = path.relative_to(sql_root).as_posix()
        category = category_for(rel)
        lane = FILE_LANE_OVERRIDES.get(rel) or CATEGORY_LANES.get(category)
        if lane is None:
            unknown_categories.add(category)
            lane = "unknown"
        executable = EXECUTABLE_PROVIDER_READ_CASES.get(rel)
        if executable is not None:
            executable_seen.add(rel)
        catalog_provider = CATALOG_PROVIDER_READ_CASES.get(rel)
        if catalog_provider is not None:
            catalog_provider_seen.add(rel)
        write_maintenance = EXECUTABLE_WRITE_MAINTENANCE_CASES.get(rel)
        if write_maintenance is not None:
            write_maintenance_seen.add(rel)
        live_backend = EXECUTABLE_LIVE_BACKEND_CASES.get(rel)
        if live_backend is not None:
            live_backend_seen.add(rel)
        duckdb_file = DUCKDB_FILE_PROVIDER_READ_CASES.get(rel)
        if duckdb_file is not None:
            duckdb_file_seen.add(rel)
        fail_closed = EXECUTABLE_FAIL_CLOSED_CASES.get(rel)
        if fail_closed is not None:
            fail_closed_seen.add(rel)
        unsupported_surface = EXECUTABLE_UNSUPPORTED_SURFACE_CASES.get(rel)
        if unsupported_surface is not None:
            unsupported_surface_seen.add(rel)
        metadata_helper = EXECUTABLE_METADATA_HELPER_CASES.get(rel)
        if metadata_helper is not None:
            metadata_helper_seen.add(rel)
        blocker = KNOWN_PROVIDER_READ_BLOCKERS.get(rel)
        if blocker is not None:
            blocker_seen.add(rel)
        write_maintenance_blocker = KNOWN_WRITE_MAINTENANCE_BLOCKERS.get(rel)
        if write_maintenance_blocker is not None:
            write_maintenance_blocker_seen.add(rel)
        transaction_local_blocker = KNOWN_TRANSACTION_LOCAL_BLOCKERS.get(rel)
        if transaction_local_blocker is not None:
            transaction_local_blocker_seen.add(rel)
        execution_mode = None
        notes = None
        if executable:
            execution_mode = "duckdb_setup_datafusion_select_oracle"
            notes = executable["notes"]
        elif catalog_provider:
            execution_mode = "duckdb_setup_datafusion_catalog_provider_oracle"
            notes = catalog_provider["notes"]
        elif write_maintenance:
            execution_mode = write_maintenance.get(
                "mode",
                "duckdb_setup_datafusion_write_duckdb_readback_oracle",
            )
            notes = write_maintenance["notes"]
        elif live_backend:
            execution_mode = live_backend.get("mode", "live_backend_oracle")
            notes = live_backend["notes"]
        elif duckdb_file:
            notes = duckdb_file["notes"]
        elif fail_closed:
            execution_mode = "datafusion_fail_closed_regression"
            notes = fail_closed["notes"]
        elif unsupported_surface:
            execution_mode = "datafusion_unsupported_surface_regression"
            notes = unsupported_surface["notes"]
        elif metadata_helper:
            execution_mode = "duckdb_setup_storage_metadata_helper_oracle"
            notes = metadata_helper["notes"]
        elif blocker:
            notes = blocker["notes"]
        elif write_maintenance_blocker:
            notes = write_maintenance_blocker["notes"]
        elif transaction_local_blocker:
            notes = transaction_local_blocker["notes"]
        tests.append(
            {
                "path": rel,
                "category": category,
                "lane": lane,
                "slow": path.name.endswith(".test_slow"),
                "baseline": rel in baseline,
                "executable_provider_read": executable is not None,
                "provider_read_query_blocks": executable["query_blocks"] if executable else 0,
                "catalog_provider_read": catalog_provider is not None,
                "catalog_provider_read_query_blocks": catalog_provider["query_blocks"] if catalog_provider else 0,
                "executable_write_maintenance": write_maintenance is not None,
                "write_maintenance_oracle_assertions": write_maintenance["oracle_assertions"] if write_maintenance else 0,
                "executable_live_backend": live_backend is not None,
                "live_backend_assertions": live_backend["assertions"] if live_backend else 0,
                "duckdb_file_provider_read": duckdb_file is not None,
                "duckdb_file_provider_read_query_blocks": duckdb_file["query_blocks"] if duckdb_file else 0,
                "executable_fail_closed": fail_closed is not None,
                "fail_closed_assertions": fail_closed["assertions"] if fail_closed else 0,
                "executable_unsupported_surface": unsupported_surface is not None,
                "unsupported_surface_assertions": (
                    unsupported_surface["assertions"] if unsupported_surface else 0
                ),
                "executable_metadata_helper": metadata_helper is not None,
                "metadata_helper_oracle_assertions": (
                    metadata_helper["oracle_assertions"] if metadata_helper else 0
                ),
                "known_provider_read_blocker": blocker is not None,
                "known_provider_read_blocker_reason": blocker["blocker"] if blocker else None,
                "known_write_maintenance_blocker": write_maintenance_blocker is not None,
                "known_write_maintenance_blocker_reason": (
                    write_maintenance_blocker["blocker"]
                    if write_maintenance_blocker
                    else None
                ),
                "known_transaction_local_blocker": transaction_local_blocker is not None,
                "known_transaction_local_blocker_reason": (
                    transaction_local_blocker["blocker"]
                    if transaction_local_blocker
                    else None
                ),
                "execution_mode": execution_mode,
                "reference_only_reason": reference_only_reason(
                    rel, category, lane, rel in baseline
                ),
                "notes": notes,
            }
        )

    category_counts = Counter(test["category"] for test in tests)
    lane_counts = Counter(test["lane"] for test in tests)
    slow_count = sum(1 for test in tests if test["slow"])
    executable_tests = [
        test for test in tests if test["executable_provider_read"]
    ]
    executable_query_blocks = sum(
        test["provider_read_query_blocks"] for test in executable_tests
    )
    missing_executable_tests = sorted(
        set(EXECUTABLE_PROVIDER_READ_CASES) - executable_seen
    )
    catalog_provider_tests = [
        test for test in tests if test["catalog_provider_read"]
    ]
    catalog_provider_query_blocks = sum(
        test["catalog_provider_read_query_blocks"] for test in catalog_provider_tests
    )
    missing_catalog_provider_tests = sorted(
        set(CATALOG_PROVIDER_READ_CASES) - catalog_provider_seen
    )
    write_maintenance_tests = [
        test for test in tests if test["executable_write_maintenance"]
    ]
    write_maintenance_assertions = sum(
        test["write_maintenance_oracle_assertions"] for test in write_maintenance_tests
    )
    missing_write_maintenance_tests = sorted(
        set(EXECUTABLE_WRITE_MAINTENANCE_CASES) - write_maintenance_seen
    )
    live_backend_tests = [
        test for test in tests if test["executable_live_backend"]
    ]
    live_backend_assertions = sum(
        test["live_backend_assertions"] for test in live_backend_tests
    )
    missing_live_backend_tests = sorted(
        set(EXECUTABLE_LIVE_BACKEND_CASES) - live_backend_seen
    )
    live_backend_lane_mismatches = sorted(
        test["path"]
        for test in live_backend_tests
        if test["lane"] != "live_backend_oracle"
    )
    duckdb_file_tests = [
        test for test in tests if test["duckdb_file_provider_read"]
    ]
    duckdb_file_query_blocks = sum(
        test["duckdb_file_provider_read_query_blocks"] for test in duckdb_file_tests
    )
    missing_duckdb_file_tests = sorted(
        set(DUCKDB_FILE_PROVIDER_READ_CASES) - duckdb_file_seen
    )
    fail_closed_tests = [
        test for test in tests if test["executable_fail_closed"]
    ]
    fail_closed_assertions = sum(
        test["fail_closed_assertions"] for test in fail_closed_tests
    )
    missing_fail_closed_tests = sorted(
        set(EXECUTABLE_FAIL_CLOSED_CASES) - fail_closed_seen
    )
    fail_closed_lane_mismatches = sorted(
        test["path"]
        for test in fail_closed_tests
        if test["lane"] != "unsupported_or_fail_closed"
    )
    unsupported_surface_tests = [
        test for test in tests if test["executable_unsupported_surface"]
    ]
    unsupported_surface_assertions = sum(
        test["unsupported_surface_assertions"] for test in unsupported_surface_tests
    )
    missing_unsupported_surface_tests = sorted(
        set(EXECUTABLE_UNSUPPORTED_SURFACE_CASES) - unsupported_surface_seen
    )
    unsupported_surface_lane_mismatches = sorted(
        test["path"]
        for test in unsupported_surface_tests
        if test["lane"] != "unsupported_or_fail_closed"
    )
    metadata_helper_tests = [
        test for test in tests if test["executable_metadata_helper"]
    ]
    metadata_helper_assertions = sum(
        test["metadata_helper_oracle_assertions"] for test in metadata_helper_tests
    )
    missing_metadata_helper_tests = sorted(
        set(EXECUTABLE_METADATA_HELPER_CASES) - metadata_helper_seen
    )
    metadata_helper_lane_mismatches = sorted(
        test["path"]
        for test in metadata_helper_tests
        if test["lane"] != "duckdb_extension_reference"
    )
    blocker_tests = [
        test for test in tests if test["known_provider_read_blocker"]
    ]
    missing_blocker_tests = sorted(
        set(KNOWN_PROVIDER_READ_BLOCKERS) - blocker_seen
    )
    blocker_lane_mismatches = sorted(
        test["path"]
        for test in blocker_tests
        if test["lane"] != "provider_read_oracle"
    )
    write_maintenance_blocker_tests = [
        test for test in tests if test["known_write_maintenance_blocker"]
    ]
    missing_write_maintenance_blocker_tests = sorted(
        set(KNOWN_WRITE_MAINTENANCE_BLOCKERS) - write_maintenance_blocker_seen
    )
    write_maintenance_blocker_lane_mismatches = sorted(
        test["path"]
        for test in write_maintenance_blocker_tests
        if test["lane"] != "write_maintenance_oracle"
    )
    transaction_local_blocker_tests = [
        test for test in tests if test["known_transaction_local_blocker"]
    ]
    missing_transaction_local_blocker_tests = sorted(
        set(KNOWN_TRANSACTION_LOCAL_BLOCKERS) - transaction_local_blocker_seen
    )
    duckdb_file_lane_mismatches = sorted(
        test["path"]
        for test in duckdb_file_tests
        if test["lane"] != "provider_read_oracle"
    )
    executable_lane_mismatches = sorted(
        test["path"]
        for test in executable_tests
        if test["lane"] != "provider_read_oracle"
    )
    write_maintenance_lane_mismatches = sorted(
        test["path"]
        for test in write_maintenance_tests
        if test["lane"] != "write_maintenance_oracle"
    )
    category_counts_by_lane: dict[str, Counter[str]] = defaultdict(Counter)
    for test in tests:
        category_counts_by_lane[test["lane"]][test["category"]] += 1
    categories_by_lane: dict[str, list[str]] = defaultdict(list)
    for lane, lane_category_counts in category_counts_by_lane.items():
        categories_by_lane[lane] = sorted(lane_category_counts)

    direct_sqllogic_profiles = {}
    # Direct replay gates the coverage baseline; upstream files added after it
    # are deferred until triaged unless explicitly requested.
    replay_tests = [
        test
        for test in tests
        if direct_include_new or not baseline or test["baseline"]
    ]
    for profile, profile_cases in DIRECT_SQLLOGIC_PROFILE_CASES.items():
        profile_tests = []
        for test in replay_tests:
            profile_tests.append(
                {
                    "path": test["path"],
                    "lane": test["lane"],
                    "category": test["category"],
                    "reference_only_reason": test["reference_only_reason"],
                    "notes": test["notes"] or profile_cases["notes"],
                }
            )
        direct_sqllogic_profiles[profile] = {
            "features": profile_cases["features"],
            "notes": profile_cases["notes"],
            "files": len(profile_tests),
            "deferred_new_files": len(tests) - len(replay_tests),
            "missing_tests": [],
            "tests": sorted(profile_tests, key=lambda test: test["path"]),
        }

    present_paths = {test["path"] for test in tests}
    return {
        "test_root": str(test_root),
        "total": len(tests),
        "baseline": {
            "source": BASELINE_FILE.name,
            "files": len(baseline),
            "present": len(baseline & present_paths),
            "removed_upstream": sorted(baseline - present_paths),
            "new_files": len(present_paths - baseline),
        },
        "slow": slow_count,
        "unknown_categories": sorted(unknown_categories),
        "lane_descriptions": LANE_DESCRIPTIONS,
        "lane_counts": dict(sorted(lane_counts.items())),
        "category_counts": dict(sorted(category_counts.items())),
        "category_counts_by_lane": {
            lane: dict(sorted(counts.items()))
            for lane, counts in sorted(category_counts_by_lane.items())
        },
        "categories_by_lane": dict(sorted(categories_by_lane.items())),
        "direct_sqllogic_profiles": dict(sorted(direct_sqllogic_profiles.items())),
        "executable_provider_read": {
            "mode": "duckdb_setup_datafusion_select_oracle",
            "files": len(executable_tests),
            "query_blocks": executable_query_blocks,
            "missing_tests": missing_executable_tests,
            "lane_mismatches": executable_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "query_blocks": test["provider_read_query_blocks"],
                    "notes": test["notes"],
                }
                for test in sorted(executable_tests, key=lambda test: test["path"])
            ],
        },
        "duckdb_file_provider_read": {
            "mode": "duckdb_file_setup_datafusion_select_oracle",
            "files": len(duckdb_file_tests),
            "query_blocks": duckdb_file_query_blocks,
            "missing_tests": missing_duckdb_file_tests,
            "lane_mismatches": duckdb_file_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "query_blocks": test["duckdb_file_provider_read_query_blocks"],
                    "notes": test["notes"],
                }
                for test in sorted(duckdb_file_tests, key=lambda test: test["path"])
            ],
        },
        "catalog_provider_read": {
            "mode": "duckdb_setup_datafusion_catalog_provider_oracle",
            "files": len(catalog_provider_tests),
            "query_blocks": catalog_provider_query_blocks,
            "missing_tests": missing_catalog_provider_tests,
            "tests": [
                {
                    "path": test["path"],
                    "query_blocks": test["catalog_provider_read_query_blocks"],
                    "notes": test["notes"],
                }
                for test in sorted(catalog_provider_tests, key=lambda test: test["path"])
            ],
        },
        "executable_write_maintenance": {
            "mode": "duckdb_setup_datafusion_write_duckdb_readback_oracle",
            "files": len(write_maintenance_tests),
            "oracle_assertions": write_maintenance_assertions,
            "missing_tests": missing_write_maintenance_tests,
            "lane_mismatches": write_maintenance_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "oracle_assertions": test["write_maintenance_oracle_assertions"],
                    "notes": test["notes"],
                }
                for test in sorted(write_maintenance_tests, key=lambda test: test["path"])
            ],
        },
        "executable_live_backend": {
            "mode": "live_backend_oracle",
            "files": len(live_backend_tests),
            "assertions": live_backend_assertions,
            "missing_tests": missing_live_backend_tests,
            "lane_mismatches": live_backend_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "assertions": test["live_backend_assertions"],
                    "notes": test["notes"],
                }
                for test in sorted(live_backend_tests, key=lambda test: test["path"])
            ],
        },
        "executable_fail_closed": {
            "mode": "datafusion_fail_closed_regression",
            "files": len(fail_closed_tests),
            "assertions": fail_closed_assertions,
            "missing_tests": missing_fail_closed_tests,
            "lane_mismatches": fail_closed_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "assertions": test["fail_closed_assertions"],
                    "notes": test["notes"],
                }
                for test in sorted(fail_closed_tests, key=lambda test: test["path"])
            ],
        },
        "executable_unsupported_surface": {
            "mode": "datafusion_unsupported_surface_regression",
            "files": len(unsupported_surface_tests),
            "assertions": unsupported_surface_assertions,
            "missing_tests": missing_unsupported_surface_tests,
            "lane_mismatches": unsupported_surface_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "assertions": test["unsupported_surface_assertions"],
                    "notes": test["notes"],
                }
                for test in sorted(
                    unsupported_surface_tests, key=lambda test: test["path"]
                )
            ],
        },
        "executable_metadata_helper": {
            "mode": "duckdb_setup_storage_metadata_helper_oracle",
            "files": len(metadata_helper_tests),
            "oracle_assertions": metadata_helper_assertions,
            "missing_tests": missing_metadata_helper_tests,
            "lane_mismatches": metadata_helper_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "oracle_assertions": test["metadata_helper_oracle_assertions"],
                    "notes": test["notes"],
                }
                for test in sorted(metadata_helper_tests, key=lambda test: test["path"])
            ],
        },
        "known_provider_read_blockers": {
            "files": len(blocker_tests),
            "missing_tests": missing_blocker_tests,
            "lane_mismatches": blocker_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "blocker": test["known_provider_read_blocker_reason"],
                    "notes": test["notes"],
                }
                for test in sorted(blocker_tests, key=lambda test: test["path"])
            ],
        },
        "known_write_maintenance_blockers": {
            "files": len(write_maintenance_blocker_tests),
            "missing_tests": missing_write_maintenance_blocker_tests,
            "lane_mismatches": write_maintenance_blocker_lane_mismatches,
            "tests": [
                {
                    "path": test["path"],
                    "blocker": test["known_write_maintenance_blocker_reason"],
                    "notes": test["notes"],
                }
                for test in sorted(
                    write_maintenance_blocker_tests, key=lambda test: test["path"]
                )
            ],
        },
        "known_transaction_local_blockers": {
            "files": len(transaction_local_blocker_tests),
            "missing_tests": missing_transaction_local_blocker_tests,
            "tests": [
                {
                    "path": test["path"],
                    "blocker": test["known_transaction_local_blocker_reason"],
                    "notes": KNOWN_TRANSACTION_LOCAL_BLOCKERS[test["path"]]["notes"],
                }
                for test in sorted(
                    transaction_local_blocker_tests, key=lambda test: test["path"]
                )
            ],
        },
        "coverage_gaps": build_coverage_gaps(tests),
        "tests": tests,
    }


def build_coverage_gaps(tests: list[dict]) -> dict:
    gap_tests = []
    for test in tests:
        gap_kind = coverage_gap_kind(test)
        if gap_kind is None:
            continue
        gap_tests.append(
            {
                "path": test["path"],
                "category": test["category"],
                "lane": test["lane"],
                "slow": test["slow"],
                "baseline": test["baseline"],
                "gap_kind": gap_kind,
                "reference_only_reason": (
                    test["reference_only_reason"]
                    if gap_kind == "reference_only"
                    else None
                ),
                "notes": test["notes"],
            }
        )

    counts_by_lane = Counter(test["lane"] for test in gap_tests)
    counts_by_lane_category: dict[str, Counter[str]] = defaultdict(Counter)
    counts_by_kind = Counter(test["gap_kind"] for test in gap_tests)
    counts_by_reference_only_reason = Counter(
        test["reference_only_reason"]
        for test in gap_tests
        if test["gap_kind"] == "reference_only" and test["reference_only_reason"]
    )
    slow_count = 0
    for test in gap_tests:
        counts_by_lane_category[test["lane"]][test["category"]] += 1
        if test["slow"]:
            slow_count += 1

    return {
        "files": len(gap_tests),
        "slow": slow_count,
        "counts_by_lane": dict(sorted(counts_by_lane.items())),
        "counts_by_kind": dict(sorted(counts_by_kind.items())),
        "counts_by_reference_only_reason": dict(
            sorted(counts_by_reference_only_reason.items())
        ),
        "reference_only_reason_descriptions": REFERENCE_ONLY_REASON_DESCRIPTIONS,
        "counts_by_lane_category": {
            lane: dict(sorted(counts.items()))
            for lane, counts in sorted(counts_by_lane_category.items())
        },
        "tests": sorted(gap_tests, key=lambda test: (test["lane"], test["category"], test["path"])),
    }


def coverage_gap_kind(test: dict) -> str | None:
    if test["lane"] == "provider_read_oracle":
        if test["known_provider_read_blocker"]:
            return "known_provider_read_blocker"
        if (
            not test["executable_provider_read"]
            and not test["duckdb_file_provider_read"]
            and not test["catalog_provider_read"]
        ):
            return "needs_provider_read_adapter"
        return None
    if test["lane"] == "write_maintenance_oracle":
        if test["known_write_maintenance_blocker"]:
            return "known_write_maintenance_blocker"
        if not test["executable_write_maintenance"]:
            return "needs_write_maintenance_adapter"
        return None
    if test["lane"] == "live_backend_oracle":
        if not test["executable_live_backend"]:
            return "needs_live_backend_harness"
        return None
    if test["lane"] == "mixed_oracle_candidate":
        return "needs_lane_triage"
    if test["lane"] == "unsupported_or_fail_closed":
        if test["executable_fail_closed"] or test["executable_unsupported_surface"]:
            return None
        return "needs_feature_or_fail_closed_test"
    if (
        test["lane"] == "duckdb_extension_reference"
        and not test["catalog_provider_read"]
        and not test["executable_metadata_helper"]
    ):
        return "reference_only"
    if test["lane"] == "unknown":
        return "needs_lane_classification"
    return None


def print_summary(manifest: dict) -> None:
    print(
        f"DuckLake upstream test corpus: {manifest['total']} sqllogictest files "
        f"({manifest['slow']} slow)"
    )
    baseline = manifest["baseline"]
    print(
        f"Coverage baseline ({baseline['source']}): {baseline['present']}/"
        f"{baseline['files']} files present, {len(baseline['removed_upstream'])} "
        f"removed upstream, {baseline['new_files']} new upstream files"
    )
    print("Execution lanes:")
    for lane, count in manifest["lane_counts"].items():
        print(f"  {count:3} {lane}")
        for category in manifest["categories_by_lane"].get(lane, []):
            category_count = manifest["category_counts_by_lane"][lane][category]
            print(f"      {category_count:3} {category}")
    print("Direct sqllogictest replay profiles:")
    for profile, profile_manifest in manifest["direct_sqllogic_profiles"].items():
        print(
            f"  {profile}: {profile_manifest['files']} files "
            f"({profile_manifest['features']}; "
            f"{profile_manifest['deferred_new_files']} new upstream files deferred)"
        )
        shown_tests = profile_manifest["tests"][:8]
        for test in shown_tests:
            print(f"      {test['path']}")
        hidden_count = len(profile_manifest["tests"]) - len(shown_tests)
        if hidden_count > 0:
            print(f"      ... {hidden_count} more")
    executable = manifest["executable_provider_read"]
    print(
        "Executable provider-read adapters: "
        f"{executable['files']} files / {executable['query_blocks']} query blocks"
    )
    for test in executable["tests"]:
        print(f"      {test['query_blocks']:3} {test['path']}")
    catalog_provider = manifest["catalog_provider_read"]
    print(
        "Executable catalog-provider adapters: "
        f"{catalog_provider['files']} files / {catalog_provider['query_blocks']} query blocks"
    )
    for test in catalog_provider["tests"]:
        print(f"      {test['query_blocks']:3} {test['path']}")
    write_maintenance = manifest["executable_write_maintenance"]
    print(
        "Executable write-maintenance adapters: "
        f"{write_maintenance['files']} files / "
        f"{write_maintenance['oracle_assertions']} oracle assertions"
    )
    for test in write_maintenance["tests"]:
        print(f"      {test['oracle_assertions']:3} {test['path']}")
    live_backend = manifest["executable_live_backend"]
    print(
        "Executable live-backend adapters: "
        f"{live_backend['files']} files / {live_backend['assertions']} assertions"
    )
    for test in live_backend["tests"]:
        print(f"      {test['assertions']:3} {test['path']}")
    duckdb_file = manifest["duckdb_file_provider_read"]
    print(
        "Executable DuckDB-file provider-read adapters: "
        f"{duckdb_file['files']} files / {duckdb_file['query_blocks']} query blocks"
    )
    for test in duckdb_file["tests"]:
        print(f"      {test['query_blocks']:3} {test['path']}")
    fail_closed = manifest["executable_fail_closed"]
    print(
        "Executable fail-closed adapters: "
        f"{fail_closed['files']} files / {fail_closed['assertions']} assertions"
    )
    for test in fail_closed["tests"]:
        print(f"      {test['assertions']:3} {test['path']}")
    unsupported_surface = manifest["executable_unsupported_surface"]
    print(
        "Executable unsupported-surface regressions: "
        f"{unsupported_surface['files']} files / "
        f"{unsupported_surface['assertions']} assertions"
    )
    for test in unsupported_surface["tests"]:
        print(f"      {test['assertions']:3} {test['path']}")
    metadata_helper = manifest["executable_metadata_helper"]
    print(
        "Executable metadata-helper adapters: "
        f"{metadata_helper['files']} files / "
        f"{metadata_helper['oracle_assertions']} oracle assertions"
    )
    for test in metadata_helper["tests"]:
        print(f"      {test['oracle_assertions']:3} {test['path']}")
    blockers = manifest["known_provider_read_blockers"]
    print(f"Known provider-read blockers: {blockers['files']} files")
    for test in blockers["tests"]:
        print(f"          {test['path']} - {test['blocker']}")
    write_blockers = manifest["known_write_maintenance_blockers"]
    print(f"Known write-maintenance blockers: {write_blockers['files']} files")
    for test in write_blockers["tests"]:
        print(f"          {test['path']} - {test['blocker']}")
    transaction_blockers = manifest["known_transaction_local_blockers"]
    print(f"Known transaction-local blockers: {transaction_blockers['files']} files")
    for test in transaction_blockers["tests"]:
        print(f"          {test['path']} - {test['blocker']}")


def print_gaps(
    manifest: dict,
    limit: int,
    lanes: set[str],
    categories: set[str],
    kinds: set[str],
) -> None:
    all_gaps = manifest["coverage_gaps"]
    gap_tests = [
        test
        for test in all_gaps["tests"]
        if (not lanes or test["lane"] in lanes)
        and (not categories or test["category"] in categories)
        and (not kinds or test["gap_kind"] in kinds)
    ]
    counts_by_lane = Counter(test["lane"] for test in gap_tests)
    counts_by_lane_category: dict[str, Counter[str]] = defaultdict(Counter)
    counts_by_kind = Counter(test["gap_kind"] for test in gap_tests)
    slow_count = 0
    for test in gap_tests:
        counts_by_lane_category[test["lane"]][test["category"]] += 1
        if test["slow"]:
            slow_count += 1
    filters = []
    if lanes:
        filters.append("lanes=" + ",".join(sorted(lanes)))
    if categories:
        filters.append("categories=" + ",".join(sorted(categories)))
    if kinds:
        filters.append("kinds=" + ",".join(sorted(kinds)))
    filter_text = f" matching {'; '.join(filters)}" if filters else ""
    print(
        "Coverage gaps: "
        f"{len(gap_tests)} files{filter_text} not currently covered by executable adapters "
        f"({slow_count} slow)"
    )
    print("Gap kinds:")
    for kind, count in dict(sorted(counts_by_kind.items())).items():
        print(f"  {count:3} {kind}")
    reference_reason_counts = Counter(
        test["reference_only_reason"]
        for test in gap_tests
        if test["gap_kind"] == "reference_only" and test.get("reference_only_reason")
    )
    if reference_reason_counts:
        print("Reference-only reasons:")
        for reason, count in dict(sorted(reference_reason_counts.items())).items():
            print(f"  {count:3} {reason}")
    tests_by_lane_category: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for test in gap_tests:
        tests_by_lane_category[(test["lane"], test["category"])].append(test)

    for lane, lane_count in dict(sorted(counts_by_lane.items())).items():
        print(f"  {lane_count:3} {lane}")
        lane_categories = dict(sorted(counts_by_lane_category.get(lane, {}).items()))
        for category, category_count in lane_categories.items():
            print(f"      {category_count:3} {category}")
            category_tests = tests_by_lane_category[(lane, category)]
            visible_tests = category_tests if limit == 0 else category_tests[:limit]
            for test in visible_tests:
                slow = " [slow]" if test["slow"] else ""
                reason = ""
                if test["gap_kind"] == "reference_only" and test.get("reference_only_reason"):
                    reason = f" ({test['reference_only_reason']})"
                print(f"          {test['path']} - {test['gap_kind']}{reason}{slow}")
            hidden = len(category_tests) - len(visible_tests)
            if hidden > 0:
                print(f"          ... {hidden} more")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, help="Path to external-projects/ducklake/test")
    parser.add_argument("--min-count", type=int, default=400)
    parser.add_argument(
        "--exact-lane-count",
        action="append",
        default=[],
        metavar="LANE=COUNT",
        help="Require an exact sqllogictest file count for a compatibility lane",
    )
    parser.add_argument("--min-executable-provider-read-blocks", type=int, default=0)
    parser.add_argument("--exact-executable-provider-read-blocks", type=int)
    parser.add_argument("--min-catalog-provider-read-blocks", type=int, default=0)
    parser.add_argument("--exact-catalog-provider-read-blocks", type=int)
    parser.add_argument("--min-write-maintenance-oracle-assertions", type=int, default=0)
    parser.add_argument("--exact-write-maintenance-oracle-assertions", type=int)
    parser.add_argument("--min-live-backend-assertions", type=int, default=0)
    parser.add_argument("--exact-live-backend-assertions", type=int)
    parser.add_argument("--min-duckdb-file-provider-read-blocks", type=int, default=0)
    parser.add_argument("--exact-duckdb-file-provider-read-blocks", type=int)
    parser.add_argument("--min-fail-closed-assertions", type=int, default=0)
    parser.add_argument("--exact-fail-closed-assertions", type=int)
    parser.add_argument("--min-unsupported-surface-assertions", type=int, default=0)
    parser.add_argument("--exact-unsupported-surface-assertions", type=int)
    parser.add_argument(
        "--min-rewritten-unsupported-assertions",
        dest="min_unsupported_surface_assertions",
        type=int,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--exact-rewritten-unsupported-assertions",
        dest="exact_unsupported_surface_assertions",
        type=int,
        help=argparse.SUPPRESS,
    )
    parser.add_argument("--min-metadata-helper-oracle-assertions", type=int, default=0)
    parser.add_argument("--exact-metadata-helper-oracle-assertions", type=int)
    parser.add_argument(
        "--exact-direct-sqllogic-profile-files",
        action="append",
        default=[],
        metavar="PROFILE=COUNT",
        help="Require an exact direct sqllogictest file count for a profile",
    )
    parser.add_argument("--exact-count", type=int)
    parser.add_argument(
        "--direct-include-new",
        action="store_true",
        default=os.environ.get("DUCKLAKE_UPSTREAM_SQLLOGIC_INCLUDE_NEW", "0") == "1",
        help="Include upstream files added after the coverage baseline in direct replay profiles",
    )
    parser.add_argument("--check", action="store_true", help="Fail on unknown categories/count drift")
    parser.add_argument("--summary", action="store_true", help="Print a human-readable summary")
    parser.add_argument(
        "--gaps",
        action="store_true",
        help="Print uncovered or non-executable upstream tests grouped by lane and category",
    )
    parser.add_argument(
        "--gap-limit",
        type=int,
        default=8,
        help="Maximum gap paths to print per lane/category; use 0 for all",
    )
    parser.add_argument(
        "--gap-lane",
        action="append",
        default=[],
        help="When used with --gaps, only print gaps for this lane; may be repeated",
    )
    parser.add_argument(
        "--gap-category",
        action="append",
        default=[],
        help="When used with --gaps, only print gaps for this category; may be repeated",
    )
    parser.add_argument(
        "--gap-kind",
        action="append",
        default=[],
        help="When used with --gaps, only print gaps of this kind; may be repeated",
    )
    parser.add_argument(
        "--print-direct-sqllogic-files",
        metavar="PROFILE",
        help="Print comma-separated direct sqllogictest files for a profile and exit",
    )
    parser.add_argument("--json", type=Path, help="Write the manifest JSON to this path, or '-' for stdout")
    return parser.parse_args()


def parse_exact_named_counts(items: list[str], label: str) -> dict[str, int]:
    counts = {}
    for item in items:
        name, separator, count_text = item.partition("=")
        if not separator or not name or not count_text:
            raise ValueError(f"malformed {label} count {item!r}; expected NAME=COUNT")
        if name in counts:
            raise ValueError(f"duplicate {label} count for {name!r}")
        try:
            count = int(count_text)
        except ValueError as exc:
            raise ValueError(
                f"malformed {label} count {item!r}; COUNT must be an integer"
            ) from exc
        if count < 0:
            raise ValueError(
                f"malformed {label} count {item!r}; COUNT must be non-negative"
            )
        counts[name] = count
    return counts


def parse_exact_lane_counts(items: list[str]) -> dict[str, int]:
    return parse_exact_named_counts(items, "--exact-lane-count")


def main() -> int:
    args = parse_args()
    if args.gap_limit < 0:
        print("--gap-limit must be non-negative", file=sys.stderr)
        return 2
    try:
        exact_lane_counts = parse_exact_lane_counts(args.exact_lane_count)
        exact_direct_profile_counts = parse_exact_named_counts(
            args.exact_direct_sqllogic_profile_files,
            "--exact-direct-sqllogic-profile-files",
        )
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    test_root = Path(args.root).resolve()
    if not (test_root / "sql").is_dir():
        print(f"DuckLake upstream test corpus is incomplete: missing {test_root / 'sql'}", file=sys.stderr)
        return 1

    manifest = build_manifest(test_root, direct_include_new=args.direct_include_new)
    failures = []
    if args.print_direct_sqllogic_files:
        direct_profile = manifest["direct_sqllogic_profiles"].get(
            args.print_direct_sqllogic_files
        )
        if direct_profile is None:
            print(
                "unknown direct sqllogictest profile "
                f"{args.print_direct_sqllogic_files!r}; expected one of "
                + ", ".join(sorted(manifest["direct_sqllogic_profiles"])),
                file=sys.stderr,
            )
            return 2
        if direct_profile["missing_tests"]:
            print(
                "direct sqllogictest profile "
                f"{args.print_direct_sqllogic_files!r} references missing tests: "
                + ", ".join(direct_profile["missing_tests"]),
                file=sys.stderr,
            )
            return 1
        print(",".join(test["path"] for test in direct_profile["tests"]))
        return 0
    uncategorized_reference_only = sorted(
        test["path"]
        for test in manifest["coverage_gaps"]["tests"]
        if test["gap_kind"] == "reference_only" and not test["reference_only_reason"]
    )
    if uncategorized_reference_only:
        failures.append(
            "reference-only upstream tests need explicit reasons: "
            + ", ".join(uncategorized_reference_only)
        )
    if manifest["total"] < args.min_count:
        failures.append(
            f"only {manifest['total']} sqllogictests found; expected at least {args.min_count}"
        )
    if args.exact_count is not None and manifest["total"] != args.exact_count:
        failures.append(
            f"{manifest['total']} sqllogictests found; expected exactly {args.exact_count}"
        )
    if manifest["unknown_categories"]:
        failures.append(
            "unclassified categories: " + ", ".join(manifest["unknown_categories"])
        )
    for lane, expected_count in sorted(exact_lane_counts.items()):
        actual_count = manifest["lane_counts"].get(lane, 0)
        if actual_count != expected_count:
            failures.append(
                f"{actual_count} sqllogictests classified in lane {lane}; "
                f"expected exactly {expected_count}"
            )
    for profile, profile_manifest in manifest["direct_sqllogic_profiles"].items():
        if profile_manifest["missing_tests"]:
            failures.append(
                f"direct sqllogictest profile {profile} references missing tests: "
                + ", ".join(profile_manifest["missing_tests"])
            )
    for profile, expected_count in sorted(exact_direct_profile_counts.items()):
        profile_manifest = manifest["direct_sqllogic_profiles"].get(profile)
        if profile_manifest is None:
            failures.append(
                f"unknown direct sqllogictest profile {profile}; expected one of "
                + ", ".join(sorted(manifest["direct_sqllogic_profiles"]))
            )
            continue
        actual_count = profile_manifest["files"]
        if actual_count != expected_count:
            failures.append(
                f"{actual_count} direct sqllogictest files classified in profile "
                f"{profile}; expected exactly {expected_count}"
            )
    executable = manifest["executable_provider_read"]
    if executable["missing_tests"]:
        failures.append(
            "executable provider-read tests missing from upstream corpus: "
            + ", ".join(executable["missing_tests"])
        )
    if executable["lane_mismatches"]:
        failures.append(
            "executable provider-read tests are not in provider_read_oracle lane: "
            + ", ".join(executable["lane_mismatches"])
        )
    catalog_provider = manifest["catalog_provider_read"]
    if catalog_provider["missing_tests"]:
        failures.append(
            "catalog-provider tests missing from upstream corpus: "
            + ", ".join(catalog_provider["missing_tests"])
        )
    write_maintenance = manifest["executable_write_maintenance"]
    if write_maintenance["missing_tests"]:
        failures.append(
            "write-maintenance oracle tests missing from upstream corpus: "
            + ", ".join(write_maintenance["missing_tests"])
        )
    if write_maintenance["lane_mismatches"]:
        failures.append(
            "write-maintenance oracle tests are not in write_maintenance_oracle lane: "
            + ", ".join(write_maintenance["lane_mismatches"])
        )
    live_backend = manifest["executable_live_backend"]
    if live_backend["missing_tests"]:
        failures.append(
            "live-backend tests missing from upstream corpus: "
            + ", ".join(live_backend["missing_tests"])
        )
    if live_backend["lane_mismatches"]:
        failures.append(
            "live-backend tests are not in live_backend_oracle lane: "
            + ", ".join(live_backend["lane_mismatches"])
        )
    duckdb_file = manifest["duckdb_file_provider_read"]
    if duckdb_file["missing_tests"]:
        failures.append(
            "DuckDB-file provider-read tests missing from upstream corpus: "
            + ", ".join(duckdb_file["missing_tests"])
        )
    if duckdb_file["lane_mismatches"]:
        failures.append(
            "DuckDB-file provider-read tests are not in provider_read_oracle lane: "
            + ", ".join(duckdb_file["lane_mismatches"])
        )
    fail_closed = manifest["executable_fail_closed"]
    if fail_closed["missing_tests"]:
        failures.append(
            "fail-closed tests missing from upstream corpus: "
            + ", ".join(fail_closed["missing_tests"])
        )
    if fail_closed["lane_mismatches"]:
        failures.append(
            "fail-closed tests are not in unsupported_or_fail_closed lane: "
            + ", ".join(fail_closed["lane_mismatches"])
        )
    unsupported_surface = manifest["executable_unsupported_surface"]
    if unsupported_surface["missing_tests"]:
        failures.append(
            "unsupported-surface regression tests missing from upstream corpus: "
            + ", ".join(unsupported_surface["missing_tests"])
        )
    if unsupported_surface["lane_mismatches"]:
        failures.append(
            "unsupported-surface regression tests are not in unsupported_or_fail_closed lane: "
            + ", ".join(unsupported_surface["lane_mismatches"])
        )
    metadata_helper = manifest["executable_metadata_helper"]
    if metadata_helper["missing_tests"]:
        failures.append(
            "metadata-helper tests missing from upstream corpus: "
            + ", ".join(metadata_helper["missing_tests"])
        )
    if metadata_helper["lane_mismatches"]:
        failures.append(
            "metadata-helper tests are not in duckdb_extension_reference lane: "
            + ", ".join(metadata_helper["lane_mismatches"])
        )
    blockers = manifest["known_provider_read_blockers"]
    if blockers["missing_tests"]:
        failures.append(
            "known provider-read blocker tests missing from upstream corpus: "
            + ", ".join(blockers["missing_tests"])
        )
    if blockers["lane_mismatches"]:
        failures.append(
            "known provider-read blocker tests are not in provider_read_oracle lane: "
            + ", ".join(blockers["lane_mismatches"])
        )
    write_blockers = manifest["known_write_maintenance_blockers"]
    if write_blockers["missing_tests"]:
        failures.append(
            "known write-maintenance blocker tests missing from upstream corpus: "
            + ", ".join(write_blockers["missing_tests"])
        )
    if write_blockers["lane_mismatches"]:
        failures.append(
            "known write-maintenance blocker tests are not in write_maintenance_oracle lane: "
            + ", ".join(write_blockers["lane_mismatches"])
        )
    transaction_blockers = manifest["known_transaction_local_blockers"]
    if transaction_blockers["missing_tests"]:
        failures.append(
            "known transaction-local blocker tests missing from upstream corpus: "
            + ", ".join(transaction_blockers["missing_tests"])
        )
    if executable["query_blocks"] < args.min_executable_provider_read_blocks:
        failures.append(
            f"only {executable['query_blocks']} executable provider-read query blocks "
            f"listed; expected at least {args.min_executable_provider_read_blocks}"
        )
    if (
        args.exact_executable_provider_read_blocks is not None
        and executable["query_blocks"] != args.exact_executable_provider_read_blocks
    ):
        failures.append(
            f"{executable['query_blocks']} executable provider-read query blocks listed; "
            f"expected exactly {args.exact_executable_provider_read_blocks}"
        )
    if catalog_provider["query_blocks"] < args.min_catalog_provider_read_blocks:
        failures.append(
            f"only {catalog_provider['query_blocks']} catalog-provider query blocks "
            f"listed; expected at least {args.min_catalog_provider_read_blocks}"
        )
    if (
        args.exact_catalog_provider_read_blocks is not None
        and catalog_provider["query_blocks"] != args.exact_catalog_provider_read_blocks
    ):
        failures.append(
            f"{catalog_provider['query_blocks']} catalog-provider query blocks listed; "
            f"expected exactly {args.exact_catalog_provider_read_blocks}"
        )
    if write_maintenance["oracle_assertions"] < args.min_write_maintenance_oracle_assertions:
        failures.append(
            f"only {write_maintenance['oracle_assertions']} write-maintenance oracle assertions "
            f"listed; expected at least {args.min_write_maintenance_oracle_assertions}"
        )
    if (
        args.exact_write_maintenance_oracle_assertions is not None
        and write_maintenance["oracle_assertions"]
        != args.exact_write_maintenance_oracle_assertions
    ):
        failures.append(
            f"{write_maintenance['oracle_assertions']} write-maintenance oracle assertions listed; "
            f"expected exactly {args.exact_write_maintenance_oracle_assertions}"
        )
    live_backend = manifest["executable_live_backend"]
    if live_backend["assertions"] < args.min_live_backend_assertions:
        failures.append(
            f"only {live_backend['assertions']} live-backend assertions "
            f"listed; expected at least {args.min_live_backend_assertions}"
        )
    if (
        args.exact_live_backend_assertions is not None
        and live_backend["assertions"] != args.exact_live_backend_assertions
    ):
        failures.append(
            f"{live_backend['assertions']} live-backend assertions listed; "
            f"expected exactly {args.exact_live_backend_assertions}"
        )
    if duckdb_file["query_blocks"] < args.min_duckdb_file_provider_read_blocks:
        failures.append(
            f"only {duckdb_file['query_blocks']} DuckDB-file provider-read query blocks "
            f"listed; expected at least {args.min_duckdb_file_provider_read_blocks}"
        )
    if (
        args.exact_duckdb_file_provider_read_blocks is not None
        and duckdb_file["query_blocks"] != args.exact_duckdb_file_provider_read_blocks
    ):
        failures.append(
            f"{duckdb_file['query_blocks']} DuckDB-file provider-read query blocks listed; "
            f"expected exactly {args.exact_duckdb_file_provider_read_blocks}"
        )
    if fail_closed["assertions"] < args.min_fail_closed_assertions:
        failures.append(
            f"only {fail_closed['assertions']} fail-closed assertions listed; "
            f"expected at least {args.min_fail_closed_assertions}"
        )
    if (
        args.exact_fail_closed_assertions is not None
        and fail_closed["assertions"] != args.exact_fail_closed_assertions
    ):
        failures.append(
            f"{fail_closed['assertions']} fail-closed assertions listed; "
            f"expected exactly {args.exact_fail_closed_assertions}"
        )
    if unsupported_surface["assertions"] < args.min_unsupported_surface_assertions:
        failures.append(
            f"only {unsupported_surface['assertions']} unsupported-surface "
            f"assertions listed; expected at least "
            f"{args.min_unsupported_surface_assertions}"
        )
    if (
        args.exact_unsupported_surface_assertions is not None
        and unsupported_surface["assertions"]
        != args.exact_unsupported_surface_assertions
    ):
        failures.append(
            f"{unsupported_surface['assertions']} unsupported-surface "
            f"assertions listed; expected exactly "
            f"{args.exact_unsupported_surface_assertions}"
        )
    if metadata_helper["oracle_assertions"] < args.min_metadata_helper_oracle_assertions:
        failures.append(
            f"only {metadata_helper['oracle_assertions']} metadata-helper oracle "
            f"assertions listed; expected at least "
            f"{args.min_metadata_helper_oracle_assertions}"
        )
    if (
        args.exact_metadata_helper_oracle_assertions is not None
        and metadata_helper["oracle_assertions"]
        != args.exact_metadata_helper_oracle_assertions
    ):
        failures.append(
            f"{metadata_helper['oracle_assertions']} metadata-helper oracle "
            f"assertions listed; expected exactly "
            f"{args.exact_metadata_helper_oracle_assertions}"
        )

    if args.summary:
        print_summary(manifest)
    if args.gaps:
        print_gaps(
            manifest,
            args.gap_limit,
            set(args.gap_lane),
            set(args.gap_category),
            set(args.gap_kind),
        )

    if args.json:
        serialized = json.dumps(manifest, indent=2, sort_keys=True)
        if str(args.json) == "-":
            print(serialized)
        else:
            args.json.write_text(serialized + "\n", encoding="utf-8")

    if args.check and failures:
        for failure in failures:
            print(f"DuckLake upstream test manifest check failed: {failure}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

//! DuckLake 1.0 to 1.1 catalog migration.
//!
//! The migration is planned as data: a fixed list of read queries whose text
//! results determine the statements to run. A backend executes the queries and
//! then the statements inside one write transaction, so every backend shares
//! the same logic. It follows `DuckLakeMetadataManager::MigrateV10` in the
//! DuckDB ducklake extension.

use crate::catalog_ddl::{qualified_table, render_v1_1_upgrade_statements};
use crate::inlined_values::InlinedSystemColumns;
use crate::{Result, StorageError};

/// Rows of one migration query; every value is read as text.
pub(crate) type MigrationRows = Vec<Vec<Option<String>>>;

pub(crate) struct V1_1Migration {
    qualifier: Option<String>,
}

impl V1_1Migration {
    pub(crate) fn new(qualifier: Option<&str>) -> Self {
        Self {
            qualifier: qualifier.map(str::to_string),
        }
    }

    fn table(&self, name: &str) -> String {
        qualified_table(name, self.qualifier.as_deref())
    }

    /// Query for the catalog's current format version.
    pub(crate) fn version_query(&self) -> String {
        crate::inlined_values::catalog_version_sql(&self.table("ducklake_metadata"))
    }

    /// Whether the catalog read by [`Self::version_query`] is still at 1.0.
    pub(crate) fn needs_migration(&self, version: &MigrationRows) -> Result<bool> {
        let version = version
            .first()
            .and_then(|row| row.first())
            .and_then(Option::as_deref)
            .ok_or_else(|| {
                StorageError::Backend("DuckLake catalog metadata has no version".into())
            })?;
        Ok(ducklake_catalog::DuckLakeVersion::parse(version)?
            == ducklake_catalog::DuckLakeVersion::V1_0)
    }

    /// Read queries to run before [`Self::statements`]; results are passed
    /// back in the same order.
    pub(crate) fn queries(&self) -> Vec<String> {
        let inlined_tables = self.table("ducklake_inlined_data_tables");
        let table = self.table("ducklake_table");
        let schema_versions = self.table("ducklake_schema_versions");
        let column = self.table("ducklake_column");
        let file_stats = self.table("ducklake_file_column_stats");
        let prefixed = InlinedSystemColumns::PREFIXED;
        vec![
            format!(
                "SELECT idt.table_name, tbl.table_name \
                 FROM {inlined_tables} idt \
                 LEFT JOIN {table} tbl ON idt.table_id = tbl.table_id AND tbl.end_snapshot IS NULL"
            ),
            // Top-level user columns of each inlined table that collide with
            // the prefixed system column names.
            format!(
                "WITH inlined AS ( \
                   SELECT idt.table_id, idt.table_name, COALESCE(sv.begin_snapshot, ( \
                     SELECT MIN(t.begin_snapshot) FROM {table} t WHERE t.table_id = idt.table_id \
                   )) AS snapshot_id \
                   FROM {inlined_tables} idt \
                   LEFT JOIN {schema_versions} sv \
                     ON sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version \
                 ) \
                 SELECT inlined.table_name, col.column_name \
                 FROM inlined \
                 JOIN {column} col ON col.table_id = inlined.table_id AND col.parent_column IS NULL \
                 WHERE col.begin_snapshot <= inlined.snapshot_id \
                   AND (col.end_snapshot IS NULL OR col.end_snapshot > inlined.snapshot_id) \
                   AND LOWER(col.column_name) IN ('{}', '{}', '{}')",
                prefixed.row_id, prefixed.begin_snapshot, prefixed.end_snapshot
            ),
            format!(
                "SELECT CAST(stats.data_file_id AS VARCHAR), CAST(stats.column_id AS VARCHAR), \
                        stats.min_value, stats.max_value \
                 FROM {file_stats} AS stats \
                 WHERE (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL) \
                   AND {float_column} AND ({retyped} OR {added_file})",
                float_column = self.column_has_type("'float64'"),
                retyped = self.retyped_from_float(),
                added_file = self.added_file(),
            ),
            format!(
                "SELECT CAST(stats.data_file_id AS VARCHAR), CAST(stats.column_id AS VARCHAR), \
                        stats.min_value, stats.max_value, \
                        CAST((SELECT MIN(CASE col.column_type WHEN 'timestamp_s' THEN 0 \
                                         WHEN 'timestamp_ms' THEN 3 ELSE 6 END) \
                              FROM {column} AS col \
                              WHERE col.table_id = stats.table_id \
                                AND col.column_id = stats.column_id \
                                AND col.column_type IN ({TIMESTAMP_TYPES})) AS VARCHAR) \
                 FROM {file_stats} AS stats \
                 WHERE (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL) \
                   AND {timestamp_column} AND {added_file}",
                timestamp_column = self.column_has_type(TIMESTAMP_TYPES),
                added_file = self.added_file(),
            ),
        ]
    }

    /// Statements that migrate the catalog, given the results of
    /// [`Self::queries`]. Fails without side effects when an inlined data
    /// table has a user column colliding with a renamed system column.
    pub(crate) fn statements(&self, results: &[MigrationRows]) -> Result<Vec<String>> {
        let [inlined_tables, collisions, float_bounds, timestamp_bounds] = results else {
            return Err(StorageError::Backend(format!(
                "DuckLake 1.1 migration expected 4 query results, found {}",
                results.len()
            )));
        };
        let mut statements = Vec::new();

        if let Some(collision) = collisions.first() {
            let inlined_table = text(collision, 0)?;
            let column = text(collision, 1)?;
            let user_table = inlined_tables
                .iter()
                .find(|row| row.first().and_then(Option::as_deref) == Some(inlined_table))
                .and_then(|row| row.get(1).and_then(Option::as_deref))
                .unwrap_or(inlined_table);
            return Err(StorageError::Backend(format!(
                "Failed to rename inlined-data metadata columns while migrating to v1.1: table \
                 {user_table} has a column {column} colliding with the renamed metadata column. \
                 Rename the column and call ducklake_flush_inlined_data() before migrating"
            )));
        }
        let legacy = InlinedSystemColumns::LEGACY;
        let prefixed = InlinedSystemColumns::PREFIXED;
        for row in inlined_tables {
            let inlined_table = self.table(&crate::ducklake_quote_identifier(text(row, 0)?));
            for (old, new) in [
                (legacy.row_id, prefixed.row_id),
                (legacy.begin_snapshot, prefixed.begin_snapshot),
                (legacy.end_snapshot, prefixed.end_snapshot),
            ] {
                statements.push(format!(
                    "ALTER TABLE {inlined_table} RENAME COLUMN {old} TO {new}"
                ));
            }
        }

        statements.push(self.inlined_schema_versions_statement());
        statements.push(self.renamed_field_defaults_statement());

        let file_stats = self.table("ducklake_file_column_stats");
        for row in float_bounds {
            push_bound_clear(&mut statements, &file_stats, row, is_float_written_bound)?;
        }
        for row in timestamp_bounds {
            let digits: usize = text(row, 4)?.trim().parse().map_err(|_| {
                StorageError::Backend("DuckLake 1.1 migration read an invalid precision".into())
            })?;
            push_bound_clear(&mut statements, &file_stats, row, |bound| {
                fractional_digits(bound) > digits
            })?;
        }
        statements.push(format!(
            "UPDATE {file_stats} AS stats SET min_value = NULL, max_value = NULL \
             WHERE {} AND {} AND (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL)",
            self.column_has_type("'timestamptz'"),
            self.added_file()
        ));
        statements.push(format!(
            "UPDATE {} AS stats SET min_value = NULL, max_value = NULL \
             WHERE (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL) \
               AND (({float_column} AND ({retyped} OR {table_added})) \
                    OR (({timestamp_column} OR {timestamptz_column}) AND {table_added}))",
            self.table("ducklake_table_column_stats"),
            float_column = self.column_has_type("'float64'"),
            retyped = self.retyped_from_float(),
            table_added = self.table_has_added_file(),
            timestamp_column = self.column_has_type(TIMESTAMP_TYPES),
            timestamptz_column = self.column_has_type("'timestamptz'"),
        ));

        statements.extend(render_v1_1_upgrade_statements(self.qualifier.as_deref()));
        statements.push(format!(
            "UPDATE {} SET value = '1.1' WHERE key = 'version'",
            self.table("ducklake_metadata")
        ));
        Ok(statements)
    }

    fn column_has_type(&self, types: &str) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} AS col WHERE col.table_id = stats.table_id \
             AND col.column_id = stats.column_id AND col.column_type IN ({types}))",
            self.table("ducklake_column")
        )
    }

    fn retyped_from_float(&self) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} AS col WHERE col.table_id = stats.table_id \
             AND col.column_id = stats.column_id AND col.column_type <> 'float64')",
            self.table("ducklake_column")
        )
    }

    fn added_file(&self) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} AS added WHERE added.data_file_id = stats.data_file_id \
             AND added.mapping_id IS NOT NULL)",
            self.table("ducklake_data_file")
        )
    }

    fn table_has_added_file(&self) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} AS added WHERE added.table_id = stats.table_id \
             AND added.mapping_id IS NOT NULL)",
            self.table("ducklake_data_file")
        )
    }

    /// Adds the schema-version rows 1.0 writers did not record for tables
    /// with inlined data.
    fn inlined_schema_versions_statement(&self) -> String {
        let schema_versions = self.table("ducklake_schema_versions");
        format!(
            "INSERT INTO {schema_versions} (begin_snapshot, schema_version, table_id) \
             SELECT DISTINCT commits.snapshot_id, idt.schema_version, idt.table_id \
             FROM ( \
               SELECT snapshot_id, schema_version, \
                      LAG(snapshot_id) OVER (ORDER BY snapshot_id ASC) AS previous_snapshot_id, \
                      LAG(schema_version) OVER (ORDER BY snapshot_id ASC) AS previous_schema_version \
               FROM {snapshot} \
             ) commits \
             JOIN {inlined_tables} idt \
               ON idt.schema_version > commits.previous_schema_version \
              AND idt.schema_version <= commits.schema_version \
             WHERE commits.previous_snapshot_id = commits.snapshot_id - 1 \
               AND commits.previous_schema_version < commits.schema_version \
               AND NOT EXISTS ( \
                 SELECT 1 FROM {schema_versions} sv \
                 WHERE sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version \
               ) AND ( \
                 SELECT COUNT(*) FROM {schema_versions} sv \
                 WHERE sv.table_id = idt.table_id AND sv.begin_snapshot <= commits.snapshot_id \
               ) > 1",
            snapshot = self.table("ducklake_snapshot"),
            inlined_tables = self.table("ducklake_inlined_data_tables"),
        )
    }

    /// Restores struct-field defaults that 1.0 writers dropped on rename.
    fn renamed_field_defaults_statement(&self) -> String {
        let column = self.table("ducklake_column");
        format!(
            "UPDATE {column} AS renamed \
             SET initial_default = original.initial_default, \
                 default_value = original.default_value, \
                 default_value_type = original.default_value_type, \
                 default_value_dialect = original.default_value_dialect \
             FROM {column} AS original \
             WHERE renamed.parent_column IS NOT NULL AND renamed.initial_default IS NULL \
               AND original.table_id = renamed.table_id \
               AND original.column_id = renamed.column_id \
               AND original.initial_default IS NOT NULL \
               AND original.begin_snapshot < renamed.begin_snapshot \
               AND NOT EXISTS ( \
                 SELECT 1 FROM {column} later \
                 WHERE later.table_id = original.table_id \
                   AND later.column_id = original.column_id \
                   AND later.initial_default IS NOT NULL \
                   AND later.begin_snapshot > original.begin_snapshot \
                   AND later.begin_snapshot < renamed.begin_snapshot \
               )"
        )
    }
}

const TIMESTAMP_TYPES: &str = "'timestamp', 'timestamp_ms', 'timestamp_s'";

fn text(row: &[Option<String>], index: usize) -> Result<&str> {
    row.get(index).and_then(Option::as_deref).ok_or_else(|| {
        StorageError::Backend(format!(
            "DuckLake 1.1 migration query returned no value in column {index}"
        ))
    })
}

fn catalog_id(row: &[Option<String>], index: usize) -> Result<i64> {
    text(row, index)?.trim().parse().map_err(|_| {
        StorageError::Backend("DuckLake 1.1 migration read an invalid catalog id".into())
    })
}

/// Clears the bounds of one file-stats row (`data_file_id, column_id,
/// min_value, max_value, ..`) that `unreliable` flags.
fn push_bound_clear(
    statements: &mut Vec<String>,
    file_stats: &str,
    row: &[Option<String>],
    unreliable: impl Fn(&str) -> bool,
) -> Result<()> {
    let flagged = |index: usize| {
        row.get(index)
            .and_then(Option::as_deref)
            .is_some_and(&unreliable)
    };
    let assignments: Vec<&str> = [(2, "min_value = NULL"), (3, "max_value = NULL")]
        .into_iter()
        .filter(|(index, _)| flagged(*index))
        .map(|(_, assignment)| assignment)
        .collect();
    if !assignments.is_empty() {
        statements.push(format!(
            "UPDATE {file_stats} SET {} WHERE data_file_id = {} AND column_id = {}",
            assignments.join(", "),
            catalog_id(row, 0)?,
            catalog_id(row, 1)?
        ));
    }
    Ok(())
}

/// Whether a bound was written by a FLOAT file but reads differently as
/// DOUBLE: its text is the shortest form of a 32-bit float whose value is not
/// the 64-bit value of the same text.
fn is_float_written_bound(bound: &str) -> bool {
    let (Ok(narrow), Ok(wide)) = (bound.trim().parse::<f32>(), bound.trim().parse::<f64>()) else {
        return false;
    };
    if !narrow.is_finite() || f64::from(narrow) == wide {
        return false;
    }
    significant_digits(bound) == significant_digits(&format!("{narrow:e}"))
}

fn significant_digits(number: &str) -> String {
    let mantissa = number.trim().split(['e', 'E']).next().unwrap_or_default();
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    digits.trim_matches('0').to_string()
}

/// Number of digits in the first fractional-seconds group of a timestamp.
fn fractional_digits(bound: &str) -> usize {
    bound
        .split_once('.')
        .map(|(_, rest)| rest.chars().take_while(char::is_ascii_digit).count())
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "migration/tests.rs"]
mod tests;

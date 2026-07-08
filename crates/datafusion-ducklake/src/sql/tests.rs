use super::*;

#[test]
fn reset_ducklake_target_file_size_clears_session_override() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("ducklake.target_file_size", "10KB")
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .target_file_size_bytes()
            .unwrap(),
        Some(10 * 1024)
    );

    reset_ducklake_target_file_size(&ctx).unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .target_file_size_bytes()
            .unwrap(),
        None
    );
}

#[test]
fn ducklake_max_retry_count_defaults_and_resets_to_duckdb_default() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        DUCKLAKE_DEFAULT_MAX_RETRY_COUNT
    );

    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("ducklake.max_retry_count", "3")
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        3
    );

    reset_ducklake_max_retry_count(&ctx).unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        DUCKLAKE_DEFAULT_MAX_RETRY_COUNT
    );
}

#[test]
fn ducklake_default_data_inlining_row_limit_defaults_and_resets_to_duckdb_default() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .default_data_inlining_row_limit(),
        crate::config::DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT
    );

    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("ducklake.default_data_inlining_row_limit", "3")
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .default_data_inlining_row_limit(),
        3
    );

    reset_ducklake_default_data_inlining_row_limit(&ctx).unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .default_data_inlining_row_limit(),
        crate::config::DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT
    );
}

#[test]
fn ducklake_contain_paths_defaults_off_and_toggles() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    let contain_paths = |ctx: &SessionContext| {
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .contain_paths()
    };

    assert!(!contain_paths(&ctx));

    for value in ["true", "1", "yes", "on"] {
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .set("ducklake.contain_paths", value)
            .unwrap();
        assert!(
            contain_paths(&ctx),
            "value {value:?} should enable containment"
        );
    }

    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("ducklake.contain_paths", "off")
        .unwrap();
    assert!(!contain_paths(&ctx));

    assert!(
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .set("ducklake.contain_paths", "maybe")
            .is_err()
    );
}

#[test]
fn ducklake_max_retry_count_rejects_invalid_values() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    assert!(
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .set("ducklake.max_retry_count", "-1")
            .is_err()
    );
    assert!(
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .set("ducklake.max_retry_count", "1.5")
            .is_err()
    );
}

#[test]
fn ducklake_sql_wildcard_ilike_pattern_matching() {
    assert!(sql_ilike_pattern_matches("n%", "name"));
    assert!(sql_ilike_pattern_matches("N%", "name"));
    assert!(sql_ilike_pattern_matches("_d", "id"));
    assert!(sql_ilike_pattern_matches("i_", "ix"));
    assert!(sql_ilike_pattern_matches("i_", "i_"));
    assert!(sql_ilike_pattern_matches(r"i\_", r"i\_"));
    assert!(!sql_ilike_pattern_matches(r"a\_%", "a_value"));
    assert!(!sql_ilike_pattern_matches(r"i\_", "i_"));
    assert!(!sql_ilike_pattern_matches("n_", "name"));
    assert!(!sql_ilike_pattern_matches("name", "filename"));
}

#[test]
fn ducklake_nested_add_column_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_add_column_sql(
        "ALTER TABLE lake.main.evolved ADD COLUMN IF NOT EXISTS s.b INT DEFAULT 1",
    )
    .unwrap();

    assert_eq!(rewrite.column_path, vec!["s".to_string(), "b".to_string()]);
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved ADD COLUMN IF NOT EXISTS \"s.b\" INT DEFAULT 1"
    );
    assert!(
        rewrite_ducklake_nested_add_column_sql(
            "ALTER TABLE lake.main.evolved ADD COLUMN plain INT"
        )
        .is_none()
    );
}

#[test]
fn ducklake_nested_rename_column_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_rename_column_sql(
        "ALTER TABLE lake.main.evolved RENAME COLUMN s.a TO renamed",
    )
    .unwrap();

    assert_eq!(
        rewrite.old_column_path,
        vec!["s".to_string(), "a".to_string()]
    );
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved RENAME COLUMN \"s.a\" TO renamed"
    );

    let without_column = rewrite_ducklake_nested_rename_column_sql(
        "ALTER TABLE lake.main.evolved RENAME s.a TO renamed",
    )
    .unwrap();
    assert_eq!(
        without_column.sql,
        "ALTER TABLE lake.main.evolved RENAME COLUMN \"s.a\" TO renamed"
    );
    assert!(
        rewrite_ducklake_nested_rename_column_sql(
            "ALTER TABLE lake.main.evolved RENAME COLUMN plain TO renamed"
        )
        .is_none()
    );
}

#[test]
fn ducklake_nested_drop_column_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_drop_column_sql(
        "ALTER TABLE lake.main.evolved DROP COLUMN IF EXISTS s.a",
    )
    .unwrap();

    assert_eq!(rewrite.column_path, vec!["s".to_string(), "a".to_string()]);
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved DROP COLUMN IF EXISTS \"s.a\""
    );
    assert!(
        rewrite_ducklake_nested_drop_column_sql("ALTER TABLE lake.main.evolved DROP COLUMN plain")
            .is_none()
    );
}

#[test]
fn ducklake_nested_alter_column_type_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_alter_column_type_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN s.a SET DATA TYPE BIGINT",
    )
    .unwrap();

    assert_eq!(rewrite.column_path, vec!["s".to_string(), "a".to_string()]);
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" SET DATA TYPE BIGINT"
    );

    let without_column = rewrite_ducklake_nested_alter_column_type_sql(
        "ALTER TABLE lake.main.evolved ALTER s.a SET TYPE BIGINT",
    )
    .unwrap();
    assert_eq!(
        without_column.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" SET DATA TYPE BIGINT"
    );
    let list_element = rewrite_ducklake_nested_alter_column_type_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN items.element SET DATA TYPE STRUCT(i INT, j INT, k TINYINT)",
    )
    .unwrap();
    assert_eq!(
        list_element.column_path,
        vec!["items".to_string(), "element".to_string()]
    );
    assert_eq!(
        list_element.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"items.element\" SET DATA TYPE STRUCT(i INT, j INT, k TINYINT)"
    );

    let map_value = rewrite_ducklake_nested_alter_column_type_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN attrs.value SET DATA TYPE STRUCT(i INT, j INT, k TINYINT)",
    )
    .unwrap();
    assert_eq!(
        map_value.column_path,
        vec!["attrs".to_string(), "value".to_string()]
    );
    assert_eq!(
        map_value.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"attrs.value\" SET DATA TYPE STRUCT(i INT, j INT, k TINYINT)"
    );
    assert!(
        rewrite_ducklake_nested_alter_column_type_sql(
            "ALTER TABLE lake.main.evolved ALTER COLUMN plain SET DATA TYPE BIGINT"
        )
        .is_none()
    );
}

#[test]
fn ducklake_nested_alter_column_nullability_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_alter_column_nullability_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN s.a SET NOT NULL",
    )
    .unwrap();

    assert_eq!(rewrite.column_path, vec!["s".to_string(), "a".to_string()]);
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" SET NOT NULL"
    );

    let without_column = rewrite_ducklake_nested_alter_column_nullability_sql(
        "ALTER TABLE lake.main.evolved ALTER s.a DROP NOT NULL",
    )
    .unwrap();
    assert_eq!(
        without_column.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" DROP NOT NULL"
    );

    let list_element = rewrite_ducklake_nested_alter_column_nullability_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN items.element SET NOT NULL",
    )
    .unwrap();
    assert_eq!(
        list_element.column_path,
        vec!["items".to_string(), "element".to_string()]
    );

    let map_value = rewrite_ducklake_nested_alter_column_nullability_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN attrs.value DROP NOT NULL",
    )
    .unwrap();
    assert_eq!(
        map_value.column_path,
        vec!["attrs".to_string(), "value".to_string()]
    );

    assert!(
        rewrite_ducklake_nested_alter_column_nullability_sql(
            "ALTER TABLE lake.main.evolved ALTER COLUMN plain SET NOT NULL"
        )
        .is_none()
    );
}

#[test]
fn ducklake_nested_alter_column_default_rewrite_quotes_dotted_column_path() {
    let rewrite = rewrite_ducklake_nested_alter_column_default_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN s.a SET DEFAULT 7",
    )
    .unwrap();

    assert_eq!(rewrite.column_path, vec!["s".to_string(), "a".to_string()]);
    assert_eq!(
        rewrite.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" SET DEFAULT 7"
    );

    let without_column = rewrite_ducklake_nested_alter_column_default_sql(
        "ALTER TABLE lake.main.evolved ALTER s.a DROP DEFAULT",
    )
    .unwrap();
    assert_eq!(
        without_column.sql,
        "ALTER TABLE lake.main.evolved ALTER COLUMN \"s.a\" DROP DEFAULT"
    );

    let list_element = rewrite_ducklake_nested_alter_column_default_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN items.element SET DEFAULT {'i': 1}",
    )
    .unwrap();
    assert_eq!(
        list_element.column_path,
        vec!["items".to_string(), "element".to_string()]
    );

    let map_value = rewrite_ducklake_nested_alter_column_default_sql(
        "ALTER TABLE lake.main.evolved ALTER COLUMN attrs.value DROP DEFAULT",
    )
    .unwrap();
    assert_eq!(
        map_value.column_path,
        vec!["attrs".to_string(), "value".to_string()]
    );

    assert!(
        rewrite_ducklake_nested_alter_column_default_sql(
            "ALTER TABLE lake.main.evolved ALTER COLUMN plain SET DEFAULT 7"
        )
        .is_none()
    );
}

#[test]
fn ducklake_partition_specs_accept_nested_column_paths() {
    let specs = parse_partition_specs("(s.a, year(ts), bucket(8, s.b))").unwrap();

    assert_eq!(specs.len(), 3);
    assert_eq!(specs[0].column_path, vec!["s".to_string(), "a".to_string()]);
    assert_eq!(specs[0].transform, PartitionTransform::Identity);
    assert_eq!(specs[1].column_path, vec!["ts".to_string()]);
    assert_eq!(specs[1].transform, PartitionTransform::Year);
    assert_eq!(specs[2].column_path, vec!["s".to_string(), "b".to_string()]);
    assert_eq!(specs[2].transform, PartitionTransform::Bucket(8));
}

#[cfg(feature = "quack")]
#[test]
fn ducklake_attach_parses_quack_commit_mode_option() {
    let attach = parse_ducklake_attach_statement(
        "ATTACH 'ducklake:quack:quack:localhost' AS lake \
         (TOKEN 'asdf', QUACK_COMMIT_MODE 'server_required')",
    )
    .unwrap()
    .unwrap();

    assert_eq!(attach.catalog_name, "lake");
    assert_eq!(attach.options.token.as_deref(), Some("asdf"));
    assert_eq!(
        attach.options.quack_commit_mode.as_deref(),
        Some("server_required")
    );
    let (kind, location) = ducklake_attach_backend(&attach).unwrap();
    assert_eq!(kind, DuckLakeAttachBackendKind::Quack);
    assert_eq!(location, "quack:localhost");
}

#[test]
fn ducklake_attach_parses_or_replace() {
    let attach = parse_ducklake_attach_statement(
        "ATTACH OR REPLACE 'ducklake:sqlite:/tmp/lake.db' AS lake (DATA_PATH '/tmp/data')",
    )
    .unwrap()
    .unwrap();

    assert!(attach.or_replace);
    assert!(!attach.if_not_exists);
    assert_eq!(attach.catalog_name, "lake");
    assert_eq!(attach.options.data_path.as_deref(), Some("/tmp/data"));
}

#[test]
fn ducklake_map_type_rewrite_uses_angle_brackets_for_sqlparser() {
    let rewrite = rewrite_duckdb_map_type_syntax_sql(
        "ALTER TABLE evolved ALTER COLUMN attrs SET DATA TYPE MAP(VARCHAR, STRUCT(i INT, j INT, k TINYINT))",
    )
    .unwrap();
    assert_eq!(
        rewrite,
        "ALTER TABLE evolved ALTER COLUMN attrs SET DATA TYPE MAP<VARCHAR, STRUCT(i INT, j INT, k TINYINT)>"
    );

    let nested = rewrite_duckdb_map_type_syntax_sql(
        "ALTER TABLE evolved ALTER COLUMN attrs SET DATA TYPE MAP(VARCHAR, MAP(VARCHAR, INT))",
    )
    .unwrap();
    assert_eq!(
        nested,
        "ALTER TABLE evolved ALTER COLUMN attrs SET DATA TYPE MAP<VARCHAR, MAP<VARCHAR, INT>>"
    );

    let parsed = parse_raw_alter_column_type(
        "ALTER TABLE evolved ALTER COLUMN attrs SET DATA TYPE MAP(VARCHAR, STRUCT(i INT, j INT, k TINYINT))",
    )
    .unwrap()
    .unwrap();
    let tree = parsed.data_type;
    assert_eq!(tree.column_type, "map");
    assert_eq!(tree.children[0].column_name, "key");
    assert_eq!(tree.children[1].column_name, "value");
    assert_eq!(tree.children[1].children[2].column_name, "k");
    assert_eq!(tree.children[1].children[2].column_type, "int8");
}

#[tokio::test]
async fn ducklake_sql_accepts_duckdb_target_file_size_spelling() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    ducklake_sql(&ctx, "SET ducklake_target_file_size = '10KB'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .target_file_size_bytes()
            .unwrap(),
        Some(10 * 1024)
    );

    ducklake_sql(&ctx, "RESET ducklake_target_file_size")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .target_file_size_bytes()
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn ducklake_sql_resets_dotted_target_file_size_spelling() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    ctx.sql("SET ducklake.target_file_size = '10KB'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ducklake_sql(&ctx, "RESET ducklake.target_file_size")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .target_file_size_bytes()
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn ducklake_sql_rejects_invalid_duckdb_target_file_size() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    assert!(
        ducklake_sql(&ctx, "SET ducklake_target_file_size = 'not-a-size'")
            .await
            .is_err()
    );
    assert!(
        ducklake_sql(&ctx, "SET ducklake_target_file_size = '0'")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn ducklake_sql_accepts_duckdb_max_retry_count_spelling() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    ducklake_sql(&ctx, "SET ducklake_max_retry_count = 3")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        3
    );

    ducklake_sql(&ctx, "SET SESSION ducklake_max_retry_count = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        2
    );

    ducklake_sql(&ctx, "RESET ducklake_max_retry_count")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ctx.state_ref()
            .read()
            .config()
            .options()
            .extensions
            .get::<DuckLakeConfig>()
            .unwrap()
            .max_retry_count(),
        DUCKLAKE_DEFAULT_MAX_RETRY_COUNT
    );
}

#[tokio::test]
async fn ducklake_sql_rejects_invalid_duckdb_max_retry_count() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    assert!(
        ducklake_sql(&ctx, "SET ducklake_max_retry_count = -1")
            .await
            .is_err()
    );
    assert!(
        ducklake_sql(&ctx, "SET ducklake_max_retry_count = 1.5")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn ducklake_sql_delegates_regular_sql_to_datafusion() {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);

    let batches = ducklake_sql(&ctx, "SELECT 1 AS value")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
}

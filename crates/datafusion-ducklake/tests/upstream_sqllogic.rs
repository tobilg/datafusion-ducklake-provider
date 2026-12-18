#[path = "support/upstream_syntax.rs"]
mod upstream_syntax;

use upstream_syntax::normalize_upstream_sqllogictest_syntax;

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion_ducklake_provider::DuckLakeSessionContext;
use datafusion_ducklake_provider::datafusion::physical_plan::{common::collect, execute_stream};
use datafusion_ducklake_provider::datafusion::prelude::SessionConfig;
use datafusion_sqllogictest::{
    DFColumnType, DFOutput, DFSqlLogicTestError, convert_batches, convert_schema_to_types,
};
use sqllogictest::{AsyncDB, DBOutput, Runner};
use tempfile::TempDir;
use uuid::Uuid;

const DIRECT_REPLAY_SKIP_LABEL: &str = "datafusion-ducklake-provider-direct-skip";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckLakeSqllogicProfile {
    SqliteLocal,
    DuckDbFile,
    PostgresMinio,
    QuackLive,
}

impl DuckLakeSqllogicProfile {
    fn from_env() -> Result<Self, DFSqlLogicTestError> {
        let raw = env::var("DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE")
            .unwrap_or_else(|_| "sqlite-local".to_string());
        match raw.as_str() {
            "sqlite-local" | "sqlite" => Ok(Self::SqliteLocal),
            "duckdb-file" | "duckdb" => Ok(Self::DuckDbFile),
            "postgres-minio" | "postgres" => Ok(Self::PostgresMinio),
            "quack-live" | "quack" => Ok(Self::QuackLive),
            other => Err(DFSqlLogicTestError::Other(format!(
                "unknown DuckLake upstream sqllogictest profile {other:?}"
            ))),
        }
    }

    fn engine_name(self) -> &'static str {
        match self {
            Self::SqliteLocal => "datafusion-ducklake-provider-sqlite-local",
            Self::DuckDbFile => "datafusion-ducklake-provider-duckdb-file",
            Self::PostgresMinio => "datafusion-ducklake-provider-postgres-minio",
            Self::QuackLive => "datafusion-ducklake-provider-quack-live",
        }
    }

    fn default_vars(
        self,
        test_dir: &Path,
        uuid: &str,
    ) -> Result<BTreeMap<String, String>, DFSqlLogicTestError> {
        let test_dir = path_for_sql(test_dir);
        let mut vars = BTreeMap::new();
        vars.insert("DATA_PATH".to_string(), test_dir.clone());
        match self {
            Self::SqliteLocal => {
                ensure_feature("sqlite", cfg!(feature = "sqlite"))?;
                vars.insert(
                    "DUCKLAKE_CONNECTION".to_string(),
                    format!("sqlite:{test_dir}/{uuid}.sqlite"),
                );
            }
            Self::DuckDbFile => {
                ensure_feature("duckdb", cfg!(feature = "duckdb"))?;
                vars.insert(
                    "DUCKLAKE_CONNECTION".to_string(),
                    format!("duckdb:{test_dir}/{uuid}.ducklake"),
                );
            }
            Self::PostgresMinio => {
                ensure_feature("postgres", cfg!(feature = "postgres"))?;
                let connection = env::var("DUCKLAKE_UPSTREAM_POSTGRES_CONNECTION")
                    .or_else(|_| env::var("DUCKLAKE_POSTGRES_TEST_DSN"))
                    .map_err(|_| {
                        DFSqlLogicTestError::Other(
                            "postgres-minio profile requires DUCKLAKE_UPSTREAM_POSTGRES_CONNECTION or DUCKLAKE_POSTGRES_TEST_DSN".to_string(),
                        )
                    })?;
                vars.insert(
                    "DUCKLAKE_CONNECTION".to_string(),
                    prefixed_connection("postgres:", &connection),
                );
            }
            Self::QuackLive => {
                ensure_feature("quack", cfg!(feature = "quack"))?;
                let connection = env::var("DUCKLAKE_QUACK_TEST_URI")
                    .unwrap_or_else(|_| "quack:localhost".to_string());
                vars.insert("DUCKLAKE_CONNECTION".to_string(), connection);
            }
        }
        Ok(vars)
    }
}

fn ensure_feature(feature: &str, enabled: bool) -> Result<(), DFSqlLogicTestError> {
    if enabled {
        Ok(())
    } else {
        Err(DFSqlLogicTestError::Other(format!(
            "DuckLake upstream sqllogictest profile requires datafusion-ducklake-provider feature {feature:?}"
        )))
    }
}

fn prefixed_connection(prefix: &str, connection: &str) -> String {
    if connection.starts_with(prefix) {
        connection.to_string()
    } else {
        format!("{prefix}{connection}")
    }
}

struct DuckLakeSqllogicDb {
    ctx: DuckLakeSessionContext,
    profile: DuckLakeSqllogicProfile,
}

impl DuckLakeSqllogicDb {
    fn new(profile: DuckLakeSqllogicProfile) -> Self {
        Self {
            ctx: DuckLakeSessionContext::new_with_config(
                SessionConfig::new().with_information_schema(true),
            ),
            profile,
        }
    }
}

#[async_trait::async_trait]
impl AsyncDB for DuckLakeSqllogicDb {
    type Error = DFSqlLogicTestError;
    type ColumnType = DFColumnType;

    async fn run(&mut self, sql: &str) -> Result<DFOutput, Self::Error> {
        let dataframe = self.ctx.sql(sql).await?;
        let task_ctx = Arc::new(dataframe.task_ctx());
        let plan = dataframe.create_physical_plan().await?;
        let schema = plan.schema();
        let stream = execute_stream(plan, task_ctx)?;
        let types = convert_schema_to_types(stream.schema().fields());
        let batches = collect(stream).await?;
        let rows = convert_batches(schema.as_ref(), batches, false)?;

        if rows.is_empty() && types.is_empty() {
            return Ok(DBOutput::StatementComplete(0));
        }
        if is_statement_like_command(sql) {
            return Ok(DBOutput::StatementComplete(statement_count(&rows)));
        }
        Ok(DBOutput::Rows { types, rows })
    }

    fn engine_name(&self) -> &str {
        self.profile.engine_name()
    }

    async fn shutdown(&mut self) {}
}

fn is_statement_like_command(sql: &str) -> bool {
    let lower = sql.trim_start().to_ascii_lowercase();
    lower.starts_with("insert ")
        || lower.starts_with("update ")
        || lower.starts_with("delete ")
        || lower.starts_with("copy ")
}

fn starts_with_keyword_case_insensitive(value: &str, keyword: &str) -> bool {
    value
        .get(..keyword.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
}

fn identifier_continues_before(sql: &str, index: usize) -> bool {
    sql[..index]
        .chars()
        .next_back()
        .is_some_and(is_unquoted_identifier_char)
}

fn parse_unquoted_identifier_end(sql: &str, start: usize) -> usize {
    let mut end = start;
    for ch in sql[start..].chars() {
        if !is_unquoted_identifier_char(ch) {
            break;
        }
        end += ch.len_utf8();
    }
    end
}

fn parse_sql_identifier_token_end(sql: &str, start: usize) -> usize {
    if sql[start..].starts_with('"') {
        parse_quoted_identifier_end(sql, start)
    } else {
        parse_unquoted_identifier_end(sql, start)
    }
}

fn parse_quoted_identifier_end(sql: &str, start: usize) -> usize {
    let mut index = start + 1;
    while index < sql.len() {
        let Some(ch) = sql[index..].chars().next() else {
            break;
        };
        index += ch.len_utf8();
        if ch == '"' {
            if sql[index..].starts_with('"') {
                index += 1;
            } else {
                return index;
            }
        }
    }
    start
}

fn is_unquoted_identifier_char(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphanumeric()
}

fn is_ducklake_catalog_function(identifier: &str) -> bool {
    matches!(
        identifier.to_ascii_lowercase().as_str(),
        "add_data_files"
            | "commit"
            | "current_snapshot"
            | "flush_inlined_data"
            | "last_committed_snapshot"
            | "list_files"
            | "options"
            | "set_commit_message"
            | "set_option"
            | "snapshots"
            | "settings"
            | "table_changes"
            | "table_deletions"
            | "table_info"
            | "table_insertions"
    )
}

fn statement_count(rows: &[Vec<String>]) -> u64 {
    if rows.len() == 1
        && rows[0].len() == 1
        && let Ok(count) = rows[0][0].parse::<u64>()
    {
        count
    } else {
        0
    }
}

fn run_upstream_file_path(path: &str) -> PathBuf {
    let path = PathBuf::from(path);
    if path.is_absolute() {
        path
    } else if let Ok(root) = env::var("DUCKLAKE_UPSTREAM_TEST_ROOT") {
        PathBuf::from(root).join("sql").join(path)
    } else {
        workspace_root()
            .join("external-projects/ducklake/test/sql")
            .join(path)
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("datafusion-ducklake-provider crate lives under crates/datafusion-ducklake")
        .to_path_buf()
}

async fn run_sqllogic_script(
    profile: DuckLakeSqllogicProfile,
    name: &str,
    raw_script: &str,
) -> Result<SqllogicReplayStats, Box<dyn Error + Send + Sync>> {
    let tempdir = TempDir::new().expect("create upstream sqllogictest tempdir");
    let uuid = Uuid::new_v4().to_string();
    let script = preprocess_duckdb_sqllogic(raw_script, profile, tempdir.path(), &uuid)?;
    let stats = collect_replay_stats(&script);
    let mut runner = Runner::new(move || async move { Ok(DuckLakeSqllogicDb::new(profile)) });
    runner.add_label("datafusion-ducklake-provider");
    runner.add_label(DIRECT_REPLAY_SKIP_LABEL);
    runner.add_label(profile.engine_name());
    runner.run_script_with_name_async(&script, name).await?;
    Ok(stats)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SqllogicReplayStats {
    files: usize,
    total_blocks: usize,
    executed_blocks: usize,
    skipped_blocks: usize,
    zero_executed_files: usize,
    skipped_by_reason: BTreeMap<String, usize>,
}

impl SqllogicReplayStats {
    fn for_file(mut self) -> Self {
        self.files = 1;
        if self.total_blocks > 0 && self.executed_blocks == 0 {
            self.zero_executed_files = 1;
        }
        self
    }

    fn merge(&mut self, other: Self) {
        self.files += other.files;
        self.total_blocks += other.total_blocks;
        self.executed_blocks += other.executed_blocks;
        self.skipped_blocks += other.skipped_blocks;
        self.zero_executed_files += other.zero_executed_files;
        for (reason, count) in other.skipped_by_reason {
            *self.skipped_by_reason.entry(reason).or_default() += count;
        }
    }
}

fn collect_replay_stats(script: &str) -> SqllogicReplayStats {
    let mut stats = SqllogicReplayStats::default();
    for line in script.lines() {
        let trimmed = line.trim_start();
        if SqllogicBlockKind::from_header(trimmed).is_some() {
            stats.total_blocks += 1;
        }
        let Some(reason) = trimmed
            .strip_prefix("# datafusion-ducklake-provider direct-skip: ")
            .and_then(|rest| rest.split_once(" at upstream line "))
            .map(|(reason, _)| reason)
        else {
            continue;
        };
        stats.skipped_blocks += 1;
        *stats
            .skipped_by_reason
            .entry(reason.to_string())
            .or_default() += 1;
    }
    stats.executed_blocks = stats.total_blocks.saturating_sub(stats.skipped_blocks);
    stats.for_file()
}

fn preprocess_duckdb_sqllogic(
    raw_script: &str,
    profile: DuckLakeSqllogicProfile,
    test_dir: &Path,
    uuid: &str,
) -> Result<String, DFSqlLogicTestError> {
    let mut vars = profile.default_vars(test_dir, uuid)?;
    let mut body = Vec::new();
    let mut dependency_tainted = false;
    for line in raw_script.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("require ") {
            continue;
        }
        if trimmed.starts_with("require-env ") {
            dependency_tainted = true;
            continue;
        }
        let lower_trimmed = trimmed.to_ascii_lowercase();
        if lower_trimmed.starts_with("unzip ") || lower_trimmed.starts_with("load ") {
            dependency_tainted = true;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("test-env ") {
            let (key, value) = parse_test_env(rest)?;
            let value = expand_duckdb_template(value, test_dir, uuid);
            vars.entry(key.to_string()).or_insert(value);
            continue;
        }
        body.push(line.to_string());
    }

    let mut script = body.join("\n");
    script = expand_duckdb_template(&script, test_dir, uuid);
    for (key, value) in &vars {
        script = script.replace(&format!("${{{key}}}"), value);
        script = script.replace(&format!("${key}"), value);
        script = script.replace(&format!("{{{key}}}"), value);
    }
    script = filter_direct_replay_blocks(&script, profile, dependency_tainted);
    Ok(script)
}

fn filter_direct_replay_blocks(
    script: &str,
    profile: DuckLakeSqllogicProfile,
    initial_dependency_tainted: bool,
) -> String {
    let lines: Vec<&str> = script.lines().collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut index = 0;
    let mut dependency_tainted = initial_dependency_tainted;
    let mut attached_catalogs = BTreeSet::from(["ducklake".to_string()]);
    let mut unsupported_control_depth = 0usize;

    while index < lines.len() {
        let line = lines[index];
        let trimmed = line.trim_start();
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("loop ")
            || lower.starts_with("foreach ")
            || lower.starts_with("concurrentloop ")
        {
            unsupported_control_depth += 1;
            out.push(format!(
                "# datafusion-ducklake-provider direct-skip: skip_duckdb_only unsupported DuckDB sqllogictest control at line {}: {}",
                index + 1,
                trimmed
            ));
            index += 1;
            continue;
        }
        if lower == "endloop" || lower == "endconcurrentloop" {
            unsupported_control_depth = unsupported_control_depth.saturating_sub(1);
            out.push(format!(
                "# datafusion-ducklake-provider direct-skip: skip_duckdb_only end unsupported DuckDB sqllogictest control at line {}",
                index + 1
            ));
            index += 1;
            continue;
        }
        let starts_record = index == 0 || {
            let previous = lines[index - 1].trim();
            previous.is_empty() || previous.starts_with('#')
        };
        if lower.starts_with("mode ") || (starts_record && lower.starts_with("set ")) {
            out.push(format!(
                "# datafusion-ducklake-provider direct-skip: skip_duckdb_only unsupported DuckDB sqllogictest mode at line {}: {}",
                index + 1,
                trimmed
            ));
            index += 1;
            continue;
        }

        let Some(kind) = SqllogicBlockKind::from_header(trimmed) else {
            out.push(line.to_string());
            index += 1;
            continue;
        };

        let start_line = index + 1;
        let mut block = Vec::new();
        block.push(line.to_string());
        index += 1;
        while index < lines.len() {
            let block_line = lines[index];
            block.push(block_line.to_string());
            index += 1;
            if block_line.trim().is_empty() {
                break;
            }
        }

        let header = normalize_sqllogictest_header(&block[0]);
        let sql = sqllogictest_block_sql(&block);
        let normalized_header = header.normalized;
        let connection_records = header.connection_records;
        let header_skip_reason = header.skip_reason;
        let mut decision = if unsupported_control_depth > 0 {
            skip_decision(
                "skip_duckdb_only inside unsupported DuckDB sqllogictest control",
                setup_block_taints(kind, &normalize_sql_for_classification(&sql)),
            )
        } else {
            classify_direct_replay_block(
                kind,
                &normalized_header,
                &sql,
                dependency_tainted,
                profile,
                &attached_catalogs,
            )
        };
        if let Some(reason) = header_skip_reason
            && decision.skip_reason.is_none()
        {
            decision = skip_decision(
                reason,
                setup_block_taints(kind, &normalize_sql_for_classification(&sql)),
            );
        }
        let omit_statement_result_delimiter =
            header_skip_reason.is_some() && normalized_header.starts_with("statement ok");
        if let Some(reason) = decision.skip_reason {
            out.push(format!(
                "# datafusion-ducklake-provider direct-skip: {reason} at upstream line {start_line}"
            ));
            out.push(format!("skipif {DIRECT_REPLAY_SKIP_LABEL}"));
            out.extend(connection_records);
            out.push(normalized_header);
        } else {
            out.extend(connection_records);
            out.push(normalized_header);
        }
        for body_line in block.into_iter().skip(1) {
            if omit_statement_result_delimiter && body_line.trim() == "----" {
                continue;
            }
            out.push(body_line);
        }
        if decision.taints_dependencies {
            dependency_tainted = true;
        }
        if decision.skip_reason.is_none() {
            let normalized_sql = normalize_sql_for_classification(&sql);
            if let Some(catalog) = parse_attach_catalog_name_from_normalized(&normalized_sql) {
                attached_catalogs.insert(catalog.to_string());
            }
            if let Some(catalog) = parse_detach_catalog_name_from_normalized(&normalized_sql) {
                attached_catalogs.remove(catalog);
            }
        }
    }

    out.join("\n")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqllogicBlockKind {
    Statement,
    Query,
}

impl SqllogicBlockKind {
    fn from_header(header: &str) -> Option<Self> {
        if header.starts_with("statement ") {
            Some(Self::Statement)
        } else if header.starts_with("query ") {
            Some(Self::Query)
        } else {
            None
        }
    }
}

#[derive(Debug)]
struct NormalizedHeader {
    connection_records: Vec<String>,
    normalized: String,
    skip_reason: Option<&'static str>,
}

fn normalize_sqllogictest_header(header: &str) -> NormalizedHeader {
    let trimmed = header.trim();
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() >= 2
        && tokens[0].eq_ignore_ascii_case("statement")
        && tokens[1].eq_ignore_ascii_case("maybe")
    {
        return NormalizedHeader {
            connection_records: Vec::new(),
            normalized: "statement ok".to_string(),
            skip_reason: Some("skip_duckdb_only DuckDB nondeterministic statement-maybe block"),
        };
    }
    if tokens.len() >= 3
        && tokens[0].eq_ignore_ascii_case("statement")
        && matches!(
            tokens[1].to_ascii_lowercase().as_str(),
            "ok" | "error" | "count"
        )
        && looks_like_duckdb_inline_connection(tokens[2])
    {
        let mut normalized_tokens = vec![tokens[0], tokens[1]];
        normalized_tokens.extend(tokens.iter().skip(3).copied());
        return NormalizedHeader {
            connection_records: vec![format!("connection {}", tokens[2])],
            normalized: normalized_tokens.join(" "),
            skip_reason: None,
        };
    }

    NormalizedHeader {
        connection_records: Vec::new(),
        normalized: header.to_string(),
        skip_reason: None,
    }
}

fn looks_like_duckdb_inline_connection(token: &str) -> bool {
    token
        .strip_prefix("con")
        .is_some_and(|suffix| !suffix.is_empty() && suffix.chars().all(|ch| ch.is_ascii_digit()))
}

fn sqllogictest_block_sql(block: &[String]) -> String {
    let mut sql = Vec::new();
    for line in block.iter().skip(1) {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed == "----" {
            break;
        }
        sql.push(line.as_str());
    }
    sql.join("\n")
}

#[derive(Debug, Clone, Copy)]
struct DirectReplayDecision {
    skip_reason: Option<&'static str>,
    taints_dependencies: bool,
}

fn classify_direct_replay_block(
    kind: SqllogicBlockKind,
    header: &str,
    sql: &str,
    dependency_tainted: bool,
    profile: DuckLakeSqllogicProfile,
    attached_catalogs: &BTreeSet<String>,
) -> DirectReplayDecision {
    if dependency_tainted {
        return skip_decision(
            "skip_known_gap dependency-tainted by an earlier skipped setup block",
            false,
        );
    }
    let normalized = normalize_sql_for_classification(sql);
    if normalized.is_empty() {
        return skip_decision("skip_known_gap empty sqllogictest block", false);
    }
    if expects_error(header) {
        return skip_decision("skip_known_gap upstream expected-error block", false);
    }
    if matches!(
        profile,
        DuckLakeSqllogicProfile::PostgresMinio | DuckLakeSqllogicProfile::QuackLive
    ) && normalized.contains("attach 'ducklake:/")
    {
        return skip_decision(
            "skip_live_service local-path attach is not a remote catalog direct replay",
            true,
        );
    }
    if matches!(
        profile,
        DuckLakeSqllogicProfile::PostgresMinio | DuckLakeSqllogicProfile::QuackLive
    ) && normalized.starts_with("attach 'ducklake:")
        && normalized.contains("''quoted'' \"db\".db'")
    {
        return skip_decision(
            "skip_live_service quoted file-path DuckLake ATTACH is not a remote catalog direct replay",
            true,
        );
    }
    if is_profile_incompatible_ducklake_attach(profile, &normalized) {
        return skip_decision(
            "skip_profile_specific explicit DuckLake ATTACH targets another backend",
            true,
        );
    }
    if profile == DuckLakeSqllogicProfile::QuackLive
        && normalized.starts_with("attach 'ducklake:quack")
        && !normalized.contains("token")
    {
        return skip_decision(
            "skip_live_service Quack ATTACH without TOKEN is not direct replayed",
            true,
        );
    }
    if let Some(reason) = unsupported_sql_reason(&normalized, attached_catalogs) {
        return skip_decision(reason, setup_block_taints(kind, &normalized));
    }
    DirectReplayDecision {
        skip_reason: None,
        taints_dependencies: false,
    }
}

fn skip_decision(reason: &'static str, taints_dependencies: bool) -> DirectReplayDecision {
    DirectReplayDecision {
        skip_reason: Some(reason),
        taints_dependencies,
    }
}

fn normalize_sql_for_classification(sql: &str) -> String {
    sql.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim()
        .trim_end_matches(';')
        .to_ascii_lowercase()
}

fn expects_error(header: &str) -> bool {
    let lower = header.to_ascii_lowercase();
    lower.starts_with("statement error") || lower.starts_with("query error")
}

fn unsupported_sql_reason(sql: &str, attached_catalogs: &BTreeSet<String>) -> Option<&'static str> {
    let first = sql.split_whitespace().next().unwrap_or_default();
    match first {
        "begin" | "commit" | "rollback" | "start" => {
            return Some("skip_transaction_local DuckDB transaction/session-local block");
        }
        "checkpoint" | "pragma" | "prepare" | "execute" | "load" | "install" | "describe"
        | "reset" => return Some("skip_duckdb_only DuckDB session/catalog control block"),
        "explain" => return Some("skip_duckdb_only DuckDB EXPLAIN output block"),
        "from" => return Some("skip_duckdb_only DuckDB FROM-first query syntax"),
        "merge" => return Some("skip_known_gap DuckDB MERGE syntax is not direct replayed"),
        "copy" => return Some("skip_duckdb_only DuckDB COPY fixture setup"),
        "set" => return Some("skip_duckdb_only DuckDB session setting block"),
        "show" => return Some("skip_duckdb_only DuckDB SHOW metadata block"),
        "use" => return Some("skip_duckdb_only DuckDB USE current-catalog block"),
        "comment" => return Some("skip_duckdb_only DuckDB COMMENT metadata SQL block"),
        _ => {}
    }

    if contains_default_schema_shorthand(sql, attached_catalogs) {
        return Some("skip_duckdb_only DuckDB DuckLake default-schema shorthand block");
    }
    if is_default_backend_ducklake_attach(sql) {
        return Some(
            "skip_known_gap DuckLake default-backend ATTACH shorthand is not direct replayed",
        );
    }
    if is_ducklake_attach_without_data_path(sql) {
        return Some("skip_known_gap DuckLake ATTACH without DATA_PATH is not direct replayed");
    }
    if sql.contains("catalog_type") && sql.contains("settings(") {
        return Some(
            "skip_profile_specific DuckLake settings catalog_type assertion differs by backend profile",
        );
    }
    if sql.starts_with("create schema ") || sql.starts_with("drop schema ") {
        return Some("skip_known_gap DuckLake schema DDL is not direct replayed");
    }
    if sql.starts_with("create table") && sql.contains(" default ") {
        return Some("skip_known_gap DuckLake CREATE TABLE column DEFAULT is not implemented");
    }
    if sql.starts_with("insert ") && sql.contains(" default") {
        return Some("skip_known_gap SQL INSERT DEFAULT values are not direct replayed");
    }
    if is_bare_ducklake_catalog_function_shorthand(sql) {
        return Some("skip_duckdb_only DuckDB USE-scoped DuckLake function shorthand block");
    }
    if sql.starts_with("attach '") && !sql.starts_with("attach 'ducklake:") {
        return Some("skip_duckdb_only non-DuckLake DuckDB ATTACH setup block");
    }
    if sql.starts_with("detach ducklake_metadata") {
        return Some("skip_duckdb_only DuckDB-visible backing metadata catalog detach block");
    }

    for (needle, reason) in [
        (
            "alter table",
            "skip_known_gap DuckDB/DuckLake ALTER TABLE form is covered by oracle adapters",
        ),
        (
            "alter view",
            "skip_known_gap DuckDB/DuckLake ALTER VIEW form is covered by oracle adapters",
        ),
        (
            "create secret",
            "skip_secret_or_extension_surface DuckDB secret manager block",
        ),
        (
            " encrypted",
            "skip_secret_or_extension_surface DuckLake encryption is not direct replayed",
        ),
        (
            "create macro",
            "skip_duckdb_only DuckDB macro catalog block",
        ),
        ("drop macro", "skip_duckdb_only DuckDB macro catalog block"),
        (
            " as from ",
            "skip_duckdb_only DuckDB CTAS FROM-first syntax block",
        ),
        (
            "range(",
            "skip_duckdb_only DuckDB range table-function setup block",
        ),
        (
            "duckdb_",
            "skip_duckdb_only DuckDB system metadata function block",
        ),
        (
            "enable_logging(",
            "skip_duckdb_only DuckDB test logging instrumentation block",
        ),
        (
            "dbgen(",
            "skip_duckdb_only DuckDB dbgen fixture setup block",
        ),
        (
            "test_all_types(",
            "skip_duckdb_only DuckDB all-types fixture table-function block",
        ),
        (
            " exclude ",
            "skip_duckdb_only DuckDB SELECT EXCLUDE projection syntax block",
        ),
        (
            "__ducklake_metadata_",
            "skip_duckdb_only DuckDB hidden metadata catalog block",
        ),
        (
            "ducklake_meta.",
            "skip_duckdb_only DuckDB hidden metadata catalog block",
        ),
        (
            ".ducklake_",
            "skip_duckdb_only DuckDB-visible DuckLake metadata table block",
        ),
        (
            "merge_adjacent_files(",
            "skip_duckdb_only DuckDB DuckLake maintenance table-function block",
        ),
        (
            "rewrite_data_files(",
            "skip_duckdb_only DuckDB DuckLake maintenance table-function block",
        ),
        (
            "expire_snapshots(",
            "skip_duckdb_only DuckDB DuckLake maintenance table-function block",
        ),
        (
            "cleanup_old_files(",
            "skip_duckdb_only DuckDB DuckLake maintenance table-function block",
        ),
        (
            "remove_orphan",
            "skip_duckdb_only DuckDB DuckLake maintenance table-function block",
        ),
        (
            "snapshots()",
            "skip_known_gap exact DuckDB snapshot audit metadata is covered by metadata oracle adapters",
        ),
        ("[]", "skip_duckdb_only DuckDB nested type shorthand block"),
        (
            "uinteger",
            "skip_duckdb_only DuckDB unsigned integer type syntax block",
        ),
        (
            "ubigint",
            "skip_duckdb_only DuckDB unsigned integer type syntax block",
        ),
        (
            "utinyint",
            "skip_duckdb_only DuckDB unsigned integer type syntax block",
        ),
        (
            "usmallint",
            "skip_duckdb_only DuckDB unsigned integer type syntax block",
        ),
        (
            " uuid",
            "skip_known_gap DuckDB UUID type/function is not direct replayed",
        ),
        (
            "struct(",
            "skip_duckdb_only DuckDB struct type syntax block",
        ),
        ("variant", "skip_duckdb_only DuckDB VARIANT type block"),
        (
            "geometry",
            "skip_duckdb_only DuckDB spatial GEOMETRY type block",
        ),
        (
            "(key ",
            "skip_duckdb_only DuckDB permits unquoted KEY column-name DDL",
        ),
        (
            "pragma_",
            "skip_duckdb_only DuckDB pragma metadata function block",
        ),
        (
            "read_parquet(",
            "skip_duckdb_only DuckDB file-scan helper block",
        ),
        (
            " from '",
            "skip_duckdb_only DuckDB file-literal scan shorthand block",
        ),
        (
            "parquet_schema(",
            "skip_duckdb_only DuckDB Parquet metadata helper block",
        ),
        ("glob(", "skip_duckdb_only DuckDB filesystem helper block"),
        (
            "stats(",
            "skip_duckdb_only DuckDB stats display helper block",
        ),
        (
            "rowid",
            "skip_duckdb_only DuckDB rowid virtual-column block",
        ),
        (
            " set partitioned by",
            "skip_known_gap DuckLake partitioning DDL requires provider-specific setup",
        ),
        (
            " reset partitioned",
            "skip_known_gap DuckLake partitioning DDL requires provider-specific setup",
        ),
    ] {
        if sql.contains(needle) {
            return Some(reason);
        }
    }
    None
}

fn is_profile_incompatible_ducklake_attach(
    profile: DuckLakeSqllogicProfile,
    normalized_sql: &str,
) -> bool {
    let Some(rest) = normalized_sql.strip_prefix("attach") else {
        return false;
    };
    let rest = rest.trim_start();
    let rest = rest
        .strip_prefix("or replace")
        .or_else(|| rest.strip_prefix("if not exists"))
        .unwrap_or(rest)
        .trim_start();
    let Some(location) = rest.strip_prefix("'ducklake:") else {
        return false;
    };
    let attached_backend = ["sqlite:", "duckdb:", "postgres:", "quack:"]
        .into_iter()
        .find(|prefix| location.starts_with(prefix));
    let Some(attached_backend) = attached_backend else {
        return false;
    };
    let expected_backend = match profile {
        DuckLakeSqllogicProfile::SqliteLocal => "sqlite:",
        DuckLakeSqllogicProfile::DuckDbFile => "duckdb:",
        DuckLakeSqllogicProfile::PostgresMinio => "postgres:",
        DuckLakeSqllogicProfile::QuackLive => "quack:",
    };
    attached_backend != expected_backend
}

fn is_bare_ducklake_catalog_function_shorthand(sql: &str) -> bool {
    [
        " from add_data_files(",
        " from current_snapshot(",
        " from flush_inlined_data(",
        " from last_committed_snapshot(",
        " from list_files(",
        " from options(",
        " from settings(",
        " from snapshots(",
        " from table_changes(",
        " from table_deletions(",
        " from table_info(",
        " from table_insertions(",
        "call add_data_files(",
        "call commit(",
        "call flush_inlined_data(",
        "call set_commit_message(",
        "call set_option(",
    ]
    .iter()
    .any(|needle| sql.contains(needle) || sql.starts_with(needle.trim_start()))
}

fn is_default_backend_ducklake_attach(sql: &str) -> bool {
    let Some(rest) = sql.strip_prefix("attach") else {
        return false;
    };
    let rest = rest.trim_start();
    let rest = rest
        .strip_prefix("or replace")
        .or_else(|| rest.strip_prefix("if not exists"))
        .unwrap_or(rest)
        .trim_start();
    let Some(location) = rest.strip_prefix("'ducklake:") else {
        return false;
    };
    !["sqlite:", "duckdb:", "postgres:", "quack:"]
        .iter()
        .any(|prefix| location.starts_with(prefix))
}

fn is_ducklake_attach_without_data_path(sql: &str) -> bool {
    sql.starts_with("attach ")
        && sql.contains("'ducklake:")
        && !sql.contains("data_path")
        && !sql.contains("snapshot_version")
        && !sql.contains("snapshot_time")
}

fn contains_default_schema_shorthand(sql: &str, attached_catalogs: &BTreeSet<String>) -> bool {
    for catalog in attached_catalogs {
        if contains_default_schema_shorthand_for_catalog(sql, catalog) {
            return true;
        }
    }
    false
}

fn contains_default_schema_shorthand_for_catalog(sql: &str, catalog: &str) -> bool {
    let mut index = 0;
    let mut in_single_quote = false;
    while index < sql.len() {
        let rest = &sql[index..];
        let Some(ch) = rest.chars().next() else {
            break;
        };
        if ch == '\'' {
            index += ch.len_utf8();
            if in_single_quote && sql[index..].starts_with('\'') {
                index += 1;
            } else {
                in_single_quote = !in_single_quote;
            }
            continue;
        }
        if in_single_quote {
            index += ch.len_utf8();
            continue;
        }
        if starts_with_keyword_case_insensitive(rest, catalog)
            && rest[catalog.len()..].starts_with('.')
            && !identifier_continues_before(sql, index)
        {
            let ident_start = index + catalog.len() + 1;
            let ident_end = parse_sql_identifier_token_end(sql, ident_start);
            if ident_end > ident_start {
                let identifier = &sql[ident_start..ident_end];
                let next = sql[ident_end..].trim_start();
                if !(next.starts_with('.')
                    || is_catalog_schema_context(sql, index)
                    || (next.starts_with('(')
                        && is_ducklake_catalog_function(identifier.trim_matches('"'))))
                {
                    return true;
                }
            }
        }
        index += ch.len_utf8();
    }
    false
}

fn is_catalog_schema_context(sql: &str, index: usize) -> bool {
    let prefix = sql[..index]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    prefix.ends_with("create schema")
        || prefix.ends_with("create schema if not exists")
        || prefix.ends_with("drop schema")
        || prefix.ends_with("drop schema if exists")
}

fn parse_attach_catalog_name_from_normalized(sql: &str) -> Option<&str> {
    let rest = sql.strip_prefix("attach")?.trim_start();
    let as_index = rest.find(" as ")?;
    parse_leading_unquoted_identifier(rest[as_index + " as ".len()..].trim_start())
}

fn parse_detach_catalog_name_from_normalized(sql: &str) -> Option<&str> {
    let rest = sql.strip_prefix("detach")?.trim_start();
    parse_leading_unquoted_identifier(rest)
}

fn parse_leading_unquoted_identifier(value: &str) -> Option<&str> {
    let end = parse_unquoted_identifier_end(value, 0);
    if end > 0 { Some(&value[..end]) } else { None }
}

fn setup_block_taints(kind: SqllogicBlockKind, sql: &str) -> bool {
    if sql.starts_with("call enable_logging(") {
        return false;
    }
    if kind == SqllogicBlockKind::Query {
        return [
            "merge_adjacent_files(",
            "rewrite_data_files(",
            "expire_snapshots(",
            "cleanup_old_files(",
            "remove_orphan",
        ]
        .iter()
        .any(|needle| sql.contains(needle));
    }
    matches!(
        sql.split_whitespace().next().unwrap_or_default(),
        "alter"
            | "attach"
            | "begin"
            | "call"
            | "commit"
            | "copy"
            | "create"
            | "delete"
            | "detach"
            | "drop"
            | "insert"
            | "merge"
            | "rollback"
            | "set"
            | "start"
            | "truncate"
            | "update"
            | "use"
    )
}

fn parse_test_env(rest: &str) -> Result<(&str, &str), DFSqlLogicTestError> {
    let rest = rest.trim_start();
    let Some(key_end) = rest.find(char::is_whitespace) else {
        return Err(DFSqlLogicTestError::Other(format!(
            "malformed DuckDB sqllogictest test-env directive {rest:?}"
        )));
    };
    let key = &rest[..key_end];
    let value = rest[key_end..].trim_start();
    if value.is_empty() {
        return Err(DFSqlLogicTestError::Other(format!(
            "malformed DuckDB sqllogictest test-env directive {rest:?}"
        )));
    }
    Ok((key, value))
}

fn expand_duckdb_template(value: &str, test_dir: &Path, uuid: &str) -> String {
    value
        .replace("__TEST_DIR__", &path_for_sql(test_dir))
        .replace("{UUID}", uuid)
}

fn path_for_sql(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

#[tokio::test]
async fn upstream_sqllogic_runner_smoke_sqlite_attach_insert_select() {
    if !cfg!(feature = "sqlite") {
        eprintln!(
            "skipping upstream sqllogic sqlite smoke; datafusion-ducklake-provider sqlite feature is disabled"
        );
        return;
    }

    let script = r#"
require ducklake
require parquet

test-env DUCKLAKE_CONNECTION __TEST_DIR__/{UUID}.db
test-env DATA_PATH __TEST_DIR__/data

statement ok
ATTACH 'ducklake:${DUCKLAKE_CONNECTION}' AS lake (DATA_PATH '${DATA_PATH}')

statement ok
CREATE TABLE lake.main.numbers(id INTEGER, name VARCHAR)

statement ok
INSERT INTO lake.main.numbers VALUES (1, 'one'), (2, 'two')

query IT
SELECT id, name FROM lake.main.numbers ORDER BY id
----
1 one
2 two
"#;

    run_sqllogic_script(
        DuckLakeSqllogicProfile::SqliteLocal,
        "embedded-smoke.test",
        script,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn upstream_sqllogic_selected_files_when_enabled() {
    let files = match env::var("DUCKLAKE_UPSTREAM_SQLLOGIC_FILES") {
        Ok(files) if !files.trim().is_empty() => files,
        _ => {
            eprintln!(
                "skipping selected upstream sqllogic files; set DUCKLAKE_UPSTREAM_SQLLOGIC_FILES"
            );
            return;
        }
    };
    let profile = DuckLakeSqllogicProfile::from_env().unwrap();
    let mut aggregate = SqllogicReplayStats::default();

    for file in files
        .split(',')
        .map(str::trim)
        .filter(|file| !file.is_empty())
    {
        reset_profile_state_before_file(profile).await.unwrap();
        let path = run_upstream_file_path(file);
        let script =
            normalize_upstream_sqllogictest_syntax(&std::fs::read_to_string(&path).unwrap_or_else(
                |err| panic!("read upstream sqllogictest {}: {err}", path.display()),
            ));
        let stats = run_sqllogic_script(profile, file, &script).await.unwrap();
        aggregate.merge(stats);
    }
    eprintln!(
        "DuckLake upstream sqllogictest replay summary: profile={} files={} blocks={} executed={} skipped={} zero_executed_files={}",
        profile.engine_name(),
        aggregate.files,
        aggregate.total_blocks,
        aggregate.executed_blocks,
        aggregate.skipped_blocks,
        aggregate.zero_executed_files
    );
    for (reason, count) in &aggregate.skipped_by_reason {
        eprintln!("  skipped {count:5} {reason}");
    }
}

async fn reset_profile_state_before_file(
    profile: DuckLakeSqllogicProfile,
) -> Result<(), DFSqlLogicTestError> {
    if profile != DuckLakeSqllogicProfile::PostgresMinio
        || env::var("DUCKLAKE_UPSTREAM_POSTGRES_RESET_SCHEMAS").as_deref() != Ok("1")
    {
        return Ok(());
    }

    let connection = env::var("DUCKLAKE_UPSTREAM_POSTGRES_CONNECTION")
        .or_else(|_| env::var("DUCKLAKE_POSTGRES_TEST_DSN"))
        .map_err(|_| {
            DFSqlLogicTestError::Other(
                "postgres profile reset requires DUCKLAKE_UPSTREAM_POSTGRES_CONNECTION or DUCKLAKE_POSTGRES_TEST_DSN"
                    .to_string(),
            )
        })?;
    let connection = connection
        .strip_prefix("postgres:")
        .unwrap_or(&connection)
        .to_string();
    let (client, connection_task) = tokio_postgres::connect(&connection, tokio_postgres::NoTls)
        .await
        .map_err(|err| {
            DFSqlLogicTestError::Other(format!(
                "connect to Postgres for upstream sqllogictest reset: {err}"
            ))
        })?;
    tokio::spawn(async move {
        if let Err(err) = connection_task.await {
            eprintln!("Postgres reset connection task failed: {err}");
        }
    });

    let rows = client
        .query(
            "SELECT schema_name \
             FROM information_schema.schemata \
             WHERE schema_name NOT IN ('pg_catalog', 'information_schema', 'public') \
               AND schema_name NOT LIKE 'pg_toast%' \
               AND schema_name NOT LIKE 'pg_temp_%'",
            &[],
        )
        .await
        .map_err(|err| {
            DFSqlLogicTestError::Other(format!(
                "list Postgres schemas for upstream sqllogictest reset: {err}"
            ))
        })?;
    for row in rows {
        let schema: String = row.get(0);
        let sql = format!(
            "DROP SCHEMA IF EXISTS {} CASCADE",
            quote_postgres_ident(&schema)
        );
        client.batch_execute(&sql).await.map_err(|err| {
            DFSqlLogicTestError::Other(format!(
                "drop Postgres schema {schema:?} for upstream sqllogictest reset: {err}"
            ))
        })?;
    }
    Ok(())
}

fn quote_postgres_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[test]
fn preprocess_keeps_profile_connection_over_duckdb_test_env_default() {
    let tempdir = TempDir::new().unwrap();
    let script = r#"
test-env DUCKLAKE_CONNECTION __TEST_DIR__/{UUID}.db

statement ok
ATTACH 'ducklake:${DUCKLAKE_CONNECTION}' AS lake (DATA_PATH '__TEST_DIR__/data')
"#;

    let preprocessed = preprocess_duckdb_sqllogic(
        script,
        DuckLakeSqllogicProfile::SqliteLocal,
        tempdir.path(),
        "fixture",
    )
    .unwrap();

    assert!(preprocessed.contains("ducklake:sqlite:"));
    assert!(preprocessed.contains("/fixture.sqlite"));
    assert!(!preprocessed.contains("test-env"));
    assert!(!preprocessed.contains("require "));
}

#[test]
fn preprocess_expands_braced_test_env_variables() {
    let tempdir = TempDir::new().unwrap();
    let script = r#"
test-env DUCKLAKE_CONNECTION __TEST_DIR__/{UUID}.db
test-env DATA_PATH __TEST_DIR__/data

statement ok
ATTACH 'ducklake:{DUCKLAKE_CONNECTION}' AS ducklake (DATA_PATH '{DATA_PATH}/files')
"#;

    let preprocessed = preprocess_duckdb_sqllogic(
        script,
        DuckLakeSqllogicProfile::SqliteLocal,
        tempdir.path(),
        "fixture",
    )
    .unwrap();

    assert!(preprocessed.contains("ducklake:sqlite:"));
    assert!(preprocessed.contains("/fixture.sqlite"));
    assert!(!preprocessed.contains("{DUCKLAKE_CONNECTION}"));
    assert!(!preprocessed.contains("{DATA_PATH}"));
}

#[test]
fn direct_replay_skips_default_schema_shorthand_without_rewriting() {
    let filtered = filter_direct_replay_blocks(
        "statement ok\nATTACH 'ducklake:sqlite:/tmp/lake.db' AS lake (DATA_PATH '/tmp/data')\n\nstatement ok\nCREATE TABLE lake.tbl(i INT)\n\nquery I\nSELECT count(*) FROM lake.tbl\n----\n0\n",
        DuckLakeSqllogicProfile::SqliteLocal,
        false,
    );

    assert!(filtered.contains("skip_duckdb_only DuckDB DuckLake default-schema shorthand block"));
    assert!(
        filtered.contains("skip_known_gap dependency-tainted by an earlier skipped setup block")
    );
    assert!(!filtered.contains("lake.main.tbl"));
    assert_eq!(filtered.matches(DIRECT_REPLAY_SKIP_LABEL).count(), 2);
}

#[test]
fn direct_replay_skips_use_scoped_table_refs_without_rewriting() {
    let filtered = filter_direct_replay_blocks(
        "statement ok\nUSE ducklake\n\nstatement ok\nCREATE TABLE example(i INT)\n\nquery I\nSELECT count(*) FROM example\n----\n0\n",
        DuckLakeSqllogicProfile::SqliteLocal,
        false,
    );

    assert!(filtered.contains("skip_duckdb_only DuckDB USE current-catalog block"));
    assert!(
        filtered.contains("skip_known_gap dependency-tainted by an earlier skipped setup block")
    );
    assert!(!filtered.contains("ducklake.main.example"));
}

#[test]
fn direct_replay_skips_profile_specific_settings_catalog_type() {
    let filtered = filter_direct_replay_blocks(
        "query III\nSELECT catalog_type, extension_version IS NOT NULL, data_path IS NOT NULL FROM ducklake_settings('ducklake')\n----\nduckdb true true\n",
        DuckLakeSqllogicProfile::SqliteLocal,
        false,
    );

    assert!(
        filtered.contains("skip_profile_specific DuckLake settings catalog_type assertion differs")
    );
}

#[test]
fn direct_replay_skips_bare_ducklake_function_shorthand() {
    let filtered = filter_direct_replay_blocks(
        "query I\nSELECT length(data_path) > 0 FROM settings()\n----\n1\n",
        DuckLakeSqllogicProfile::SqliteLocal,
        false,
    );

    assert!(filtered.contains("skip_duckdb_only DuckDB USE-scoped DuckLake function shorthand"));
    assert_eq!(filtered.matches(DIRECT_REPLAY_SKIP_LABEL).count(), 1);
}

#[test]
fn direct_replay_filter_skips_unsupported_setup_and_taints_dependents() {
    let script = r#"
	statement ok
	ATTACH 'ducklake:sqlite:/tmp/lake.db' AS ducklake (DATA_PATH '/tmp/data')

statement ok
SET immediate_transaction_mode=true

query I
SELECT COUNT(*) FROM ducklake.test
----
1
"#;

    let filtered = filter_direct_replay_blocks(script, DuckLakeSqllogicProfile::SqliteLocal, false);

    assert!(filtered.contains("skip_duckdb_only DuckDB session setting block"));
    assert!(
        filtered.contains("skip_known_gap dependency-tainted by an earlier skipped setup block")
    );
    assert_eq!(filtered.matches(DIRECT_REPLAY_SKIP_LABEL).count(), 2);
}

#[test]
fn direct_replay_filter_comments_out_duckdb_loops() {
    let script = r#"
loop i 0 2

statement ok
INSERT INTO ducklake.test VALUES (${i})

endloop

query I
SELECT COUNT(*) FROM ducklake.test
----
2
"#;

    let filtered = filter_direct_replay_blocks(script, DuckLakeSqllogicProfile::SqliteLocal, false);

    assert!(!filtered.lines().any(|line| line == "loop i 0 2"));
    assert!(!filtered.lines().any(|line| line == "endloop"));
    assert!(filtered.contains("skip_duckdb_only unsupported DuckDB sqllogictest control"));
    assert!(
        filtered.contains("skip_known_gap dependency-tainted by an earlier skipped setup block")
    );
}

#[test]
fn direct_replay_filter_normalizes_duckdb_inline_statement_connections() {
    let script = r#"
statement ok con1
BEGIN
"#;

    let filtered = filter_direct_replay_blocks(script, DuckLakeSqllogicProfile::SqliteLocal, false);

    assert!(filtered.contains("connection con1\nstatement ok\nBEGIN"));
    assert!(filtered.contains("skip_transaction_local DuckDB transaction/session-local block"));
}

#[test]
fn preprocess_taints_require_env_files() {
    let tempdir = TempDir::new().unwrap();
    let preprocessed = preprocess_duckdb_sqllogic(
        "require-env LOCAL_EXTENSION_REPO\n\nquery I\nSELECT 1\n----\n1\n",
        DuckLakeSqllogicProfile::SqliteLocal,
        tempdir.path(),
        "fixture",
    )
    .unwrap();

    assert!(!preprocessed.contains("require-env"));
    assert!(
        preprocessed
            .contains("skip_known_gap dependency-tainted by an earlier skipped setup block")
    );
}

#[test]
fn direct_replay_skips_default_backend_attach_without_rewriting() {
    let tempdir = TempDir::new().unwrap();
    let preprocessed = preprocess_duckdb_sqllogic(
        "statement ok\nATTACH 'ducklake:__TEST_DIR__/ducklake.db' AS ducklake",
        DuckLakeSqllogicProfile::SqliteLocal,
        tempdir.path(),
        "fixture",
    )
    .unwrap();

    assert!(preprocessed.contains("ATTACH 'ducklake:"));
    assert!(!preprocessed.contains("ducklake:sqlite:"));
    assert!(preprocessed.contains(
        "skip_known_gap DuckLake default-backend ATTACH shorthand is not direct replayed"
    ));
}

#[test]
fn direct_replay_skips_explicit_attach_for_another_backend_profile() {
    let filtered = filter_direct_replay_blocks(
        "statement ok\nATTACH 'ducklake:sqlite:/tmp/lake.db' AS lake (DATA_PATH '/tmp/data')\n",
        DuckLakeSqllogicProfile::DuckDbFile,
        false,
    );

    assert!(
        filtered.contains("skip_profile_specific explicit DuckLake ATTACH targets another backend")
    );
}

#[test]
fn direct_replay_skips_quack_attach_without_injecting_token() {
    if !cfg!(feature = "quack") {
        return;
    }
    let tempdir = TempDir::new().unwrap();
    let preprocessed = preprocess_duckdb_sqllogic(
        "statement ok\nATTACH 'ducklake:${DUCKLAKE_CONNECTION}' AS ducklake (DATA_PATH '__TEST_DIR__/data')",
        DuckLakeSqllogicProfile::QuackLive,
        tempdir.path(),
        "fixture",
    )
    .unwrap();

    assert!(!preprocessed.to_ascii_lowercase().contains(" token "));
    assert!(
        preprocessed
            .contains("skip_live_service Quack ATTACH without TOKEN is not direct replayed")
    );
}

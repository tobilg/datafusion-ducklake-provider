//! Upstream DuckLake sqllogictest syntax normalization shared by the replay and
//! oracle harnesses.

use std::collections::BTreeSet;

/// Rewrites DuckDB 2.0 sqllogictest variable syntax to the legacy spelling the
/// harnesses understand.
///
/// DuckDB 2.0's runner writes variables as `{NAME}` (formerly `${NAME}`) and
/// the per-test directory as `{TEST_DIR}` (formerly `__TEST_DIR__`). Only names
/// the script declares through `test-env`, `loop`, `foreach`,
/// `concurrentloop`, or `concurrentforeach` are rewritten, plus `{TEST_DIR}`,
/// so literal braces in SQL (struct literals, JSON, and DuckLake placeholders
/// such as `{DUCKLAKE_CATALOG}` or `{SNAPSHOT_ID}` inside string values) stay
/// untouched. Legacy spellings pass through unchanged.
pub fn normalize_upstream_sqllogictest_syntax(script: &str) -> String {
    let mut normalized = replace_unprefixed(script, "{TEST_DIR}", "__TEST_DIR__");
    for name in declared_variables(script) {
        normalized =
            replace_unprefixed(&normalized, &format!("{{{name}}}"), &format!("${{{name}}}"));
    }
    normalized
}

fn declared_variables(script: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for line in script.lines() {
        let mut words = line.split_whitespace();
        let Some(keyword) = words.next() else {
            continue;
        };
        if !matches!(
            keyword,
            "test-env" | "loop" | "foreach" | "concurrentloop" | "concurrentforeach"
        ) {
            continue;
        }
        let Some(declared) = words.next() else {
            continue;
        };
        // `foreach source,target ...` declares several names at once.
        for name in declared.split(',') {
            if is_identifier(name) {
                names.insert(name.to_string());
            }
        }
    }
    names
}

fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first == '_' || first.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

/// Replaces `pattern` unless it is already preceded by `$`, so a legacy
/// `${NAME}` is not rewritten into `$${NAME}`.
fn replace_unprefixed(haystack: &str, pattern: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(haystack.len());
    let mut rest = haystack;
    while let Some(index) = rest.find(pattern) {
        let (before, after) = rest.split_at(index);
        out.push_str(before);
        if before.ends_with('$') || (before.is_empty() && out.ends_with('$')) {
            out.push_str(pattern);
        } else {
            out.push_str(replacement);
        }
        rest = &after[pattern.len()..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::normalize_upstream_sqllogictest_syntax;

    #[test]
    fn rewrites_declared_variables_and_test_dir_only() {
        let script = "test-env DATA_PATH {TEST_DIR}\n\
                      foreach source,target a b\n\
                      loop i 0 2\n\
                      statement ok\n\
                      CREATE TABLE t{i} AS SELECT '{SNAPSHOT_ID}' AS s, {'a': 1} AS st, '{source}' AS src\n\
                      statement ok\n\
                      ATTACH 'ducklake:{DATA_PATH}/x.db' AS l (DATA_PATH '${DATA_PATH}/d')\n\
                      endloop\n";
        let normalized = normalize_upstream_sqllogictest_syntax(script);
        assert!(normalized.contains("test-env DATA_PATH __TEST_DIR__\n"));
        assert!(normalized.contains("CREATE TABLE t${i} AS SELECT '{SNAPSHOT_ID}' AS s"));
        assert!(normalized.contains("{'a': 1} AS st, '${source}' AS src"));
        assert!(normalized.contains("'ducklake:${DATA_PATH}/x.db'"));
        assert!(normalized.contains("(DATA_PATH '${DATA_PATH}/d')"));
        assert!(!normalized.contains("$${"));
    }
}

//! Checks of the lint tables and the dependencies the manifests declare.

use toml::{Table, Value};

use crate::{CheckResult, Package};

/// The lints every shipped crate denies, as ferricstore2 does.
const REQUIRED: [(&str, &str, &str); 27] = [
    ("rust", "unsafe_code", "forbid"),
    ("rust", "unsafe_op_in_unsafe_fn", "deny"),
    ("rust", "unused_must_use", "deny"),
    ("rust", "missing_docs", "deny"),
    ("rust", "rust_2018_idioms", "deny"),
    ("rustdoc", "broken_intra_doc_links", "deny"),
    ("rustdoc", "bare_urls", "deny"),
    ("clippy", "all", "deny"),
    ("clippy", "pedantic", "deny"),
    ("clippy", "excessive_nesting", "deny"),
    ("clippy", "cognitive_complexity", "deny"),
    ("clippy", "unwrap_used", "deny"),
    ("clippy", "expect_used", "deny"),
    ("clippy", "panic", "deny"),
    ("clippy", "todo", "deny"),
    ("clippy", "unimplemented", "deny"),
    ("clippy", "dbg_macro", "deny"),
    ("clippy", "await_holding_lock", "deny"),
    ("clippy", "unreachable", "deny"),
    ("clippy", "string_slice", "deny"),
    ("clippy", "get_unwrap", "deny"),
    ("clippy", "unwrap_in_result", "deny"),
    ("clippy", "let_underscore_must_use", "deny"),
    ("clippy", "mem_forget", "deny"),
    ("clippy", "exit", "deny"),
    ("clippy", "fallible_impl_from", "deny"),
    ("clippy", "undocumented_unsafe_blocks", "deny"),
];

fn level<'a>(lints: &'a Table, group: &str, lint: &str) -> Option<&'a str> {
    let value = lints.get(group)?.get(lint)?;
    value.as_str().or_else(|| value.get("level")?.as_str())
}

/// Checks `lints` against the required set, `unsafe_code` at `unsafe_level`.
fn check_lints(owner: &str, lints: &Table, unsafe_level: &str) -> Vec<String> {
    let mut violations = Vec::new();
    for (group, lint, required) in REQUIRED {
        let required = if lint == "unsafe_code" {
            unsafe_level
        } else {
            required
        };
        if level(lints, group, lint) != Some(required) {
            violations.push(format!("{owner}: lint {group}::{lint} must be {required}"));
        }
    }
    for (group, entries) in lints {
        for lint in entries.as_table().into_iter().flat_map(Table::keys) {
            if !REQUIRED.iter().any(|(g, l, _)| g == group && l == lint) {
                violations.push(format!(
                    "{owner}: lint {group}::{lint} is not in the reviewed set"
                ));
            }
        }
    }
    violations
}

/// Checks the workspace's lint table.
pub(crate) fn check_root(manifest: &str) -> CheckResult<Vec<String>> {
    let manifest: Table = manifest.parse()?;
    let lints = manifest
        .get("workspace")
        .and_then(|w| w.get("lints"))
        .and_then(Value::as_table);
    Ok(check_lints(
        "workspace",
        lints.ok_or("missing workspace lints")?,
        "forbid",
    ))
}

/// Checks Clippy's thresholds.
pub(crate) fn check_clippy(config: &str) -> CheckResult<Vec<String>> {
    let config: Table = config.parse()?;
    let mut violations = Vec::new();
    let required = [
        ("excessive-nesting-threshold", 4),
        ("cognitive-complexity-threshold", 25),
        ("too-many-lines-threshold", 100),
    ];
    for (setting, value) in required {
        if config.get(setting).and_then(Value::as_integer) != Some(value) {
            violations.push(format!("Clippy setting {setting} must be {value}"));
        }
    }
    if config.len() != required.len() {
        violations.push("Clippy has a setting outside the reviewed set".into());
    }
    Ok(violations)
}

/// Checks a package's lints and its declared dependencies, those of every
/// target included.
pub(crate) fn check_package(
    name: &str,
    package: &Package,
    manifest: &str,
) -> CheckResult<Vec<String>> {
    let manifest: Table = manifest.parse()?;
    let lints = manifest
        .get("lints")
        .and_then(Value::as_table)
        .ok_or("missing [lints]")?;
    let mut violations = if package.unsafe_modules.is_empty() {
        let inherits = lints.get("workspace").and_then(Value::as_bool) == Some(true);
        let own = !inherits || lints.len() != 1;
        own.then(|| format!("{name}: must inherit the workspace's lints"))
            .into_iter()
            .collect()
    } else {
        check_lints(name, lints, "deny")
    };
    let mut tables = vec![&manifest];
    let targets = manifest.get("target").and_then(Value::as_table);
    tables.extend(
        targets
            .into_iter()
            .flat_map(Table::values)
            .filter_map(Value::as_table),
    );
    for (kind, allowed) in [
        ("dependencies", &package.normal),
        ("dev-dependencies", &package.dev),
    ] {
        let declared: Vec<_> = tables
            .iter()
            .filter_map(|table| table.get(kind)?.as_table())
            .flat_map(Table::keys)
            .collect();
        for extra in declared.iter().filter(|name| !allowed.contains(name)) {
            violations.push(format!("{name}: unreviewed entry {extra} in [{kind}]"));
        }
        for missing in allowed.iter().filter(|name| !declared.contains(name)) {
            violations.push(format!(
                "{name}: the policy lists {missing}, absent from [{kind}]"
            ));
        }
    }
    if tables
        .iter()
        .any(|table| table.contains_key("build-dependencies"))
    {
        violations.push(format!("{name}: build scripts are not allowed"));
    }
    Ok(violations)
}

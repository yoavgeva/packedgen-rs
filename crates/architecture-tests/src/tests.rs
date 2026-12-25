//! Every rule catches a source or manifest that breaks it, and passes one
//! that doesn't.

use super::{CheckResult, Policy, manifest, source};

const POLICY: &str = r#"
schema = 1
[limits]
production_lines = 20
test_lines = 30
[packages.safe]
path = "."
normal = ["a"]
dev = ["b"]
unsafe_modules = []
forbidden_paths = ["std::time", "std::thread"]
mutable_statics = false
layers = []
[packages.core]
path = "."
normal = []
dev = []
unsafe_modules = ["slab"]
forbidden_paths = []
layers = [{ name = "slab", files = "src/slab/**", uses = [] }]
"#;

fn findings(package: &str, relative: &str, text: &str) -> CheckResult<Vec<String>> {
    let policy = Policy::parse(POLICY)?;
    let package = policy.packages.get(package).ok_or("no such package")?;
    source::check(text, relative, package, &policy)
}

/// Asserts that the file breaks exactly one rule, whose report holds `word`.
fn caught(package: &str, relative: &str, text: &str, word: &str) -> CheckResult<()> {
    let found = findings(package, relative, text)?;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found.iter().all(|finding| finding.contains(word)),
        "{found:?}"
    );
    Ok(())
}

#[test]
fn clean_sources_pass() -> CheckResult<()> {
    let clean = "#![forbid(unsafe_code)]\nuse std::sync::Mutex;\nstatic LIMIT: usize = 3;\n";
    assert_eq!(findings("safe", "src/lib.rs", clean)?, Vec::<String>::new());
    let slab = "#![allow(unsafe_code)]\nfn f(p: *const u8) -> u8 { unsafe { *p } }\n";
    assert_eq!(
        findings("core", "src/slab/read.rs", slab)?,
        Vec::<String>::new()
    );
    Ok(())
}

#[test]
fn unsafe_code_stays_in_the_listed_modules() -> CheckResult<()> {
    let word = "outside the modules";
    caught(
        "core",
        "src/index.rs",
        "fn f(p: *const u8) -> u8 { unsafe { *p } }",
        word,
    )?;
    caught("core", "src/index.rs", "unsafe fn f() {}", word)?;
    caught("core", "src/index.rs", "unsafe impl Send for A {}", word)?;
    caught("core", "src/slabs.rs", "unsafe fn f() {}", word)?;
    caught("safe", "src/lib.rs", "fn f() {}", "forbid(unsafe_code)")
}

#[test]
fn files_stay_small() -> CheckResult<()> {
    let lines = "// a line\n".repeat(21);
    caught("safe", "src/a.rs", &lines, "exceed 20")?;
    assert_eq!(
        findings("safe", "src/a/tests.rs", &lines)?,
        Vec::<String>::new()
    );
    caught("safe", "tests/a.rs", &"// a line\n".repeat(31), "exceed 30")
}

#[test]
fn lint_exceptions_need_a_reviewed_lint_and_a_reason() -> CheckResult<()> {
    let word = "unreviewed lint exception";
    caught(
        "safe",
        "src/a.rs",
        "#[allow(clippy::unwrap_used)]\nfn f() {}",
        word,
    )?;
    caught(
        "safe",
        "src/a.rs",
        "#[allow(clippy::inline_always)]\nfn f() {}",
        word,
    )?;
    caught("safe", "src/a.rs", "#[allow(unsafe_code)]\nfn f() {}", word)?;
    let reasoned = "#[allow(clippy::inline_always, reason = \"the hot path\")]\nfn f() {}";
    assert_eq!(
        findings("safe", "src/a.rs", reasoned)?,
        Vec::<String>::new()
    );
    // A test that builds source files again may use only a part of them.
    let unused = "#![allow(dead_code, reason = \"uses a part of the sources\")]\nfn f() {}";
    assert_eq!(
        findings("safe", "tests/a.rs", unused)?,
        Vec::<String>::new()
    );
    caught("safe", "src/a.rs", unused, word)
}

#[test]
fn production_code_keeps_off_the_forbidden_paths() -> CheckResult<()> {
    caught(
        "safe",
        "src/a.rs",
        "use std::{sync::Arc, time::Instant};",
        "std::time",
    )?;
    caught("safe", "src/a.rs", "use std::thread as t;", "std::thread")?;
    caught(
        "safe",
        "src/a.rs",
        "fn f() { std::thread::yield_now(); }",
        "std::thread",
    )?;
    let test = "#[cfg(test)]\nmod checks { use std::thread; }";
    assert_eq!(findings("safe", "src/a.rs", test)?, Vec::<String>::new());
    Ok(())
}

#[test]
fn process_wide_state_is_caught() -> CheckResult<()> {
    caught(
        "safe",
        "src/a.rs",
        "static N: AtomicU64 = AtomicU64::new(0);",
        "process-wide",
    )?;
    caught("safe", "src/a.rs", "static mut N: u64 = 0;", "process-wide")?;
    caught(
        "safe",
        "src/a.rs",
        "thread_local! { static N: u8 = 0; }",
        "thread_local",
    )
}

#[test]
fn redirected_modules_and_archunit_directives_are_caught() -> CheckResult<()> {
    caught(
        "safe",
        "src/a.rs",
        "#[path = \"b.rs\"]\nmod c;",
        "where its name says",
    )?;
    caught(
        "safe",
        "src/a.rs",
        &format!("{} ignore\nfn f() {{}}", crate::source::DIRECTIVE),
        "archunit directives",
    )
}

#[test]
fn dependencies_and_lints_match_the_policy() -> CheckResult<()> {
    let policy = Policy::parse(POLICY)?;
    let safe = policy.packages.get("safe").ok_or("no such package")?;
    let check = |text: &str| manifest::check_package("safe", safe, text);
    let good =
        "[dependencies]\na = \"1\"\n[dev-dependencies]\nb = \"1\"\n[lints]\nworkspace = true\n";
    assert_eq!(check(good)?, Vec::<String>::new());
    let target = format!("{good}[target.'cfg(unix)'.dependencies]\nlibc = \"1\"\n");
    assert_eq!(check(&target)?.len(), 1);
    let renamed = good.replace("a = \"1\"", "c = \"1\"");
    assert_eq!(check(&renamed)?.len(), 2);
    let own = good.replace("workspace = true", "workspace = false");
    assert_eq!(check(&own)?.len(), 1);
    Ok(())
}

#[test]
fn a_weakened_lint_table_is_caught() -> CheckResult<()> {
    let manifest = include_str!("../../../Cargo.toml");
    assert_eq!(manifest::check_root(manifest)?, Vec::<String>::new());
    let weak = manifest.replacen("unwrap_used = \"deny\"", "unwrap_used = \"warn\"", 1);
    assert_eq!(manifest::check_root(&weak)?.len(), 1);
    let extra = manifest.replacen(
        "exit = \"deny\"",
        "exit = \"deny\"\nneedless_return = \"allow\"",
        1,
    );
    assert_eq!(manifest::check_root(&extra)?.len(), 1);
    let clippy = include_str!("../../../clippy.toml");
    assert_eq!(manifest::check_clippy(clippy)?, Vec::<String>::new());
    assert_eq!(
        manifest::check_clippy(&clippy.replace("100", "400"))?.len(),
        1
    );
    Ok(())
}

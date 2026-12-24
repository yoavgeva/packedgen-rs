//! Executable architecture checks for the crates this repository ships.
//!
//! `architecture/policy.toml` states the reviewed shape; [`check_workspace`]
//! reports every place the workspace differs from it. The layer rules run
//! through `archunit` in `tests/layers.rs`.

#![forbid(unsafe_code)]

mod manifest;
mod policy;
mod source;

use std::{error::Error, fs, path::Path, path::PathBuf};

pub use policy::{Layer, Package, Policy};

type CheckResult<T> = Result<T, Box<dyn Error>>;

/// Checks the lint tables, dependencies, and sources of every package in the
/// policy, and returns the violations.
///
/// # Errors
///
/// Returns an error if the policy, a manifest, or a source can't be read or
/// parsed. A technical failure never becomes a passing empty report.
///
/// # Examples
///
/// ```
/// let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
/// let violations = packedgen_architecture_tests::check_workspace(&root)?;
/// assert!(violations.is_empty(), "{violations:#?}");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn check_workspace(root: &Path) -> CheckResult<Vec<String>> {
    let policy = Policy::load(&root.join("architecture/policy.toml"))?;
    let mut violations = manifest::check_root(&fs::read_to_string(root.join("Cargo.toml"))?)?;
    violations.extend(manifest::check_clippy(&fs::read_to_string(
        root.join("clippy.toml"),
    )?)?);
    for (name, package) in &policy.packages {
        let directory = root.join(&package.path);
        let manifest = fs::read_to_string(directory.join("Cargo.toml"))?;
        violations.extend(manifest::check_package(name, package, &manifest)?);
        let mut files = Vec::new();
        for folder in ["src", "tests", "benches", "examples"] {
            rust_files(&directory.join(folder), &mut files)?;
        }
        if files.is_empty() {
            violations.push(format!("{name}: no sources found"));
        }
        for file in files {
            let relative = file
                .strip_prefix(&directory)?
                .to_string_lossy()
                .replace('\\', "/");
            let text = fs::read_to_string(&file)?;
            for finding in source::check(&text, &relative, package, &policy)? {
                violations.push(format!("{name}/{relative}: {finding}"));
            }
        }
    }
    violations.sort();
    Ok(violations)
}

/// Appends the Rust files under `directory`, fixtures excepted: those are
/// sources that must break a rule.
fn rust_files(directory: &Path, files: &mut Vec<PathBuf>) -> CheckResult<()> {
    if !directory.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_symlink() {
            return Err(format!("unreviewed source symlink: {}", path.display()).into());
        }
        if path.is_dir() && !path.ends_with("tests/fixtures") {
            rust_files(&path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

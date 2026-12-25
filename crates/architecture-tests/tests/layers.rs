//! The layers of each package, checked by `archunit`.
#![forbid(unsafe_code)]

use std::{error::Error, fs, path::Path};

use archunit::{Checkable, ViolationKind, project_layers_in};
use packedgen_architecture_tests::{Package, Policy};

fn failures(root: &Path, package: &Package) -> Result<Vec<ViolationKind>, Box<dyn Error>> {
    let mut rule = project_layers_in(root.join(&package.path));
    for layer in &package.layers {
        // The paths that archunit matches start at the workspace's root.
        let files = match package.path.as_str() {
            "." => layer.files.clone(),
            path => format!("{path}/{}", layer.files),
        };
        rule = rule.layer(&layer.name).defined_by(&files);
    }
    for layer in &package.layers {
        let uses: Vec<_> = layer.uses.iter().map(String::as_str).collect();
        rule = rule
            .where_layer(&layer.name)
            .may_only_depend_on_layers(&uses);
    }
    let failures = rule.check()?;
    for failure in &failures {
        println!("{failure:?}");
    }
    Ok(failures.iter().map(archunit::Violation::kind).collect())
}

#[test]
fn every_package_keeps_its_layers() -> Result<(), Box<dyn Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let policy = Policy::load(&root.join("architecture/policy.toml"))?;
    for (name, package) in &policy.packages {
        if !package.layers.is_empty() {
            assert_eq!(failures(&root, package)?, [], "{name}");
        }
    }
    Ok(())
}

/// A layer that reaches up is caught, so the check above can fail.
#[test]
fn a_reference_up_the_layers_is_caught() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    fs::create_dir(root.path().join("src"))?;
    fs::create_dir(root.path().join("architecture"))?;
    let write = |path: &str, text: &str| fs::write(root.path().join(path), text);
    write(
        "Cargo.toml",
        "[package]\nname = \"f\"\nversion = \"0.0.0\"\nedition = \"2024\"\n",
    )?;
    write("src/lib.rs", "mod low;\nmod high;\n")?;
    write(
        "src/low.rs",
        "use crate::high::High;\npub struct Low(High);\n",
    )?;
    write("src/high.rs", "pub struct High;\n")?;
    write(
        "architecture/policy.toml",
        r#"
schema = 1
[limits]
production_lines = 1
test_lines = 1
[packages.f]
path = "."
normal = []
dev = []
unsafe_modules = []
forbidden_paths = []
layers = [
    { name = "low", files = "src/low.rs", uses = [] },
    { name = "high", files = "src/high.rs", uses = ["low"] },
]
"#,
    )?;
    let policy = Policy::load(&root.path().join("architecture/policy.toml"))?;
    let package = policy.packages.get("f").ok_or("no such package")?;
    assert_eq!(
        failures(root.path(), package)?,
        [ViolationKind::LayerDependency]
    );
    Ok(())
}

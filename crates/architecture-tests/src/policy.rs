//! The reviewed policy, read from `architecture/policy.toml`.

use std::{collections::BTreeMap, fs, path::Path};

use toml::{Table, Value};

use crate::CheckResult;

/// The whole policy.
#[derive(Debug)]
pub struct Policy {
    /// The most lines a production file may have.
    pub production_lines: usize,
    /// The most lines a test file may have.
    pub test_lines: usize,
    /// The shipped packages and their tooling, by name.
    pub packages: BTreeMap<String, Package>,
}

/// The reviewed shape of one package.
#[derive(Debug)]
pub struct Package {
    /// The package's directory, from the workspace root.
    pub path: String,
    /// Its exact `[dependencies]`.
    pub normal: Vec<String>,
    /// Its exact `[dev-dependencies]`.
    pub dev: Vec<String>,
    /// The top-level modules that may hold `unsafe` code. A package with none
    /// must forbid it at every crate root.
    pub unsafe_modules: Vec<String>,
    /// Paths production code must not name.
    pub forbidden_paths: Vec<String>,
    /// Whether production code may hold process-wide state.
    pub mutable_statics: bool,
    /// The package's layers, lowest first.
    pub layers: Vec<Layer>,
}

/// A group of source files and the layers it may use.
#[derive(Debug)]
pub struct Layer {
    /// The layer's name.
    pub name: String,
    /// The glob of its files, from the package's directory.
    pub files: String,
    /// The layers its files may name.
    pub uses: Vec<String>,
}

impl Policy {
    /// Reads the policy at `path`.
    ///
    /// # Errors
    ///
    /// Returns an error if the file can't be read, has another schema, or
    /// lacks a field.
    pub fn load(path: &Path) -> CheckResult<Self> {
        Self::parse(&fs::read_to_string(path)?)
    }

    pub(crate) fn parse(text: &str) -> CheckResult<Self> {
        let document: Table = text.parse()?;
        if document.get("schema").and_then(Value::as_integer) != Some(1) {
            return Err("the policy's schema must be 1".into());
        }
        let limits = table(&document, "limits")?;
        let mut packages = BTreeMap::new();
        for (name, package) in table(&document, "packages")? {
            let package = package.as_table().ok_or("a package must be a table")?;
            packages.insert(name.clone(), Package::parse(package)?);
        }
        Ok(Self {
            production_lines: count(limits, "production_lines")?,
            test_lines: count(limits, "test_lines")?,
            packages,
        })
    }
}

impl Package {
    fn parse(table: &Table) -> CheckResult<Self> {
        let layers = table
            .get("layers")
            .and_then(Value::as_array)
            .ok_or("missing layers")?;
        Ok(Self {
            path: text(table, "path")?,
            normal: texts(table, "normal")?,
            dev: texts(table, "dev")?,
            unsafe_modules: texts(table, "unsafe_modules")?,
            forbidden_paths: texts(table, "forbidden_paths")?,
            mutable_statics: table
                .get("mutable_statics")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            layers: layers
                .iter()
                .map(Layer::parse)
                .collect::<CheckResult<_>>()?,
        })
    }
}

impl Layer {
    fn parse(value: &Value) -> CheckResult<Self> {
        let table = value.as_table().ok_or("a layer must be a table")?;
        Ok(Self {
            name: text(table, "name")?,
            files: text(table, "files")?,
            uses: texts(table, "uses")?,
        })
    }
}

fn table<'a>(table: &'a Table, key: &str) -> CheckResult<&'a Table> {
    let value = table.get(key).and_then(Value::as_table);
    value.ok_or_else(|| format!("missing table {key}").into())
}

fn count(table: &Table, key: &str) -> CheckResult<usize> {
    let value = table.get(key).and_then(Value::as_integer);
    Ok(usize::try_from(
        value.ok_or_else(|| format!("missing number {key}"))?,
    )?)
}

fn text(table: &Table, key: &str) -> CheckResult<String> {
    let value = table.get(key).and_then(Value::as_str);
    value
        .map(str::to_owned)
        .ok_or_else(|| format!("missing text {key}").into())
}

fn texts(table: &Table, key: &str) -> CheckResult<Vec<String>> {
    let values = table.get(key).and_then(Value::as_array);
    let values = values.ok_or_else(|| format!("missing list {key}"))?;
    let texts: Option<Vec<_>> = values
        .iter()
        .map(|v| v.as_str().map(str::to_owned))
        .collect();
    texts.ok_or_else(|| format!("{key} must list texts").into())
}

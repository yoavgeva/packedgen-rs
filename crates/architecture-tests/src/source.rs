//! Checks of one source file: its size, `unsafe`, lint exceptions, process-wide
//! state, and the paths it names.

use syn::{
    Attribute, Expr, ItemStatic, Lit, Meta, StaticMutability, Token, Type, UseTree,
    punctuated::Punctuated, visit::Visit,
};

use crate::{CheckResult, Package, Policy};

/// Clippy lints an exception may name, given a reason.
const EXCEPTIONS: [&str; 1] = ["inline_always"];
/// The same for tests: one that builds source files again, as the Loom models
/// do, uses only a part of them.
const TEST_EXCEPTIONS: [&str; 1] = ["dead_code"];
/// The shortest reason that can say something.
const REASON: usize = 12;
/// The comment that would silence `archunit`, in two parts so that this file
/// doesn't hold it.
pub(crate) const DIRECTIVE: &str = concat!("// arch", "unit:");

struct File<'a> {
    package: &'a Package,
    test: bool,
    may_be_unsafe: bool,
    violations: Vec<String>,
}

/// Returns the rules `text`, the file at `relative` in `package`, breaks.
pub(crate) fn check(
    text: &str,
    relative: &str,
    package: &Package,
    policy: &Policy,
) -> CheckResult<Vec<String>> {
    let syntax = syn::parse_file(text)?;
    let module = module(relative);
    let mut file = File {
        package,
        test: !relative.starts_with("src/") || module.split("::").any(is_test_module),
        may_be_unsafe: package
            .unsafe_modules
            .iter()
            .any(|m| module == *m || module.starts_with(&format!("{m}::"))),
        violations: Vec::new(),
    };
    file.size(text, policy);
    let root = module == "lib" || module == "main";
    if root && package.unsafe_modules.is_empty() && !syntax.attrs.iter().any(forbids_unsafe) {
        file.report("a crate root must declare #![forbid(unsafe_code)]");
    }
    if text.contains(DIRECTIVE) {
        file.report("archunit directives are not allowed");
    }
    file.visit_file(&syntax);
    Ok(file.violations)
}

fn module(relative: &str) -> String {
    let path = relative.strip_prefix("src/").unwrap_or(relative);
    path.trim_end_matches(".rs")
        .trim_end_matches("/mod")
        .replace('/', "::")
}

fn is_test_module(name: &str) -> bool {
    name == "tests" || name.ends_with("_tests") || name == "model_check"
}

fn forbids_unsafe(attribute: &Attribute) -> bool {
    attribute.path().is_ident("forbid")
        && attribute
            .parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated)
            .is_ok_and(|paths| paths.iter().any(|path| path.is_ident("unsafe_code")))
}

fn is_test_item(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("test")
            || (attribute.path().is_ident("cfg")
                && attribute
                    .parse_args::<syn::Path>()
                    .is_ok_and(|path| path.is_ident("test")))
    })
}

impl File<'_> {
    fn report(&mut self, message: impl Into<String>) {
        self.violations.push(message.into());
    }

    fn size(&mut self, text: &str, policy: &Policy) {
        let limit = if self.test {
            policy.test_lines
        } else {
            policy.production_lines
        };
        let lines = text.lines().count();
        if lines > limit {
            self.report(format!(
                "{lines} lines exceed {limit}; split the file by responsibility"
            ));
        }
    }

    fn unsafe_code(&mut self) {
        if !self.may_be_unsafe {
            self.report("unsafe code outside the modules the policy lists");
        }
    }

    /// An exception names one lint and says why. `unsafe_code` is one only
    /// where the policy allows it.
    fn exception(&mut self, attribute: &Attribute) {
        let entries = attribute.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated);
        let Ok(entries) = entries else {
            return self.report("unreadable lint exception");
        };
        let mut reasoned = false;
        let mut lints = Vec::new();
        for entry in &entries {
            match entry {
                Meta::NameValue(value) if value.path.is_ident("reason") => {
                    reasoned = is_reason(&value.value);
                }
                other => lints.extend(other.path().segments.last().map(|s| s.ident.to_string())),
            }
        }
        let lint = lints.first().map_or("", String::as_str);
        if lint == "unsafe_code" && self.may_be_unsafe && lints.len() == 1 {
            return;
        }
        let reviewed = EXCEPTIONS.contains(&lint) || self.test && TEST_EXCEPTIONS.contains(&lint);
        if lints.len() != 1 || !reasoned || !reviewed {
            self.report(format!("unreviewed lint exception: {}", lints.join(", ")));
        }
    }

    fn path(&mut self, path: &str) {
        let forbidden =
            self.package.forbidden_paths.iter().find(|forbidden| {
                path == **forbidden || path.starts_with(&format!("{forbidden}::"))
            });
        if let Some(forbidden) = forbidden.filter(|_| !self.test) {
            self.report(format!("production code must not use {forbidden}"));
        }
    }

    fn use_tree(&mut self, prefix: &str, tree: &UseTree) {
        let join = |name: &syn::Ident| {
            if prefix.is_empty() {
                name.to_string()
            } else {
                format!("{prefix}::{name}")
            }
        };
        match tree {
            UseTree::Path(path) => self.use_tree(&join(&path.ident), &path.tree),
            UseTree::Name(name) => self.path(&join(&name.ident)),
            UseTree::Rename(rename) => self.path(&join(&rename.ident)),
            UseTree::Glob(_) => self.path(prefix),
            UseTree::Group(group) => {
                for tree in &group.items {
                    self.use_tree(prefix, tree);
                }
            }
        }
    }
}

fn is_reason(value: &Expr) -> bool {
    matches!(value, Expr::Lit(literal)
        if matches!(&literal.lit, Lit::Str(text) if text.value().trim().len() >= REASON))
}

/// Whether a `#[path]` includes a file of `src`, as the concurrency models do
/// to check the shipped protocol itself.
fn names_production(attribute: &Attribute) -> bool {
    matches!(&attribute.meta, Meta::NameValue(value)
        if matches!(&value.value, Expr::Lit(literal)
            if matches!(&literal.lit, Lit::Str(text) if text.value().starts_with("../src/"))))
}

/// Whether a static of this type can change after the program starts.
fn is_mutable(item: &ItemStatic) -> bool {
    let Type::Path(path) = &*item.ty else {
        return false;
    };
    let last = path
        .path
        .segments
        .last()
        .map(|segment| segment.ident.to_string());
    let cells = [
        "Mutex",
        "RwLock",
        "OnceLock",
        "LazyLock",
        "Cell",
        "RefCell",
        "UnsafeCell",
    ];
    !matches!(item.mutability, StaticMutability::None)
        || last.is_some_and(|name| name.starts_with("Atomic") || cells.contains(&name.as_str()))
}

impl<'ast> Visit<'ast> for File<'_> {
    fn visit_attribute(&mut self, attribute: &'ast Attribute) {
        if attribute.path().is_ident("allow") || attribute.path().is_ident("expect") {
            self.exception(attribute);
        }
        if attribute.path().is_ident("path") && !(self.test && names_production(attribute)) {
            self.report("a module's file must be where its name says");
        }
        syn::visit::visit_attribute(self, attribute);
    }

    fn visit_expr_unsafe(&mut self, block: &'ast syn::ExprUnsafe) {
        self.unsafe_code();
        syn::visit::visit_expr_unsafe(self, block);
    }

    fn visit_signature(&mut self, signature: &'ast syn::Signature) {
        if signature.unsafety.is_some() {
            self.unsafe_code();
        }
        syn::visit::visit_signature(self, signature);
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        if item.unsafety.is_some() {
            self.unsafe_code();
        }
        syn::visit::visit_item_impl(self, item);
    }

    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        let outer = self.test;
        self.test |= is_test_item(&item.attrs);
        syn::visit::visit_item_mod(self, item);
        self.test = outer;
    }

    fn visit_item_static(&mut self, item: &'ast ItemStatic) {
        if !self.package.mutable_statics && !self.test && is_mutable(item) {
            self.report(format!("process-wide state: {}", item.ident));
        }
        syn::visit::visit_item_static(self, item);
    }

    fn visit_macro(&mut self, macro_call: &'ast syn::Macro) {
        if !self.test && !self.package.mutable_statics && macro_call.path.is_ident("thread_local") {
            self.report("process-wide state: thread_local");
        }
        syn::visit::visit_macro(self, macro_call);
    }

    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        self.use_tree("", &item.tree);
    }

    fn visit_path(&mut self, path: &'ast syn::Path) {
        let segments: Vec<_> = path.segments.iter().map(|s| s.ident.to_string()).collect();
        self.path(&segments.join("::"));
        syn::visit::visit_path(self, path);
    }
}

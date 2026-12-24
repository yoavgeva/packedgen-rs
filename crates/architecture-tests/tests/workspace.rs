//! The real workspace obeys its policy.
#![forbid(unsafe_code)]

use std::{error::Error, path::Path};

#[test]
fn the_workspace_obeys_its_policy() -> Result<(), Box<dyn Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let violations = packedgen_architecture_tests::check_workspace(&root)?;
    assert!(violations.is_empty(), "{violations:#?}");
    Ok(())
}

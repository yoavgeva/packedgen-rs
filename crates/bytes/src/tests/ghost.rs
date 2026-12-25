use crate::ghost::Ghost;

#[test]
fn a_remembered_key_is_recalled_once() -> Result<(), &'static str> {
    let mut ghost = Ghost::new(100).ok_or("no memory")?;
    let hash = 0x1234_5678_9abc_def0;
    assert!(!ghost.recall(hash));
    ghost.remember(hash);
    assert!(!ghost.recall(hash ^ 1));
    assert!(ghost.recall(hash));
    assert!(!ghost.recall(hash));
    ghost.remember(hash);
    ghost.clear();
    assert!(!ghost.recall(hash));
    Ok(())
}

#[test]
fn an_empty_ghost_remembers_nothing() {
    let mut ghost = Ghost::default();
    ghost.remember(5);
    assert!(!ghost.recall(5));
}

#[test]
fn memory_that_the_system_refuses_is_an_error() {
    assert!(Ghost::new(usize::MAX >> 3).is_none());
}

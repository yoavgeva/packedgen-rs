use crate::ghost::Ghost;

#[test]
fn a_remembered_key_is_recalled_once() {
    let mut ghost = Ghost::new(100);
    let hash = 0x1234_5678_9abc_def0;
    assert!(!ghost.recall(hash));
    ghost.remember(hash);
    assert!(!ghost.recall(hash ^ 1));
    assert!(ghost.recall(hash));
    assert!(!ghost.recall(hash));
    ghost.remember(hash);
    ghost.clear();
    assert!(!ghost.recall(hash));
}

#[test]
fn an_empty_ghost_remembers_nothing() {
    let mut ghost = Ghost::new(0);
    ghost.remember(5);
    assert!(!ghost.recall(5));
}

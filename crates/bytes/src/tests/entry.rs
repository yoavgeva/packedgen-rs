use crate::entry::{Entry, Header, MAX_KEY, MAX_VALUE};
use std::sync::atomic::AtomicU64;

fn region(words: usize) -> Vec<AtomicU64> {
    (0..words).map(|_| AtomicU64::new(!0)).collect()
}

#[test]
fn an_entry_reads_back_as_written() -> Result<(), &'static str> {
    for (key, value, expires_at) in [
        (&b""[..], &b""[..], 0),
        (b"key", b"a value", 0),
        (b"eight by", b"", 77),
    ] {
        let region = region(20);
        let header = Header::new(key.len(), value.len(), expires_at != 0).ok_or("header")?;
        Entry::write(&region, 3, header, 9, expires_at, key, value).ok_or("write")?;
        let entry = Entry::read(&region, 3).ok_or("read")?;
        assert!(Entry::read_of(&region, 3, key).is_some() && !entry.is_dead());
        assert!(Entry::read_of(&region, 3, b"kez").is_none());
        assert_eq!((entry.version(), entry.expires_at()), (9, expires_at));
        let (mut read_key, mut read_value) = (Vec::new(), Vec::new());
        entry.copy_key(&mut read_key);
        entry.copy_value(&mut read_value);
        assert_eq!((read_key.as_slice(), read_value.as_slice()), (key, value));
        entry.mark_dead();
        assert!(Entry::read(&region, 3).ok_or("read")?.is_dead());
    }
    Ok(())
}

#[test]
fn lengths_past_the_limits_are_refused() {
    assert!(Header::new(MAX_KEY, MAX_VALUE, true).is_some());
    assert!(Header::new(MAX_KEY.wrapping_add(1), 0, false).is_none());
    assert!(Header::new(0, MAX_VALUE.wrapping_add(1), false).is_none());
}

#[test]
fn an_overwrite_keeps_the_slot_unless_it_wastes_a_quarter() -> Result<(), &'static str> {
    let header = Header::new(8, 64, false).ok_or("header")?;
    assert_eq!(header.words(), 11);
    assert_eq!(header.within(11).ok_or("equal")?.words(), 11);
    assert_eq!(header.within(14).ok_or("three spare")?.words(), 14);
    assert!(header.within(10).is_none() && header.within(15).is_none());
    Ok(())
}

#[test]
fn a_deadline_passes_at_its_own_time() -> Result<(), &'static str> {
    let region = region(4);
    let header = Header::new(0, 0, true).ok_or("header")?;
    Entry::write(&region, 0, header, 1, 100, b"", b"").ok_or("write")?;
    let entry = Entry::read(&region, 0).ok_or("read")?;
    assert!(!entry.is_expired(99) && entry.is_expired(100));
    Ok(())
}

use std::hash::RandomState;

use crate::entry::{Entry, Header, KeyPart};
use crate::space::{hash_of, hash_of_entry};
use crate::sync::zeroed;

/// Eviction finds an entry by the hash of the key it copies out in parts.
#[test]
fn an_entry_hashes_as_its_key() -> Result<(), &'static str> {
    let hasher = RandomState::new();
    let region = zeroed(10_000).ok_or("no memory")?;
    let mut part: KeyPart = [0; size_of::<KeyPart>()];
    for length in (0..1_100_u32).chain([65_535]) {
        let key: Vec<u8> = (0..length).map(|at| at.to_le_bytes()[0]).collect();
        let header = Header::new(key.len(), 5, true).ok_or("too long")?;
        Entry::write(&region, 1, header, 1, 9, &key, b"value").ok_or("no room")?;
        let entry = Entry::read(&region, 1).ok_or("no entry")?;
        let same = hash_of_entry(&hasher, entry, &mut part) == hash_of(&hasher, &key);
        assert!(same, "{length} bytes");
    }
    Ok(())
}

use crate::bucket::{Bucket, SLOTS};
use crate::space::hash_of;
use crate::table::Table;
use crate::{ByteCacheBuilder, Options, OutOfMemory};

/// A key's own bucket tells that an entry came, even once it is full and the
/// entry has to go to the other one.
#[test]
fn an_entering_key_outdates_its_vacancies() {
    let buckets = [Bucket::new(), Bucket::new()];
    let table = Table {
        buckets: &buckets,
        region: &[],
    };
    for entered in 1..=2 * SLOTS {
        let before = table.arrivals(7);
        assert!(table.enter(7, 0).is_some());
        assert_ne!(table.arrivals(7), before, "entry {entered}");
        let displaced = buckets.iter().any(Bucket::overflows);
        assert_eq!(displaced, entered > SLOTS, "entry {entered}");
    }
    assert!(table.enter(7, 0).is_none(), "both buckets are full");
}

/// A reader that writers disturb gives up sooner the more it copied, and then
/// takes the lock. Otherwise a busy small key makes each read of a large value
/// beside it copy the value 65 times.
#[test]
fn a_disturbed_read_gives_up_after_few_copies_of_a_large_value() -> Result<(), OutOfMemory> {
    for (length, most) in [(10, 64), (4 << 10, 33), (64 << 10, 4), (1 << 20, 1)] {
        let builder = ByteCacheBuilder::new(16 << 20).largest_entry(1 << 20);
        let cache = builder.shards(1).build()?;
        cache.insert(b"key", &vec![7; length], Options::default());
        let hash = hash_of(&cache.hasher, b"key");
        let mut reads = 0;
        for shard in &cache.shards {
            let table = shard.table();
            let found = table.search(hash, b"key", true, |_| {
                reads += 1;
                table.arrive(hash);
            });
            assert!(found.is_none(), "{length} bytes");
        }
        assert!(reads <= most, "{length} bytes read {reads} times");
        assert!(reads * 2 > most, "{length} bytes read only {reads} times");
    }
    Ok(())
}

use crate::bucket::{Bucket, SLOTS};
use crate::table::Table;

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
        let before = table.home_version(7);
        assert!(table.enter(7, 0).is_some());
        assert_ne!(table.home_version(7), before, "entry {entered}");
        let displaced = buckets.iter().any(Bucket::overflows);
        assert_eq!(displaced, entered > SLOTS, "entry {entered}");
    }
    assert!(table.enter(7, 0).is_none(), "both buckets are full");
}

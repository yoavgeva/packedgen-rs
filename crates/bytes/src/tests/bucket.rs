use crate::bucket::{Bucket, SLOTS};

#[test]
fn a_bucket_is_one_cache_line() {
    assert_eq!((size_of::<Bucket>(), align_of::<Bucket>()), (64, 64));
}

#[test]
fn slots_fill_match_and_empty() {
    let bucket = Bucket::new();
    for slot in 0..SLOTS {
        assert_eq!(bucket.empty_slot(), Some(slot));
        let tag = u8::try_from(slot % 4 + 1).unwrap_or(0);
        bucket.enter(slot, tag, slot * 100, slot % 3 == 0);
    }
    assert_eq!(bucket.empty_slot(), None);
    for tag in 1..=4 {
        let expected: Vec<_> = (0..SLOTS).filter(|slot| slot % 4 + 1 == tag).collect();
        let tag = u8::try_from(tag).unwrap_or(0);
        let exact = bucket.matching(tag).filter(|slot| bucket.tag(*slot) == tag);
        assert_eq!(exact.collect::<Vec<_>>(), expected);
    }
    for slot in 0..SLOTS {
        assert_eq!(bucket.place(slot), slot * 100);
        assert_eq!(bucket.leave(slot), slot % 3 == 0);
        assert_eq!(bucket.empty_slot(), Some(0));
        assert!(!bucket.is_displaced(slot) && bucket.place(slot) > 1 << 30);
    }
}

#[test]
fn a_change_or_a_leaving_entry_outdates_a_read() -> Result<(), &'static str> {
    let bucket = Bucket::new();
    let version = bucket.version().ok_or("even")?;
    assert!(bucket.is_still(version));
    assert_eq!(bucket.change(|| bucket.version()), None);
    assert!(!bucket.is_still(version));
    let version = bucket.version().ok_or("even")?;
    bucket.enter(9, 7, 1, false);
    assert!(bucket.is_still(version));
    bucket.leave(9);
    assert!(!bucket.is_still(version));
    Ok(())
}

#[test]
fn marks_count_two_reads() {
    let bucket = Bucket::new();
    for _ in 0..5 {
        bucket.mark(9);
    }
    bucket.mark(0);
    assert!(bucket.unmark(9) && bucket.unmark(9) && !bucket.unmark(9));
    assert!(bucket.unmark(0) && !bucket.unmark(0));
}

#[test]
fn a_full_overflow_count_stays() {
    let bucket = Bucket::new();
    bucket.count_overflow(true);
    assert!(bucket.overflows());
    bucket.count_overflow(false);
    assert!(!bucket.overflows());
    for _ in 0..100 {
        bucket.count_overflow(true);
    }
    for _ in 0..100 {
        bucket.count_overflow(false);
    }
    assert!(bucket.overflows());
    assert_eq!(bucket.empty_slot(), Some(0));
}

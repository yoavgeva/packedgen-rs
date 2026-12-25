//! The main area's ring.

use super::*;

#[test]
#[cfg_attr(miri, ignore = "a churn of a hundred thousand inserts")]
fn main_queue_cleanup_examines_a_bounded_chunk_per_write() {
    // A full shard taking only new keys keeps its oldest main keys, so
    // the queue's front stays live while relocations append records
    // that go stale behind it. Compacting the whole queue whenever the
    // front had nothing stale held one write for 16 µs. Relocating only
    // away from home halved relocations: over 300 hash seeds, the first
    // compaction came after 73,000 inserts at the median and 113,000 at
    // most.
    let cache = ShardedCacheBuilder::new(1_000).shards(1).build();
    for key in 0..300_000_u64 {
        let before = MAIN_RECORDS_EXAMINED.with(std::cell::Cell::get);
        cache.insert(key, key);
        let examined = MAIN_RECORDS_EXAMINED.with(std::cell::Cell::get) - before;
        // Unread, an insert moves at most two keys to the main area: a
        // relocated one and probation's overflow.
        assert!(
            examined <= 2 * MAIN_CLEANUP_CHUNK as u64,
            "insert {key} examined {examined} main records"
        );
    }
    assert!(
        MAIN_RECORDS_EXAMINED.with(std::cell::Cell::get) > 0,
        "relocations' records made the queue compact"
    );
}

/// Compacts the model as the queue does, `budget` records from `cursor`.
fn compact(model: &mut VecDeque<u32>, cursor: &mut usize, budget: usize) {
    for _ in 0..budget {
        if model.is_empty() {
            break;
        }
        if model[*cursor].is_multiple_of(3) {
            model.remove(*cursor);
        } else {
            *cursor += 1;
        }
        if *cursor == model.len() {
            *cursor = 0;
            break;
        }
    }
}

#[test]
fn the_main_queue_matches_a_deque_around_its_ring() {
    // The model compacts by removing records where its walk stands.
    let mut queue = MainQueue::with_capacity(7);
    let mut model = VecDeque::new();
    let mut cursor = 0;
    let mut state = 0x2545_f491_u32;
    for step in 0..if cfg!(miri) { 2_000 } else { 20_000_u32 } {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        match state % 4 {
            0 | 1 if queue.span() < 7 => {
                queue.push_back(step);
                model.push_back(step);
            }
            2 => {
                let budget = (state >> 8) as usize % 4;
                queue.compact(budget, |_| {}, |record| record % 3 != 0);
                compact(&mut model, &mut cursor, budget);
            }
            _ => {
                assert_eq!(queue.pop_front(), model.pop_front());
                cursor = cursor.saturating_sub(1);
            }
        }
        assert_eq!(queue.records(), Vec::from(model.clone()));
        assert_eq!(queue.cursor as usize, cursor);
    }
    while let Some(record) = model.pop_front() {
        assert_eq!(queue.pop_front(), Some(record));
    }
    assert_eq!(queue.pop_front(), None);
}

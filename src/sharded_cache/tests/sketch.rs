//! The frequency sketch.

use super::*;

#[test]
fn an_increment_loads_each_of_its_two_words_once() {
    // Relaxed atomic loads are never merged: reading each counter and
    // then its word again to raise it loaded four times.
    let sketch = FrequencySketch::new(1_024, 1_024);
    let hash = BuildHasherDefault::<DefaultHasher>::default().hash_one(7_u64);
    for count in 1..=3 {
        SKETCH_LOADS.with(|loads| loads.set(0));
        assert_eq!(sketch.increment(hash), count);
        assert_eq!(SKETCH_LOADS.with(std::cell::Cell::get), 2);
    }
    assert_eq!(sketch.estimate(hash), 3);
}

#[test]
fn the_frequency_sketch_counts_each_key_up_to_fifteen() {
    let sketch = FrequencySketch::new(1_024, 1_024);
    let hash = |key: u64| BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
    for count in 1..=20_u8 {
        sketch.increment(hash(1));
        assert_eq!(sketch.estimate(hash(1)), count.min(15));
    }
    // A key reads another's count only where both its counters are
    // that key's: in 8,192 counters, almost never.
    let shared = (2..1_002)
        .filter(|&key| sketch.estimate(hash(key)) != 0)
        .count();
    assert!(
        shared <= 2,
        "{shared} of 1,000 keys read the first key's count"
    );
}

#[test]
fn the_frequency_sketch_raises_only_a_keys_smallest_counters() -> TestResult {
    // In a one-line sketch keys often share a counter. A key whose other
    // counter is lower leaves the shared one to the key that raised it.
    let sketch = FrequencySketch::new(16, 16);
    let hash = |key: u64| BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
    let first = sketch.counters(hash(1));
    let other = (2..10_000_u64)
        .find(|&key| {
            let counters = sketch.counters(hash(key));
            counters
                .iter()
                .filter(|counter| first.contains(counter))
                .count()
                == 1
        })
        .ok_or("a one-line sketch has keys sharing one counter")?;
    for _ in 0..5 {
        sketch.increment(hash(1));
    }
    sketch.increment(hash(other));
    assert_eq!(sketch.estimate(hash(1)), 5);
    assert_eq!(sketch.estimate(hash(other)), 1);
    for counter in sketch.counters(hash(other)) {
        let expected = if first.contains(&counter) { 5 } else { 1 };
        assert_eq!(sketch.counter(counter), expected);
    }
    Ok(())
}

#[test]
fn the_frequency_sketch_halves_every_counter_once_per_aging_period() -> TestResult {
    let capacity = 1_024;
    let sketch = FrequencySketch::new(capacity, capacity);
    let hash = |key: u64| BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
    for _ in 0..12 {
        sketch.increment(hash(1));
    }
    // A period's evictions halve each word of counters once.
    let period = u64::try_from(SKETCH_AGING_PER_ENTRY * capacity)?;
    for evictions in 1..=period {
        sketch.age(evictions);
    }
    assert_eq!(sketch.estimate(hash(1)), 6);
    for evictions in period + 1..=2 * period {
        sketch.age(evictions);
    }
    assert_eq!(sketch.estimate(hash(1)), 3);
    Ok(())
}

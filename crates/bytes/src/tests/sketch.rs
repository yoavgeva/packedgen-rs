use crate::sketch::Sketch;

type Checked = Result<(), &'static str>;

/// A hash that spreads like a real one.
fn hash(key: u64) -> u64 {
    let mixed = (key ^ (key >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb)
}

#[test]
fn a_key_is_counted_up_to_fifteen() -> Checked {
    let mut sketch = Sketch::new(1_000).ok_or("no memory")?;
    for count in 1..=20 {
        assert_eq!(sketch.increment(hash(1)), count.min(15));
        assert_eq!(sketch.estimate(hash(1)), count.min(15));
    }
    // Others share both of its counters almost never.
    let shared = (2..1_002).filter(|key| sketch.estimate(hash(*key)) != 0);
    let shared = shared.count();
    assert!(shared <= 2, "{shared} of 1,000 keys have its count");
    sketch.clear();
    assert_eq!(sketch.estimate(hash(1)), 0);
    Ok(())
}

#[test]
fn a_frequent_key_leaves_the_counts_of_others_alone() -> Checked {
    // Few counters, so that most keys share one with the frequent ones.
    let mut sketch = Sketch::new(16).ok_or("no memory")?;
    for key in 0..8 {
        for _ in 0..15 {
            sketch.increment(hash(key));
        }
    }
    let raised = |sketch: &Sketch| {
        (8..1_008)
            .filter(|key| sketch.estimate(hash(*key)) == 15)
            .count()
    };
    let before = raised(&sketch);
    for _ in 0..100 {
        sketch.increment(hash(3));
    }
    assert_eq!(raised(&sketch), before);
    assert!(before < 200, "{before} of 1,000 keys look frequent");
    Ok(())
}

#[test]
fn every_count_halves_after_eight_departures_for_each_entry() -> Checked {
    // As many entries as expected, a tenth, and three times as many.
    for entries in [1_024, 100, 3_072] {
        let mut sketch = Sketch::new(1_024).ok_or("no memory")?;
        for _ in 0..9 {
            (0..50).for_each(|key| _ = sketch.increment(hash(key)));
        }
        for _ in 0..8 * entries {
            sketch.age(entries);
        }
        for key in 0..50 {
            let count = sketch.estimate(hash(key));
            assert!((4..=5).contains(&count), "{count} with {entries} entries");
        }
    }
    Ok(())
}

#[test]
fn a_sketch_without_counters_counts_nothing() {
    let mut sketch = Sketch::default();
    sketch.increment(5);
    sketch.age(0);
    assert_eq!(sketch.estimate(5), 0);
    assert_eq!(sketch.bytes(), 0);
    assert!(Sketch::new(usize::MAX >> 3).is_none());
}

use std::collections::BTreeMap;

use crate::entry::{Entry, Header};
use crate::gaps::Gaps;
use crate::sync::{AtomicU64, zeroed};

type Checked = Result<(), &'static str>;

fn random(seed: &mut u64, below: usize) -> usize {
    *seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
    usize::try_from(*seed >> 40).unwrap_or(0) % below
}

/// The header of an entry of `words` words without a key.
fn header(words: usize) -> Result<Header, &'static str> {
    Header::new(0, (words - 2) * 8, false).ok_or("too long")
}

/// Writes an entry that left the table.
fn dead(region: &[AtomicU64], place: usize, words: usize) -> Checked {
    Entry::write(region, place, header(words)?, 1, 0, b"", b"").ok_or("no room")?;
    Entry::read(region, place).ok_or("no entry")?.mark_dead();
    Ok(())
}

/// Takes a gap that an entry nearly fills out of its list.
fn take(gaps: &mut Gaps, region: &[AtomicU64], header: Header) -> Option<(usize, Header)> {
    let (place, header) = gaps.find(region, header)?;
    gaps.remove(region, place, header.words());
    Some((place, header))
}

#[test]
fn an_entry_takes_only_a_gap_that_it_nearly_fills() -> Checked {
    let region = zeroed(4_000).ok_or("no memory")?;
    for gap in (2..100).chain([1_000, 1_020, 1_300]) {
        for words in (2..gap + 3).step_by(1 + gap / 100) {
            let mut gaps = Gaps::new(2_000).ok_or("no memory")?;
            dead(&region, 5, gap)?;
            gaps.add(&region, 5, gap);
            let fits = words <= gap && gap - words <= 255.min(gap / 4);
            let taken = take(&mut gaps, &region, header(words)?);
            let taken = taken.map(|(place, header)| (place, header.words()));
            assert_eq!(taken, fits.then_some((5, gap)), "{words} words in {gap}");
            // It is there until it is taken, and only once.
            assert_eq!(take(&mut gaps, &region, header(gap)?).is_some(), !fits);
        }
    }
    Ok(())
}

/// Against a plain map: every gap is found until it is taken or removed.
#[test]
fn gaps_are_taken_once_and_never_lost() -> Checked {
    const ROOM: usize = 64;
    let region = zeroed(300 * ROOM).ok_or("no memory")?;
    let mut gaps = Gaps::new(ROOM).ok_or("no memory")?;
    let mut there = BTreeMap::new();
    let mut seed = 3;
    for _ in 0..60_000 {
        let place = random(&mut seed, 300) * ROOM;
        let words = 2 + random(&mut seed, 14);
        match (random(&mut seed, 3), there.get(&place).copied()) {
            (0, Some(words)) => {
                gaps.remove(&region, place, words);
                there.remove(&place);
            }
            (1, None) => {
                dead(&region, place, words)?;
                gaps.add(&region, place, words);
                there.insert(place, words);
            }
            (2, _) => {
                let Some((place, header)) = take(&mut gaps, &region, header(words)?) else {
                    // So short ones have a list for each length.
                    let fits = |gap: &usize| *gap >= words && gap - words <= gap / 4;
                    assert!(!there.values().any(fits), "no gap for {words} words");
                    continue;
                };
                assert_eq!(there.remove(&place), Some(header.words()));
            }
            _ => {}
        }
    }
    gaps.clear();
    assert!((2..ROOM).all(|words| header(words).is_ok_and(|h| gaps.find(&region, h).is_none())));
    Ok(())
}

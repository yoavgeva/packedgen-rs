use crate::ring::Ring;
use std::collections::VecDeque;

/// Against a plain queue: entries keep their order, never overlap, and
/// an entry finds room whenever the ring is empty.
#[test]
fn entries_leave_in_order_and_never_overlap() {
    let mut seed = 7_u64;
    let mut random = |below: usize| {
        seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        usize::try_from(seed >> 40).unwrap_or(0) % below
    };
    let mut ring = Ring::new(10, 74);
    let mut queue: VecDeque<(usize, usize)> = VecDeque::new();
    for _ in 0..100_000 {
        let words = 1 + random(24);
        if let Some(at) = ring.push(words) {
            assert!(at >= 10 && at + words <= 74);
            let apart = |other: &(usize, usize)| at + words <= other.0 || other.0 + other.1 <= at;
            assert!(queue.iter().all(apart), "{at} {words} {queue:?}");
            queue.push_back((at, words));
        } else {
            assert!(!queue.is_empty());
        }
        if !ring.fits(12) || random(3) == 0 {
            assert_eq!(ring.front(), queue.front().map(|entry| entry.0));
            let oldest = queue.pop_front();
            oldest.inspect(|(_, words)| ring.pop(*words, false));
        }
        assert_eq!(ring.entries(), queue.len());
        let live: usize = queue.iter().map(|entry| entry.1).sum();
        assert!(ring.live() >= live && ring.live() < live + 24 + 1);
    }
}

/// The oldest entry can always re-enter at the tail once popped, however
/// full the ring is: the clock hand relies on it.
#[test]
fn a_popped_entry_fits_at_the_tail() -> Result<(), &'static str> {
    let mut ring = Ring::new(0, 40);
    let mut queue = VecDeque::new();
    for words in [7, 9, 5, 11, 8] {
        ring.push(words).ok_or("room")?;
        queue.push_back(words);
    }
    for _ in 0..1_000 {
        let words = queue.pop_front().ok_or("an entry")?;
        let from = ring.front().ok_or("a front")?;
        ring.pop(words, false);
        let to = ring.push(words).ok_or("room for the popped entry")?;
        assert!(
            to <= from || to >= from + words,
            "a forward copy from {from} to {to}"
        );
        queue.push_back(words);
    }
    Ok(())
}

#[test]
fn dead_words_leave_with_their_entry() -> Result<(), &'static str> {
    let mut ring = Ring::new(0, 10);
    ring.push(4).ok_or("room")?;
    ring.push(3).ok_or("room")?;
    ring.died(4);
    assert_eq!(ring.live(), 3);
    ring.pop(4, true);
    assert_eq!((ring.live(), ring.entries()), (3, 1));
    Ok(())
}

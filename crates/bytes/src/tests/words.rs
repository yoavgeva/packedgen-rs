use crate::words::{copy, hold, store, words_for};
use std::sync::atomic::AtomicU64;

#[test]
fn bytes_of_every_length_survive_a_round_trip() {
    let bytes: Vec<u8> = (0..200).map(|byte| byte ^ 0xa5).collect();
    for length in 0..bytes.len() {
        let bytes: Vec<u8> = bytes.iter().copied().take(length).collect();
        let words: Vec<_> = (0..words_for(length)).map(|_| AtomicU64::new(!0)).collect();
        store(&words, &bytes);
        assert!(hold(&words, &bytes), "{length}");
        let mut copied = vec![1, 2, 3];
        copied.resize(length, 9);
        copy(&words, &mut copied);
        assert_eq!(copied, bytes, "{length}");
    }
}

#[test]
fn a_change_of_any_byte_is_seen() {
    let bytes: Vec<u8> = (0..21).collect();
    let words: Vec<_> = (0..words_for(bytes.len()))
        .map(|_| AtomicU64::new(0))
        .collect();
    store(&words, &bytes);
    for changed in 0..bytes.len() {
        let other: Vec<u8> = bytes
            .iter()
            .enumerate()
            .map(|(index, byte)| if index == changed { byte ^ 1 } else { *byte })
            .collect();
        assert!(!hold(&words, &other), "{changed}");
    }
}

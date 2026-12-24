//! Random operation sequences checked against an exact model of the cache.
//!
//! The removal listener says which entries left and why, so a model that
//! applies each operation's intent and then the removals heard knows exactly
//! what the cache holds: every read, return value, length, weight, and
//! statistic is checked against it after every operation, and every shard's
//! table against its entries.

mod hashers;
mod model;
mod owners;
mod run;
mod seeds;
mod tables;

use std::time::Duration;

use super::convert::to_index;

/// Deadlines in the model are an hour from a write or a read.
const HOUR: Duration = Duration::from_secs(3_600);
/// The model's clock moves in jumps of 25 minutes, so it is never within
/// ten minutes of a deadline an hour from a whole jump, far past what the
/// real clock adds in a run.
const JUMP_MINUTES: u64 = 25;
const HOUR_MINUTES: u64 = 60;

/// xorshift64*, seeded per run.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn index(&mut self, bound: usize) -> usize {
        to_index(self.below(bound as u64))
    }

    fn pick<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.index(choices.len())]
    }
}

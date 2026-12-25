//! Runs of random operations, one per seed.

use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault};
use std::sync::Arc;

use crate::sharded_arena::MAX_WEIGHT;

use super::super::ShardedCacheBuilder;
use super::super::probes::{RELOCATIONS, WINDOW_EVICTIONS};
use super::hashers::{Clustered, Colliding};
use super::model::{ByWeight, Cache, Heard, Lifetime, Listener, Model, VERSIONED_ALIVE};
use super::run::{Exercised, Run};
use super::{HOUR, Rng};

/// The cache one seed draws.
#[derive(Clone, Copy, Debug)]
struct Shape {
    shards: usize,
    capacity: usize,
    max_capacity: usize,
    lifetime: Lifetime,
    limited: bool,
    keys: u64,
}

impl Shape {
    fn draw(rng: &mut Rng) -> Self {
        let shards = rng.pick(&[1_usize, 2, 4, 16]);
        let capacity = shards + rng.index(40 * shards);
        let max_capacity = capacity * rng.pick(&[1, 1, 3]);
        let lifetime = rng.pick(&[Lifetime::Forever, Lifetime::ToLive, Lifetime::ToIdle]);
        let limited = rng.below(2) == 0;
        let keys = (capacity as u64 * rng.pick(&[1, 2, 4]) / 2).max(4);
        Self {
            shards,
            capacity,
            max_capacity,
            lifetime,
            limited,
            keys,
        }
    }

    fn max_weight(&self) -> u64 {
        2 * self.capacity as u64
    }

    fn build<S: BuildHasher + Clone>(&self, hasher: &S, heard: &Heard) -> Cache<S> {
        let mut builder = ShardedCacheBuilder::new(self.capacity)
            .max_capacity(self.max_capacity)
            .shards(self.shards)
            .record_stats()
            .hasher(hasher.clone())
            .weighter(ByWeight)
            .removal_listener(Listener(Arc::clone(heard)));
        if self.limited {
            builder = builder.max_weight(self.max_weight());
        }
        match self.lifetime {
            Lifetime::Forever => builder,
            Lifetime::ToLive => builder.time_to_live(HOUR),
            Lifetime::ToIdle => builder.time_to_idle(HOUR),
        }
        .build()
    }
}

fn run<S: BuildHasher + Clone>(seed: u64, hasher: &S, steps: usize, exercised: &mut Exercised) {
    let mut rng = Rng::new(seed);
    let shape = Shape::draw(&mut rng);
    let heard = Heard::default();
    let alive = VERSIONED_ALIVE.get();
    let cache = shape.build(hasher, &heard);
    let mut run = Run {
        cache: &cache,
        heard,
        model: Model {
            entries: HashMap::new(),
            now: 0,
            lifetime: shape.lifetime,
            next_version: 0,
            evictions: 0,
            expirations: 0,
            hits: 0,
            misses: 0,
        },
        rng,
        keys: shape.keys,
        heavy: if shape.limited {
            shape.max_weight()
        } else {
            u64::from(MAX_WEIGHT)
        },
        exercised: Exercised::default(),
    };
    let (pairs, relocations) = (WINDOW_EVICTIONS.get(), RELOCATIONS.get());
    for step in 0..steps {
        // One run in ten pins past the slab region once, midway.
        let long_pin = !cfg!(miri) && seed.is_multiple_of(10) && step == steps / 2;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run.step(long_pin)));
        if let Err(panic) = result {
            eprintln!("seed {seed}, step {step}: {shape:?}");
            std::panic::resume_unwind(panic);
        }
    }
    exercised.evictions += run.model.evictions;
    exercised.expirations += run.model.expirations;
    exercised.refusals += run.exercised.refusals;
    exercised.loads_cached += run.exercised.loads_cached;
    exercised.replacements += run.exercised.replacements;
    exercised.resizes += run.exercised.resizes;
    exercised.pair_evictions += WINDOW_EVICTIONS.get() - pairs;
    exercised.relocations += RELOCATIONS.get() - relocations;
    exercised.overflowed += run.exercised.overflowed;
    drop(run);
    drop(cache);
    assert_eq!(
        VERSIONED_ALIVE.get(),
        alive,
        "seed {seed}: values leaked or dropped twice"
    );
}

const SEEDS: u64 = if cfg!(miri) { 2 } else { 300 };
const STEPS: usize = if cfg!(miri) { 150 } else { 2_000 };

/// Runs `SEEDS` seeds from `first` and checks that they evicted, expired,
/// refused, loaded, replaced, and resized, and that they relocated keys and
/// evicted from full bucket pairs as `relocates` and `fills_pairs` say.
fn run_seeds<S: BuildHasher + Clone>(first: u64, hasher: &S, relocates: bool, fills_pairs: bool) {
    let mut exercised = Exercised::default();
    for seed in first..first + SEEDS {
        run(seed, hasher, STEPS, &mut exercised);
    }
    if cfg!(miri) {
        // Too few steps to reach every path; the checks still ran.
        return;
    }
    let Exercised {
        evictions,
        expirations,
        refusals,
        loads_cached,
        replacements,
        resizes,
        pair_evictions,
        relocations,
        overflowed,
    } = &exercised;
    assert!(
        [
            evictions,
            expirations,
            refusals,
            loads_cached,
            replacements,
            resizes,
            overflowed
        ]
        .iter()
        .all(|count| **count > 0)
            && (*relocations > 0) == relocates
            && (*pair_evictions > 0) == fills_pairs,
        "{exercised:?}"
    );
}

#[test]
fn random_operations_match_the_model_the_listener_keeps() {
    // A fixed hasher, so a seed replays its run. Tables a fifth empty
    // rarely fill both of a key's buckets.
    run_seeds(
        0,
        &BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(),
        true,
        false,
    );
}

#[test]
fn random_operations_on_clustered_keys_match_the_model() {
    run_seeds(1_000, &Clustered, true, true);
}

#[test]
fn random_operations_on_one_bucket_pair_match_the_model() {
    // Every key shares both buckets, so none can move to make room.
    run_seeds(2_000, &Colliding, false, true);
}

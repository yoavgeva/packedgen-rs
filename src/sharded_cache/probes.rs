//! Counters and hooks through which tests watch and steer the cache's inner
//! steps.

thread_local! {
    pub(super) static WINDOW_EVICTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static RELOCATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static MAIN_RECORDS_EXAMINED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Runs once, when this thread is about to take a shard lock.
    pub(super) static BEFORE_SHARD_LOCK: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// Shard locks this thread has taken.
    pub(super) static SHARD_LOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Eviction prefetches this thread has issued.
    pub(super) static EVICTION_PREFETCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Keys this thread looked up in a frequency sketch without counting
    /// them.
    pub(super) static SKETCH_ESTIMATES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Hashes this thread spread to place a key in a frequency sketch.
    pub(super) static SKETCH_PLACEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Sketch words this thread loaded to read or raise a key's counters.
    pub(super) static SKETCH_LOADS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Retirements this thread queued through the loop over any number of
    /// removed entries.
    pub(super) static LOOPED_RETIREMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Runs once, when a search on this thread has loaded a bucket's tag
    /// word and has yet to load the handles of slots 0 to 7.
    pub(super) static AFTER_TAGS_LOAD: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// Runs once, when a search on this thread has loaded a bucket's meta
    /// word and has yet to load the handles of slots 8 and 9.
    pub(super) static AFTER_META_LOAD: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// Runs once, when a search on this thread has missed in a key's home
    /// and is about to search its alternate.
    pub(super) static BETWEEN_BUCKETS: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// Runs once, when a write on this thread has published a moving key
    /// in its alternate and has yet to clear it from its home.
    pub(super) static BETWEEN_RELOCATION_STEPS: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

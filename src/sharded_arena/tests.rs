//! Tests of the arena by itself, below the cache.

use std::error::Error;
use std::thread::JoinHandle;

mod epochs;
mod reclamation;
mod slots;

type TestResult = Result<(), Box<dyn Error>>;

/// What `thread` returned, once its thread-locals are destroyed too.
fn joined<T>(thread: JoinHandle<T>) -> Result<T, Box<dyn Error>> {
    thread.join().map_err(|_| "the thread panicked".into())
}

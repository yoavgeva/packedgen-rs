//! Tests of single modules. They live apart from the sources because the Loom
//! models in `tests/` build those sources with other atomics.

mod bucket;
mod entry;
mod gaps;
mod ghost;
mod layout;
mod queues;
mod ring;
mod shifts;
mod sketch;
mod space;
mod table;
mod words;

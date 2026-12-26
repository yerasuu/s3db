//! The order of an LSM table is the one its store decided: not the clocks of its
//! writers, nor who got to publish first. And a write is acknowledged where the table was
//! opened to do it.

mod acknowledge;
mod compaction;
mod fence;
mod scan;
mod store;

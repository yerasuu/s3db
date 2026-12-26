//! The order of an LSM table is the one its store decided: not the clocks of its
//! writers, nor who got to publish first.

mod fence;
mod scan;
mod store;

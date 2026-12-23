//! What the layers above `Backend` keep, lose or report when one storage
//! request fails or another writer lands in the middle of an operation.

mod blob;
mod coalescer;
mod collection_delete;
mod faulty;
mod names;
mod release;
mod ttl;
mod update_locks;

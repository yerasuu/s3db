//! What must not be written by a later sweep of the spool, when its caller was told that it
//! had failed.

mod backups;
mod blobs;
mod bucket;
mod config;
mod deletes;
mod helpers;
mod migrations;
mod queue;
mod tables;

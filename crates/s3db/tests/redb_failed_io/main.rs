//! After a read, write, resize or sync that fails, `redb` answers nothing more until its file is
//! closed and opened again. A disk that was full for a moment must not end what has one open.
#![cfg(target_env = "gnu")]

mod cache;
mod local;
mod shim;
mod spool;

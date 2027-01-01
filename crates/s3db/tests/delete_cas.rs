//! `Backend::delete_cas` through the public surface: both local engines, the
//! caching and retrying decorators, and a backend from outside this crate
//! that doesn't implement it.

use s3db::LocalBackend;

#[path = "delete_cas/cases.rs"]
mod cases;

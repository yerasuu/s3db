//! What `RetryBackend` answers when an attempt gets no reply and a later one is turned
//! down for good, as with a credential revoked in between: the refusal is of that last
//! attempt, and tells nothing about the one before.

use s3db::LocalBackend;

#[path = "retry_in_doubt/cases.rs"]
mod cases;

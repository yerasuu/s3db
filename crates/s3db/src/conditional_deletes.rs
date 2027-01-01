//! Whether [`Backend::delete_cas`] works at all on a backend, for a protocol that couldn't clean up after itself
//! without it and so mustn't start.
//!
//! Every driver of this crate can carry out a [`delete_marking`], if need be with a marker, and its decorators
//! forward it. So only what is from outside is asked, which costs a transaction a request there.
//!
//! It is asked each time: a `&dyn Backend` has nothing that tells it from another one for good. Not its address, which
//! the next one may get, and one that always refuses would then pass for one that had answered.

use crate::backend::{Backend, delete_marking};
use crate::cache::CachedBackend;
use crate::local::{FilesBackend, LocalBackend, RedbBackend};
use crate::request_cache::RequestCache;
use crate::resilience::{MeteredBackend, RetryBackend, ThrottledBackend};
use crate::s3::S3Backend;
use crate::spool::SpooledBackend;
use anyhow::{Context, Result};

/// One that no object has. In the form of those of S3, which may turn down anything else as malformed.
pub(crate) const NO_ETAG: &str = "\"00000000000000000000000000000000\"";

/// `backend` as a `T`, if it is one itself. A decorator from outside may forward [`Backend::as_any`] to what it wraps.
fn as_own<T: Backend>(backend: &dyn Backend) -> Option<&T> {
    let own = backend.as_any().downcast_ref::<T>()?;
    std::ptr::addr_eq(own, backend).then_some(own)
}

/// What `backend` wraps, if it is a decorator of this crate.
fn wrapped(backend: &dyn Backend) -> Option<&dyn Backend> {
    let inner = None
        .or_else(|| as_own::<CachedBackend>(backend).map(|own| &own.inner))
        .or_else(|| as_own::<RequestCache>(backend).map(|own| &own.inner))
        .or_else(|| as_own::<MeteredBackend>(backend).map(|own| &own.inner))
        .or_else(|| as_own::<RetryBackend>(backend).map(|own| &own.inner))
        .or_else(|| as_own::<ThrottledBackend>(backend).map(|own| &own.inner))
        .or_else(|| as_own::<SpooledBackend>(backend).map(|own| &own.inner))?;
    Some(inner.as_ref())
}

fn is_own_driver(backend: &dyn Backend) -> bool {
    as_own::<S3Backend>(backend).is_some()
        || as_own::<LocalBackend>(backend).is_some()
        || as_own::<FilesBackend>(backend).is_some()
        || as_own::<RedbBackend>(backend).is_some()
}

/// Whether `backend` is a driver of this crate, or only decorators of this crate are between it and one.
fn is_all_own(mut backend: &dyn Backend) -> bool {
    while let Some(inner) = wrapped(backend) {
        backend = inner;
    }
    is_own_driver(backend)
}

/// Before a protocol that keeps its records under `prefix` writes the first of them. `refusal` says what it needs the
/// deletes for.
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if [`Backend::delete_cas`] always refuses. Also when that can't be told.
pub(crate) async fn ensure_conditional_deletes(
    backend: &dyn Backend,
    prefix: &str,
    refusal: &'static str,
) -> Result<()> {
    if is_all_own(backend) {
        return Ok(());
    }
    // Nothing is ever there. Whatever the answer, that there is one is what counts.
    let key = format!("{prefix}/.delete-check.json");
    let _ = delete_marking(backend, &key, NO_ETAG).await.context(refusal)?;
    Ok(())
}

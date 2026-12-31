//! Whether [`Backend::delete_cas`] works at all on a backend, for a protocol that couldn't clean up after itself
//! without it and so mustn't start.
//!
//! Every driver of this crate can carry out a [`delete_marking`], if need be with a marker, and its decorators
//! forward it. So only what is from outside is asked, and only until it has given an answer: a transaction costs
//! no request more.

use crate::backend::{Backend, delete_marking};
use crate::cache::CachedBackend;
use crate::local::{FilesBackend, LocalBackend, RedbBackend};
use crate::request_cache::RequestCache;
use crate::resilience::{MeteredBackend, RetryBackend, ThrottledBackend};
use crate::s3::S3Backend;
use crate::spool::SpooledBackend;
use anyhow::{Context, Result};
use std::any::TypeId;
use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

/// One that no object has. In the form of those of S3, which may turn down anything else as malformed.
pub(crate) const NO_ETAG: &str = "\"00000000000000000000000000000000\"";

/// Which backends from outside this crate have deleted on condition, or could have.
///
/// By their address, since a `&dyn Backend` has nothing else that tells two apart. Another one of the same type can
/// be given the address of one that is gone, and is then taken for it. Hence only the good answers are
/// here: a wrong one leaves a transaction without this check, and never refuses one that would have worked.
static PROVEN: Mutex<Option<HashSet<(usize, TypeId)>>> = Mutex::new(None);

/// Past this many it starts again, for an application that makes a decorator for each request.
const MAX_PROVEN: usize = 1024;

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

/// Which one of [`PROVEN`] tells of `backend`: the first from outside this crate, looking from the top. `None` if there
/// is none, all the way to the driver.
fn outsider(mut backend: &dyn Backend) -> Option<(usize, TypeId)> {
    while let Some(inner) = wrapped(backend) {
        backend = inner;
    }
    if is_own_driver(backend) {
        return None;
    }
    let address = std::ptr::from_ref(backend).cast::<()>().addr();
    Some((address, backend.as_any().type_id()))
}

/// Before a protocol that keeps its records under `prefix` writes the first of them. `refusal` says what it needs the
/// deletes for.
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if [`Backend::delete_cas`] always refuses. Also when that can't be told, and then the
/// next call asks again.
pub(crate) async fn ensure_conditional_deletes(
    backend: &dyn Backend,
    prefix: &str,
    refusal: &'static str,
) -> Result<()> {
    let Some(outsider) = outsider(backend) else {
        return Ok(());
    };
    let is_proven = |proven: &Option<HashSet<_>>| proven.as_ref().is_some_and(|proven| proven.contains(&outsider));
    if is_proven(&PROVEN.lock().unwrap_or_else(PoisonError::into_inner)) {
        return Ok(());
    }
    // Nothing is ever there. Whatever the answer, that there is one is what counts.
    let key = format!("{prefix}/.delete-check.json");
    let _ = delete_marking(backend, &key, NO_ETAG).await.context(refusal)?;
    let mut proven = PROVEN.lock().unwrap_or_else(PoisonError::into_inner);
    let proven = proven.get_or_insert_default();
    if proven.len() >= MAX_PROVEN {
        proven.clear();
    }
    proven.insert(outsider);
    Ok(())
}

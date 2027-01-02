//! Whether [`Backend::delete_cas`] works at all on a backend, for a protocol that couldn't clean up after itself
//! without it and so mustn't start.
//!
//! Every driver of this crate can carry out a [`delete_marking`], if need be with a marker, and its decorators
//! forward it. So only what is from outside is asked, which costs a transaction a request there.
//!
//! It is asked each time, unless it keeps a [`DeleteCasCheck`]: a `&dyn Backend` has nothing that tells it from another
//! one for good. Not its address, which the next one may get, and one that always refuses would then pass for one that
//! had answered.

use crate::backend::{Backend, Cas, delete_marking, reaching_own_driver};
use crate::cache::CachedBackend;
use crate::local::{FilesBackend, LocalBackend, RedbBackend};
use crate::request_cache::RequestCache;
use crate::resilience::{MeteredBackend, RetryBackend, ThrottledBackend};
use crate::s3::S3Backend;
use crate::spool::SpooledBackend;
use anyhow::{Context, Result};
use std::any::{Any, TypeId};
use std::sync::OnceLock;

/// One that no object has. In the form of those of S3, which may turn down anything else as malformed.
///
/// [`RetryBackend`] knows by it that the caller is only asking. An argument gets there through any decorator, also one
/// from outside that makes the call from another task.
pub(crate) const NO_ETAG: &str = "\"00000000000000000000000000000000\"";

/// Where a [`Backend`] from outside this crate keeps that its [`Backend::delete_cas`] has been seen to work, so that it
/// isn't asked again before every transaction. See [`Backend::delete_cas_check`].
///
/// Only this crate writes to it, and only once the backend has answered. It can't be cloned, since a copy would speak
/// for a backend that nobody has asked.
#[derive(Debug, Default)]
pub struct DeleteCasCheck {
    /// The type of the backend that answered: a newtype that gives the state of its only field has that one's address,
    /// and a `delete_cas` of its own.
    answered: OnceLock<TypeId>,
}

impl DeleteCasCheck {
    /// The state of `backend`, if it is part of it. A decorator that gives the one of what it wraps would otherwise pass
    /// for checked, with a `delete_cas` that may refuse all the same.
    fn of(backend: &dyn Backend) -> Option<&Self> {
        let check = backend.delete_cas_check()?;
        let start = std::ptr::from_ref(backend).addr();
        let offset = std::ptr::from_ref(check).addr().checked_sub(start)?;
        (offset < size_of_val(backend)).then_some(check)
    }
}

/// The type of `backend` itself, whatever its [`Backend::as_any`] gives.
fn type_of(backend: &dyn Backend) -> TypeId {
    let any: &dyn Any = backend;
    any.type_id()
}

/// `backend` as a `T`, if it is one itself. Not by [`Backend::as_any`], which a decorator from outside may forward to what
/// it wraps: its own `delete_cas` would be passed over.
fn as_own<T: Backend>(backend: &dyn Backend) -> Option<&T> {
    let any: &dyn Any = backend;
    any.downcast_ref()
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

/// What is left of `backend` without the decorators of this crate around it, which all pass a `delete_cas` on.
fn undecorated(mut backend: &dyn Backend) -> &dyn Backend {
    while let Some(inner) = wrapped(backend) {
        backend = inner;
    }
    backend
}

/// Asks whether `key`, at which nothing is ever stored, can be deleted conditionally.
///
/// Nothing has [`NO_ETAG`], so a `Cas::Ok` is never a true answer. A retry decorator from outside gives one if it takes a
/// refusal that followed a failure for a delete that was done, since the key isn't there. So it is asked once more,
/// and a refusal then counts.
pub(crate) async fn ask_conditional_delete(backend: &dyn Backend, key: &str) -> Result<Cas> {
    match delete_marking(backend, key, NO_ETAG).await? {
        Cas::Ok => delete_marking(backend, key, NO_ETAG).await,
        Cas::Conflict => Ok(Cas::Conflict),
    }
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
    let asked = undecorated(backend);
    let state = DeleteCasCheck::of(asked);
    if state.is_some_and(|state| state.answered.get() == Some(&type_of(asked))) {
        return Ok(());
    }
    // Nothing is ever there. Whatever the answer, that there is one is what counts.
    let key = format!("{prefix}/.delete-check.json");
    let check = ask_conditional_delete(backend, &key);
    let answer = if is_own_driver(asked) {
        // Without a request.
        reaching_own_driver(check).await
    } else {
        check.await
    };
    // A `Cas::Ok` given twice is let through, as one to turn down would be a guess, but it mustn't be remembered.
    if let (Cas::Conflict, Some(state)) = (answer.context(refusal)?, state) {
        state.answered.get_or_init(|| type_of(asked));
    }
    Ok(())
}

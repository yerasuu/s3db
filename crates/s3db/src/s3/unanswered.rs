//! Changes that got no answer, and that the store may still carry out.
//!
//! An attempt that times out, or whose connection breaks, says nothing about its request: that may be held up on its
//! way, and land over whatever the key has by then, long after its caller was told that it failed, or that a later
//! attempt succeeded. A conditional write can't do harm like that, as its condition won't hold any more. The rest is
//! noted here for as long as it may take, see [`MAY_STILL_LAND`], and what comes next to the key goes by it:
//!
//! | without an answer | what is written later | what is deleted later |
//! |---|---|---|
//! | a plain delete | refused: it would be deleted | goes on: the key ends up absent in any order |
//! | an upload without a condition | refused: it would be replaced | refused: it would come back |
//! | a creation | goes on: the creation finds the key taken | leaves a [`super::marker`], which keeps the key taken |
//! | a creation over a marker | goes on | has to remove the object: a marker is what it waits for |
//! | a replacement | goes on | goes on |
//!
//! What other driver objects of this machine sent, in other processes or before a restart, is known if they are told of
//! the same spool directory, see [`crate::landing::Shared`]. Nothing is without one, nor of what other machines sent.
//!
//! [`MAY_STILL_LAND`]: crate::landing::MAY_STILL_LAND

use crate::backend::permanent;
use crate::error::ErrorKind;
use crate::landing::{Note, REPEATED_AFTER, Shared, time_left};
use anyhow::Result;
use aws_sdk_s3::config::ConfigBag;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::{
    BeforeTransmitInterceptorContextRef, Error, FinalizerInterceptorContextRef,
};
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::orchestrator::OrchestratorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// How much memory the notes may take. What needs one is refused before it is sent if there is no room, so none is ever
/// forgotten. It takes over a hundred thousand keys without an answer within half an hour.
const MAX_BYTES: usize = 64 * 1024 * 1024;
/// What the notes of a key take besides the key, by far.
const NOTE_BYTES: usize = 256;
/// How often those that can't land any more are looked for while there is room.
const TIDY_EVERY: Duration = Duration::from_secs(60);

/// What a request may do if it lands late. The names are in the files of [`crate::landing::Shared`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Kind {
    /// It deletes whatever is there.
    Delete,
    /// It stores a value over whatever is there.
    #[cfg_attr(
        not(feature = "streaming"),
        allow(dead_code, reason = "only streamed uploads have no condition")
    )]
    Store,
    /// It stores a value if there is nothing, not even a marker.
    Create,
    /// It stores a value if there is a marker. All of them have the same etag.
    CreateOverMarker,
    /// [`Self::Create`], of a key that nobody expects a marker at, see [`crate::backend::never_deleted`].
    CreateForGood,
    /// It only replaces the version it names.
    Replace,
}

/// How a key can be deleted so that nothing without an answer brings it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Removal {
    Any,
    /// Something has to stay in its place.
    LeavingMarker,
    /// Nothing may stay in its place.
    LeavingNothing,
}

/// The last one of a kind.
struct Noted {
    kind: Kind,
    at: Instant,
    /// When it was last written for others to see.
    shared: Option<Instant>,
}

#[derive(Default)]
struct Notes {
    /// The last one of each kind, for each key.
    by_key: HashMap<String, Vec<Noted>>,
    /// What `by_key` takes, and what the requests under way may add to it.
    bytes: usize,
    tidied: Option<Instant>,
    /// When the last creation was for which there was no room.
    unnoted_creation: Option<Instant>,
    /// When the last one of another process was that does harm to what is written, and for which there was no room.
    unnoted_change: Option<Instant>,
    /// When the last request was that stores a value, of any kind.
    last_store: Option<Instant>,
    /// When each was last written for others to see.
    shared_creation: Option<Instant>,
    shared_store: Option<Instant>,
}

/// Those of a driver.
#[derive(Clone, Default)]
pub(super) struct Unanswered {
    notes: Arc<Mutex<Notes>>,
    /// One for each spool directory that the driver is under.
    shared: Arc<Mutex<Vec<Arc<Shared<Kind>>>>>,
}

/// Whether to write what was last written at `shared` again, and says so there.
fn is_due(shared: &mut Option<Instant>, now: Instant) -> bool {
    let is_due = shared.is_none_or(|last| now.saturating_duration_since(last) >= REPEATED_AFTER);
    if is_due {
        *shared = Some(now);
    }
    is_due
}

fn cost(key: &str) -> usize {
    key.len() + NOTE_BYTES
}

impl Notes {
    /// Takes out those that can't land any more.
    fn tidy(&mut self) {
        let mut freed = 0;
        self.by_key.retain(|key, of_key| {
            of_key.retain(|noted| time_left(noted.at).is_some());
            let is_kept = !of_key.is_empty();
            freed += if is_kept { 0 } else { cost(key) };
            is_kept
        });
        self.bytes = self.bytes.saturating_sub(freed);
        self.tidied = Some(Instant::now());
    }

    /// For how long one of `kind` may still land at `key`.
    fn left(&self, key: &str, kind: Kind) -> Option<Duration> {
        let of_key = self.by_key.get(key)?;
        time_left(of_key.iter().find(|noted| noted.kind == kind)?.at)
    }

    /// Makes room for `bytes`, or fails with how much was there.
    fn reserve(&mut self, bytes: usize) -> Result<(), usize> {
        let is_due = self.tidied.is_none_or(|tidied| tidied.elapsed() > TIDY_EVERY);
        if !self.by_key.is_empty() && (is_due || self.bytes.saturating_add(bytes) > MAX_BYTES) {
            self.tidy();
        }
        if self.bytes.saturating_add(bytes) > MAX_BYTES {
            return Err(self.bytes);
        }
        self.bytes += bytes;
        Ok(())
    }

    /// Notes that a request got no answer. It has `reserved` for all of `keys`, or nothing. Returns what others don't
    /// know of yet.
    fn note(&mut self, keys: &[String], kind: Kind, reserved: usize, at: Instant) -> Vec<Note<Kind>> {
        let now = Instant::now();
        // What is known from another process may count for longer.
        if kind != Kind::Delete {
            self.last_store = self.last_store.max(Some(at));
        }
        let of_any = |is_due: bool| is_due.then_some(Note { key: None, kind, at }).into_iter().collect();
        if kind == Kind::Replace {
            return of_any(is_due(&mut self.shared_store, now));
        }
        if reserved == 0 {
            self.unnoted_creation = self.unnoted_creation.max(Some(at));
            return of_any(is_due(&mut self.shared_creation, now));
        }
        let mut unshared = Vec::new();
        for key in keys {
            // Twice if a request names it twice, which `reserved` counts.
            let noted = self.noted(key, kind, at);
            noted.at = noted.at.max(at);
            if is_due(&mut noted.shared, now) {
                let key = Some(key.clone());
                unshared.push(Note { key, kind, at });
            }
        }
        unshared
    }

    /// The last one of `kind` at `key`, now with that `at` if there was none.
    fn noted(&mut self, key: &str, kind: Kind, at: Instant) -> &mut Noted {
        if !self.by_key.contains_key(key) {
            self.bytes += cost(key);
        }
        let of_key = self.by_key.entry(key.to_string()).or_default();
        let found = of_key.iter().position(|noted| noted.kind == kind);
        let found = found.unwrap_or_else(|| {
            of_key.push(Noted { kind, at, shared: None });
            of_key.len() - 1
        });
        &mut of_key[found]
    }

    /// Takes one of another process in.
    fn learn(&mut self, Note { key, kind, at }: Note<Kind>) {
        if kind != Kind::Delete {
            self.last_store = self.last_store.max(Some(at));
        }
        if kind == Kind::Replace {
            return;
        }
        if let Some(key) = key {
            let has_room = self.by_key.contains_key(&key) || self.reserve(cost(&key)).is_ok();
            if has_room {
                if !self.by_key.contains_key(&key) {
                    // Counted once more by what follows.
                    self.bytes = self.bytes.saturating_sub(cost(&key));
                }
                let noted = self.noted(&key, kind, at);
                noted.at = noted.at.max(at);
                return;
            }
        }
        let unnoted = match kind {
            Kind::Delete | Kind::Store => &mut self.unnoted_change,
            _ => &mut self.unnoted_creation,
        };
        *unnoted = (*unnoted).max(Some(at));
    }

    /// All that may still land.
    fn all(&self) -> Vec<Note<Kind>> {
        let of_any = [
            (Kind::Replace, self.last_store),
            (Kind::Create, self.unnoted_creation),
            (Kind::Store, self.unnoted_change),
        ];
        let of_any = of_any.into_iter().filter_map(|(kind, at)| {
            Some(Note {
                key: None,
                kind,
                at: at?,
            })
        });
        let of_keys = self.by_key.iter().flat_map(|(key, of_key)| {
            of_key.iter().map(|noted| Note {
                key: Some(key.clone()),
                kind: noted.kind,
                at: noted.at,
            })
        });
        let all = of_any.chain(of_keys);
        all.filter(|note| time_left(note.at).is_some()).collect()
    }
}

/// Permanent, so that nobody repeats it for nothing or takes it for a failure of the store.
fn refused(what: std::fmt::Arguments<'_>, left: Duration) -> anyhow::Error {
    ErrorKind::Conflict.tag(permanent(anyhow::anyhow!(
        "{what}. It can't any more in {} seconds: try again then",
        left.as_secs() + 1
    )))
}

impl Unanswered {
    fn lock(&self) -> MutexGuard<'_, Notes> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shared(&self) -> Vec<Arc<Shared<Kind>>> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Has these known to the others that are told of the spool directory `root` for the store `owner`, and the other
    /// way round.
    pub(super) fn share(&self, root: &Path, owner: &str) {
        let mut all = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        if all.iter().any(|shared| shared.is_at(root)) {
            return;
        }
        let shared = Shared::new(root, owner);
        // Usually none, as this is called before the driver is used.
        shared.write(&self.lock().all());
        all.push(Arc::new(shared));
    }

    /// Learns what others have noted by now. Call it once before going by what is here for any number of keys.
    pub(super) async fn look(&self) {
        for shared in self.shared() {
            let unanswered = self.clone();
            shared.read_new(move |note| unanswered.lock().learn(note)).await;
        }
    }

    /// Call it before storing anything at `key`.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`] if it could be lost to a request without an answer.
    pub(super) fn ensure_would_stay(&self, key: &str) -> Result<()> {
        let notes = self.lock();
        let harmful = [(Kind::Delete, "delete"), (Kind::Store, "upload")];
        let harmful = harmful.map(|(kind, what)| Some((notes.left(key, kind)?, what)));
        let unnoted = notes.unnoted_change.and_then(time_left);
        let unnoted = unnoted.map(|left| (left, "change (one of too many to know which)"));
        match harmful.into_iter().flatten().chain(unnoted).max() {
            None => Ok(()),
            Some((left, what)) => Err(refused(
                format_args!(
                    "{key}: nothing was written: the store never answered an earlier {what} of this key, and may still \
                     carry it out, over what is written now"
                ),
                left,
            )),
        }
    }

    /// How `key` can be deleted.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`] if a request without an answer could bring it back either way.
    pub(super) fn removal(&self, key: &str) -> Result<Removal> {
        let notes = self.lock();
        let left = |kind| notes.left(key, kind);
        let unnoted = notes.unnoted_creation.max(notes.unnoted_change).and_then(time_left);
        // Whatever is done, one of these brings the key back.
        let stored = [left(Kind::Store), left(Kind::CreateForGood), unnoted];
        let (created, over_marker) = (left(Kind::Create), left(Kind::CreateOverMarker));
        // This one would take the marker away.
        let clash = created.filter(|_| left(Kind::Delete).is_some());
        let both = created.and_then(|created| Some(created.min(over_marker?)));
        if let Some(left) = stored.into_iter().chain([clash, both]).flatten().max() {
            return Err(refused(
                format_args!(
                    "{key}: nothing was deleted: the store never answered an earlier write of this key, and may still \
                     carry it out, which would bring the key back"
                ),
                left,
            ));
        }
        Ok(match (created, over_marker) {
            (Some(_), _) => Removal::LeavingMarker,
            (None, Some(_)) => Removal::LeavingNothing,
            (None, None) => Removal::Any,
        })
    }

    /// The keys under `prefix` that a request without an answer may still store a value at where there is none.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`] if there was no room to note one: it could be of any key.
    pub(super) fn created_under(&self, prefix: &str) -> Result<Vec<String>> {
        let notes = self.lock();
        if let Some(left) = notes.unnoted_creation.max(notes.unnoted_change).and_then(time_left) {
            return Err(refused(
                format_args!(
                    "{prefix}: nothing was deleted: the store never answered some earlier writes, of too many keys to \
                     know which, and may still carry them out, which would bring keys back"
                ),
                left,
            ));
        }
        let may_create =
            |noted: &Noted| !matches!(noted.kind, Kind::Delete | Kind::Replace) && time_left(noted.at).is_some();
        let under = notes.by_key.iter().filter(|(key, _)| key.starts_with(prefix));
        let created = under.filter(|(_, of_key)| of_key.iter().any(may_create));
        Ok(created.map(|(key, _)| key.clone()).collect())
    }

    /// The refusal of a delete of `key` that would have to leave nothing, by a driver that can't without a risk.
    pub(super) fn needs_marker_gone(&self, key: &str) -> anyhow::Error {
        let left = self.lock().left(key, Kind::CreateOverMarker).unwrap_or_default();
        refused(
            format_args!(
                "{key}: nothing was deleted: the store never answered an earlier write of this key, and may still carry \
                 it out over the marker that a conditional delete leaves on this endpoint, which would bring the key back"
            ),
            left,
        )
    }

    /// Fails while the store may still store something that was sent to it.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`].
    pub(super) fn ensure_nothing_to_store(&self) -> Result<()> {
        match self.lock().last_store.and_then(time_left) {
            None => Ok(()),
            Some(left) => Err(refused(
                format_args!("nothing was done: the store never answered an earlier write, and may still carry it out"),
                left,
            )),
        }
    }

    /// For a request of `kind` that is about to be sent, once or several times. While `is_whole` says that its body
    /// wasn't sent to the end, the store has nothing to carry out.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Overloaded`] if there would be no room to note a request that could do harm. A creation goes on: if
    /// it gets no answer then, every delete is refused instead.
    pub(super) fn begin(
        &self,
        keys: Arc<[String]>,
        kind: Kind,
        is_whole: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Flight> {
        let needed = match kind {
            Kind::Replace => 0,
            _ => keys.iter().map(|key| cost(key)).sum(),
        };
        let reserved = match self.lock().reserve(needed) {
            Ok(()) => needed,
            Err(_) if matches!(kind, Kind::Create | Kind::CreateOverMarker | Kind::CreateForGood) => 0,
            Err(taken) => {
                return Err(ErrorKind::Overloaded.tag(permanent(anyhow::anyhow!(
                    "nothing was sent: {taken} bytes of memory are taken by the keys of deletes and uploads that the \
                     store hasn't answered and may still carry out. They are given back within 31 minutes"
                ))));
            }
        };
        Ok(Flight(Arc::new(Sent {
            unanswered: self.clone(),
            keys,
            kind,
            reserved,
            is_under_way: AtomicBool::new(false),
            is_whole: Box::new(is_whole),
        })))
    }

    #[cfg(test)]
    fn note(&self, key: &str, kind: Kind, at: Instant) {
        self.lock().note(&[key.to_string()], kind, cost(key), at);
    }
}

struct Sent {
    unanswered: Unanswered,
    keys: Arc<[String]>,
    kind: Kind,
    reserved: usize,
    /// Whether an attempt was sent and hasn't ended.
    is_under_way: AtomicBool,
    is_whole: Box<dyn Fn() -> bool + Send + Sync>,
}

impl Sent {
    fn has_no_answer(&self) {
        if !(self.is_whole)() {
            return;
        }
        let at = Instant::now();
        let unshared = self.unanswered.lock().note(&self.keys, self.kind, self.reserved, at);
        for shared in self.unanswered.shared() {
            shared.write(&unshared);
        }
        tracing::debug!(
            target: "s3db::s3",
            kind = ?self.kind,
            keys = self.keys.len(),
            "a request got no answer, and may still be carried out"
        );
    }
}

impl Drop for Sent {
    fn drop(&mut self) {
        let mut notes = self.unanswered.lock();
        notes.bytes = notes.bytes.saturating_sub(self.reserved);
    }
}

/// A request from before it is sent until nobody waits for it any more. Dropped before its answer, as when its caller
/// gives up on it, it is noted as one without.
pub(super) struct Flight(Arc<Sent>);

impl Flight {
    /// Follows the attempts of the request, as an interceptor of it.
    pub(super) fn attempts(&self) -> Attempts {
        Attempts(Arc::clone(&self.0))
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if self.0.is_under_way.swap(false, Ordering::Relaxed) {
            self.0.has_no_answer();
        }
    }
}

#[derive(Clone)]
pub(super) struct Attempts(Arc<Sent>);

impl std::fmt::Debug for Attempts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Attempts").field(&self.0.kind).finish()
    }
}

#[dyn_dispatch_hint]
impl Intercept for Attempts {
    fn name(&self) -> &'static str {
        "Unanswered"
    }

    fn read_before_transmit(
        &self,
        _: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.0.is_under_way.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let is_answered = match context.output_or_error() {
            Some(Ok(_)) => true,
            Some(Err(error)) if error.is_operation_error() => !context
                .response()
                .is_some_and(|response| is_of_a_gateway(response.status().as_u16())),
            // Also an answer that broke off: the status comes first, and a batch may go on after it.
            Some(Err(error)) => was_never_sent(error),
            None => false,
        };
        if self.0.is_under_way.swap(false, Ordering::Relaxed) && !is_answered {
            self.0.has_no_answer();
        }
        Ok(())
    }
}

/// Whether a proxy says with `status` that it got no usable answer from the store itself. Those over 511 are
/// Cloudflare's, which R2 is behind.
fn is_of_a_gateway(status: u16) -> bool {
    matches!(status, 502 | 504 | 520..=524)
}

/// Whether there was no connection to send the request over.
fn was_never_sent(error: &OrchestratorError<Error>) -> bool {
    let Some(error) = error.as_connector_error() else {
        return false;
    };
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if let Some(client) = cause.downcast_ref::<hyper_util::client::legacy::Error>() {
            return client.is_connect();
        }
        source = cause.source();
    }
    false
}

#[cfg(test)]
#[path = "../../tests/unit/unanswered.rs"]
mod tests;

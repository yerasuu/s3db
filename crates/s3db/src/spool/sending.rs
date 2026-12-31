//! Changes on their way to the store: every write and delete of a [`super::SpooledBackend`].
//!
//! A request that was sent may be applied whoever waits for its answer, and only its answer tells when that can't
//! happen any more. So one that is given up, by dropping its future, goes on to its end in a task of its own,
//! and whatever has to be held until then is: the mark that [`WriteSpool::writes_ended`] waits for, and the claims
//! of the queued writes that it sends or makes too old.
//!
//! One that has no condition could then land over what was stored after its caller gave up on it, so what comes
//! next to its keys waits for it. See [`Change::waits_for`].
//!
//! It can't go on once its runtime is shut down, and the store may apply it all the same. That is noted, see
//! [`CutOffs`], and what was held is let go of. There is no end to wait for then, only the time after which it can't
//! land any more, so what it could undo is refused until that has passed. Others that share the directory are told, see
//! [`NotedCutOffs`].

use super::pulse::{self, Pulse, Waiting};
use super::{Claim, Claims, PendingWrite, WRITING, WriteSpool, random_op_id};
use crate::error::{check, fail};
use crate::landing::{Note, Shared, time_left};
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

/// How much memory the changes that were given up may take before no other is begun. While the store
/// doesn't answer, a caller that gives up on each and tries again would otherwise fill it.
const MAX_GIVEN_UP_BYTES: usize = 256 * 1024 * 1024;
/// What a change takes besides its bodies and keys, by far.
const CHANGE_OVERHEAD: usize = 16 * 1024;

/// What is known of a change to the store before it is sent.
pub(super) struct Change {
    pub(super) keys: Arc<[String]>,
    /// How many bytes of values it has in memory.
    pub(super) len: usize,
    pub(super) kind: Kind,
}

/// What a change may do to others of its keys, if it lands after them. The names are in the files of
/// [`crate::landing::Shared`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Kind {
    /// It stores a value if there is nothing. So it undoes no other write, but it does undo a delete.
    Create,
    /// It only replaces the versions it names, so it undoes nothing.
    Replace,
    /// It only deletes the version it names, so it undoes nothing. What was sent before it mustn't bring the key back.
    Remove,
    /// The same, but nobody asked for the key to be without a value: see [`crate::backend::taking_back`].
    TakeBack,
    /// It only deletes, whatever is there.
    Delete,
    /// It stores a value over whatever is there, or does different things to its keys.
    Unconditional,
}

impl Kind {
    /// That of a write that expects `expected_etag`.
    pub(super) fn of_put(expected_etag: Option<&str>) -> Self {
        match expected_etag {
            None => Kind::Create,
            Some(_) => Kind::Replace,
        }
    }

    /// Whether it does what it does to any version.
    fn has_no_condition(self) -> bool {
        matches!(self, Kind::Delete | Kind::Unconditional)
    }

    /// Whether it may leave a value where there was none.
    pub(super) fn may_create(self) -> bool {
        matches!(self, Kind::Create | Kind::Unconditional)
    }
}

impl Change {
    /// The delivery of a queued write.
    pub(super) fn delivery(pending: &PendingWrite) -> Self {
        Change {
            keys: Arc::new([pending.key.clone()]),
            len: pending.body.len(),
            kind: Kind::of_put(pending.expected_etag.as_deref()),
        }
    }

    /// Whether this one can't be sent before `late`, of the same key, has ended. Between two with a condition the
    /// store tells which came first, and whoever tries a write again must not depend on the answer to the one
    /// before.
    ///
    /// A delete waits for all of them, though only a creation brings the key back: they end soon, and where an etag is a
    /// hash of the body, one that names a version could still take the same bytes written again after the delete.
    fn waits_for(&self, late: &Late) -> bool {
        match self.kind {
            Kind::TakeBack => false,
            Kind::Create | Kind::Replace => late.kind.has_no_condition(),
            Kind::Remove | Kind::Delete | Kind::Unconditional => true,
        }
    }

    /// Whether this one comes to the same if one of `cut_off`, of the same key, lands after it. A repeated delete does:
    /// the key ends without a value in any order.
    fn stands_before(&self, cut_off: Kind) -> bool {
        match self.kind {
            Kind::TakeBack => true,
            Kind::Create | Kind::Replace => !cut_off.has_no_condition(),
            Kind::Remove | Kind::Delete => !cut_off.may_create(),
            Kind::Unconditional => false,
        }
    }
}

/// Where the changes that were cut off are noted for others that share the directory. `None` if the driver does that
/// itself, as `s3` and `r2`: it knows which of them were sent at all, and what can be done in spite of them, so whoever
/// goes by what it says is kept from less.
pub(super) type NotedCutOffs = Option<Arc<Shared<Kind>>>;

/// What the names of its files start with. Such a directory is of one store alone.
pub(super) const CUT_OFF: &str = "cut-off";

/// The changes that were cut off by the end of their runtime, which leaves nobody to be told how they ended.
#[derive(Default)]
pub(super) struct CutOffs {
    /// When the last one was.
    last: Option<Instant>,
    /// When the last one of each kind was, for each key.
    by_key: HashMap<String, Vec<(Kind, Instant)>>,
    /// When those that can't land any more were last taken out of `by_key`.
    tidied: Option<Instant>,
}

impl CutOffs {
    pub(super) fn note(&mut self, keys: &[String], kind: Kind, at: Instant) {
        // Not each time: a shutdown can cut off any number of them at once.
        if self.tidied.is_none_or(|tidied| time_left(tidied).is_none()) {
            self.by_key.retain(|_, of_key| {
                of_key.retain(|(_, at)| time_left(*at).is_some());
                !of_key.is_empty()
            });
            self.tidied = Some(Instant::now());
        }
        // That of another process may be earlier than what is known here.
        self.last = self.last.max(Some(at));
        for key in keys {
            let of_key = self.by_key.entry(key.clone()).or_default();
            match of_key.iter_mut().find(|(other, _)| *other == kind) {
                Some((_, last)) => *last = at.max(*last),
                None => of_key.push((kind, at)),
            }
        }
    }

    /// The key at which one may land after `change` and undo it for longest, and for how long.
    fn after<'a>(&self, change: &'a Change) -> Option<(&'a str, Duration)> {
        self.last.and_then(time_left)?;
        let of_keys = change.keys.iter().filter_map(|key| {
            let undoing = self
                .by_key
                .get(key)?
                .iter()
                .filter(|(kind, _)| !change.stands_before(*kind));
            let left = undoing.filter_map(|(_, at)| time_left(*at)).max()?;
            Some((key.as_str(), left))
        });
        of_keys.max_by_key(|(_, left)| *left)
    }

    /// The keys under `prefix` that one may still create, each with for how long.
    fn creations_under(&self, prefix: &str) -> impl Iterator<Item = (&str, Duration)> {
        let under = self.by_key.iter().filter(move |(key, _)| key.starts_with(prefix));
        under.filter_map(|(key, of_key)| {
            let creating = of_key.iter().filter(|(kind, _)| kind.may_create());
            Some((key.as_str(), creating.filter_map(|(_, at)| time_left(*at)).max()?))
        })
    }
}

/// A change that was given up and hasn't ended.
pub(super) struct Late {
    kind: Kind,
    /// Of the task that goes on with it.
    pulse: Arc<Pulse>,
}

/// Those of each key.
pub(super) type LateByKey = HashMap<String, Vec<Arc<Late>>>;

type Work<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

/// A change that was begun. Dropping it before it ends doesn't stop it.
pub(super) struct Sending<T: Send + 'static> {
    /// `None` once it ends, or if it panicked.
    work: Option<Work<T>>,
    change: Change,
    claims: Arc<Claims>,
    runtime: Handle,
    /// Of the call that began it. The task that goes on with it takes this over, with what it holds.
    pulse: Arc<Pulse>,
}

impl<T: Send + 'static> Future for Sending<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // Out of its place meanwhile: nobody can go on with one that panics.
        let Some(mut work) = self.work.take() else {
            return Poll::Ready(Err(anyhow::anyhow!("the change had ended already")));
        };
        let polled = work.as_mut().poll(context);
        if polled.is_pending() {
            self.work = Some(work);
        }
        polled
    }
}

impl<T: Send + 'static> Drop for Sending<T> {
    fn drop(&mut self) {
        let Some(work) = self.work.take() else {
            return;
        };
        let rest = Rest {
            work,
            _given_up: GivenUp::new(&self.claims, &self.change, &self.pulse),
        };
        let rest = async move {
            // All of it, for the order in which it is dropped.
            let mut rest = rest;
            if let Err(e) = rest.work.as_mut().await {
                tracing::debug!(target: "s3db::spool", error = %e, "a change that nobody waited for failed");
            }
        };
        self.runtime.spawn(pulse::go_on(Arc::clone(&self.pulse), rest));
    }
}

/// What is left of a change that was given up. The work goes first: it notes that it was cut off, if it was, and whoever
/// waits for the change to end looks at that next.
struct Rest<T> {
    work: Work<T>,
    _given_up: GivenUp,
}

/// Counts a change among those given up until it is dropped.
struct GivenUp {
    claims: Arc<Claims>,
    size: usize,
    keys: Arc<[String]>,
    late: Arc<Late>,
}

impl GivenUp {
    fn new(claims: &Arc<Claims>, change: &Change, pulse: &Arc<Pulse>) -> Self {
        let keys = Arc::clone(&change.keys);
        // The keys are here twice, and in the work itself.
        let size = change.len + CHANGE_OVERHEAD + 4 * keys.iter().map(String::len).sum::<usize>();
        claims.given_up_bytes.fetch_add(size, Ordering::Relaxed);
        let late = Arc::new(Late {
            kind: change.kind,
            pulse: Arc::clone(pulse),
        });
        let mut by_key = claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        for key in keys.iter() {
            by_key.entry(key.clone()).or_default().push(Arc::clone(&late));
        }
        drop(by_key);
        GivenUp {
            claims: Arc::clone(claims),
            size,
            keys,
            late,
        }
    }
}

impl Drop for GivenUp {
    fn drop(&mut self) {
        self.claims.given_up_bytes.fetch_sub(self.size, Ordering::Relaxed);
        let mut by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        for key in self.keys.iter() {
            if let Some(of_key) = by_key.get_mut(key) {
                of_key.retain(|late| !Arc::ptr_eq(late, &self.late));
                if of_key.is_empty() {
                    by_key.remove(key);
                }
            }
        }
        drop(by_key);
        self.claims.released.notify_waiters();
    }
}

/// A change that was sent, and what is held until it ends.
///
/// Whoever gives up on it doesn't stop it, but the runtime that it is in may be shut down. The request was sent then, and
/// nobody will know what became of it.
struct Sent<H> {
    claims: Arc<Claims>,
    keys: Arc<[String]>,
    kind: Kind,
    has_ended: bool,
    /// Let go of after noting that it was cut off, or whoever waits for it could miss that.
    _held: H,
}

impl<H> Drop for Sent<H> {
    fn drop(&mut self) {
        if !self.has_ended {
            let at = Instant::now();
            let mut cut_off = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
            cut_off.note(&self.keys, self.kind, at);
            drop(cut_off);
            if let Some(noted) = &self.claims.noted_cut_offs {
                let notes = self.keys.iter().map(|key| Note {
                    key: Some(key.clone()),
                    kind: self.kind,
                    at,
                });
                noted.write(&notes.collect::<Vec<_>>());
            }
        }
    }
}

impl WriteSpool {
    /// Learns which changes of others were cut off by now. Call it before going by those that are known.
    pub(super) async fn learn_cut_offs(&self) {
        if let Some(noted) = &self.claims.noted_cut_offs {
            let claims = Arc::clone(&self.claims);
            let learn = move |Note { key, kind, at }| {
                let mut cut_off = claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
                cut_off.note(key.as_slice(), kind, at);
            };
            noted.read_new(learn).await;
        }
    }

    /// Fails while the store may still apply a change that was cut off.
    pub(super) fn ensure_none_cut_off(&self) -> Result<()> {
        let last = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner).last;
        let left = last.and_then(time_left);
        check!(
            Conflict,
            left.is_none(),
            "nothing was done: a runtime was shut down with a write on its way to the store, which may still apply it. It \
             can't any more in {} seconds: try again then",
            left.unwrap_or_default().as_secs() + 1
        );
        Ok(())
    }

    /// Fails while the store may still apply a change that was cut off, and undo `change` with it.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Conflict`], and not a wait: nobody would sit out what it may take.
    pub(super) fn ensure_lands_last(&self, change: &Change) -> Result<()> {
        let cut_off = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((key, left)) = cut_off.after(change) {
            fail!(
                Conflict,
                "{key}: nothing was done: a runtime was shut down with another change of this key on its way to the \
                 store, which may still apply it, after this one. It can't any more in {} seconds: try again then",
                left.as_secs() + 1
            );
        }
        Ok(())
    }

    /// Fails while the store may still apply a creation of a key under `prefix` that was cut off.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Conflict`], as [`Self::ensure_lands_last`].
    pub(super) fn ensure_no_creation_cut_off(&self, prefix: &str) -> Result<()> {
        let cut_off = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((key, left)) = cut_off.creations_under(prefix).max_by_key(|(_, left)| *left) {
            fail!(
                Conflict,
                "{prefix}: not all under it can be removed yet: a runtime was shut down with a write of {key} on its way \
                 to the store, which may still apply it, after this. It can't any more in {} seconds: try again then",
                left.as_secs() + 1
            );
        }
        Ok(())
    }

    /// The keys under `prefix` that a change that was given up or cut off may still create, or that a sweep
    /// is creating.
    pub(super) fn creations_on_their_way(&self, prefix: &str) -> Vec<String> {
        // In this order: one that is given up or cut off in between is noted as such before its turn ends.
        let mut keys = self.being_created_under(prefix);
        {
            let by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
            let under = by_key.iter().filter(|(key, _)| key.starts_with(prefix));
            let created = under.filter(|(_, of_key)| of_key.iter().any(|late| late.kind.may_create()));
            keys.extend(created.map(|(key, _)| key.clone()));
        }
        // In this order: one whose runtime ends in between is noted as cut off before it is no longer given up.
        let cut_off = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
        keys.extend(cut_off.creations_under(prefix).map(|(key, _)| key.to_string()));
        keys
    }

    /// Marks a write as on its way, for [`Self::writes_ended`].
    pub(super) fn mark_writing(&self) -> Result<Arc<Claim>> {
        self.claim(&format!("{WRITING}{}", random_op_id()?))
            .context("the id of a write is already in use (random id collision)")
    }

    /// A change that was given up and has to end before `change` is sent.
    pub(super) fn late_before(&self, change: &Change) -> Option<Arc<Late>> {
        let by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        if by_key.is_empty() {
            return None;
        }
        let of_keys = change.keys.iter().filter_map(|key| by_key.get(key));
        of_keys.flatten().find(|late| change.waits_for(late)).cloned()
    }

    /// Whether a creation of `key` was given up and hasn't ended.
    pub(super) fn has_late_creation(&self, key: &str) -> bool {
        let by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        let of_key = by_key.get(key);
        of_key.is_some_and(|of_key| of_key.iter().any(|late| late.kind.may_create()))
    }

    /// Waits until there is none of [`Self::late_before`]. Fails if nobody goes on with one.
    pub(super) async fn late_ended(&self, change: &Change) -> Result<()> {
        self.ended(|| self.late_before(change).map(|late| Arc::clone(&late.pulse)))
            .await
    }

    /// Waits until no creation of a key under `prefix` is left that was given up. Fails if nobody goes on with one.
    pub(super) async fn late_creations_ended(&self, prefix: &str) -> Result<()> {
        self.ended(|| {
            let by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
            let under = by_key.iter().filter(|(key, _)| key.starts_with(prefix));
            let mut late = under.flat_map(|(_, of_key)| of_key);
            let creation = late.find(|late| late.kind.may_create())?;
            Some(Arc::clone(&creation.pulse))
        })
        .await
    }

    /// Waits until `next` finds no call that has to end first. Fails if nobody goes on with one.
    pub(super) async fn ended(&self, next: impl Fn() -> Option<Arc<Pulse>>) -> Result<()> {
        let mut waiting = Waiting::new(&self.claims);
        loop {
            let released = waiting.released();
            tokio::pin!(released);
            released.as_mut().enable();
            let Some(call) = next() else {
                return Ok(());
            };
            waiting.for_a_while(&call, released).await?;
        }
    }

    /// Sends `change`, which is what `work` does, and keeps `held` until it ends.
    ///
    /// # Errors
    ///
    /// With nothing sent, those of [`Self::ensure_lands_last`], and [`crate::ErrorKind::Overloaded`] while too many were
    /// given up and haven't ended.
    pub(super) fn send<T: Send + 'static>(
        &self,
        change: Change,
        held: impl Send + 'static,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<Sending<T>> {
        // This late, as another one may have been cut off while this one waited for its turn.
        self.ensure_lands_last(&change)?;
        let given_up = self.claims.given_up_bytes.load(Ordering::Relaxed);
        check!(
            Overloaded,
            given_up < MAX_GIVEN_UP_BYTES,
            "nothing was sent: {given_up} bytes of memory are taken by writes that their callers gave up on, and that \
             the store hasn't answered yet"
        );
        let runtime = Handle::try_current().context("a write needs a runtime of tokio")?;
        let (claims, keys, kind) = (Arc::clone(&self.claims), Arc::clone(&change.keys), change.kind);
        Ok(Sending {
            work: Some(Box::pin(async move {
                // From here on: before it is polled, nothing was sent.
                let mut sent = Sent {
                    claims,
                    keys,
                    kind,
                    has_ended: false,
                    _held: held,
                };
                let ended = work.await;
                sent.has_ended = true;
                ended
            })),
            change,
            claims: Arc::clone(&self.claims),
            runtime,
            pulse: pulse::current(),
        })
    }
}

#[cfg(feature = "streaming")]
use crate::blocking;
pub use crate::conditional_deletes::DeleteCasCheck;
use crate::config::BackendConfig;
use crate::error::ErrorKind;
#[cfg(feature = "streaming")]
use anyhow::Context;
use anyhow::Result;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use tokio::io::AsyncWrite;

/// Wraps an error a driver already knows, from its own HTTP status code,
/// will never succeed no matter how many times it's retried (bad request,
/// auth failure, not found, ...) -- as opposed to a transient one (a
/// dropped connection, a 429, a 5xx) that a retry might actually fix. See
/// [`is_permanent`]/[`is_permanent_status`].
///
/// `Display`/`Debug` delegate straight through to the wrapped error, so
/// tagging one this way never changes what a caller further up sees when
/// it prints or logs it -- only [`is_permanent`] can tell the difference.
#[derive(Debug)]
struct Permanent {
    error: anyhow::Error,
    why: Why,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Why {
    /// The request, or the state of something that can be put right.
    Rejected,
    /// See [`refused`].
    Refused,
    /// See [`displaced`].
    Displaced,
    /// See [`clash`].
    Clash,
    /// See [`clash_for_good`].
    ClashForGood,
}

impl std::fmt::Display for Permanent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}

impl std::error::Error for Permanent {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

/// Tags `err` as [`is_permanent`] -- a driver calls this at the point it
/// already knows (from a status code it just checked) that retrying is
/// pointless, right before handing the error back up to
/// `crate::resilience::RetryBackend`.
///
/// Public for a [`Backend`] written outside this crate: without it every error
/// of such a backend is retried, and counts against the circuit breaker, as a
/// transient one. What the error prints is unchanged, and
/// [`ErrorKind::of`](crate::ErrorKind::of) gives [`ErrorKind::Refused`] for it
/// unless it was given another class.
#[must_use]
pub fn permanent(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Permanent {
        error: err,
        why: Why::Rejected,
    })
}

/// [`permanent`], for a key or a value the store can never hold, or an expected etag that
/// no version can have: a write the driver didn't send, or a request the store turned
/// down for that. Nothing is left to find out about it, or to replay.
pub(crate) fn refused(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Permanent {
        error: err,
        why: Why::Refused,
    })
}

/// [`permanent`], for a write inside [`finishing`] to a key that others have
/// taken the place of, in a way that no later attempt will find mended.
pub(crate) fn displaced(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Permanent {
        error: err,
        why: Why::Displaced,
    })
}

/// [`permanent`], for a key that can't be created next to another one, stored or
/// about to be, or whose object is elsewhere, see [`or_at_second_key`]. Nothing was
/// written.
pub(crate) fn clash(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Permanent {
        error: err,
        why: Why::Clash,
    })
}

/// [`clash`], with something that nothing removes: unlike an object, which can be
/// deleted, it leaves no way for the key to be created later.
pub(crate) fn clash_for_good(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Permanent {
        error: err,
        why: Why::ClashForGood,
    })
}

/// `true` if `err` was tagged via [`clash`] or [`clash_for_good`].
pub(crate) fn is_clash(err: &anyhow::Error) -> bool {
    crate::error::find::<Permanent>(err).is_some_and(|p| matches!(p.why, Why::Clash | Why::ClashForGood))
}

/// `true` if the write that ended in `err` can't land however often it is replayed:
/// the store can't hold it ([`refused`]), or not at that key ([`clash_for_good`]).
pub(crate) fn never_lands(err: &anyhow::Error) -> bool {
    crate::error::find::<Permanent>(err).is_some_and(|p| matches!(p.why, Why::Refused | Why::ClashForGood))
}

/// `true` if `err` was tagged via [`refused`].
pub(crate) fn is_refused(err: &anyhow::Error) -> bool {
    crate::error::find::<Permanent>(err).is_some_and(|p| p.why == Why::Refused)
}

/// `true` if `err` was tagged via [`refused`] or [`displaced`]: the value will
/// never be at that key.
pub(crate) fn is_unwritable(err: &anyhow::Error) -> bool {
    crate::error::find::<Permanent>(err).is_some_and(|p| matches!(p.why, Why::Refused | Why::Displaced))
}

/// `true` if retrying the request that ended in `err` can't succeed: the store,
/// or the driver before sending it, turned it down for what it is (see
/// [`permanent`]). `false` says nothing was learned, not that a retry will work:
/// errors from below the driver (a dropped connection, a timeout, a 5xx) and
/// every error no driver marked are `false`.
///
/// This is what `RetryBackend`, the circuit breaker and `SpooledBackend` decide
/// by. It is read through any context added on top of the error.
#[must_use]
pub fn is_permanent(err: &anyhow::Error) -> bool {
    crate::error::find::<Permanent>(err).is_some()
}

/// The error a [`permanent`] one wraps and the class it has when none was
/// given, for [`ErrorKind::of`] to go on looking under it.
pub(crate) fn permanent_layer(err: &anyhow::Error) -> Option<(&anyhow::Error, ErrorKind)> {
    let permanent = err.downcast_ref::<Permanent>()?;
    let kind = match permanent.why {
        Why::Rejected | Why::Refused | Why::Clash | Why::ClashForGood => ErrorKind::Refused,
        Why::Displaced => ErrorKind::Conflict,
    };
    Some((&permanent.error, kind))
}

/// Opens the file that a [`Backend::put_stream`] uploads, and says how long it is. To be called before anything is
/// written: what isn't a regular file is turned down here.
#[cfg(feature = "streaming")]
pub(crate) async fn open_upload(key: &str, path: &Path) -> Result<(Arc<std::fs::File>, u64)> {
    match blocking::open_source(path).await {
        Ok((file, len)) => Ok((Arc::new(file), len)),
        Err(e) => {
            let is_no_file = e.kind() == std::io::ErrorKind::InvalidInput;
            let err = anyhow::Error::new(e).context(format!("{key}: opening {}", path.display()));
            Err(match is_no_file {
                true => ErrorKind::InvalidInput.tag(permanent(err)),
                false => err,
            })
        }
    }
}

/// The error of writing a download. A destination that is refused is the caller's doing.
#[cfg(feature = "streaming")]
pub(crate) fn download_refused(error: std::io::Error, doing: String) -> anyhow::Error {
    let class = match error.kind() {
        std::io::ErrorKind::InvalidInput => Some(ErrorKind::InvalidInput),
        // A file system that can't sync a directory: as for one that a bucket is on.
        std::io::ErrorKind::Unsupported => Some(ErrorKind::Config),
        _ => None,
    };
    let error = anyhow::Error::new(error).context(doing);
    match class {
        Some(class) => class.tag(permanent(error)),
        None => error,
    }
}

/// Of an upload whose source isn't as long as when it was opened: what there is of it would be stored cut short.
#[cfg(feature = "streaming")]
pub(crate) fn upload_changed(key: &str, path: &Path) -> anyhow::Error {
    ErrorKind::Conflict.tag(refused(anyhow::anyhow!(
        "{key}: {} changed while it was read, or doesn't say its length",
        path.display()
    )))
}

/// Context of the error a write ends in when the store answered it with a
/// conflict that may come from the write itself, landed by an attempt whose
/// reply was lost, and the key couldn't be read to tell. A creation ending like
/// this is no longer owed: the key existed, by this write or by another's.
#[derive(Debug)]
pub(crate) struct UnexplainedConflict {
    pub(crate) key: String,
}

impl std::fmt::Display for UnexplainedConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "couldn't tell whether the write to {} landed", self.key)
    }
}

/// `true` if `err` carries an [`UnexplainedConflict`].
pub(crate) fn is_unexplained_conflict(err: &anyhow::Error) -> bool {
    crate::error::find::<UnexplainedConflict>(err).is_some()
}

/// The error of a request that the circuit breaker didn't let through. Any other error that
/// isn't [`is_permanent`] may be of one that was carried out.
#[derive(Debug)]
struct Unsent {
    message: String,
    /// See [`is_contended`].
    is_contended: bool,
}

impl std::fmt::Display for Unsent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Unsent {}

/// An error of class [`ErrorKind::Unconfirmed`] that [`is_unsent`] tells from the rest.
pub(crate) fn unsent(message: String) -> anyhow::Error {
    ErrorKind::Unconfirmed.tag(anyhow::Error::new(Unsent {
        message,
        is_contended: false,
    }))
}

/// [`unsent`] for a change that ended in `err`, of which only the text stays, and whether it [`is_contended`].
pub(crate) fn unsent_after(err: &anyhow::Error) -> anyhow::Error {
    ErrorKind::Unconfirmed.tag(anyhow::Error::new(Unsent {
        message: format!("{err:#}"),
        is_contended: is_contended(err),
    }))
}

/// `true` if the `put_cas` or `delete_cas` that ended in `err` sent nothing, so that nothing of it can land.
/// Only for those two: `RetryBackend` takes the mark off if it isn't so for all of their attempts,
/// and doesn't for the others.
pub(crate) fn is_unsent(err: &anyhow::Error) -> bool {
    crate::error::find::<Unsent>(err).is_some()
}

/// The error of a call that others kept from going on, each time that it tried, on a store that answered every request.
#[derive(Debug)]
struct Contended(String);

impl std::fmt::Display for Contended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Contended {}

/// An error of class [`ErrorKind::Unconfirmed`] that [`is_contended`] tells from the rest.
pub(crate) fn contended(message: String) -> anyhow::Error {
    ErrorKind::Unconfirmed.tag(anyhow::Error::new(Contended(message)))
}

/// `true` if `err` comes from one that [`contended`] made. Another attempt may work, as after any that a store didn't
/// answer, but it says nothing against the store, so the circuit breaker mustn't count it.
pub(crate) fn is_contended(err: &anyhow::Error) -> bool {
    crate::error::find::<Contended>(err).is_some()
        || crate::error::find::<Unsent>(err).is_some_and(|unsent| unsent.is_contended)
        || crate::error::find::<Undecided>(err).is_some_and(|undecided| undecided.is_contended)
}

/// The error of a change that may have been carried out, by a driver that has already done what there is to find out.
/// Nobody may send it again: what it expected to find may be there once more, and it would be done twice.
///
/// It isn't a [`permanent`] one, which says that nothing was done.
#[derive(Debug)]
struct Undecided {
    message: String,
    since: Since,
    /// See [`is_contended`].
    is_contended: bool,
}

/// What is known of the key of an [`Undecided`] change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Since {
    Unknown,
    /// See [`is_overtaken`].
    Overtaken,
    /// See [`is_replaced`].
    Replaced,
}

impl std::fmt::Display for Undecided {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Undecided {}

/// An error of class [`ErrorKind::Unconfirmed`] that [`is_undecided`] tells from the rest. Of `err` only the text stays,
/// as it may be marked with what holds for the last request alone.
pub(crate) fn undecided(what: &str, err: &anyhow::Error) -> anyhow::Error {
    undecided_as(what, err, Since::Unknown)
}

/// [`undecided`] of a change that [`is_overtaken`].
pub(crate) fn overtaken(what: &str, err: &anyhow::Error) -> anyhow::Error {
    undecided_as(what, err, Since::Overtaken)
}

/// [`undecided`] of a delete that [`is_replaced`].
pub(crate) fn replaced(what: &str, err: &anyhow::Error) -> anyhow::Error {
    undecided_as(what, err, Since::Replaced)
}

fn undecided_as(what: &str, err: &anyhow::Error, since: Since) -> anyhow::Error {
    ErrorKind::Unconfirmed.tag(anyhow::Error::new(Undecided {
        message: format!("couldn't tell whether {what} landed: {err:#}"),
        since,
        is_contended: is_contended(err),
    }))
}

/// `true` if `err` was made by [`undecided`].
pub(crate) fn is_undecided(err: &anyhow::Error) -> bool {
    crate::error::find::<Undecided>(err).is_some()
}

/// `true` if `err` was made by [`overtaken`]: the key has had a change of somebody else since, which is there for good, and
/// this one either was carried out before that or never will be. So what is found out about it from now on stays true.
/// Or it is a delete and the key is gone, by it or by somebody else: there is no such version left for it to delete.
///
/// It isn't enough that there is another value above: until that one is firm, a third process that saw this one may be
/// about to store it again, over both.
pub(crate) fn is_overtaken(err: &anyhow::Error) -> bool {
    crate::error::find::<Undecided>(err).is_some_and(|undecided| undecided.since == Since::Overtaken)
}

/// `true` if `err` was made by [`replaced`]: the key has another version than the one that the delete named, which is gone.
/// Either somebody replaced it and this deleted nothing, or this deleted it and somebody created the key since.
///
/// Apart from [`is_overtaken`], as what is at the key may be of somebody who found nothing there: whoever goes on to
/// delete that would delete twice.
pub(crate) fn is_replaced(err: &anyhow::Error) -> bool {
    crate::error::find::<Undecided>(err).is_some_and(|undecided| undecided.since == Since::Replaced)
}

/// `true` if `err` is of a change that may have been carried out, and of which nothing can land any more: it
/// [`is_overtaken`] or [`is_replaced`]. After a delete, the version that it named is gone.
pub(crate) fn is_version_gone(err: &anyhow::Error) -> bool {
    is_overtaken(err) || is_replaced(err)
}

/// `true` for an HTTP status a driver already checked that retrying will
/// never fix: the request itself is at fault (4xx) or asks for something the
/// server doesn't implement (501) -- as opposed to a timeout (408), a clash
/// with another operation (409), rate-limiting (429) or a server-side problem
/// (5xx), all worth retrying, or no status at all (a network-level failure
/// below the HTTP layer, also worth retrying).
pub(crate) fn is_permanent_status(status: u16) -> bool {
    matches!(status, 400..=499 | 501) && !matches!(status, 408 | 409 | 429)
}

tokio::task_local! {
    /// The keys a driver couldn't delete for a reason a retry might fix.
    /// Not a field of [`DeleteOutcome`], which `Backend`s outside this crate
    /// build by hand.
    static TRANSIENT_DELETE: RefCell<TransientDeletes>;
    /// Set while a decorator that retries the call is calling into the driver.
    static RETRIED_ABOVE: ();
    /// Set while a key is read by [`before_creating`].
    static BEFORE_CREATING: ();
    /// Set while [`for_database`] is calling into the driver.
    static FOR_DATABASE: ();
    /// Set while [`before_forgetting`] is calling into the driver.
    static BEFORE_FORGETTING: ();
    /// Set while [`never_deleted`] is calling into the driver.
    static NEVER_DELETED: ();
    /// Set while [`delete_marking`] is calling into the driver.
    static MAY_MARK_DELETED: ();
    /// Set while a key is read, or a prefix listed, by [`before_removing`].
    static BEFORE_REMOVING: ();
    /// Set while a prefix is listed by [`removing_all`].
    static REMOVING_ALL: ();
    /// Set while a prefix is listed by [`creations_ended`], with the keys noticed.
    static NOTICED_CREATIONS: RefCell<BTreeSet<String>>;
    /// Set while a page is listed by [`with_stored_times`], with what the driver has said of its keys.
    static STORED_TIMES: RefCell<HashMap<String, StoredAt>>;
    /// Set while a key is read by [`noticing_late`], to `true` once something is noticed.
    static NOTICED_LATE: Cell<bool>;
    /// Set while [`taking_back`] is calling into the store.
    static TAKING_BACK: ();
    /// The keys given to [`before_committing`] while it reads one of them, or
    /// writes the record that commits them.
    static COMMITTING: Arc<[String]>;
    /// The keys given to [`finishing`] while it writes one of them.
    static FINISHING: Arc<[String]>;
    /// The size given to [`of_size`] while it reads an object.
    static KNOWN_SIZE: u64;
    /// The keys given to [`or_at_second_key`] while it reads or creates the first.
    static SECOND_KEY: (String, String);
}

/// The deletes that a driver gave [`report_transient_delete`] or [`report_contended_delete`].
#[derive(Debug, Default)]
pub(crate) struct TransientDeletes {
    pub(crate) keys: Vec<String>,
    /// Whether the store failed at any of them. Otherwise others were in the way of them all: see [`is_contended`].
    pub(crate) has_failed: bool,
}

/// Tells the decorators above a driver that a delete it is reporting as
/// unconfirmed is worth another attempt.
pub(crate) fn report_transient_delete(key: &str) {
    report_deletes([key.to_string()], true);
}

/// [`report_transient_delete`] of one whose error [`is_contended`].
pub(crate) fn report_contended_delete(key: &str) {
    report_deletes([key.to_string()], false);
}

fn report_deletes(keys: impl IntoIterator<Item = String>, has_failed: bool) {
    // Nobody is listening when the driver is used bare.
    let _ = TRANSIENT_DELETE.try_with(|reported| {
        let mut reported = reported.borrow_mut();
        reported.keys.extend(keys);
        reported.has_failed |= has_failed;
    });
}

/// Runs `call` on behalf of a decorator that will retry it, so that the driver
/// below doesn't retry it too and multiply the attempts.
pub(crate) async fn retrying<F: Future>(call: F) -> F::Output {
    RETRIED_ABOVE.scope((), call).await
}

/// Whether the call being run is already retried by a decorator.
pub(crate) fn is_retried_above() -> bool {
    RETRIED_ABOVE.try_with(|()| ()).is_ok()
}

/// Runs `read`, the read of a key about to be created, so that the driver
/// answers an absent one it would refuse to create with that [`refused`] error.
/// It may do so for one that is there too, which can't be created either way.
/// For a caller that can't turn back by the time it writes.
///
/// Not a method of [`Backend`]: a decorator from outside this crate wouldn't
/// forward it, and the refusal would be lost without a sign.
pub(crate) async fn before_creating<F: Future>(read: F) -> F::Output {
    BEFORE_CREATING.scope((), read).await
}

/// Whether the read being run comes from [`before_creating`].
pub(crate) fn is_before_creating() -> bool {
    BEFORE_CREATING.try_with(|()| ()).is_ok()
}

/// Runs `read`, the one that opening a [`crate::db::Database`] starts with, so that a driver
/// that can't hold one fails instead of answering. The type of the backend doesn't tell: that
/// of a decorator is its own.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside
/// this crate runs the call in another task, the driver doesn't see this and answers.
pub(crate) async fn for_database<F: Future>(read: F) -> F::Output {
    FOR_DATABASE.scope((), read).await
}

/// Whether the read being run comes from [`for_database`].
pub(crate) fn is_for_database() -> bool {
    FOR_DATABASE.try_with(|()| ()).is_ok()
}

/// Runs `read`, the read before a data key is forgotten, so that a driver fails instead of answering while something it
/// sent may still be stored: it may be sealed under that key.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside
/// this crate runs the call in another task, the driver doesn't see this and answers.
pub(crate) async fn before_forgetting<F: Future>(read: F) -> F::Output {
    BEFORE_FORGETTING.scope((), read).await
}

/// Whether the read being run comes from [`before_forgetting`].
pub(crate) fn is_before_forgetting() -> bool {
    BEFORE_FORGETTING.try_with(|()| ()).is_ok()
}

/// Runs `create`, which creates a key that nobody ever deletes, so that a driver which
/// loses doesn't look for what it leaves in the place of a deleted object. That is one
/// request less, and one less to fail: its error would take the place of the conflict and
/// could read as a refusal.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside
/// this crate runs the call in another task, the driver looks all the same.
pub(crate) async fn never_deleted<F: Future>(create: F) -> F::Output {
    NEVER_DELETED.scope((), create).await
}

/// Whether the creation being run comes from [`never_deleted`].
pub(crate) fn is_never_deleted() -> bool {
    NEVER_DELETED.try_with(|()| ()).is_ok()
}

/// [`Backend::delete_cas`] that a driver without conditional deletes may carry out by
/// writing something over the object that it takes for none from then on. For a key that is
/// used again: an entry, the manifest of a blob, an index claim. One that never is has no
/// newer write to lose, and that something would stay there for good, so the records with
/// a key of their own keep getting the error and go with a plain delete. The time of an
/// archived version is in between: see [`crate::history_times`].
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside
/// this crate runs the call in another task, the driver doesn't see this and refuses.
pub(crate) async fn delete_marking(backend: &dyn Backend, key: &str, expected_etag: &str) -> Result<Cas> {
    MAY_MARK_DELETED.scope((), backend.delete_cas(key, expected_etag)).await
}

/// Whether the delete being run comes from [`delete_marking`].
pub(crate) fn may_mark_deleted() -> bool {
    MAY_MARK_DELETED.try_with(|()| ()).is_ok()
}

/// Runs `read`, the read that a removal starts with, for a caller that takes the key for removed if there is nothing at
/// it. A creation that is still on its way would bring it back after that, and no delete is sent that could see to it.
/// So where there is nothing:
///
/// - [`crate::SpooledBackend`] waits for the writes of the key that were given up, and reads again, or fails if one was
///   cut off;
/// - the `s3` and `r2` drivers do as before a delete, if a creation of the key got no answer: they leave a marker, or
///   fail.
///
/// It costs nothing if there are no such writes, or if there is something: the delete that follows sees to them then.
///
/// `read` can also be the listing that a removal goes by, for a caller that takes everything under a prefix for removed
/// once it is listed as empty. The same is done before it for each creation of a key under that prefix, and for no other.
///
/// It says nothing of what is queued. So for a key that [`crate::SpooledBackend::enqueue`] takes, which is any but those of
/// this crate's own records, a removal reads with [`crate::queued_at::before_removing_key`] instead.
///
/// Not a method of [`Backend`], as in [`before_creating`], and it takes [`Backend::get_uncached`], as a cache would
/// answer by itself. A decorator from outside this crate that runs the call in another task hides this from what is
/// under it.
pub(crate) async fn before_removing<F: Future>(read: F) -> F::Output {
    BEFORE_REMOVING.scope((), read).await
}

/// Whether the read being run comes from [`before_removing`].
pub(crate) fn is_before_removing() -> bool {
    BEFORE_REMOVING.try_with(|()| ()).is_ok()
}

/// [`before_removing`] for a removal of all there is under a prefix, whatever it is, that ends once a listing of it from
/// its start shows nothing. That listing also has [`crate::SpooledBackend`] drop what was queued before it for keys under
/// the prefix: no listing shows those writes, so no delete of their keys does it.
pub(crate) async fn removing_all<F: Future>(sweep: F) -> F::Output {
    REMOVING_ALL.scope((), before_removing(sweep)).await
}

/// Whether the listing being run comes from [`removing_all`].
pub(crate) fn is_removing_all() -> bool {
    REMOVING_ALL.try_with(|()| ()).is_ok()
}

/// Sees to it that no creation sent before this lands after it at a key under `prefix` that `matters`, as
/// [`before_removing`] does for one key. For a caller that goes by a listing of the prefix, but removes only some of it:
/// what is on its way to the other keys keeps nobody waiting, and is left to land.
///
/// It takes a listing of one key, and nothing more if there are no such creations. It isn't for what is queued, see
/// [`crate::SpooledBackend::queued_under`].
///
/// # Errors
///
/// Those of [`before_removing`]: [`crate::ErrorKind::Conflict`] while one that nobody can wait for may still land.
pub(crate) async fn creations_ended(
    backend: &dyn Backend,
    prefix: &str,
    matters: impl Fn(&str) -> bool + Send,
) -> Result<()> {
    let listed = async {
        backend.list_page(prefix, None, 1).await?;
        anyhow::Ok(NOTICED_CREATIONS.with(RefCell::take))
    };
    let mut keys = NOTICED_CREATIONS.scope(RefCell::default(), listed).await?;
    keys.retain(|key| matters(key));
    for key in keys {
        before_removing(backend.get_uncached(&key)).await?;
    }
    Ok(())
}

/// Whether the listing being run comes from [`creations_ended`].
pub(crate) fn is_noticing_creations() -> bool {
    NOTICED_CREATIONS.try_with(|_| ()).is_ok()
}

/// Tells [`creations_ended`] of keys that a creation may still land at.
pub(crate) fn notice_creations(keys: impl IntoIterator<Item = String>) {
    // Nobody is listening for any other listing.
    let _ = NOTICED_CREATIONS.try_with(|noticed| noticed.borrow_mut().extend(keys));
}

/// Which version of an object a listing has seen, and when the store says that it was stored.
#[derive(Debug, Clone)]
pub(crate) struct StoredAt {
    etag: String,
    /// By the clock of the store, in milliseconds since the Unix epoch.
    pub(crate) at_ms: u64,
}

impl StoredAt {
    pub(crate) fn new(etag: &str, at_ms: u64) -> Self {
        StoredAt {
            etag: etag.trim_matches('"').to_string(),
            at_ms,
        }
    }

    pub(crate) fn is_of(&self, etag: &str) -> bool {
        self.etag == etag.trim_matches('"')
    }
}

/// Runs `listing`, and gives with it when each key was stored, for those that the store says it of. The `local` engines say
/// it of none.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside this crate runs the listing in another
/// task, nothing is told.
pub(crate) async fn with_stored_times<F: Future>(listing: F) -> (F::Output, HashMap<String, StoredAt>) {
    STORED_TIMES
        .scope(RefCell::default(), async {
            let listed = listing.await;
            (listed, STORED_TIMES.with(RefCell::take))
        })
        .await
}

/// Tells [`with_stored_times`] of a key.
pub(crate) fn tell_stored_time(key: &str, stored: impl FnOnce() -> Option<StoredAt>) {
    // Nobody is listening for any other listing.
    let _ = STORED_TIMES.try_with(|times| {
        if let Some(stored) = stored() {
            times.borrow_mut().insert(key.to_string(), stored);
        }
    });
}

/// Runs `read`, the read of a key that its caller wants without a value, and also says whether the store may still apply
/// an earlier write of the key that would keep it from going: a delete would wait for that write or be refused over it,
/// and a creation could land where there is nothing. For a caller that can write over the key what counts as nothing,
/// which needs no wait: the creation finds the key taken then.
///
/// Not a method of [`Backend`], as in [`before_creating`], and it takes [`Backend::get_uncached`], as
/// [`before_removing`]. If a decorator from outside this crate runs the call in another task, nothing is noticed.
pub(crate) async fn noticing_late<F: Future>(read: F) -> (F::Output, bool) {
    NOTICED_LATE
        .scope(Cell::new(false), async {
            let found = read.await;
            (found, NOTICED_LATE.with(Cell::get))
        })
        .await
}

/// Whether the read being run comes from [`noticing_late`].
pub(crate) fn is_noticing_late() -> bool {
    NOTICED_LATE.try_with(|_| ()).is_ok()
}

/// Tells [`noticing_late`] of such a write.
pub(crate) fn notice_late() {
    // Nobody is listening for any other read.
    let _ = NOTICED_LATE.try_with(|noticed| noticed.set(true));
}

/// Runs `delete`, a [`Backend::delete_cas`] by which a protocol of this crate takes back what it wrote itself, and
/// nothing more: that others may still store something at the key is none of its business. So
/// [`crate::SpooledBackend`] doesn't have it wait for the writes of the key that were given up, nor refuses it over one
/// that was cut off.
///
/// Only for what copes with its own write landing after this. A delete that somebody asked for is never one of these.
///
/// Not a method of [`Backend`], as in [`before_creating`].
pub(crate) async fn taking_back<F: Future>(delete: F) -> F::Output {
    TAKING_BACK.scope((), delete).await
}

/// Whether the delete being run comes from [`taking_back`].
pub(crate) fn is_taking_back() -> bool {
    TAKING_BACK.try_with(|()| ()).is_ok()
}

/// Runs `read`, the read of a key about to be created by a batch that isn't
/// committed yet: `keys`, all of its keys in order. The driver fails, with a
/// [`clash`] error, if it can't store this one next to what it holds or to the rest of `keys`.
///
/// Or runs the write that commits the batch: the driver first makes sure that
/// from then on nobody can take the place of any of `keys`, all of them locked
/// by now, and fails with that same error, nothing written, if somebody has.
///
/// Not [`refused`], since deleting the other key can make room for it, and only
/// before the commit point: recovery has to keep a committed value it can't
/// write yet.
pub(crate) async fn before_committing<F: Future>(keys: Arc<[String]>, call: F) -> F::Output {
    COMMITTING.scope(keys, call).await
}

/// The batch of the [`before_committing`] the call being run comes from.
pub(crate) fn committing() -> Option<Arc<[String]>> {
    COMMITTING.try_with(Arc::clone).ok()
}

/// Runs `write`, which writes a key of a batch that is already committed:
/// `keys`, all of its keys in order. The driver fails with a [`displaced`] error
/// if the key can't be created and waiting won't change it.
pub(crate) async fn finishing<F: Future>(keys: Arc<[String]>, write: F) -> F::Output {
    FINISHING.scope(keys, write).await
}

/// The batch of the [`finishing`] the write being run comes from.
pub(crate) fn finishing_batch() -> Option<Arc<[String]>> {
    FINISHING.try_with(Arc::clone).ok()
}

/// Runs `read`, a [`Backend::get`] of an object that is `bytes` long, so that a driver with a limit for what it takes
/// into memory lets it through. Only for a size that this crate wrote down itself and has authenticated: one that the
/// store gives, as in a listing, is up to whoever the limit is there for.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside this crate runs the call in
/// another task, the driver has only its own limit.
pub(crate) async fn of_size<F: Future>(bytes: u64, read: F) -> F::Output {
    KNOWN_SIZE.scope(bytes, read).await
}

/// How long the object being read is, if the call being run comes from [`of_size`].
fn known_size() -> Option<u64> {
    KNOWN_SIZE.try_with(|bytes| *bytes).ok()
}

/// How much the [`Backend::get`] being run may take into memory, by a driver whose config says `max_get_bytes`.
pub(crate) fn get_limit(max_get_bytes: u64) -> u64 {
    max_get_bytes.max(known_size().unwrap_or(0))
}

/// The error for an object over that limit. `instead` is what can be done without raising it.
pub(crate) fn over_the_limit(key: &str, limit: u64, instead: &str) -> anyhow::Error {
    permanent(anyhow::anyhow!(
        "{key} has more than {limit} bytes, the most that is read into memory: raise max_get_bytes, or {instead}"
    ))
}

/// Runs `call`, which reads `usual` or creates it, a key whose object goes to `second`
/// where a store can't hold it next to others. A local engine fails with a [`clash`] error
/// if nothing is at `usual` and something at `second`, as it can look at no cost. S3 doesn't,
/// so that nobody pays there for what only the `files` engine does.
///
/// Not a method of [`Backend`], as in [`before_creating`]. If a decorator from outside
/// this crate runs the call in another task, what is at `second` isn't found.
pub(crate) async fn or_at_second_key<F: Future>(usual: String, second: String, call: F) -> F::Output {
    SECOND_KEY.scope((usual, second), call).await
}

/// The second key of `key`, if the call being run comes from [`or_at_second_key`] for it.
pub(crate) fn second_key_of(key: &str) -> Option<String> {
    let second = SECOND_KEY.try_with(|(usual, second)| (usual == key).then(|| second.clone()));
    second.ok().flatten()
}

/// What a driver says when `key` has nothing and its second key does.
pub(crate) fn at_second_key(key: &str, second: &str) -> anyhow::Error {
    clash(anyhow::anyhow!(
        "nothing is at {key:?}, what it is for is at {second:?}"
    ))
}

/// Runs `delete` and returns what it gave [`report_transient_delete`] and [`report_contended_delete`],
/// which it also passes on to whoever is watching from further out.
pub(crate) async fn watch_delete<F: Future>(delete: F) -> (F::Output, TransientDeletes) {
    let (output, transient) = TRANSIENT_DELETE
        .scope(RefCell::default(), async {
            let output = delete.await;
            (output, TRANSIENT_DELETE.with(RefCell::take))
        })
        .await;
    report_deletes(transient.keys.iter().cloned(), transient.has_failed);
    (output, transient)
}

/// Result of a compare-and-swap write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a `Conflict` means the write did not land"]
pub enum Cas {
    Ok,
    /// `key` isn't in the state the write expected, which doesn't prove that the
    /// write never took effect. If the reply to a first attempt was lost and
    /// somebody else replaced the key before [`crate::resilience::RetryBackend`]
    /// repeated it, what is stored now no longer tells that apart from a lost
    /// race. So a loop over [`Backend::put_cas`] that derives its change again on
    /// a conflict applies it at least once: where twice would be wrong, store an
    /// id of the operation along with the value and look for it first.
    /// [`crate::Collection::update`] and [`crate::Collection::put`] find out
    /// instead, or fail with [`crate::ErrorKind::Unconfirmed`].
    Conflict,
}

/// Outcome of a best-effort delete. Informative bookkeeping, never a
/// business-logic failure signal — nothing here changes the underlying
/// contract that a caller never depends on a delete actually landing. But it
/// gives a caller that *does* want to know (an orphan-purge retry, a GC
/// sweep) a real answer instead of silently guessing: `confirmed < attempted`
/// means some keys are still out there, `confirmed == attempted` means every
/// one of them is gone (or was already gone — a 404 on delete counts as
/// confirmed, same as a 200).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
#[must_use = "`confirmed < attempted` means some keys are still there"]
pub struct DeleteOutcome {
    pub attempted: usize,
    pub confirmed: usize,
}

/// One page of [`Backend::list_page`], in ascending key order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListPage {
    /// `(key, size)` pairs, same shape as [`Backend::list_prefix`].
    pub entries: Vec<(String, u64)>,
    /// Pass as the next call's `after` to continue; `None` means the
    /// listing is exhausted. A page whose `entries` fill `limit` exactly
    /// still carries `Some` when more keys remain, so a caller never has to
    /// infer completion from a page's length.
    pub next_after: Option<String>,
}

impl ListPage {
    /// For a [`Backend`] written outside this crate. `next_after` must be
    /// `Some` whenever keys remain past `entries`.
    pub fn new(entries: Vec<(String, u64)>, next_after: Option<String>) -> Self {
        ListPage { entries, next_after }
    }
}

impl DeleteOutcome {
    /// For a [`Backend`] written outside this crate. A key that was already
    /// gone counts as confirmed.
    pub fn new(attempted: usize, confirmed: usize) -> Self {
        DeleteOutcome { attempted, confirmed }
    }

    /// An unconfirmed key is as unknown as a failed call: a cache must not
    /// take it for deleted, nor for still there.
    pub(crate) fn all_confirmed(&self) -> bool {
        self.confirmed >= self.attempted
    }

    /// An error if some of the keys may still be there, for a caller that is about to say
    /// that they are gone.
    ///
    /// ```
    /// use s3db::{Backend, delete_object};
    ///
    /// async fn forget(backend: &dyn Backend, key: &str) -> anyhow::Result<()> {
    ///     delete_object(backend, key).await?.ensure_complete()
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Unconfirmed`], saying how many.
    pub fn ensure_complete(self) -> Result<()> {
        crate::error::check!(
            Unconfirmed,
            self.all_confirmed(),
            "the backend didn't confirm {} of {} deletes, those objects may still be there",
            self.attempted - self.confirmed,
            self.attempted
        );
        Ok(())
    }

    /// Sums a batch of per-key outcomes into one — every driver's
    /// `delete_many` fans out to individual deletes and needs to fold the
    /// results back into a single [`DeleteOutcome`].
    pub(crate) fn combine(results: impl IntoIterator<Item = DeleteOutcome>) -> Self {
        results
            .into_iter()
            .fold(DeleteOutcome::default(), |acc, o| DeleteOutcome {
                attempted: acc.attempted + o.attempted,
                confirmed: acc.confirmed + o.confirmed,
            })
    }
}

/// [`Backend::get_stream_to`] by way of a temporary file: the provided body,
/// and what [`crate::ThrottledBackend`] does to keep a consumer's pace off its
/// permits.
#[cfg(feature = "streaming")]
pub(crate) async fn get_stream_through_file<B: Backend + ?Sized>(
    backend: &B,
    key: &str,
    dest: &mut (dyn AsyncWrite + Send + Unpin),
) -> Result<()> {
    let temp = tempfile::NamedTempFile::new().context("creating a temporary file for a download")?;
    backend.get_stream(key, temp.path()).await?;
    // By path, not through `temp`'s own handle: an implementation may have
    // replaced the file rather than written into it.
    let file = blocking::on_path(temp.path(), std::fs::File::open)
        .await
        .with_context(|| format!("opening the downloaded copy of {key}"))?;
    blocking::copy_to(file, dest)
        .await
        .with_context(|| format!("passing on the body of {key}"))
}

/// What the provided bodies of the streaming methods answer. Permanent, so that
/// no decorator repeats the call or counts it against the store.
fn no_streaming(key: &str, method: &str) -> anyhow::Error {
    permanent(if cfg!(feature = "streaming") {
        anyhow::anyhow!("{key}: this backend can't stream (Backend::{method} is not implemented)")
    } else {
        anyhow::anyhow!("{key}: streaming is disabled (enable s3db's `streaming` cargo feature)")
    })
}

/// One storage provider, bound to a single bucket/container/root at
/// construction time — every method below takes just a `key`, never a
/// bucket, because there's nothing left to disambiguate once a `Backend` is
/// built. This is the entire surface every driver (`s3`, `local`, and
/// whatever else `driver = "..."` in the caller's config selects) has to
/// implement; it's deliberately small — derived from an audit of the S3
/// calls a real caller actually makes, not a speculative superset (no
/// presign, multipart, versioning, or ACLs anywhere in the
/// tree).
#[async_trait::async_trait]
pub trait Backend: std::any::Any + Send + Sync + std::fmt::Debug {
    /// Raw body + an opaque version token ("etag"), or empty bytes and
    /// `None` if `key` doesn't exist yet.
    ///
    /// All of it is held in memory. The drivers of this crate fail with [`ErrorKind::Refused`]
    /// for an object over their `max_get_bytes`, whatever length a server gives.
    /// [`Self::get_range`] has no such limit, nor has [`Self::get_stream`] but for the `redb`
    /// engine, which holds the whole object in memory there too.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)>;
    /// Compare-and-swap write. `expected_etag = None` means "must not exist
    /// yet". A driver with no native conditional-write support (e.g. a
    /// shared network filesystem) must still give this real CAS semantics,
    /// not best-effort — this is what stops one concurrent writer from
    /// silently clobbering another.
    ///
    /// `expected_etag` may come from outside the application and names one version,
    /// compared as it is. A driver that sends it in a header must not let `*` or a list
    /// through, which `If-Match` takes for any version or for several: `s3` and `r2`
    /// refuse them with [`ErrorKind::InvalidInput`]. To the `local` engines they are etags
    /// that no object has, so a [`Cas::Conflict`]. The same goes for [`Self::delete_cas`].
    ///
    /// It takes any key the store does. Where [`Self::hides_nested_keys`], as on MinIO, one
    /// below another object's (`a/b` next to `a`) is stored and left out of listings, so
    /// whatever goes by them misses it.
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas>;
    /// Best-effort delete: missing-already isn't an error (the caller's
    /// goal, "this key is gone", already holds), and a single key's own
    /// delete failure never aborts the call — never used for anything a
    /// caller actually depends on succeeding, that's what [`Self::put_cas`]
    /// is for. The returned [`DeleteOutcome`] is that "best-effort" made
    /// legible instead of silently swallowed: the decorators in this crate
    /// count an unconfirmed key as an error, never as a success.
    async fn delete(&self, key: &str) -> Result<DeleteOutcome>;
    /// Same as [`Self::delete`], batched — each driver chunks internally to
    /// its own provider-side limit (S3's `DeleteObjects` caps at 1000, for
    /// instance), so callers never have to know it. Same signature as
    /// [`Self::delete`] on purpose (see [`DeleteOutcome`]'s doc comment) —
    /// there's no reason one of the two should be able to report what
    /// happened and the other not.
    ///
    /// # Errors
    ///
    /// Some of `keys` may be gone all the same. A driver mustn't give a [`permanent`] error
    /// once any of them may have been deleted: it is read as "nothing was done". It returns
    /// the rest as unconfirmed, or fails with [`ErrorKind::Unconfirmed`].
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome>;
    /// Compare-and-delete: removes `key` only while its etag is still
    /// `expected_etag`, atomically with that check. [`Cas::Conflict`] when it
    /// isn't -- including when `key` no longer exists -- and nothing was
    /// deleted. Unlike [`Self::delete`] this is not best-effort: it is what a
    /// read-modify-delete sequence uses so a write landing between its read
    /// and its delete is never discarded with the key.
    ///
    /// Required, so that a backend can't leave it out unnoticed: this crate deletes with it what others
    /// may be writing (entries, blobs, index claims, locks, what a failed batch wrote), and nothing
    /// does a read followed by [`Self::delete`] in its place, which would take a newer write with it.
    ///
    /// - A decorator forwards it, in the same task: on an endpoint without conditional deletes, the `s3` and `r2`
    ///   drivers refuse this crate's own deletes as well if they come from another one.
    /// - A driver whose store can't do it fails with a [`permanent`] error and deletes nothing. What needs it
    ///   isn't done there: no entry is deleted or expires, no index claim is released, [`crate::txn::run`] and
    ///   [`crate::run_update`] refuse to start, and a restore ends in an error. The error has to come for a key
    ///   that isn't there too, since those two ask for one to be deleted to find out. See [`Self::delete_cas_check`].
    ///
    /// Per driver: `local` (both engines) checks and removes under the same
    /// lock/transaction as [`Self::put_cas`]. `s3`/`r2` send `DeleteObject`
    /// with `If-Match`, after checking once that the endpoint honours it: on
    /// one that doesn't, which R2 isn't documented to, this is a
    /// permanent error. [`crate::delete_object_cas`] works there
    /// all the same, and so do this crate's own deletes of entries, blobs and index
    /// claims: they replace the object, with `If-Match`, by a marker of 20 bytes that
    /// both drivers take for no object.
    ///
    /// # Errors
    ///
    /// A transport or storage failure leaves the outcome unknown: the key may
    /// or may not be gone. Re-read before deciding anything. If something else is there by then, don't go on to delete
    /// that: this delete may have been carried out, and somebody have created the key after it.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas>;
    /// Where this backend keeps that its [`Self::delete_cas`] works, if it does.
    ///
    /// [`crate::txn::run`] and [`crate::run_update`] can't clean up without conditional deletes, so before each
    /// transaction they ask a backend from outside this crate to delete a key that isn't there. One that gives its state
    /// here is asked until it answers [`Cas::Conflict`], and not again while it exists. An error isn't remembered. The
    /// decorators of this crate need nothing: the backend under them is the one that counts.
    ///
    /// The provided body gives none, so it is asked each time. That is always right. To save the request:
    ///
    /// ```ignore
    /// #[derive(Debug)]
    /// struct MyBackend {
    ///     client: Client,
    ///     delete_cas_check: DeleteCasCheck, // DeleteCasCheck::default()
    /// }
    ///
    /// fn delete_cas_check(&self) -> Option<&DeleteCasCheck> {
    ///     Some(&self.delete_cas_check)
    /// }
    /// ```
    ///
    /// - It has to be a field of the backend itself. One behind a pointer (`Arc`, `Box`, a `static`) could be shared with
    ///   another backend, so it isn't used, and the backend is asked each time.
    /// - **A decorator doesn't forward this.** That what it wraps can delete says nothing of its own
    ///   [`Self::delete_cas`], which may refuse, or make the call from another task. It has a state of its own or none.
    /// - It is for one backend for good. Don't move it into another one, and put a new one in its place if
    ///   [`Self::delete_cas`] may refuse from then on.
    /// - Leave it out if [`Self::delete_cas`] works for some keys only: one answer stands for all.
    fn delete_cas_check(&self) -> Option<&DeleteCasCheck> {
        None
    }
    /// Every `(key, size)` under `prefix`, fully paginated internally.
    ///
    /// Only keys that start with `prefix`, or an error, and the same goes for [`Self::list_page`]:
    /// [`crate::delete_prefix`] and the sweeps of this crate delete what is listed. A driver
    /// mustn't trust its store with that. `s3` and `r2` fail with [`ErrorKind::Refused`] if an
    /// endpoint lists any other key.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>>;
    /// How much memory the keys that one [`Self::list_prefix`] returns may take, each its length
    /// and 32 bytes. What this crate gathers from the pages of [`Self::list_page`] has the same
    /// limit, and fails with [`ErrorKind::Refused`] over it. So do the values that
    /// [`crate::Collection::list_all`] and [`crate::MultiIndex::members_with`] load, by themselves.
    ///
    /// The drivers of this crate give what their config sets, as
    /// [`max_list_bytes`](crate::S3Params::max_list_bytes) of `s3`. The provided body gives 1 GiB. A
    /// decorator has to forward it, or the limit that the application has set isn't the one used. It is
    /// also how the `s3` and `r2` drivers let this crate know the time of the store, see
    /// [`crate::clock_skew`]: without it, what is written has that of this machine, however wrong. And how they tell
    /// [`crate::SpooledBackend`] which store its queue is for.
    fn max_list_bytes(&self) -> u64 {
        crate::config::DEFAULT_MAX_LIST_BYTES
    }
    /// Whether this store takes an object below another one's key (`a/b` next to `a`)
    /// and leaves one of them out of [`Self::list_prefix`], as MinIO does.
    ///
    /// Where it does, this crate refuses to create entries that could end up like that,
    /// and [`crate::key_rotation::forget_key`] refuses too: a key that such an entry
    /// still needs would be lost with it.
    ///
    /// The provided body finds out, on every call: it writes two small objects under
    /// `.conf/s3-delete-probe/`, lists them and removes them. That is right for any
    /// backend. A driver that knows the answer gives it, and a decorator does well to
    /// forward this, so that a driver that remembers it, as `s3` and `r2` do, is asked
    /// only once.
    ///
    /// # Errors
    ///
    /// When it couldn't be told. Never take that for `false`.
    async fn hides_nested_keys(&self) -> Result<bool> {
        crate::nesting::probe(self).await
    }
    /// Fetches exactly `len` bytes starting at `offset` in `key`'s stored
    /// object — the primitive `crate::lsm`'s read path is built on
    /// (`docs/s3db-fulldb-roadmap.md` phase 2): a point lookup or range scan
    /// fetches only the footer and the one or two blocks it actually needs,
    /// never a whole multi-megabyte SSTable object. Every driver here
    /// already speaks HTTP and supports native byte-range reads (S3/R2 via
    /// the standard `Range` header, `Local`/`Redb` via a seek or a slice) —
    /// mechanical per driver, not a capability that had to be invented.
    /// Required (not feature-gated like streaming): unlike large
    /// blobs, every existing driver can give this for free, there's no
    /// dependency or memory-profile tradeoff to opt out of.
    ///
    /// `offset + len` past the object's actual end is an error, not a
    /// short read — a caller that computed `offset`/`len` from a manifest
    /// entry (the only place they should come from) has a real bug if they
    /// don't match what's actually stored. A `len` of zero is within that rule:
    /// it gives no bytes for an `offset` up to the object's size, and fails for
    /// a missing key or a larger `offset` like any other range.
    ///
    /// The built-in drivers fail with [`crate::ErrorKind::NotFound`] for a
    /// missing key and [`crate::ErrorKind::InvalidInput`] past the end.
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>>;
    /// Uploads `source` (a file already on local disk, already-sealed
    /// ciphertext) to `key`, streaming — bounded memory regardless of the
    /// file's size, unlike a buffered `put`. Deliberately no CAS variant:
    /// nothing that streams ever needs conditional-write semantics.
    ///
    /// Gated behind the `streaming` feature (off by default, see this
    /// crate's `Cargo.toml`): this crate's own default profile assumes small,
    /// uniformly-sized objects (see `json`'s `MAX_OBJECT_BYTES` guard), so
    /// every driver's real chunked-upload code is dead weight, never
    /// exercised, under that profile. A caller that does need it (large binary
    /// blobs) enables the feature.
    ///
    /// The provided body fails with a permanent error, with the feature or
    /// without it. Were it required under the feature, a backend written
    /// without it would stop compiling when another crate of the build enables
    /// it. A decorator has to forward this and [`Self::get_stream`], or it
    /// hides that what it wraps can stream.
    ///
    /// The drivers in this crate upload a regular file only. Anything else, a
    /// pipe included, is [`ErrorKind::InvalidInput`], and a file that isn't as
    /// long as it says, or changes its length while it is read,
    /// [`ErrorKind::Conflict`]. In both cases what `key` had stays.
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let _ = source;
        Err(no_streaming(key, "put_stream"))
    }
    /// Downloads `key`'s raw bytes to `dest`, streaming — the other half of
    /// [`Self::put_stream`]. Missing key is a hard error (`bail`) here,
    /// unlike [`Self::get`]'s empty-bytes-plus-`None`: every real caller of
    /// this already treats "the object exists" as an invariant (a pack the
    /// manifest lists), so this just gives that a clear message instead of
    /// failing later, confusingly, at the decrypt step. Same feature-gating
    /// and same provided body as [`Self::put_stream`].
    ///
    /// The drivers in this crate put the object in a new file next to `dest`
    /// and rename it over `dest` once it is whole, so a call that fails or is
    /// dropped leaves `dest` as it was. A handle already open on the old file
    /// keeps the old content: open `dest` again to read the new one.
    ///
    /// A `dest` that can't be replaced is written to as the bytes come: a pipe
    /// or a device, an open descriptor by name (`/dev/stdout`, `/dev/fd/N`,
    /// `/proc/self/fd/N`), also when it is a regular file, and a file
    /// that is itself a mount point, as containers mount single files. There a
    /// call that fails leaves part of the object, and one that is dropped may
    /// still truncate `dest` or write to it afterwards.
    ///
    /// For any other, the directory of `dest` has to accept new files, be readable and have
    /// room for the object while the old file is still there. The new file is synced before
    /// the rename and the directory after it: a sync that fails is an error, which leaves
    /// `dest` as it was unless it is the last one, and then says so. A file system that
    /// can't sync a directory is [`ErrorKind::Config`], with nothing written. A replaced file keeps
    /// its owner and group only as far as the process may set them, and it loses
    /// its hard links (other names keep the old content), ACLs and other
    /// extended attributes.
    ///
    /// A process that is killed during a download leaves the new file behind, as
    /// `.s3db-download-*`, with part or all of the object in it. These drivers
    /// never remove one: it can't be told from the file of a download that is
    /// still running, in this process, another one or another machine sharing
    /// the directory. Delete them when nothing is downloading there.
    ///
    /// The drivers of this crate fail with [`ErrorKind::InvalidInput`] for a `dest`
    /// inside a directory that the process keeps data in (the bucket of a `local`
    /// backend, a spool, a disk cache) or for the files of an LSM log, by whatever name
    /// leads there, and for one written in place that has several hard links.
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        let _ = dest;
        Err(no_streaming(key, "get_stream"))
    }
    /// [`Self::get_stream`] into a writer instead of a file, so that a sealed
    /// object can be piped into [`crate::Cipher::open_stream_to`] without
    /// landing on disk. Same handling of a missing key and same feature-gating.
    ///
    /// The bytes are whatever is stored, unverified, and an error may come
    /// after some of them were written: only `Ok` means `dest` got the whole
    /// object. `dest` is flushed, not shut down, so a pipe has to be dropped
    /// by the caller once this returns, or its reader waits forever.
    ///
    /// The provided body downloads to a temporary file (in
    /// [`std::env::temp_dir`]) with [`Self::get_stream`] and copies it from
    /// there: correct for any backend that has that one, at the cost of one copy of the object
    /// on disk while it runs. The drivers and decorators in this crate
    /// override it to use none, except that [`crate::ThrottledBackend`] still
    /// copies when it has no permit to spare; a decorator that doesn't forward
    /// it keeps that copy.
    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        get_stream_through_file(self, key, dest).await
    }
    #[cfg(not(feature = "streaming"))]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        let _ = dest;
        Err(no_streaming(key, "get_stream_to"))
    }

    /// Forgets whatever this backend or one it wraps has cached for `key`, so
    /// that a `get` starting after this returns asks the driver again. For a
    /// write made around the cache: by another process, or through the driver
    /// directly. A read already on its way still answers its own caller, but
    /// what it brings back is not cached.
    ///
    /// Only caches reachable through this trait are affected, not a
    /// [`crate::TypedCache`], which has its own `invalidate`.
    ///
    /// The provided body does nothing, which is right for a driver. A
    /// decorator has to forward it, or the caches under it keep their entry.
    fn evict(&self, key: &str) {
        let _ = key;
    }

    /// [`Self::get`] answered by the store itself, never by a cache on the way:
    /// for a decision that must not rest on what another process may have
    /// replaced since. The caches on the way keep the answer, or at least
    /// forget the older one.
    ///
    /// The provided body evicts the key and reads it, which is right for a
    /// driver and for any decorator that forwards [`Self::evict`]. Between the
    /// two calls another task may fill a cache again, with an answer that is
    /// still newer than this call; a decorator that forwards this method
    /// instead saves its other callers that eviction.
    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.evict(key);
        self.get(key).await
    }

    /// Lets a caller downcast `&dyn Backend` back to its concrete type to
    /// check for a capability beyond this trait's minimal surface (see
    /// `crate::atomic::AtomicBackend`). No default body: the unsizing
    /// coercion from `&Self` to `&dyn Any` needs a concrete, sized `Self` at
    /// the call site, which a trait's default method body -- compiled once,
    /// generically, for every implementor at once -- can't give it. Every
    /// implementor's body is the same one line, `self`.
    fn as_any(&self) -> &dyn std::any::Any;

    /// One bounded page of a prefix listing, in ascending key order.
    ///
    /// [`Self::list_prefix`] returns every key under a prefix in one
    /// `Vec`, which is fine for the collection sizes this crate's own
    /// primitives assume and wrong for anything larger: the caller has no
    /// way to bound what it is about to hold. This is the same scan with a
    /// ceiling on it -- `after` resumes strictly after that key (`None`
    /// starts at the beginning), `limit` caps the entries returned, and
    /// [`ListPage::next_after`] is the key to pass as the next call's
    /// `after`, or `None` when the listing is exhausted.
    ///
    /// The cursor is a **key**, not an opaque provider token, so it is
    /// portable and stateless: a caller can persist one, resume a sweep in
    /// another process, or hand it to a different driver over the same
    /// data.
    ///
    /// **The default body bounds the caller, not the driver.** It lists the
    /// whole prefix, sorts it, and slices out the page -- so every driver is
    /// immediately correct and consistently ordered, and a driver that can
    /// genuinely push `after`/`limit` into its own request (`s3`'s
    /// `start_after`/`max_keys`, `redb`'s ordered range) overrides it to
    /// also bound what gets fetched. `local`'s `files` engine has no index to
    /// do that with: it stops at the page's end, but still reads the names of
    /// every directory it goes into. A caller that needs the strong
    /// guarantee should check its driver rather than assume.
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let mut entries = self.list_prefix(prefix).await?;
        // The driver is from outside this crate, and the callers delete what is listed.
        if entries.iter().any(|(key, _)| !key.starts_with(prefix)) {
            return Err(permanent(anyhow::anyhow!(
                "listing {prefix}: the backend listed a key that isn't under that prefix"
            )));
        }
        entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        let start = match after {
            // `partition_point` over sorted keys: the first index whose key
            // is strictly greater than `after`, which is where the next page
            // begins whether or not `after` itself still exists.
            Some(after) => entries.partition_point(|(key, _)| key.as_str() <= after),
            None => 0,
        };
        let end = start.saturating_add(limit).min(entries.len());
        let page: Vec<(String, u64)> = entries[start..end].to_vec();
        let next_after = (end < entries.len())
            .then(|| page.last().map(|(key, _)| key.clone()))
            .flatten();
        Ok(ListPage {
            entries: page,
            next_after,
        })
    }

    /// This backend's native-transaction capability, if it has one.
    ///
    /// Capability discovery used to be a downcast to a concrete driver type
    /// performed by the caller (`atomic::as_atomic`), which could only ever
    /// see the type at the very top of an `Arc<dyn Backend>`: a driver behind
    /// [`crate::CachedBackend`] or any other decorator silently lost the
    /// capability, and the resilience stack always puts at least one
    /// decorator in the way. Asking the backend itself lets every layer
    /// answer for its own chain.
    ///
    /// A decorator that only observes traffic (metrics, retries, throttling)
    /// forwards this to what it wraps — the resulting call bypasses that
    /// layer, which costs its bookkeeping and nothing else. A decorator whose
    /// correctness depends on seeing every write (the caches) must **not**
    /// forward a bare inner reference: a batch committed straight to the
    /// driver would leave cached entries for the keys it just changed. Those
    /// implement the capability themselves, so the invalidation still
    /// happens. Which is exactly why this is a method here rather than a
    /// downcast out there: a layer can insert itself into the capability
    /// instead of being skipped by it.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        None
    }

    /// This backend's ordered-range-scan capability, if it has one — same
    /// discovery mechanism as [`Self::as_atomic`], see there.
    ///
    /// A range scan is a read that populates no cache, so a caching
    /// decorator forwards this rather than implementing it: bypassing a
    /// write-through cache on a read can't return anything staler than the
    /// cache itself holds.
    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        None
    }

    /// The spool under this backend, with the writes queued in it by
    /// [`crate::SpooledBackend::enqueue`], if there is one: the same discovery mechanism as
    /// [`Self::as_atomic`].
    ///
    /// [`crate::key_rotation`] needs it, because a spool keeps sealed writes on local
    /// disk, where nothing in the bucket tells of them. **A decorator must forward
    /// this**, whatever else it does:
    ///
    /// ```ignore
    /// fn as_spool(&self) -> Option<&SpooledBackend> {
    ///     self.inner.as_spool()
    /// }
    /// ```
    ///
    /// The provided body is the right one for a driver. In a decorator it hides the
    /// spool under it without a warning: `reencrypt` leaves its files under the old
    /// key and `forget_key` drops that key while they need it. One that changes the
    /// keys or the bodies on their way down has to forward it too. The files hold
    /// what the spool was given, so `forget_key` may then refuse over one that it
    /// can't open, instead of losing it.
    ///
    /// Not for reading or writing: that would skip the layers above the spool.
    fn as_spool(&self) -> Option<&crate::spool::SpooledBackend> {
        None
    }
}

/// Builds the right [`Backend`] for `cfg` — the single place that turns
/// config into a live storage connection.
pub fn build_backend(cfg: &BackendConfig) -> Result<Arc<dyn Backend>> {
    Ok(match cfg {
        BackendConfig::S3(params) => Arc::new(crate::s3::S3Backend::new(params)?),
        BackendConfig::R2(params) => Arc::new(crate::s3::S3Backend::new_r2(params)?),
        BackendConfig::Local(params) => {
            crate::config::ensure_max_get_bytes(params.max_get_bytes)?;
            crate::config::ensure_max_list_bytes(params.max_list_bytes)?;
            Arc::new(crate::local::LocalBackend::new(params))
        }
    })
}

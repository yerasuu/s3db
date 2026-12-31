//! What went wrong, in a form a caller can branch on.
//!
//! Every fallible call of this crate returns [`anyhow::Error`], whose text is
//! for people and changes between versions. [`ErrorKind::of`] reads the class of
//! an error from anywhere in its chain, so that a caller can answer 400 or 409
//! instead of 500, retry, or give up, without matching on a message:
//!
//! ```
//! use s3db::ErrorKind;
//!
//! fn status(err: &anyhow::Error) -> u16 {
//!     match ErrorKind::of(err) {
//!         ErrorKind::InvalidInput => 400,
//!         ErrorKind::NotFound => 404,
//!         ErrorKind::Conflict => 409,
//!         ErrorKind::Unconfirmed => 503,
//!         _ => 500,
//!     }
//! }
//! # assert_eq!(status(&ErrorKind::Conflict.tag(anyhow::anyhow!("taken"))), 409);
//! ```
//!
//! Not every error is classified: one this crate has no class for, or one that
//! comes from below it (the filesystem, the network, a provider's SDK), is
//! [`ErrorKind::Other`]. Whether such an error is worth retrying is what
//! [`crate::backend::is_permanent`] answers.
//!
//! **The text of an error quotes entry names and object keys**, and a key of an
//! index under [`crate::Segment::Raw`] or [`crate::Segment::Base64`] holds the
//! indexed value. A rejected name or value may be quoted as given. That is on
//! purpose: don't log an error, or show it to a client, if they mustn't see
//! those. The crate's own log lines leave them out above debug level.

use crate::backend;

/// The class of an error returned by this crate. See [`ErrorKind::of`].
///
/// A conflict on a single conditional write is not an error: it comes back in
/// band, as [`crate::Cas::Conflict`]. [`ErrorKind::Conflict`] is for the calls
/// that have no such answer to give.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// The call is at fault and would fail the same way again: a name, key,
    /// value or argument this crate doesn't accept, or a handle that can't do
    /// what was asked of it (a write through a read-only table). Nothing was
    /// written.
    InvalidInput,
    /// What the caller configured doesn't match the bucket: the passphrase or
    /// encryption mode, a bucket never initialized or another one than the
    /// pinned one, the wrong family of open functions, data written by a newer
    /// version, a local directory that belongs to the other engine, a write to one
    /// on a file system that refuses to sync directories, or settings that are
    /// refused as given.
    Config,
    /// What was asked for isn't stored. Reads that have an in-band answer for
    /// an absent key (`None`, a default) don't fail with this.
    NotFound,
    /// Someone else holds, changed or already started what this call needed: a
    /// lease held or lost, a read snapshot that expired, a run already in
    /// progress, an id already taken, a key still in use, a value that kept
    /// changing until the call gave up, or a condition of a
    /// [`crate::db::Batch`] that doesn't hold. Reading the state again
    /// and retrying may succeed.
    Conflict,
    /// The store turned the request down and will turn it down again
    /// ([`crate::backend::is_permanent`]): a key or object it can't hold, an
    /// operation it doesn't implement, a rejected credential.
    Refused,
    /// The store didn't answer or didn't confirm, so a write or a delete may or
    /// may not have landed; or the request wasn't sent because the store has
    /// been failing (an open circuit breaker). Retry later.
    ///
    /// From [`crate::db`] a commit has it only if it may be stored, and
    /// [`crate::db::Unknown`] in the chain says where to look.
    Unconfirmed,
    /// The store couldn't be reached in time, and nothing of the write was sent, or can land
    /// any more. Retry later. Only [`crate::db`] tells it from [`Self::Unconfirmed`].
    Unavailable,
    /// A limit of this crate on what it holds locally is reached, such as the queue of
    /// [`crate::SpooledBackend::enqueue`] that of the commits of [`crate::db`] or
    /// [`crate::TableConfig::max_unflushed_bytes`], of rows or of the log. Nothing was accepted: retry
    /// once there is room.
    Overloaded,
    /// Stored data can't be authenticated or decoded: damaged, truncated,
    /// replaced, sealed under another key, or a table row that doesn't match the
    /// schema. A wrong passphrase on an object read looks the same as a damaged
    /// object.
    Corrupt,
    /// Not classified. See the [module documentation](self).
    Other,
}

impl ErrorKind {
    /// The class of `err`, read through any context added on top of it.
    ///
    /// The outermost class wins: a layer that reclassified an error from
    /// below knew more about what the caller asked for.
    #[must_use]
    pub fn of(err: &anyhow::Error) -> Self {
        let mut layer = err;
        let mut permanent = None;
        loop {
            // Looked for first: a `Tagged` below it hides nothing above itself,
            // so one that is found is the outer of the two.
            if let Some(classified) = layer.downcast_ref::<Classified>() {
                return classified.kind;
            }
            if let Some(tagged) = layer.downcast_ref::<Tagged>() {
                return tagged.kind;
            }
            if layer.downcast_ref::<crate::db::Unknown>().is_some() {
                return ErrorKind::Unconfirmed;
            }
            // A permanent error hides what it wraps from `downcast_ref`, so a
            // class given below it has to be looked for by hand.
            let Some((inner, kind)) = backend::permanent_layer(layer) else {
                break;
            };
            permanent.get_or_insert(kind);
            layer = inner;
        }
        if backend::is_unexplained_conflict(err) {
            return ErrorKind::Unconfirmed;
        }
        permanent.unwrap_or(ErrorKind::Other)
    }

    /// Gives `err` this class, for [`ErrorKind::of`] to find. What the error
    /// prints is unchanged, and so is [`crate::backend::is_permanent`].
    ///
    /// For an implementation of [`crate::Backend`] outside this crate, or a
    /// caller's own layer, whose errors should be told apart like this crate's.
    #[must_use]
    pub fn tag(self, err: anyhow::Error) -> anyhow::Error {
        anyhow::Error::new(Tagged {
            error: err,
            kind: self,
            origin: Origin::Unstated,
        })
    }

    /// [`Self::tag`] as a layer of context. For an error from a decoder or the
    /// like, whose own type a caller may downcast to: a tag would hide it.
    pub(crate) fn context(self, err: impl Into<anyhow::Error>, message: impl Into<String>) -> anyhow::Error {
        err.into().context(Classified {
            kind: self,
            message: message.into(),
        })
    }
}

/// A message of context that also says the [`ErrorKind`].
#[derive(Debug)]
struct Classified {
    kind: ErrorKind,
    message: String,
}

impl std::fmt::Display for Classified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Carries an [`ErrorKind`] in an error chain without showing in it.
#[derive(Debug)]
struct Tagged {
    error: anyhow::Error,
    kind: ErrorKind,
    origin: Origin,
}

/// What [`is_undecodable`] looks for. Not a `bool`: `{:?}` of the error shows it, where a
/// `true` next to the message would read as the value that was stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Unstated,
    Decoding,
}

impl std::fmt::Display for Tagged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}

impl std::error::Error for Tagged {
    // Not the error itself: it would print twice in a `{:#}` chain.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

/// A stored object that a pass over many couldn't read, and so left as it was. The
/// report of the pass has it, and isn't complete.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UnreadableObject {
    pub key: String,
    /// [`ErrorKind::Corrupt`], or [`ErrorKind::Config`] for a record that a newer version
    /// of this crate wrote: nothing is wrong with that one, so don't delete it. In a
    /// [`crate::SweepReport`] also [`ErrorKind::Refused`], for a blob whose manifest has a
    /// key that the store can't hold.
    pub kind: ErrorKind,
    /// The error with its causes, as text. Like the key it may quote names and indexed
    /// values, so it is not for a log that isn't to have them.
    pub error: String,
}

impl UnreadableObject {
    pub(crate) fn new(key: String, error: &anyhow::Error) -> Self {
        UnreadableObject {
            key,
            kind: ErrorKind::of(error),
            error: format!("{error:#}"),
        }
    }
}

/// Context that says which of this crate's own records can't be read, for a caller that
/// has to report it and only gets the error of something that depended on it.
#[derive(Debug)]
struct UnreadableRecord {
    key: String,
}

impl std::fmt::Display for UnreadableRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "reading the record {}", self.key)
    }
}

/// Adds to `err` that it is why the record at `key` can't be read. Not for a store that
/// failed to answer, which says nothing of the record.
pub(crate) fn of_record(err: anyhow::Error, key: &str) -> anyhow::Error {
    err.context(UnreadableRecord { key: key.to_string() })
}

/// The record that [`of_record`] said `err` is about, if it did.
pub(crate) fn unreadable_record(err: &anyhow::Error) -> Option<UnreadableObject> {
    let UnreadableRecord { key } = find(err)?;
    Some(UnreadableObject::new(key.clone(), err))
}

/// Whether `err` says that something is stored and can't be read, which no other
/// attempt changes, instead of the store failing to answer.
pub(crate) fn is_corrupt(err: &anyhow::Error) -> bool {
    ErrorKind::of(err) == ErrorKind::Corrupt
}

/// Whether a read failed only because of what the object holds: it was fetched and
/// opened, and isn't a value of the type asked for. That damage is this object's own, so
/// a page showing many can leave it out and say so.
///
/// `false` for the rest of [`ErrorKind::Corrupt`], above all for an object that can't be
/// opened. That is also what every object looks like under the wrong key, where leaving
/// them out would show a full collection as an empty one. `false` too when the store
/// failed, and for a record of this crate's that a newer version wrote
/// ([`ErrorKind::Config`]).
///
/// It is about the reads of typed values: [`crate::get_json`] and those of
/// [`crate::Collection`], [`crate::Singleton`] and the indexes.
///
/// ```
/// use s3db::error::is_undecodable;
/// use s3db::{Backend, Cipher, Collection};
///
/// const NOTES: Collection = Collection::new("notes");
///
/// /// The note to show, or why there is none.
/// async fn shown(backend: &dyn Backend, cipher: &Cipher, name: &str) -> anyhow::Result<String> {
///     match NOTES.get::<String>(backend, cipher, name).await {
///         Ok((note, _etag)) => Ok(note.unwrap_or_else(|| "no such note".to_string())),
///         Err(error) if is_undecodable(&error) => Ok("this note is damaged".to_string()),
///         Err(error) => Err(error),
///     }
/// }
/// ```
#[must_use]
pub fn is_undecodable(err: &anyhow::Error) -> bool {
    let mut layer = err;
    // A class given on top of it hides the mark.
    while let Some(tagged) = layer.downcast_ref::<Tagged>() {
        if tagged.origin == Origin::Decoding {
            return true;
        }
        layer = &tagged.error;
    }
    false
}

/// Gives `err` [`ErrorKind::Corrupt`] and what [`is_undecodable`] looks for.
pub(crate) fn undecodable(err: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(Tagged {
        error: err,
        kind: ErrorKind::Corrupt,
        origin: Origin::Decoding,
    })
}

/// `downcast_ref`, also looking under the classes given on top of the error:
/// a [`Tagged`] hides what it wraps, and what [`crate::backend`] marks must
/// stay visible whatever class a layer above gives it.
pub(crate) fn find<T>(mut err: &anyhow::Error) -> Option<&T>
where
    T: std::fmt::Display + std::fmt::Debug + Send + Sync + 'static,
{
    loop {
        if let Some(found) = err.downcast_ref::<T>() {
            return Some(found);
        }
        err = &err.downcast_ref::<Tagged>()?.error;
    }
}

/// `anyhow::bail!` with an [`ErrorKind`].
macro_rules! fail {
    ($kind:ident, $($arg:tt)*) => {
        return Err($crate::error::ErrorKind::$kind.tag(anyhow::anyhow!($($arg)*)))
    };
}

/// `anyhow::ensure!` with an [`ErrorKind`].
macro_rules! check {
    ($kind:ident, $cond:expr, $($arg:tt)*) => {
        if !$cond {
            $crate::error::fail!($kind, $($arg)*);
        }
    };
}

pub(crate) use {check, fail};

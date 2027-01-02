//! What a write that lost its race did, when an attempt of it got no answer.
//!
//! [`crate::RetryBackend`] then finds another value at the key, which doesn't tell whether that attempt was carried out
//! and its value replaced since. It answers [`Cas::Conflict`], as most of this crate recognizes its own writes or
//! writes them again to no harm. Whoever would derive a change anew on a conflict asks here, or makes it twice.
//!
//! An entry of a [`Collection`] has a history: its value is archived before it is replaced or deleted, under the etag it
//! had. Where the etags are the MD5 of the body, that of the write is known without the store having told it, and no
//! other write has the same, as each sealed body has a nonce of its own.
//!
//! [`crate::run_update`] archives what the ops of [`Collection::put_op`] replace. For any other it only knows the key, which
//! doesn't tell the collection nor the name, and what it replaces as the version it expects leaves no trace. But what it
//! replaces without having expected it goes to a copy that is found by the key and the body, history or not.

use crate::backend::{Backend, Cas, is_overtaken, is_undecided, is_version_gone};
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::resilience::in_doubt;
use crate::txn_update::replaced::was_kept;
use anyhow::{Result, anyhow};
use md5::{Digest, Md5};
use std::cell::RefCell;
use std::future::Future;

tokio::task_local! {
    /// Set while a write is sent by [`noticing_doubt`], to its body once it is in doubt.
    static IN_DOUBT: RefCell<Option<Vec<u8>>>;

    /// Set while the creation of an entry is sent: its history tells whether it landed. Only for a body sealed for this
    /// one write: any other may be in the history from before.
    static CREATING: (Collection, String);
}

/// The entry that the [`Backend::put_cas`] being run creates, if [`put_entry`] sent it. To be asked when the call
/// starts: one that its caller gives up on may go on in another task, where this isn't known.
pub(crate) fn entry_being_created() -> Option<(Collection, String)> {
    CREATING.try_with(Clone::clone).ok()
}

/// Whether `sealed`, a creation of that entry at `key`, landed and was replaced or deleted since. `false` also if no
/// trace of it was kept, as after [`Collection::delete_without_archive`] or where the etags aren't the MD5 of the body.
pub(crate) async fn was_created_and_replaced(
    backend: &dyn Backend,
    (collection, name, key): (&Collection, &str, &str),
    sealed: &[u8],
) -> Result<bool> {
    let archived = collection.history_key(name, &md5_etag(sealed))?;
    Ok(backend.get_uncached(&archived).await?.1.is_some() || was_kept(backend, key, sealed).await?)
}

/// Runs `write`, a [`Backend::put_cas`], and also gives back its body if it ended in a conflict that may come from an
/// attempt of its own, or in an error that [`is_undecided`]. With none of those it costs nothing.
///
/// Not a method of [`Backend`]: a decorator from outside this crate wouldn't forward it. If one runs the call in another
/// task, nothing is noticed.
async fn noticing_doubt<F: Future>(write: F) -> (F::Output, Option<Vec<u8>>) {
    IN_DOUBT
        .scope(RefCell::new(None), async {
            let written = write.await;
            (written, IN_DOUBT.with(RefCell::take))
        })
        .await
}

/// Tells [`noticing_doubt`] of such an end.
pub(crate) fn notice_doubt(body: Vec<u8>) {
    // Nobody is listening for any other write.
    let _ = IN_DOUBT.try_with(|noticed| noticed.replace(Some(body)));
}

/// `changed`, the answer to a conditional write or delete, with [`Cas::Conflict`] for one after which [`is_version_gone`].
/// Over ballots that takes no more than several callers at once, without any request failing. [`crate::RetryBackend`]
/// answers it to a delete without an answer that finds the key gone, or with another version.
///
/// Only for who looks at the key again on a conflict and goes by what is there, whether its own change came and went or
/// not, as [`crate::RetryBackend`] asks of it too. Never for who passes the conflict on as that nothing was done, nor for
/// who goes on to delete whatever is there by then: its delete may have been carried out, and what it finds have been
/// created after that, by somebody who was told so. That one stops with the error if it finds anything.
pub(crate) fn or_look_again(changed: Result<Cas>) -> Result<Cas> {
    match changed {
        Err(error) if is_version_gone(&error) => Ok(Cas::Conflict),
        changed => changed,
    }
}

/// The etag of `body` on a store where it is the MD5 of it, quoted as S3 returns them.
pub(crate) fn md5_etag(body: &[u8]) -> String {
    let digest: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{digest}\"")
}

/// [`Backend::put_cas`] of a key without history. [`Cas::Ok`] also if a write in doubt is found to be there, or if a
/// transaction replaced it since. A conflict means that nothing was written: where that can't be told, it is
/// [`crate::ErrorKind::Unconfirmed`].
///
/// `body` has to be a sealed one, which nobody else can have stored. With any other, [`Cas::Ok`] may be for equal bytes of
/// somebody else, which only serves a caller that asks for the key to have them: for one that derives a change from what it
/// read, its own would be lost.
pub(crate) async fn put_for_sure(
    backend: &dyn Backend,
    key: &str,
    body: Vec<u8>,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    match noticing_doubt(backend.put_cas(key, body, expected_etag)).await {
        (Ok(Cas::Conflict), Some(sealed)) => match was_stored(backend, key, &sealed).await {
            Ok(true) => Ok(Cas::Ok),
            Ok(false) => Err(unknown(key, &anyhow!("the key keeps no history"))),
            Err(error) => Err(unknown(key, &error)),
        },
        (Err(error), Some(sealed)) if is_undecided(&error) => match was_stored(backend, key, &sealed).await {
            Ok(true) => Ok(Cas::Ok),
            Ok(false) | Err(_) => Err(error),
        },
        (written, _) => written,
    }
}

/// Whether `sealed` is at `key`, or a transaction kept a copy of it. `false` doesn't say that it never was there.
///
/// The live value is read first: a transaction keeps its copy before it writes, so one that replaces it in between has
/// left the copy by then.
async fn was_stored(backend: &dyn Backend, key: &str, sealed: &[u8]) -> Result<bool> {
    let live = backend.get_uncached(key).await;
    if is_live(&live, sealed) || was_kept(backend, key, sealed).await? {
        return Ok(true);
    }
    live.map(|_| false)
}

/// Whether `live`, what a key was read to have, is `sealed`. An absent key reads as an empty body.
fn is_live(live: &Result<(Vec<u8>, Option<String>)>, sealed: &[u8]) -> bool {
    matches!(live, Ok((live, Some(_))) if live == sealed)
}

/// [`put_for_sure`] of the entry `name` of `collection`, which is at `key`: [`Cas::Ok`] also if it was written and
/// replaced or deleted since. [`crate::RetryBackend`] doesn't send a creation again that the history tells of.
pub(crate) async fn put_entry(
    backend: &dyn Backend,
    cipher: &Cipher,
    (collection, name, key): (&Collection, &str, &str),
    sealed: Vec<u8>,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    let write = noticing_doubt(backend.put_cas(key, sealed, expected_etag));
    let written = match expected_etag {
        Some(_) => write.await,
        None => CREATING.scope((collection.clone(), name.to_string()), write).await,
    };
    match written {
        (Ok(Cas::Conflict), Some(sealed)) => settle(backend, cipher, (collection, name, key), &sealed)
            .await
            .map_err(|error| unknown(key, &error)),
        (Err(error), Some(sealed)) if is_undecided(&error) => {
            match settle(backend, cipher, (collection, name, key), &sealed).await {
                Ok(Cas::Ok) => Ok(Cas::Ok),
                Ok(Cas::Conflict) if is_overtaken(&error) => Ok(Cas::Conflict),
                // That it can't be found doesn't say that it wasn't written: it may still land.
                Ok(Cas::Conflict) | Err(_) => Err(error),
            }
        }
        (written, _) => written,
    }
}

fn unknown(key: &str, why: &anyhow::Error) -> anyhow::Error {
    in_doubt(&format!("the write to {key}, which has another value now,"), why)
}

/// What became of `sealed`, a write of that entry that is in doubt. An error if there is no telling.
///
/// The live value is read before the history, and not after: one that is replaced in between was archived first, so it is
/// found in one of them.
async fn settle(
    backend: &dyn Backend,
    cipher: &Cipher,
    (collection, name, key): (&Collection, &str, &str),
    sealed: &[u8],
) -> Result<Cas> {
    let live = backend.get_uncached(key).await;
    if is_live(&live, sealed) {
        return Ok(Cas::Ok);
    }
    let etag = md5_etag(sealed);
    // Also without history: a delete archives all the same. Uncached, as what is looked for is of a moment ago.
    if backend
        .get_uncached(&collection.history_key(name, &etag)?)
        .await?
        .1
        .is_some()
    {
        return Ok(Cas::Ok);
    }
    if was_kept(backend, key, sealed).await? {
        return Ok(Cas::Ok);
    }
    anyhow::ensure!(collection.keeps_history(), "the collection keeps no history");
    let (live, live_etag) = live?;
    // `reencrypt` and a migration write over a value without archiving it, and leave this trace.
    if cipher.is_reseal_of_version(key, &live, &etag).unwrap_or(false) {
        return Ok(Cas::Ok);
    }
    // That it isn't in the history only says something if it would be there by that etag.
    anyhow::ensure!(
        live_etag.is_some_and(|live_etag| live_etag == md5_etag(&live)),
        "it isn't in the history, and there is no telling whether it would be there under the MD5 of its body"
    );
    Ok(Cas::Conflict)
}

//! Whether a bucket holds a database, for what goes over a whole bucket and would break it.

use super::format::{FIRST_LSN, may_be_format};
use super::keys::{Root, root_of_data};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::fail;
use crate::payload::{StoredObject, read_object};
use anyhow::Result;

/// Far more than any `FORMAT` takes, so that a large object with that name isn't downloaded.
const MAX_FORMAT_BYTES: u64 = 64 * 1024;

/// An object that tells that there is a database, or what is left of one.
pub(crate) struct Trace {
    pub(crate) root: String,
    pub(crate) key: String,
    /// It is a `FORMAT`, or can't be told from one.
    is_format: bool,
}

/// By the form of `key` alone, so not by a `FORMAT`: entries can be called that too.
pub(crate) fn trace_in_key(key: &str) -> Option<Trace> {
    root_of_data(key).map(|root| Trace {
        root: root.to_string(),
        key: key.to_string(),
        is_format: false,
    })
}

/// By reading what is stored: the object at `key`, of `size` bytes, if it is called `FORMAT`.
///
/// `may_hide` is whether the store may leave objects below another one's key out of its
/// listings. A database whose root is `key` is looked for by name then. One further below
/// can't be found, and nothing that goes by the same listing touches it either.
pub(crate) async fn trace_in_store(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    size: u64,
    may_hide: bool,
) -> Result<Option<Trace>> {
    if let Some(root) = key.strip_suffix("/FORMAT")
        && size <= MAX_FORMAT_BYTES
        && let Ok(root) = Root::new(root)
        && let Some(found) = trace_of_format(backend, cipher, &root).await?
    {
        return Ok(Some(found));
    }
    if may_hide && let Ok(root) = Root::new(key) {
        if let Some(found) = trace_of_format(backend, cipher, &root).await? {
            return Ok(Some(found));
        }
        // Without its `FORMAT` it is still one. The first record is never deleted.
        let first = root.log(FIRST_LSN);
        if !matches!(read_object(backend, &first).await?, StoredObject::Gone) {
            return Ok(trace_in_key(&first));
        }
    }
    Ok(None)
}

async fn trace_of_format(backend: &dyn Backend, cipher: &Cipher, root: &Root) -> Result<Option<Trace>> {
    let key = root.format();
    let may_be_one = match read_object(backend, &key).await? {
        StoredObject::Gone => false,
        StoredObject::Found { sealed, .. } => may_be_format(&key, &sealed, cipher),
        StoredObject::Damaged => true,
    };
    Ok(may_be_one.then(|| Trace {
        root: root.as_str().to_string(),
        key,
        is_format: true,
    }))
}

/// Refuses to seal again in place the bucket whose whole listing is `objects` if it holds a
/// database, at whatever root, or what is left of one. Each record has the digest of the
/// one before, so sealing one again breaks the log. It only reads. `may_hide` is as for
/// [`trace_in_store`].
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if there is one, or if that can't be ruled out. Others are
/// of the store.
pub(crate) async fn refuse_databases(
    backend: &dyn Backend,
    cipher: &Cipher,
    objects: &[(String, u64)],
    may_hide: bool,
) -> Result<()> {
    // First, since it takes no request.
    if let Some(found) = objects.iter().find_map(|(key, _)| trace_in_key(key)) {
        return refuse(&found);
    }
    for (key, size) in objects {
        if let Some(found) = trace_in_store(backend, cipher, key, *size, may_hide).await? {
            return refuse(&found);
        }
    }
    Ok(())
}

fn refuse(found: &Trace) -> Result<()> {
    let Trace { root, key, is_format } = found;
    if *is_format {
        fail!(
            Refused,
            "the bucket holds a database of s3db::db at {root:?}, or an object at {key:?} that can't be told from \
             one: its objects can't be sealed again in place"
        );
    }
    fail!(
        Refused,
        "the bucket holds a database of s3db::db at {root:?}, or what is left of one: its objects can't be sealed \
         again in place, since each record of its log has the digest of the one before"
    )
}

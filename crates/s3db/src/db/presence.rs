//! Whether a bucket holds a database, for what goes over a whole bucket and would break it.

use super::format::{FIRST_LSN, may_be_format};
use super::keys::{Root, root_of_data};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::{check, fail};
use crate::payload::{StoredObject, read_object};
use anyhow::Result;

/// Far more than any `FORMAT` takes, so that a large object with that name isn't downloaded.
const MAX_FORMAT_BYTES: u64 = 64 * 1024;

/// Refuses to seal again in place the bucket whose whole listing is `objects` if it holds a
/// database, at whatever root, or what is left of one. Each record has the digest of the
/// one before, so sealing one again breaks the log. It only reads.
///
/// `may_hide` is whether the store may leave objects below another one's key out of its
/// listings. A database whose root is such a key is looked for by name. One further below
/// can't be found, and nothing that goes by the same listing touches it either.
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
    if let Some(root) = objects.iter().find_map(|(key, _)| root_of_data(key)) {
        return found(root);
    }
    for (key, size) in objects {
        if let Some(root) = key.strip_suffix("/FORMAT")
            && *size <= MAX_FORMAT_BYTES
            && let Ok(root) = Root::new(root)
        {
            refuse_format(backend, cipher, &root).await?;
        }
        if may_hide && let Ok(root) = Root::new(key) {
            refuse_format(backend, cipher, &root).await?;
            // Without its `FORMAT` it is still one. The first record is never deleted.
            if !matches!(read_object(backend, &root.log(FIRST_LSN)).await?, StoredObject::Gone) {
                return found(root.as_str());
            }
        }
    }
    Ok(())
}

async fn refuse_format(backend: &dyn Backend, cipher: &Cipher, root: &Root) -> Result<()> {
    let key = root.format();
    let is_other = match read_object(backend, &key).await? {
        StoredObject::Gone => true,
        StoredObject::Found { sealed, .. } => !may_be_format(&key, &sealed, cipher),
        StoredObject::Damaged => false,
    };
    check!(
        Refused,
        is_other,
        "the bucket holds a database of s3db::db at {:?}, or an object at {key:?} that can't be told from one: its \
         objects can't be sealed again in place",
        root.as_str()
    );
    Ok(())
}

fn found(root: &str) -> Result<()> {
    fail!(
        Refused,
        "the bucket holds a database of s3db::db at {root:?}, or what is left of one: its objects can't be sealed \
         again in place, since each record of its log has the digest of the one before"
    )
}

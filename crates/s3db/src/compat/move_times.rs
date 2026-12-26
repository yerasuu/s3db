//! [`Step::MoveTimes`]: what the `files` engine had to put at a hashed key because another
//! name was in the way, back where every store looks for it.

use super::apply::{Step, Unmigrated};
use super::check::Kind;
use crate::backend::{Backend, is_clash, is_refused};
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::ErrorKind;
use crate::payload::list_all_keys;
use crate::record_keys::{Whose, may_lack_room, name_at, whose};
use crate::spool::without_replay;
use crate::ttl::move_deadline;
use anyhow::{Context, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum What {
    Creation,
    Deadline,
}

/// A record at a hashed key, see [`crate::record_keys`].
#[derive(Debug, Clone, Copy)]
pub(super) struct HashedTimes<'a> {
    /// Of its collection.
    pub(super) prefix: &'a str,
    pub(super) name_hash: &'a str,
    what: What,
}

impl<'a> HashedTimes<'a> {
    /// `None` for any other key, those of these records whose key tells the name included.
    /// It doesn't look at whether the key is under a prefix of this crate's own.
    pub(super) fn of(key: &'a str) -> Option<Self> {
        let (prefix, what, rest) = if let Some((prefix, rest)) = key.split_once("/.created/") {
            (prefix, What::Creation, rest)
        } else {
            let (prefix, rest) = key.split_once("/.expiry-at/")?;
            (prefix, What::Deadline, rest)
        };
        match whose(rest)? {
            Whose::Hash(name_hash) => Some(HashedTimes {
                prefix,
                name_hash,
                what,
            }),
            Whose::Name(_) => None,
        }
    }
}

const NO_PLACE: &str = "the record of another name, or a directory it left, is where this one goes. It counts here as \
                        it is, but not in a copy of the bucket in another store than a local engine: run this step \
                        there too, before using the copy";

/// Returns how many it moved.
pub(super) async fn move_times(
    backend: &dyn Backend,
    cipher: &Cipher,
    unmigrated: &mut Vec<Unmigrated>,
) -> Result<u64> {
    let mut changed = 0;
    for key in list_all_keys(backend, "").await? {
        // Exactly those `check` reports, so not what a backup holds: a restore looks at both
        // keys on any store.
        if !matches!(Kind::of(&key), Some(Kind::ExpiryMark { .. } | Kind::CreationAtHash)) {
            continue;
        }
        let Some(times) = HashedTimes::of(&key) else { continue };
        // The spool must not write one again later that has no place now.
        match without_replay(move_one(backend, cipher, &key, times)).await {
            Ok(was_moved) => changed += u64::from(was_moved),
            Err(error) => {
                let reason = if is_clash(&error) {
                    NO_PLACE.to_string()
                } else if is_refused(&error) || matches!(ErrorKind::of(&error), ErrorKind::Corrupt | ErrorKind::Config)
                {
                    format!("{error:#}")
                } else {
                    return Err(error).with_context(|| format!("moving {key}"));
                };
                unmigrated.push(Unmigrated {
                    step: Step::MoveTimes,
                    key,
                    reason,
                });
            }
        }
    }
    Ok(changed)
}

/// `false` if it is gone, or of a name that every store looks for at both keys.
async fn move_one(backend: &dyn Backend, cipher: &Cipher, key: &str, times: HashedTimes<'_>) -> Result<bool> {
    let HashedTimes {
        prefix,
        name_hash,
        what,
    } = times;
    let Some(name) = name_at(backend, cipher, key, name_hash).await? else {
        return Ok(false);
    };
    if may_lack_room(&name) {
        return Ok(false);
    }
    let collection = Collection::new_owned(prefix.to_string());
    match what {
        What::Creation => collection.move_creation(backend, cipher, &name).await?,
        What::Deadline => move_deadline(backend, cipher, &collection, &name).await?,
    }
    Ok(true)
}

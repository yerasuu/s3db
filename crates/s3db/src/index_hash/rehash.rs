//! Replacing the index hash secret, for when whoever may have read it should
//! stop being able to recognise values: after a data key leaked, since the
//! secret is sealed under that key.
//!
//! A hash can't be turned back into its value, so the entries of the old secret
//! can't be moved: the indexes are made again under the new one, from whatever
//! the application has the values in, while the old entries go on answering.
//!
//! 1. If the data key leaked, first rotate it, [`crate::key_rotation::reencrypt`]
//!    and [`crate::key_rotation::forget_key`]: the new secret is sealed under
//!    the key that is active when it is made.
//! 2. Stop the writers of the hashed indexes.
//! 3. [`IndexHasher::begin_rehash`] gives the next secret. With it, make every
//!    hashed index again: `reindex` of [`crate::SecondaryIndex`],
//!    [`crate::MultiIndex`] and [`crate::ShardedIndex`] (`reindex_<field>` with
//!    `#[derive(Entity)]`), or your own claims for an index no collection can
//!    give back. They go to a directory of their own (`.h1-2/` for the second
//!    secret), next to the entries in use.
//! 4. [`IndexHasher::complete_rehash`] makes it the bucket's secret.
//!    [`IndexHasher::open`] returns it from then on: restart the application,
//!    or hand it the new hasher, and let the writers back in.
//! 5. `clear_unhashed` on each index deletes the entries of the old secret,
//!    except those that hold something the new one has fewer entries of. Best
//!    done before the writers are back, since what they release counts too.
//!
//! Interrupted before step 4, nothing has changed for readers: do steps 3 and 4
//! again, which only add what is missing, or [`IndexHasher::abandon_rehash`].
//! Completing before every index was made again is what must not happen: its
//! lookups miss until it is.

use super::{INDEX_HASH_KEY, IndexHasher, MAX_ATTEMPTS, Pending, Stored, current, hasher, random_secret, read};
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::payload::put_json;
use anyhow::{Context, Result};

impl IndexHasher {
    /// The secret a rehash is moving the indexes to, starting one if none is
    /// under way. See the [module documentation](self) for the steps.
    ///
    /// [`Self::open`] goes on returning the current secret until
    /// [`Self::complete_rehash`].
    ///
    /// # Errors
    ///
    /// When the bucket has no secret yet, and as [`Self::open`].
    pub async fn begin_rehash(backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        for _ in 0..MAX_ATTEMPTS {
            let (mut stored, etag) = existing(backend, cipher).await?;
            if let Some(pending) = &stored.pending {
                return hasher(&pending.key, pending.generation);
            }
            let generation = stored
                .newest()
                .checked_add(1)
                .context("this bucket has used up its index hash generations")?;
            stored.issued = generation;
            stored.pending = Some(Pending {
                generation,
                key: random_secret()?,
            });
            // On a conflict another instance began one: return that.
            if put_json(backend, INDEX_HASH_KEY, &stored, Some(&etag), cipher).await? == Cas::Ok {
                let pending = stored.pending.as_ref().context("the pending secret just stored")?;
                return hasher(&pending.key, pending.generation);
            }
        }
        crate::error::fail!(Conflict, "couldn't begin a rehash: {INDEX_HASH_KEY} kept changing")
    }

    /// Whether a rehash was begun and neither completed nor abandoned.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub async fn rehash_pending(backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        Ok(existing(backend, cipher).await?.0.pending.is_some())
    }

    /// Makes the secret of the rehash under way the bucket's, and forgets the
    /// one before it. Returns the bucket's secret, also when no rehash was
    /// pending: a completion whose answer was lost is simply asked again.
    ///
    /// **Every hashed index has to have been made again first.** Nothing here
    /// can check that, and one that wasn't finds nothing afterwards.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub async fn complete_rehash(backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        for _ in 0..MAX_ATTEMPTS {
            let (mut stored, etag) = existing(backend, cipher).await?;
            let Some(pending) = stored.pending.take() else {
                return current(&stored);
            };
            stored.generation = pending.generation;
            stored.key = pending.key;
            if put_json(backend, INDEX_HASH_KEY, &stored, Some(&etag), cipher).await? == Cas::Ok {
                return current(&stored);
            }
        }
        crate::error::fail!(Conflict, "couldn't complete the rehash: {INDEX_HASH_KEY} kept changing")
    }

    /// Gives up the rehash under way, if any: its secret is forgotten and the
    /// current one stays. The entries made with it are left for
    /// `clear_unhashed`, and the next rehash gets a generation of its own.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub async fn abandon_rehash(backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        for _ in 0..MAX_ATTEMPTS {
            let (mut stored, etag) = existing(backend, cipher).await?;
            if stored.pending.take().is_none() {
                return Ok(());
            }
            if put_json(backend, INDEX_HASH_KEY, &stored, Some(&etag), cipher).await? == Cas::Ok {
                return Ok(());
            }
        }
        crate::error::fail!(Conflict, "couldn't abandon the rehash: {INDEX_HASH_KEY} kept changing")
    }
}

async fn existing(backend: &dyn Backend, cipher: &Cipher) -> Result<(Stored, String)> {
    super::ensure_encrypted(cipher)?;
    read(backend, cipher).await?.ok_or_else(|| {
        crate::error::ErrorKind::NotFound.tag(anyhow::anyhow!(
            "{INDEX_HASH_KEY} does not exist: this bucket has no index hash secret to replace"
        ))
    })
}

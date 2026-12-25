//! Replacing the index hash secret, for when whoever may have read it should
//! stop being able to recognise values: after a data key leaked, since the
//! secret is sealed under that key.
//!
//! Each entry of a hashed index holds the value it is of, so it can be named again
//! under the new secret, while the old one goes on answering.
//!
//! 1. If the data key leaked, first rotate it, [`crate::key_rotation::reencrypt`]
//!    and [`crate::key_rotation::forget_key`]: the new secret is sealed under
//!    the key that is active when it is made.
//! 2. Stop the writers of the hashed indexes.
//! 3. [`IndexHasher::begin_rehash`] gives the next secret. With it, call `rehash`
//!    on every hashed index: [`crate::SecondaryIndex::rehash`],
//!    [`crate::MultiIndex::rehash`] and [`crate::ShardedIndex::rehash`] (on
//!    `<field>_index(&next)` with `#[derive(Entity)]`). The entries go to a
//!    directory of their own (`.h1-2/` for the second secret), next to the ones in
//!    use. Nothing in the bucket says which indexes there are: that is for the
//!    application to know.
//! 4. Look at each [`crate::RehashReport`]. An entry without its value, as those of
//!    a build of v0.8.0 from before they had it, can't be moved and is listed there:
//!    claim it in the index of the next secret, with its `reindex` or your own
//!    claims for one that no collection can give back.
//! 5. [`IndexHasher::complete_rehash`] makes it the bucket's secret.
//!    [`IndexHasher::open`] returns it from then on: restart the application,
//!    or hand it the new hasher, and let the writers back in.
//! 6. `clear_unhashed` on each index deletes the entries of the old secret that the
//!    new one has too. Best done before the writers are back, since what they release
//!    or change is reported instead.
//!
//! Interrupted before step 5, nothing has changed for readers: do steps 3 to 5
//! again, which only add what is missing. If writers have run since, begin from
//! nothing instead with [`IndexHasher::abandon_rehash`]: what they released would
//! stay claimed. Completing before every index was moved is what must not happen:
//! its lookups miss from then on. The entries are still there, and `clear_unhashed`
//! lists them as missing instead of deleting them.

use super::{
    INDEX_HASH_KEY, IndexHasher, MAX_ATTEMPTS, Pending, Stored, current, generation_of, hasher, open_stored,
    random_secret, read,
};
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::payload::put_json;
use anyhow::{Context, Result};
use std::collections::HashSet;

/// Keys listed at a time.
const PAGE_KEYS: usize = 1000;

impl IndexHasher {
    /// The secret a rehash is moving the indexes to, starting one if none is
    /// under way. See the [module documentation](self) for the steps.
    ///
    /// [`Self::open`] goes on returning the current secret until
    /// [`Self::complete_rehash`].
    ///
    /// Starting one lists the whole bucket, for a generation that no index has
    /// entries of. The record alone doesn't tell: if an older copy of it was put
    /// back, it doesn't know the secrets there were since, and theirs would mix
    /// with the new ones.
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
            // After reading the record, whose etag then vouches that nobody has
            // begun a rehash since: its entries wouldn't be in this listing.
            let in_use = generations_in_use(backend).await?;
            let generation = (stored.newest()..=u32::MAX)
                .skip(1)
                .find(|generation| !in_use.contains(generation))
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

    /// The bucket's secret, once this is seen to be the one of the rehash under way,
    /// both from one read.
    pub(crate) async fn replaced_by_this(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        let stored = open_stored(backend, cipher).await?;
        let is_this = match &stored.pending {
            Some(pending) => self.is_same(&hasher(&pending.key, pending.generation)?),
            None => false,
        };
        if !is_this {
            crate::error::fail!(
                Conflict,
                "this IndexHasher, of generation {}, isn't the one of a rehash under way: use the one that \
                 IndexHasher::begin_rehash returns, before that rehash is completed or abandoned",
                self.generation
            );
        }
        current(&stored)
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
    /// **Every hashed index has to have been moved first**, with its `rehash`.
    /// Nothing here can check that, and one that wasn't finds nothing afterwards.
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

/// The generations with something in their directory, in any index. A forged
/// name counts, which only makes a rehash skip that number.
async fn generations_in_use(backend: &dyn Backend) -> Result<HashSet<u32>> {
    let mut in_use = HashSet::new();
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page("", after.as_deref(), PAGE_KEYS).await?;
        for (key, _size) in &page.entries {
            in_use.extend(key.split('/').filter_map(generation_of));
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(in_use),
        }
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

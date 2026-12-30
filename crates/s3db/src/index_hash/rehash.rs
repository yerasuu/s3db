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
//!    directory of their own (usually `.h1-2/` for the second secret), next to the ones in
//!    use. Nothing in the bucket says which indexes there are: that is for the
//!    application to know.
//! 4. Look at each [`crate::RehashReport`]. An entry without its value, as those of
//!    a build of v0.8.0 from before they had it, can't be moved and is listed there:
//!    claim it in the index of the next secret, with its `reindex` or your own
//!    claims for one that no collection can give back.
//! 5. [`IndexHasher::complete_rehash`], with that hasher, makes it the bucket's secret.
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
//!
//! What [`IndexHasher::begin_rehash`], [`IndexHasher::complete_rehash`] and
//! [`IndexHasher::abandon_rehash`] fail to store never takes effect later, once the writers
//! are back. It may have already, if only the store's answer was lost: call the same one again.

use super::{
    INDEX_HASH_KEY, IndexHasher, MAX_ATTEMPTS, Pending, Stored, current, generation_of, hasher, open_stored,
    random_secret, read, store,
};
use crate::backend::{Backend, Cas};
use crate::bootstrap::ENCRYPTION_META_KEY;
use crate::cipher::Cipher;
use crate::encryption_conf::is_probe;
use crate::error::ErrorKind;
use crate::gathered::Gathered;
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
    /// with the new ones. Where [`Backend::hides_nested_keys`], as on MinIO, the listing
    /// doesn't tell either, so the generation is up to 16 million higher, at random: one in as
    /// many is the chance that it is that of some hidden entries.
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
            let in_use = list_generations(backend).await?.in_use;
            let newest = stored.newest();
            // Whatever isn't known to be all listed may have entries of the next ones.
            let from = match backend.hides_nested_keys().await {
                Ok(false) => newest,
                Ok(true) | Err(_) => newest.checked_add(random_gap()?).unwrap_or(newest),
            };
            let generation = (from..=u32::MAX)
                .skip(1)
                .find(|generation| !in_use.contains(generation))
                .context("this bucket has used up its index hash generations")?;
            stored.issued = generation;
            stored.pending = Some(Pending {
                generation,
                key: random_secret()?,
            });
            // On a conflict another instance began one: return that.
            if store(backend, &stored, Some(&etag), cipher).await? == Cas::Ok {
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
        if !self.is_pending(&stored)? {
            return Err(self.not_under_way());
        }
        current(&stored)
    }

    fn is_pending(&self, stored: &Stored) -> Result<bool> {
        Ok(match &stored.pending {
            Some(pending) => self.is_same(&hasher(&pending.key, pending.generation)?),
            None => false,
        })
    }

    fn not_under_way(&self) -> anyhow::Error {
        ErrorKind::Conflict.tag(anyhow::anyhow!(
            "this IndexHasher, of generation {}, isn't the one of a rehash under way: use the one that \
             IndexHasher::begin_rehash returns, before that rehash is completed or abandoned",
            self.generation
        ))
    }

    /// Refuses to go on unless an index is read with this secret, or is going to be
    /// once the rehash under way is completed. No lookup would ever find what is
    /// written under any other.
    pub(crate) async fn ensure_in_use(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let stored = open_stored(backend, cipher).await?;
        let now = current(&stored)?;
        if !self.is_same(&now) && !self.is_pending(&stored)? {
            crate::error::fail!(
                Conflict,
                "this IndexHasher is of generation {}, and {INDEX_HASH_KEY} now holds generation {}: a rehash \
                 replaced it, or the one it was of was abandoned. Nothing finds the entries made with it: open it \
                 again",
                self.generation,
                now.generation
            );
        }
        Ok(())
    }

    /// Whether a rehash was begun and neither completed nor abandoned.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub async fn rehash_pending(backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        Ok(existing(backend, cipher).await?.0.pending.is_some())
    }

    /// Makes `next`, the secret that [`Self::begin_rehash`] returned, the bucket's,
    /// and forgets the one before it. Returns the bucket's secret. When it is `next`
    /// already this does nothing, so a completion whose answer was lost is simply
    /// asked again.
    ///
    /// It takes `next` because the rehash under way may be another: if yours was
    /// abandoned and somebody else began one, their indexes haven't been moved yet.
    ///
    /// **Every hashed index has to have been moved first**, with its `rehash`.
    /// Nothing here can check that, and one that wasn't finds nothing afterwards.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Conflict`], with nothing changed, when `next` is neither
    /// the secret of the rehash under way nor the bucket's. And as [`Self::open`].
    pub async fn complete_rehash(backend: &dyn Backend, cipher: &Cipher, next: &IndexHasher) -> Result<Self> {
        for _ in 0..MAX_ATTEMPTS {
            let (mut stored, etag) = existing(backend, cipher).await?;
            let now = current(&stored)?;
            if next.is_same(&now) {
                return Ok(now);
            }
            let Some(pending) = stored.pending.take() else {
                return Err(next.not_under_way());
            };
            if !next.is_same(&hasher(&pending.key, pending.generation)?) {
                return Err(next.not_under_way());
            }
            stored.generation = pending.generation;
            stored.key = pending.key;
            if store(backend, &stored, Some(&etag), cipher).await? == Cas::Ok {
                return current(&stored);
            }
        }
        crate::error::fail!(Conflict, "couldn't complete the rehash: {INDEX_HASH_KEY} kept changing")
    }

    /// Gives up the rehash of `next`, the secret that [`Self::begin_rehash`]
    /// returned: it is forgotten and the current one stays. The entries made with it
    /// are left for `clear_unhashed`, and the next rehash gets a generation of its
    /// own. When it was abandoned already and nothing has begun or been completed
    /// since, this does nothing, so one whose answer was lost is simply asked again.
    ///
    /// It takes `next` because the rehash under way may be another: if yours was
    /// abandoned and somebody else began one, theirs goes on. To give up one whose
    /// hasher was lost, as when its process died, get it from [`Self::begin_rehash`],
    /// once you know that nobody is running it.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Conflict`], with nothing changed, when `next` isn't the
    /// secret of the rehash under way, also because it was completed. And as
    /// [`Self::open`].
    pub async fn abandon_rehash(backend: &dyn Backend, cipher: &Cipher, next: &IndexHasher) -> Result<()> {
        for _ in 0..MAX_ATTEMPTS {
            let (mut stored, etag) = existing(backend, cipher).await?;
            if !next.is_pending(&stored)? {
                // Given out after the current one and no longer under way: it was
                // abandoned. At or below the current one it may have been completed,
                // and `Ok` would say that the secret before it is still in use.
                let is_abandoned = next.generation > stored.generation && next.generation <= stored.issued;
                if stored.pending.is_none() && is_abandoned {
                    return Ok(());
                }
                return Err(next.not_under_way());
            }
            stored.pending = None;
            if store(backend, &stored, Some(&etag), cipher).await? == Cas::Ok {
                return Ok(());
            }
        }
        crate::error::fail!(Conflict, "couldn't abandon the rehash: {INDEX_HASH_KEY} kept changing")
    }
}

/// How much higher than the last one a generation can be that nothing vouches for. There is
/// room for 256 of these.
const MAX_GAP: u32 = 1 << 24;

fn random_gap() -> Result<u32> {
    let mut bytes = [0u8; 4];
    getrandom::fill(&mut bytes).context("choosing an index hash generation (system RNG)")?;
    Ok(u32::from_be_bytes(bytes) % MAX_GAP)
}

/// What a listing of the bucket says of the secrets it has had.
#[derive(Default)]
pub(super) struct Generations {
    /// Those with something in their directory, in any index. A forged
    /// name counts: it makes a rehash skip that number, and keeps a bucket without a
    /// secret from getting one until it is deleted.
    pub(super) in_use: HashSet<u32>,
    /// Whether there is an object that an index can be below of, whose entries wouldn't be
    /// listed where [`Backend::hides_nested_keys`]. The one that hides them is, or
    /// another above it is, unless it is what is left of a deleted one.
    pub(super) may_hide: bool,
}

pub(super) async fn list_generations(backend: &dyn Backend) -> Result<Generations> {
    let mut found = Generations::default();
    let mut gathered = Gathered::new(backend, "the generations of index hash secrets in this bucket");
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page("", after.as_deref(), PAGE_KEYS).await?;
        for (key, _size) in &page.entries {
            for generation in key.split('/').filter_map(generation_of) {
                if found.in_use.insert(generation) {
                    gathered.take("")?;
                }
            }
            // What a bucket has before the secret is made.
            found.may_hide |= key != ENCRYPTION_META_KEY && !is_probe(key);
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(found),
        }
    }
}

async fn existing(backend: &dyn Backend, cipher: &Cipher) -> Result<(Stored, String)> {
    super::ensure_encrypted(cipher)?;
    read(backend, cipher).await?.ok_or_else(|| {
        ErrorKind::NotFound.tag(anyhow::anyhow!(
            "{INDEX_HASH_KEY} does not exist: this bucket has no index hash secret to replace"
        ))
    })
}

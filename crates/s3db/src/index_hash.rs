//! [`IndexHasher`]: the secret behind [`crate::Segment::Hashed`], which names an
//! index entry by a keyed hash of its value instead of by the value.
//!
//! The secret is random, 32 bytes, and kept at [`INDEX_HASH_KEY`], sealed under
//! the bucket's data key like any other object. It is not derived from that key
//! on purpose: a key rotation would then rename every entry of every index.
//! Sealed this way, a passphrase change doesn't touch it, and after a rotation
//! [`crate::key_rotation::reencrypt`] writes it again under the new key along
//! with everything else.
//!
//! ## What that protects, and what it doesn't
//!
//! Whoever can list the bucket without the data key no longer reads the indexed
//! values, nor their exact lengths. Still visible: which entries of one index have the
//! same value, how many values an index has and how many members each value of a
//! [`crate::MultiIndex`] has (enough to recognise the values of a field that has
//! few, such as a state), member and entry names, and when each entry was
//! written. Whoever can make the application index a value of their choice and
//! watch the bucket learns that value's hash.
//!
//! Whoever holds the data key can read the secret. After a data key leaked,
//! rotating it is not enough: [`rehash`] replaces the secret.
//!
//! The value is also inside the sealed entry, so that a [`rehash`] can name it
//! again, which whoever holds the data key can read. An entry's size shows of it
//! only how many blocks of [`VALUE_BLOCK`] bytes it takes: one, for a value of up
//! to that many. An entry made otherwise than through the index, as with
//! [`crate::put_json`] at its [`key`](crate::SecondaryIndex::key), doesn't have
//! its value: it answers like any other, and a rehash can't move it.
//!
//! ## Deleting it
//!
//! Without the secret no hashed entry can be found again, and one created in its
//! place finds none of them: every lookup would miss with no error, and a unique
//! value could be claimed a second time. So both calls fail when it is missing
//! and hashed entries are left, or may be, in a store that doesn't list them all: put its
//! last copy back. If there is none, those
//! entries are lost: with the writers stopped, delete everything in the `.h1/` and
//! `.h1-<generation>/` directories of every index, make a secret with
//! [`IndexHasher::get_or_create`], and fill the indexes with `reindex`.
//!
//! Use `get_or_create` only to set a bucket up, and [`IndexHasher::open`] on every
//! later start: it never creates one, not even when no entry is left. Whoever
//! hosts the bucket can still put back an older copy of the secret after a rehash,
//! as with any other object. The entries made since then can't be found with it,
//! but they stay, and the next rehash doesn't mix with them.

use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, EncryptionMode, KEY_LEN};
use crate::error::ErrorKind;
use crate::payload::{get_record_or_default, put_json};
use crate::record_format::RecordFormat;
use crate::spool::without_replay;
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use zeroize::Zeroizing;

mod entry;
pub mod rehash;

pub(crate) use entry::MARK;
pub use entry::{HashedEntry, VALUE_BLOCK};

/// Where a bucket's index hash secret is kept.
pub const INDEX_HASH_KEY: &str = ".conf/index-hash.json";

/// First input of every hash, so that none can be mistaken for one made
/// elsewhere with the same secret. Changing it renames every hashed entry.
const DOMAIN: &[u8] = b"s3db index segment v1\0";

/// Creations lost to another instance before giving up.
const MAX_ATTEMPTS: u32 = 5;

/// The generation a bucket's first secret has. Its entries live in `.h1/`.
const FIRST_GENERATION: u32 = 1;

/// What to do about hashed entries that the store may leave out of its listings.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unlisted {
    Refuse,
    Ignore,
}

type Secret = Zeroizing<Vec<u8>>;

/// What is stored at [`INDEX_HASH_KEY`].
#[derive(Default, Serialize, Deserialize)]
struct Stored {
    /// Read as a failure when a later version wrote the record.
    format: RecordFormat,
    /// Counts the secrets this bucket has had: see [`IndexHasher::generation`].
    generation: u32,
    key: Secret,
    /// The highest generation ever given out, so that the one of a rehash that
    /// was abandoned is not used again for another secret.
    issued: u32,
    /// The secret a rehash under way is moving the indexes to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<Pending>,
}

impl Stored {
    fn newest(&self) -> u32 {
        self.issued.max(self.generation)
    }
}

#[derive(Serialize, Deserialize)]
struct Pending {
    generation: u32,
    key: Secret,
}

/// The secret that [`crate::Segment::Hashed`] names index entries with. See the
/// [module documentation](self) for what it hides and what it doesn't.
///
/// Cheap to clone: every index over hashed values holds one.
#[derive(Clone)]
pub struct IndexHasher {
    /// Keyed once, when the secret is read, and cloned for each hash. With
    /// `hmac`'s `zeroize` feature it wipes the key it holds when dropped.
    mac: Arc<Hmac<Sha256>>,
    generation: u32,
}

// Manual, like `Cipher`'s: a derived one would print the secret.
impl fmt::Debug for IndexHasher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexHasher")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

impl IndexHasher {
    /// The bucket's secret, created if it has none. Only for setting a bucket
    /// up: afterwards use [`Self::open`], which can't replace a secret that
    /// went missing.
    ///
    /// Creating it lists the whole bucket, to see that no index has entries of a
    /// secret that was lost.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::NotFound`], with nothing created, when the bucket has no
    /// secret but has hashed entries: see [Deleting it](self#deleting-it). Also when
    /// `cipher` doesn't encrypt, since the secret would be stored in the clear, and
    /// when what is stored doesn't open with it or isn't a secret.
    ///
    /// [`crate::ErrorKind::Refused`], with nothing created, when the bucket has no secret,
    /// holds anything besides its encryption config, and is in a store that
    /// [hides nested keys](Backend::hides_nested_keys), as MinIO does: there may be hashed
    /// entries that it doesn't list. Create the secret right after the encryption config, or
    /// see [`Self::get_or_create_unchecked`]. If the store can't be asked, the error is that one.
    pub async fn get_or_create(backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        Self::open_or_create(backend, cipher, Unlisted::Refuse).await
    }

    /// [`Self::get_or_create`] for a bucket that never had a hashed index, or whose hashed
    /// entries were all deleted, on a store that [hides nested keys](Backend::hides_nested_keys).
    /// That is for the caller to know: only the disks of the store can tell.
    ///
    /// If there are hidden ones, and their secret was lost, none can be found with the new one
    /// and their values can be claimed again.
    ///
    /// # Errors
    ///
    /// As [`Self::get_or_create`], also when hashed entries are listed, but not because
    /// some may be hidden.
    pub async fn get_or_create_unchecked(backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        Self::open_or_create(backend, cipher, Unlisted::Ignore).await
    }

    async fn open_or_create(backend: &dyn Backend, cipher: &Cipher, unlisted: Unlisted) -> Result<Self> {
        ensure_encrypted(cipher)?;
        for _ in 0..MAX_ATTEMPTS {
            if let Some((stored, _etag)) = read(backend, cipher).await? {
                return current(&stored);
            }
            let listed = rehash::list_generations(backend).await?;
            let may_be_hidden =
                listed.in_use.is_empty() && listed.may_hide && unlisted == Unlisted::Refuse && hides(backend).await?;
            if !listed.in_use.is_empty() || may_be_hidden {
                // Another instance may have created the secret since it was read,
                // and these be the first entries made with it.
                if let Some((stored, _etag)) = read(backend, cipher).await? {
                    return current(&stored);
                }
                return Err(if may_be_hidden {
                    maybe_lost()
                } else {
                    lost(&listed.in_use)
                });
            }
            let stored = Stored {
                format: RecordFormat::CURRENT,
                generation: FIRST_GENERATION,
                key: random_secret()?,
                issued: FIRST_GENERATION,
                pending: None,
            };
            if store(backend, &stored, None, cipher).await? == Cas::Ok {
                return current(&stored);
            }
        }
        crate::error::fail!(
            Conflict,
            "couldn't create {INDEX_HASH_KEY}: it kept appearing and disappearing"
        )
    }

    /// The bucket's secret. Never creates one.
    ///
    /// # Errors
    ///
    /// When the bucket has none, when `cipher` doesn't encrypt, and when what
    /// is stored doesn't open with it or isn't a secret.
    pub async fn open(backend: &dyn Backend, cipher: &Cipher) -> Result<Self> {
        current(&open_stored(backend, cipher).await?)
    }

    /// Which of the bucket's secrets this is: `1` for the first, and a higher one after
    /// each rehash, usually the next. The entries of generation `1` live in `.h1/` and those of a
    /// later one in `.h1-<generation>/`, so two generations never mix.
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// Refuses to go on unless this is the secret the bucket's indexes are
    /// read with now: neither one a rehash has replaced since it was opened,
    /// nor the one a rehash under way is still filling.
    ///
    /// # Errors
    ///
    /// Also when the stored secret can't be read.
    pub async fn ensure_current(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        self.check_current(&open_stored(backend, cipher).await?)
    }

    fn check_current(&self, stored: &Stored) -> Result<()> {
        let stored = current(stored)?;
        if !self.is_same(&stored) {
            crate::error::fail!(
                Conflict,
                "this IndexHasher is of generation {}, and {INDEX_HASH_KEY} now holds generation {} (a rehash \
                 replaced it, or this one is of a rehash not completed yet): open it again",
                self.generation,
                stored.generation
            );
        }
        Ok(())
    }

    /// The generation alone would take another bucket's secret for this one.
    fn is_same(&self, other: &Self) -> bool {
        other.generation == self.generation && other.segment("", "", b"") == self.segment("", "", b"")
    }

    /// The newest generation given out, once this is seen to be the current one
    /// with no rehash under way. Those up to it that aren't this one are never
    /// used again, since a rehash always takes a higher one: whoever deletes
    /// their entries needs no second look, whatever begins or ends meanwhile.
    ///
    /// All from one read: between two, a rehash could begin and be completed.
    pub(crate) async fn settled(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<u32> {
        let stored = open_stored(backend, cipher).await?;
        self.check_current(&stored)?;
        if stored.pending.is_some() {
            crate::error::fail!(
                Conflict,
                "a rehash is under way, and clearing an index now would delete what it has made so far: complete or \
                 abandon it first"
            );
        }
        Ok(stored.newest())
    }

    /// The newest generation given out by now.
    pub(crate) async fn newest_generation(backend: &dyn Backend, cipher: &Cipher) -> Result<u32> {
        Ok(open_stored(backend, cipher).await?.newest())
    }

    /// The directory, under an index's own prefix, that holds the entries made
    /// with this secret.
    pub(crate) fn directory(&self) -> String {
        if self.generation == FIRST_GENERATION {
            ".h1".to_string()
        } else {
            format!(".h1-{}", self.generation)
        }
    }

    /// The segment naming `value` in the index `root`/`kind`: 43 characters,
    /// whatever the length of `value`.
    ///
    /// The index is part of the input so that a value indexed twice has two
    /// unrelated names.
    pub(crate) fn segment(&self, root: &str, kind: &str, value: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::clone(&self.mac);
        mac.update(DOMAIN);
        // Each with its length: `("a", "bc")` and `("ab", "c")` must differ.
        for part in [root, kind] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        mac.update(value);
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    }
}

fn ensure_encrypted(cipher: &Cipher) -> Result<()> {
    if cipher.mode() == EncryptionMode::Disabled {
        crate::error::fail!(
            Config,
            "index hashing needs an encrypted bucket: without encryption {INDEX_HASH_KEY} would hold the secret in \
             the clear, next to the entries it is meant to hide"
        );
    }
    Ok(())
}

async fn open_stored(backend: &dyn Backend, cipher: &Cipher) -> Result<Stored> {
    ensure_encrypted(cipher)?;
    let (stored, _etag) = read(backend, cipher).await?.ok_or_else(|| {
        ErrorKind::NotFound.tag(anyhow::anyhow!(
            "{INDEX_HASH_KEY} does not exist. Either no index of this bucket was ever hashed (create the secret with \
             IndexHasher::get_or_create) or it was deleted, in which case it has to be restored: a new one would find \
             none of the entries hashed with it."
        ))
    })?;
    Ok(stored)
}

fn lost(in_use: &HashSet<u32>) -> anyhow::Error {
    let mut generations: Vec<u32> = in_use.iter().copied().collect();
    generations.sort_unstable();
    ErrorKind::NotFound.tag(anyhow::anyhow!(
        "{INDEX_HASH_KEY} does not exist, but this bucket has index entries hashed with a secret (generations \
         {generations:?}). A new one would find none of them, and their values could be claimed again: put the last copy \
         of {INDEX_HASH_KEY} back. If there is none, delete what is in the `.h1/` and `.h1-<generation>/` directories of \
         every index, create the secret then, and make the indexes again with reindex"
    ))
}

async fn hides(backend: &dyn Backend) -> Result<bool> {
    backend.hides_nested_keys().await.with_context(|| {
        format!("{INDEX_HASH_KEY} wasn't created: couldn't tell whether the store lists every entry hashed with an earlier one")
    })
}

fn maybe_lost() -> anyhow::Error {
    ErrorKind::Refused.tag(anyhow::anyhow!(
        "{INDEX_HASH_KEY} does not exist, and this bucket holds objects in a store that, as MinIO does, leaves an object \
         below another one's key out of its listings. If an index was ever hashed here, its entries may be there all the \
         same, and a new secret would find none of them: put the last copy of {INDEX_HASH_KEY} back. If none was, call \
         IndexHasher::get_or_create_unchecked"
    ))
}

fn random_secret() -> Result<Secret> {
    let mut key = Zeroizing::new(vec![0u8; KEY_LEN]);
    getrandom::fill(&mut key).context("couldn't generate an index hash secret (system RNG)")?;
    Ok(key)
}

/// What is stored, past any cache: another instance may just have created it.
async fn read(backend: &dyn Backend, cipher: &Cipher) -> Result<Option<(Stored, String)>> {
    let (stored, etag) = get_record_or_default::<Stored>(backend, INDEX_HASH_KEY, cipher).await?;
    Ok(etag.map(|etag| (stored, etag)))
}

/// If it fails, no [`crate::SpooledBackend`] writes it later: told that the secret didn't
/// change, the writers go on, and what they claim couldn't be found once it did.
async fn store(backend: &dyn Backend, stored: &Stored, expected_etag: Option<&str>, cipher: &Cipher) -> Result<Cas> {
    without_replay(put_json(backend, INDEX_HASH_KEY, stored, expected_etag, cipher)).await
}

fn current(stored: &Stored) -> Result<IndexHasher> {
    hasher(&stored.key, stored.generation)
}

fn hasher(key: &Secret, generation: u32) -> Result<IndexHasher> {
    if key.len() != KEY_LEN {
        crate::error::fail!(Corrupt, "{INDEX_HASH_KEY}: the secret has the wrong length");
    }
    let mac = Hmac::<Sha256>::new_from_slice(key)
        .map_err(|_| ErrorKind::Corrupt.tag(anyhow::anyhow!("{INDEX_HASH_KEY}: the secret can't key a hash")))?;
    if generation < FIRST_GENERATION {
        crate::error::fail!(
            Corrupt,
            "{INDEX_HASH_KEY}: generation {generation} is not one this crate writes"
        );
    }
    Ok(IndexHasher {
        mac: Arc::new(mac),
        generation,
    })
}

/// The generation whose entries [`IndexHasher::directory`] puts in `directory`,
/// `None` for any other name.
pub(crate) fn generation_of(directory: &str) -> Option<u32> {
    let number = directory.strip_prefix(".h1")?;
    if number.is_empty() {
        return Some(FIRST_GENERATION);
    }
    number.strip_prefix('-')?.parse().ok()
}

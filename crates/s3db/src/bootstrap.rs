//! Per-bucket encryption bootstrap.
//!
//! The first time a bucket is used, this layer generates a random derivation
//! salt plus a random **data key**, and stores them at
//! `.conf/encryption.json` -- the salt in the clear (a salt isn't secret,
//! and it has to be readable before the key that decrypts everything else
//! can be derived), the data key sealed under a key derived from the
//! passphrase. Future instances read the salt, re-derive that wrapping key
//! with the passphrase from local config (never from the bucket), unwrap the
//! data key, and check it against a verifier value: that way a mistyped
//! passphrase gives a clear error at startup, instead of decrypt failures
//! scattered through the code mid-operation.
//!
//! ## Why the data key is wrapped rather than derived directly
//!
//! Everything in the bucket is sealed under the data key, and the passphrase
//! only ever seals the data key. Changing a passphrase is therefore
//! re-sealing 32 bytes ([`change_passphrase`]) rather than re-encrypting
//! every object -- which is what deriving the data key straight from the
//! passphrase would have required, and why that had previously been a
//! migration nobody would run.
//!
//! ## What keeps this file honest
//!
//! `.conf/encryption.json` is unencrypted but not unauthenticated: it
//! carries a tag only a holder of the passphrase can produce, and bootstrap
//! refuses to create a fresh config in a bucket that already has objects in
//! it. See [`crate::encryption_conf`] for both mechanisms and for what they
//! still don't cover.
//!
//! ## What whoever hosts the bucket can do undetected
//!
//! With encryption enabled, an object that was altered, or copied to another
//! key, fails to open. That says each object was sealed for its place by a key
//! holder, not that the bucket holds what was last written to it. Without the
//! passphrase, whoever controls the storage can still:
//!
//! - **delete** any object, which then reads as never written: entries, index
//!   claims, locks and tombstones alike;
//! - **put back an older version** of an object, or of many, and have it read
//!   as current: a revoked permission can come back;
//! - **hide** objects from listings, so that backups, migrations, garbage
//!   collection and key scans silently work on less;
//! - answer a compare-and-swap falsely, or show different clients different
//!   states;
//! - **empty the bucket**, after which [`get_or_create_cipher`] (and
//!   [`crate::key_rotation::get_or_create_keyring`]) initializes it again as a
//!   new one, and the application finds no data and no error.
//!
//! Against the last one, use `get_or_create_*` only to set a bucket up, and
//! [`open_cipher`] or, better, [`open_pinned_cipher`]
//! ([`crate::key_rotation::open_pinned_keyring`] for a keyring) on every later
//! start: they never create a bucket. Neither they nor the pin detect the
//! others. That takes state kept outside the bucket, which this crate doesn't
//! keep.
//!
//! ## Encrypting a bucket written in plaintext
//!
//! A bucket used with [`EncryptionMode::Disabled`] can't be encrypted where it
//! is: the default [`BootstrapPolicy`] refuses it, and
//! [`BootstrapPolicy::AllowNonEmptyBucket`] doesn't convert anything. After it,
//! the encrypting cipher reads none of the plaintext objects, and
//! [`EncryptionMode::Disabled`] is refused from then on. Copy into a new bucket
//! instead:
//!
//! 1. Stop every writer. Flush LSM tables and let spools drain.
//! 2. Initialize an empty bucket with [`get_or_create_cipher`].
//! 3. For each collection, run [`crate::backup::backup_collection`] with the old
//!    bucket and [`Cipher::disabled`] as source and the new bucket and its
//!    cipher as destination, then [`crate::backup::restore_collection`] with the
//!    new bucket and cipher as both source and destination. For each
//!    [`crate::Blob`], the same with [`crate::backup::backup_blobs`] and
//!    [`crate::backup::restore_blobs`].
//! 4. Bring over what a backup leaves behind (see [`crate::backup`]): claim the
//!    indexes again from the entries, read each [`crate::Singleton`] and write
//!    it to the new bucket, record each migrated collection's schema version
//!    with [`crate::migrate::baseline`], and copy the rows of LSM tables through
//!    their API.
//! 5. Check the new bucket before pointing the application at it. The old one
//!    stays in plaintext until you delete it.
//!
//! ## Another bucket in place of this one
//!
//! In particular, neither notices another bucket under the same passphrase
//! served whole in place of this one. Use one passphrase per bucket, and pin
//! the bucket: see [`bucket_fingerprint`] and [`open_pinned_cipher`].

use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, CipherAlgorithm, CompressionStrategy, EncryptionMode, KDF_VERSION, KEY_LEN, SALT_LEN};
use crate::encryption_conf::{
    BootstrapPolicy, CONFIG_FORMAT, Initialization, authenticator, ensure_known_format, ensure_passphrase_not_empty,
    ensure_safe_to_initialize, is_unversioned, new_bucket_id, verify,
};
use crate::error::ErrorKind;
use crate::fingerprint::{BucketFingerprint, KeyDigest};
use crate::payload::{get_json_plain, put_json_plain};
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use zeroize::Zeroizing;

/// Where a bucket's encryption config lives. Public so an operator tool can
/// name the one object a migration rewrites (and take a copy of it first)
/// without hardcoding the path in two places.
pub const ENCRYPTION_META_KEY: &str = ".conf/encryption.json";
/// Known plaintext sealed with the data key, to validate it right at startup
/// instead of the first real decrypt error being indistinguishable from "the
/// data is corrupt".
const VERIFIER_PLAINTEXT: &[u8] = b"gits3bridge-verifier-v1";
const VERIFIER_AAD: &str = ".conf/encryption.json#verifier";
/// AAD binding the wrapped data key to its role, so a wrapped key can't be
/// replayed as a verifier or an authentication tag.
const WRAP_AAD: &str = ".conf/encryption.json#wrapped-key";
/// Retries for a race on the bucket's first use (two instances trying to
/// create `.conf/encryption.json` at the same time).
const MAX_BOOTSTRAP_RETRIES: u32 = 5;

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
struct EncryptionMeta {
    /// See [`CONFIG_FORMAT`].
    #[serde(default, skip_serializing_if = "is_unversioned")]
    format: u32,
    /// Which bucket this config belongs to, so that two under one passphrase
    /// differ in something the tag covers. Absent from configs written by
    /// v0.6.3 and older, and left out when it is, or their tags would stop
    /// verifying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bucket_id: Option<String>,
    /// Which Argon2id parameter set derived the wrapping key from the
    /// passphrase. Recorded so a future cost bump is a recognisable
    /// migration rather than a bucket that mysteriously stops opening; `0`
    /// (the `serde` default) means a config written before the field
    /// existed.
    #[serde(default)]
    kdf_version: u32,
    #[serde(default)]
    salt: String,
    /// Base64 data key, sealed under the passphrase-derived wrapping key.
    #[serde(default)]
    wrapped_key: String,
    #[serde(default)]
    verifier: String,
    /// Base64 authentication tag over every other field -- see
    /// [`crate::encryption_conf`].
    #[serde(default)]
    mac: String,
    /// Only ever set by [`crate::key_rotation`], whose config lives at this
    /// same key in another shape. Read to tell the two apart, and never
    /// written, so neither the stored format nor the tag depends on it.
    #[serde(default, skip_serializing)]
    active_key_id: Option<String>,
}

impl EncryptionMeta {
    /// Refuses a keyring's config by name. Every field this module needs is
    /// missing from one, which otherwise reads as a config too old to have
    /// them.
    fn ensure_not_keyring(&self) -> Result<()> {
        if self.wrapped_key.is_empty() && self.active_key_id.is_some() {
            crate::error::fail!(
                Config,
                "{ENCRYPTION_META_KEY} belongs to a bucket set up with key rotation, which holds several keys: \
                 open it with key_rotation::get_or_create_keyring instead of the single-key functions in bootstrap"
            );
        }
        Ok(())
    }

    /// The exact bytes the authentication tag covers: this record with `mac`
    /// itself blanked, so producing and checking the tag can never disagree
    /// about whether the tag covers itself. Deterministic because
    /// `serde_json` writes struct fields in declaration order and nothing
    /// here is a map.
    fn canonical(&self) -> Result<Vec<u8>> {
        let unsigned = EncryptionMeta {
            mac: String::new(),
            ..self.clone()
        };
        serde_json::to_vec(&unsigned).context("serializing the encryption config for authentication")
    }
}

/// The stored config and its etag, `None` if the bucket has none.
async fn read_meta(backend: &dyn Backend) -> Result<(EncryptionMeta, Option<String>)> {
    let (meta, etag) = get_json_plain::<EncryptionMeta>(backend, ENCRYPTION_META_KEY).await?;
    ensure_known_format(meta.format, ENCRYPTION_META_KEY)?;
    Ok((meta, etag))
}

/// Derives (or creates, if the bucket is new) this bucket's cipher, with
/// encryption on and the default algorithm — see [`get_or_create_cipher_for`]
/// for the mode-aware form.
pub async fn get_or_create_cipher(backend: &dyn Backend, passphrase: &str) -> Result<Cipher> {
    get_or_create_cipher_for(backend, EncryptionMode::default(), passphrase).await
}

/// [`get_or_create_cipher`] for a caller that reads its [`EncryptionMode`]
/// from config, under the default [`BootstrapPolicy`].
///
/// Under [`EncryptionMode::Disabled`] nothing is derived and nothing is
/// written to the bucket — but a bucket that *was* bootstrapped encrypted is
/// a hard error rather than a silent switch to plaintext writes. Turning
/// encryption off for a bucket that already holds sealed objects is a
/// migration, not a config flip, and this is the one place that can say so
/// before any data moves.
pub async fn get_or_create_cipher_for(backend: &dyn Backend, mode: EncryptionMode, passphrase: &str) -> Result<Cipher> {
    get_or_create_cipher_with_policy(backend, mode, passphrase, BootstrapPolicy::default()).await
}

/// [`get_or_create_cipher_for`] with an explicit [`BootstrapPolicy`] — for
/// the one legitimate case the default refuses, deliberately adopting a
/// bucket that already held objects before encryption was set up on it.
pub async fn get_or_create_cipher_with_policy(
    backend: &dyn Backend,
    mode: EncryptionMode,
    passphrase: &str,
    policy: BootstrapPolicy,
) -> Result<Cipher> {
    let algorithm = match mode {
        EncryptionMode::Enabled { algorithm, .. } => algorithm,
        EncryptionMode::Disabled => {
            let (_, etag) = get_json_plain::<EncryptionMeta>(backend, ENCRYPTION_META_KEY).await?;
            if etag.is_some() {
                crate::error::fail!(
                    Config,
                    "this bucket was initialized with encryption enabled ({ENCRYPTION_META_KEY} exists), \
                     but the configured encryption mode is disabled — nothing already sealed could be \
                     read back, so this is refused instead of writing plaintext alongside it"
                );
            }
            return Ok(Cipher::disabled());
        }
        // `EncryptionMode` is open to new variants: one this build doesn't know
        // must not be taken for either of the two above.
        other => crate::error::fail!(Config, "encryption mode {other:?} is not supported"),
    };

    for attempt in 0..MAX_BOOTSTRAP_RETRIES {
        let (meta, etag) = read_meta(backend).await?;

        if etag.is_none() {
            // A missing config in a bucket that already holds objects is
            // either an attacker having deleted it or an operator adopting a
            // pre-existing bucket -- indistinguishable from here, so this
            // refuses unless the caller has said which it is.
            if ensure_safe_to_initialize(backend, policy, ENCRYPTION_META_KEY).await? == Initialization::AlreadyDone {
                continue;
            }
            let (meta, cipher) = new_meta(passphrase, algorithm)?;
            match put_json_plain(backend, ENCRYPTION_META_KEY, &meta, None).await? {
                Cas::Ok => return Ok(cipher),
                // Another instance started at the same time and created the
                // bucket first: we discard ours and use the one that won.
                // A brief backoff (not a busy-loop retry) before trying
                // again gives whichever instance actually won a moment to
                // finish, instead of every contender immediately re-reading
                // and re-racing the same CAS.
                Cas::Conflict => {
                    tokio::time::sleep(Duration::from_millis(20 * (attempt as u64 + 1))).await;
                    continue;
                }
            }
        }

        return open_meta(passphrase, algorithm, &meta);
    }
    crate::error::fail!(
        Conflict,
        "couldn't initialize bucket encryption after several attempts (high contention)"
    )
}

/// Opens an already-bootstrapped bucket's [`Cipher`], **never creating one**.
///
/// [`get_or_create_cipher`] is right for a server: whichever instance starts
/// first initializes the bucket. It is wrong for anything pointed at a bucket
/// by hand — an inspection tool, a backup script, an operator's one-off — where
/// a mistyped path or a not-yet-restored bucket would silently become a newly
/// initialized empty one, its encryption config written by the very command
/// that was only supposed to look. Failing is the useful answer there.
///
/// Errors if the bucket has no encryption config, or if `passphrase` doesn't
/// authenticate against the one it has.
pub async fn open_cipher(backend: &dyn Backend, passphrase: &str) -> Result<Cipher> {
    open_cipher_with_algorithm(backend, CipherAlgorithm::default(), passphrase).await
}

/// [`open_cipher`] for a bucket written with a non-default
/// [`CipherAlgorithm`]. The algorithm only selects what *new* writes would
/// use, so it rarely matters for reading (each object records its own), but a
/// caller that has it in config may as well pass it.
pub async fn open_cipher_with_algorithm(
    backend: &dyn Backend,
    algorithm: CipherAlgorithm,
    passphrase: &str,
) -> Result<Cipher> {
    open_meta(passphrase, algorithm, &read_existing_meta(backend).await?)
}

/// This bucket's [`BucketFingerprint`], for the application to keep outside the
/// bucket and pass to [`open_pinned_cipher`] from then on. Never creates a
/// bucket, and costs as much as opening one.
///
/// It is the first look that gets trusted, so take it when the bucket is set
/// up: [`get_or_create_cipher`] once, this, and then open it pinned before the
/// first write. That way what gets written to is what was pinned, even if the
/// store answered the first two calls from different buckets.
///
/// Single-key buckets only: for one set up through `key_rotation`, use
/// [`crate::KeyRing::fingerprint`].
pub async fn bucket_fingerprint(backend: &dyn Backend, passphrase: &str) -> Result<BucketFingerprint> {
    let meta = read_existing_meta(backend).await?;
    let (_, fingerprint) = open_identified(passphrase, CipherAlgorithm::default(), &meta)?;
    Ok(fingerprint)
}

/// [`open_cipher_with_algorithm`] for a bucket whose fingerprint the
/// application has pinned. Any other is refused, even one under the same
/// passphrase, which no other function here can tell apart.
///
/// Never creates a bucket: a pinned one that turns out to be empty isn't the
/// one that was pinned. The pin outlives [`change_passphrase`].
pub async fn open_pinned_cipher(
    backend: &dyn Backend,
    algorithm: CipherAlgorithm,
    passphrase: &str,
    pinned: &BucketFingerprint,
) -> Result<Cipher> {
    let meta = read_existing_meta(backend).await?;
    let (cipher, fingerprint) = open_identified(passphrase, algorithm, &meta)?;
    fingerprint.ensure_pinned(pinned)?;
    Ok(cipher)
}

async fn read_existing_meta(backend: &dyn Backend) -> Result<EncryptionMeta> {
    let (meta, etag) = read_meta(backend).await?;
    if etag.is_none() {
        crate::error::fail!(
            Config,
            "this bucket has no {ENCRYPTION_META_KEY}: it was never bootstrapped, or the path is wrong. \
             Refusing to create one -- use get_or_create_cipher if initializing is actually intended"
        );
    }
    Ok(meta)
}

/// Replaces the passphrase protecting this bucket, leaving the data key —
/// and therefore every object already sealed under it — untouched.
///
/// This is the whole point of wrapping the data key rather than deriving it:
/// the write is one small object, and nothing in the bucket needs
/// re-encrypting. For rotating the *data* key (which does mean re-encrypting
/// everything that should stop being readable under the old one), see
/// [`crate::key_rotation`].
///
/// Single-key buckets only: one set up through `key_rotation` is refused.
///
/// It does not revoke the old passphrase: whoever kept a copy of the old
/// `.conf/encryption.json` can still unwrap the same data key with it. If the
/// passphrase leaked, what is needed is a new data key and re-encrypting, which
/// a single-key bucket can only do by copying into a new bucket.
///
/// Fails without writing anything if `current_passphrase` is wrong, if the
/// stored config doesn't authenticate against it, or if `new_passphrase` is
/// empty. An empty `current_passphrase` is accepted, because it is the only
/// way off one for a bucket created before they were refused.
///
/// Any other error is of the store. A [`crate::SpooledBackend`] doesn't queue what failed,
/// so it is never applied later, but it may have been stored already if only the answer was
/// lost: keep both passphrases until [`open_cipher`] has opened the bucket with one of them.
pub async fn change_passphrase(backend: &dyn Backend, current_passphrase: &str, new_passphrase: &str) -> Result<()> {
    ensure_passphrase_not_empty(new_passphrase)?;
    // One salt for every attempt, so that whichever of them landed is
    // recognisable by it.
    let new_salt = random_salt()?;
    let new_wrapper = Cipher::derive(new_passphrase, &new_salt)?;
    let new_salt = BASE64.encode(new_salt);
    // One read more than there are writes: the last write can also be one that
    // landed and was reported as a conflict.
    for attempt in 0..=MAX_BOOTSTRAP_RETRIES {
        let (meta, etag) = read_meta(backend).await?;
        let etag = etag.ok_or_else(|| {
            ErrorKind::Config.tag(anyhow::anyhow!(
                "change_passphrase called before this bucket's encryption was bootstrapped"
            ))
        })?;
        if meta.salt == new_salt {
            // Our own write, reported as a conflict because its response was
            // lost and the driver's retry found the etag already changed.
            // The salt alone is readable by anyone, so the tag has to agree.
            return verify(&new_wrapper, &meta.canonical()?, &meta.mac, ENCRYPTION_META_KEY);
        }

        let data_key = unwrap_data_key(current_passphrase, &meta)?;
        if attempt == MAX_BOOTSTRAP_RETRIES {
            break;
        }
        let mut rewrapped = EncryptionMeta {
            // Both kept, absent included. The data key identifies a bucket
            // without an id well enough, and giving it one here would change
            // the fingerprint an application has pinned.
            format: meta.format,
            bucket_id: meta.bucket_id.clone(),
            kdf_version: KDF_VERSION,
            salt: new_salt.clone(),
            wrapped_key: BASE64.encode(new_wrapper.seal(WRAP_AAD, data_key.as_slice(), CompressionStrategy::None)?),
            // Unchanged: the verifier is sealed under the data key, which
            // this doesn't touch.
            verifier: meta.verifier.clone(),
            mac: String::new(),
            active_key_id: None,
        };
        rewrapped.mac = authenticator(&new_wrapper, &rewrapped.canonical()?)?;

        match put_json_plain(backend, ENCRYPTION_META_KEY, &rewrapped, Some(&etag)).await? {
            Cas::Ok => return Ok(()),
            // Someone else rewrote the config concurrently; re-read and redo
            // rather than clobber whatever they wrote.
            Cas::Conflict => continue,
        }
    }
    crate::error::fail!(
        Conflict,
        "couldn't change the passphrase after several attempts (high contention)"
    )
}

/// What [`migrate_unwrapped_meta`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MigrationOutcome {
    /// The config already carries a wrapped data key — nothing to do, and
    /// nothing was written.
    AlreadyWrapped,
    /// The config was rewritten: same data key, now wrapped and
    /// authenticated under the current KDF parameters.
    Migrated,
}

/// Brings a bucket bootstrapped before the wrapped-data-key scheme up to
/// the current `EncryptionMeta` format, **without re-encrypting a single
/// object**.
///
/// Such a bucket derived its data key straight from the passphrase
/// (`Argon2::default()`, the parameters of the time — see
/// [`Cipher::legacy_key_v0`]) and stored only a salt and a verifier. Today's
/// `open_meta` refuses it: there is no wrapped key to unwrap and no tag to
/// authenticate the file with. The error it prints says to re-encrypt into a
/// freshly bootstrapped bucket, which is true but enormous — every object
/// rewritten, downtime for the duration.
///
/// It isn't necessary. The legacy key is deterministic, so this re-derives
/// exactly the key those objects were sealed under and *wraps that key*
/// rather than minting a new one. Every object stays readable, untouched;
/// the migration is a single small object.
///
/// Order matters and is deliberate: the legacy key is proved against the
/// stored verifier **before** anything is written, so a wrong passphrase (or
/// a bucket that isn't in this format at all) fails having changed nothing.
///
/// The caller is expected to keep a copy of the old `.conf/encryption.json`
/// first — this replaces it under CAS, so a concurrent writer can't be
/// clobbered, but nothing here can undo the write afterwards. If the store fails, a
/// [`crate::SpooledBackend`] doesn't write it later: run this again.
pub async fn migrate_unwrapped_meta(
    backend: &dyn Backend,
    passphrase: &str,
    algorithm: CipherAlgorithm,
) -> Result<MigrationOutcome> {
    let (meta, etag) = read_meta(backend).await?;
    let etag = etag.ok_or_else(|| {
        ErrorKind::Config.tag(anyhow::anyhow!(
            "this bucket has no {ENCRYPTION_META_KEY}: there is nothing to migrate (is the path right?)"
        ))
    })?;
    if !meta.wrapped_key.is_empty() {
        return Ok(MigrationOutcome::AlreadyWrapped);
    }
    meta.ensure_not_keyring()?;
    if meta.verifier.is_empty() {
        crate::error::fail!(
            Corrupt,
            "{ENCRYPTION_META_KEY} has neither a wrapped key nor a verifier, so there is nothing to \
             prove the passphrase against before rewriting it. Refusing to guess."
        );
    }

    let salt_bytes = BASE64.decode(&meta.salt).map_err(crate::redact::base64).map_err(|e| {
        crate::error::ErrorKind::Corrupt.context(e, format!("{ENCRYPTION_META_KEY}: invalid salt (not base64)"))
    })?;
    let salt: [u8; SALT_LEN] = salt_bytes.try_into().map_err(|bytes: Vec<u8>| {
        crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!(
            "{ENCRYPTION_META_KEY}: salt has invalid length ({} bytes, expected {SALT_LEN})",
            bytes.len()
        ))
    })?;

    let legacy_key = Cipher::legacy_key_v0(passphrase, &salt)?;
    let data_cipher = Cipher::from_key(&legacy_key, algorithm);
    let verifier = BASE64
        .decode(&meta.verifier)
        .map_err(crate::redact::base64)
        .map_err(|e| {
            crate::error::ErrorKind::Corrupt.context(e, format!("{ENCRYPTION_META_KEY}: invalid verifier (not base64)"))
        })?;
    data_cipher
        .open(VERIFIER_AAD, &verifier)
        .context(
            "the supplied passphrase doesn't open this bucket's verifier under the pre-wrapping key \
             derivation -- either it's the wrong passphrase, or this bucket isn't in that format. \
             Nothing was written.",
        )
        .map_err(|e| ErrorKind::Config.tag(e))?;

    let wrap_salt = random_salt()?;
    let wrapper = Cipher::derive(passphrase, &wrap_salt)?;
    let mut migrated = EncryptionMeta {
        format: CONFIG_FORMAT,
        bucket_id: Some(new_bucket_id()?),
        kdf_version: KDF_VERSION,
        salt: BASE64.encode(wrap_salt),
        wrapped_key: BASE64.encode(wrapper.seal(WRAP_AAD, legacy_key.as_slice(), CompressionStrategy::None)?),
        // Kept as-is: it is sealed under the data key, which is exactly the
        // key this preserves.
        verifier: meta.verifier.clone(),
        mac: String::new(),
        active_key_id: None,
    };
    migrated.mac = authenticator(&wrapper, &migrated.canonical()?)?;

    match put_json_plain(backend, ENCRYPTION_META_KEY, &migrated, Some(&etag)).await? {
        Cas::Ok => Ok(MigrationOutcome::Migrated),
        // Someone rewrote the config while this ran. Re-reading and retrying
        // would race a writer that may itself be migrating; one clear error
        // is the honest answer for a one-off operator command.
        Cas::Conflict => crate::error::fail!(
            Conflict,
            "{ENCRYPTION_META_KEY} changed while migrating it (another process wrote it). \
             Nothing was written by this attempt; re-run once the bucket is quiet."
        ),
    }
}

/// A brand-new config: fresh salt, fresh data key, wrapped and authenticated.
fn new_meta(passphrase: &str, algorithm: CipherAlgorithm) -> Result<(EncryptionMeta, Cipher)> {
    ensure_passphrase_not_empty(passphrase)?;
    let salt = random_salt()?;
    let wrapper = Cipher::derive(passphrase, &salt)?;
    let data_key = Cipher::random_key()?;
    let cipher = Cipher::from_key(&data_key, algorithm);

    let mut meta = EncryptionMeta {
        format: CONFIG_FORMAT,
        bucket_id: Some(new_bucket_id()?),
        kdf_version: KDF_VERSION,
        salt: BASE64.encode(salt),
        wrapped_key: BASE64.encode(wrapper.seal(WRAP_AAD, data_key.as_slice(), CompressionStrategy::None)?),
        verifier: BASE64.encode(cipher.seal(VERIFIER_AAD, VERIFIER_PLAINTEXT, CompressionStrategy::None)?),
        mac: String::new(),
        active_key_id: None,
    };
    meta.mac = authenticator(&wrapper, &meta.canonical()?)?;
    Ok((meta, cipher))
}

/// Authenticates a stored config, unwraps its data key, and checks the
/// verifier — in that order, so a tampered file is rejected before anything
/// derived from it is trusted.
///
/// `algorithm` only decides what this instance will *write* from here on: the
/// verifier is opened, never re-sealed, so a bucket whose verifier was sealed
/// by a different algorithm still validates. That's what makes changing the
/// algorithm a config change rather than a re-encryption.
fn open_meta(passphrase: &str, algorithm: CipherAlgorithm, meta: &EncryptionMeta) -> Result<Cipher> {
    open_identified(passphrase, algorithm, meta).map(|(cipher, _)| cipher)
}

/// [`open_meta`], along with the fingerprint of what it opened: both from one
/// read, so the fingerprint can't be another bucket's.
fn open_identified(
    passphrase: &str,
    algorithm: CipherAlgorithm,
    meta: &EncryptionMeta,
) -> Result<(Cipher, BucketFingerprint)> {
    let data_key = unwrap_data_key(passphrase, meta)?;
    let cipher = Cipher::from_key(&data_key, algorithm);

    let verifier = BASE64
        .decode(&meta.verifier)
        .map_err(crate::redact::base64)
        .map_err(|e| {
            crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid verifier (not base64)")
        })?;
    cipher.open(VERIFIER_AAD, &verifier).map_err(|e| {
        crate::error::ErrorKind::Corrupt.context(
            e,
            ".conf/encryption.json: the unwrapped data key doesn't open this bucket's verifier",
        )
    })?;
    let fingerprint = BucketFingerprint::new(meta.bucket_id.as_deref(), &KeyDigest::of(&data_key));
    Ok((cipher, fingerprint))
}

/// Re-derives the wrapping key from `passphrase` plus the stored salt,
/// checks the config authenticates under it, and unwraps the data key.
fn unwrap_data_key(passphrase: &str, meta: &EncryptionMeta) -> Result<Zeroizing<[u8; KEY_LEN]>> {
    meta.ensure_not_keyring()?;
    if meta.wrapped_key.is_empty() {
        crate::error::fail!(
            Config,
            "{ENCRYPTION_META_KEY} has no wrapped data key. This bucket was initialized by a version \
             that derived its data key straight from the passphrase; it needs migrating (re-encrypt \
             into a freshly bootstrapped bucket) rather than being opened as-is."
        );
    }
    if meta.kdf_version != KDF_VERSION {
        crate::error::fail!(
            Config,
            "{ENCRYPTION_META_KEY} was derived with KDF parameter set {} but this build uses {KDF_VERSION}; \
             re-deriving with the current parameters would produce a different key, so this is refused \
             rather than surfacing as a wrong-passphrase error.",
            meta.kdf_version
        );
    }
    let salt_bytes = BASE64
        .decode(&meta.salt)
        .map_err(crate::redact::base64)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid salt (not base64)"))?;
    let salt: [u8; SALT_LEN] = salt_bytes.try_into().map_err(|bytes: Vec<u8>| {
        crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!(
            ".conf/encryption.json: salt has invalid length ({} bytes, expected {SALT_LEN})",
            bytes.len()
        ))
    })?;
    let wrapper = Cipher::derive(passphrase, &salt)?;

    // Before anything else derived from this file is used: a tampered salt
    // changes the wrapping key, so this check covers the salt as much as it
    // covers the rest.
    verify(&wrapper, &meta.canonical()?, &meta.mac, ENCRYPTION_META_KEY)?;

    let wrapped = BASE64
        .decode(&meta.wrapped_key)
        .map_err(crate::redact::base64)
        .map_err(|e| {
            crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid wrapped key (not base64)")
        })?;
    // `Zeroizing` immediately, not after the length check: `open` hands back a
    // plain `Vec<u8>` holding the real data key, and dropping that frees it
    // without wiping it.
    let key_bytes = Zeroizing::new(
        wrapper
            .open(WRAP_AAD, &wrapped)
            .context(
                "the configured passphrase doesn't match the one used to encrypt this bucket \
                 (check `passphrase` in the config)",
            )
            .map_err(|e| ErrorKind::Config.tag(e))?,
    );
    let mut key = Zeroizing::new([0u8; KEY_LEN]);
    if key_bytes.len() != KEY_LEN {
        crate::error::fail!(Corrupt, ".conf/encryption.json: wrapped key has the wrong length");
    }
    key.copy_from_slice(&key_bytes);
    Ok(key)
}

fn random_salt() -> Result<[u8; SALT_LEN]> {
    let mut salt = [0u8; SALT_LEN];
    getrandom::fill(&mut salt).context("couldn't generate encryption salt (system RNG)")?;
    Ok(salt)
}

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;

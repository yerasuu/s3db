//! Multi-key encryption rotation, additive to (never required by)
//! [`crate::bootstrap`]'s single-`Cipher` bootstrap. An app that never
//! rotates keys keeps using `bootstrap::get_or_create_cipher`
//! and a bare [`Cipher`] everywhere, untouched. `Collection`, the indexes,
//! blobs, transactions, LSM tables and backups take a `&Cipher` either way:
//! [`KeyRing::cipher`] gives one that seals with the active key and opens with
//! the retired ones too, so everything stays readable after a rotation.
//!
//! A keyring always seals with the default
//! [`CipherAlgorithm::XChaCha20Poly1305`](crate::CipherAlgorithm): there is no
//! algorithm or mode parameter here.
//!
//! An app that *does* rotate encryption keys (a suspected passphrase leak,
//! a compliance-driven schedule, ...) uses this module's
//! [`get_or_create_keyring`]/[`rotate`] instead of `bootstrap`'s: a
//! [`KeyRing`] holds one *active* key (what every new write seals under)
//! plus zero or more *retired* keys still needed to open objects nobody has
//! re-encrypted yet. Reads try the active key first, then
//! retired keys most-recently-retired first -- cheap AEAD verification, no
//! KDF, so trying several costs nothing like repeating Argon2id per attempt
//! would (see [`KeyRing`]'s own doc comment for why that matters).
//!
//! Each generation's data key is random and stored wrapped under a key
//! derived from that generation's own passphrase, same as
//! [`crate::bootstrap`]. That is what separates the two things people call
//! "rotation", and they are not interchangeable:
//!
//! - **Changing the passphrase** leaves the data key alone, so nothing in
//!   the bucket needs re-encrypting. That's
//!   [`crate::bootstrap::change_passphrase`], and it's cheap. It exists for
//!   single-key buckets only: a keyring bucket has no equivalent, and
//!   `change_passphrase` refuses one.
//! - **Rotating the key** ([`rotate`]) mints a whole new generation with a
//!   new data key, so anything sealed under the old one genuinely stops
//!   being readable with the new key alone. That's what a suspected key
//!   compromise calls for, and it's the expensive one.
//!
//! A rotation is complete once nothing needs the old key, and that takes these
//! steps, in this order:
//!
//! 1. [`rotate`].
//! 2. Every other process loads the ring again and builds its [`Cipher`] from
//!    it. Until then it can't read what is written under the new key, and
//!    whatever it writes still needs the old one.
//! 3. Flush every LSM table and let every spool drain: both hold data on local
//!    disk under the old key, where the next step doesn't see it. A log that no
//!    longer opens can't be flushed: get its rows with
//!    [`crate::lsm::Table::read_log`] before the last step.
//! 4. [`reencrypt()`], again if its report isn't complete. It also seals again the
//!    writes that the spool of the backend it gets has set aside (see
//!    [`crate::spool`]), so run it once from every machine that has a spool. A
//!    decorator of your own has to forward [`Backend::as_spool`] for that.
//! 5. [`forget_key`], which refuses while that spool has writes queued, or files that
//!    another backend has open or that changed less than a minute ago. If several
//!    processes share its directory, stop the others over a minute before. Up to here,
//!    whoever holds the old key can still forge objects that the ring accepts.
//!    On a store that leaves objects out of its listings, as MinIO does (see
//!    [`Backend::hides_nested_keys`]), it always refuses.
//!
//! What this module deliberately does NOT solve: surviving a process
//! restart during a rotation's grace window still requires the caller to
//! keep supplying every retired generation's own original passphrase. Each
//! generation's wrapping key is derived from its own passphrase, so
//! unwrapping a retired generation needs the passphrase it was wrapped under.
//! `retired_passphrases` below is an explicit, honest `key_id -> passphrase`
//! map the caller manages (alongside its own `passphrase` config field), not
//! persisted anywhere in the bucket. Once [`forget_key`] has removed a key from
//! `EncryptionConfig` the caller can drop that entry from its own config, and
//! [`KeyRing::forget_retired`] drops the key from this process's memory.
//!
//! `EncryptionConfig` itself is authenticated under the active generation's
//! wrapping key -- see [`crate::encryption_conf`] -- so repointing
//! `active_key_id` or trimming `keys` takes the passphrase, not merely write
//! access to the bucket. That is also why [`rotate`] and [`forget_key`] take
//! a [`KeyRing`]: they rewrite that file and have to re-sign what they wrote.

use crate::backend::{Backend, Cas, before_forgetting, before_removing};
use crate::capped::Capped;
use crate::cipher::{Cipher, CipherAlgorithm, CompressionStrategy, KDF_VERSION, KEY_LEN, SALT_LEN};
use crate::db::{find_database, hidden_objects};
use crate::encryption_conf::{
    BootstrapPolicy, CONFIG_FORMAT, Initialization, authenticator, ensure_known_format, ensure_passphrase_not_empty,
    ensure_safe_to_initialize, is_unversioned, new_bucket_id, verify,
};
use crate::error::ErrorKind;
use crate::fingerprint::{BucketFingerprint, KeyDigest};
use crate::nesting::warn_if_hidden;
use crate::payload::{StoredObject, get_json_plain, put_json_plain, read_object};
use crate::store_clock::now_ms;
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use zeroize::Zeroizing;

pub(crate) mod leftovers;
pub(crate) mod queue;
mod reencrypt;
mod rewrites;
pub(crate) mod set_aside;
pub(crate) mod stored;

pub(crate) use reencrypt::reseal_older_formats;
pub use reencrypt::{ReencryptReport, SkipReason, reencrypt};

const ENCRYPTION_CONFIG_KEY: &str = ".conf/encryption.json";
const VERIFIER_PLAINTEXT: &[u8] = b"gits3bridge-verifier-v1";
const VERIFIER_AAD: &str = ".conf/encryption.json#verifier";
/// AAD binding a wrapped data key to its role, so one can never be replayed
/// as a verifier or an authentication tag.
const WRAP_AAD: &str = ".conf/encryption.json#wrapped-key";
const MAX_BOOTSTRAP_RETRIES: u32 = 5;
/// What [`Cipher::is_stream_sealed`] needs to see of an object.
const STREAM_PROBE_LEN: u64 = 8;

fn random_key_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("generating key id: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn random_salt() -> Result<[u8; SALT_LEN]> {
    let mut salt = [0u8; SALT_LEN];
    getrandom::fill(&mut salt).context("couldn't generate encryption salt (system RNG)")?;
    Ok(salt)
}

/// One key generation's durable record: everything needed to identify and
/// re-derive it, but never the passphrase itself (that never lives in the
/// bucket, only in the caller's own config).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub(crate) struct KeyMaterial {
    pub key_id: String,
    /// Which Argon2id parameter set derived this key's wrapping key -- see
    /// [`crate::bootstrap`]'s field of the same name.
    #[serde(default)]
    pub kdf_version: u32,
    /// Base64 Argon2id salt.
    pub salt: String,
    /// Base64 data key, sealed under the passphrase-derived wrapping key.
    /// The passphrase never seals user data itself, only this -- see
    /// [`crate::bootstrap`]'s module doc for what that indirection is for.
    #[serde(default)]
    pub wrapped_key: String,
    /// Base64 `Cipher::seal`ed verifier under this key's *data* key -- lets
    /// bootstrap fail with one clear error on a wrong passphrase, same
    /// reasoning as [`crate::bootstrap`]'s own single-key verifier.
    pub verifier: String,
    pub retired_at_ms: Option<u64>,
}

/// Durable multi-key record at `.conf/encryption.json` -- unencrypted (a
/// salt isn't secret) and plain JSON on purpose, same as
/// [`crate::bootstrap`]'s single-key `EncryptionMeta`, which lives at the
/// same key. A bucket holds one shape or the other, and nothing converts
/// between them.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub(crate) struct EncryptionConfig {
    /// The version of this record: a build that knows only older ones refuses
    /// it. `0`, and not stored, in one written by v0.6.3 or older.
    #[serde(default, skip_serializing_if = "is_unversioned")]
    pub format: u32,
    /// Random id of the bucket this config belongs to. `None`, and not stored,
    /// in one written by v0.6.3 or older. Rotating doesn't add it: a v0.6.3
    /// process still holding a [`KeyRing`] rewrites the config without
    /// checking it first, and would silently drop the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_id: Option<String>,
    pub active_key_id: String,
    pub keys: Vec<KeyMaterial>,
    /// Base64 authentication tag over every other field, written under the
    /// *active* key's wrapping key -- see [`crate::encryption_conf`]. Without
    /// it, `active_key_id` could be repointed and `keys` reordered or trimmed
    /// by anything able to write to the bucket.
    #[serde(default)]
    pub mac: String,
}

impl EncryptionConfig {
    /// The exact bytes the authentication tag covers: this record with `mac`
    /// itself blanked, so producing and checking the tag can never disagree
    /// about whether the tag covers itself.
    fn canonical(&self) -> Result<Vec<u8>> {
        let unsigned = EncryptionConfig {
            mac: String::new(),
            ..self.clone()
        };
        serde_json::to_vec(&unsigned).context("serializing the encryption config for authentication")
    }
}

/// The stored config, refusing [`crate::bootstrap`]'s by name: it lives at
/// this same key, and parsed as an [`EncryptionConfig`] it only says that a
/// field is missing, as if the file were damaged.
async fn read_config(backend: &dyn Backend) -> Result<(EncryptionConfig, Option<String>)> {
    let (stored, etag) = get_json_plain::<serde_json::Value>(backend, ENCRYPTION_CONFIG_KEY).await?;
    if etag.is_none() {
        return Ok((EncryptionConfig::default(), None));
    }
    if stored.get("keys").is_none() && stored.get("salt").is_some() {
        crate::error::fail!(
            Config,
            "{ENCRYPTION_CONFIG_KEY} belongs to a single-key bucket, set up without key rotation: open it with \
             bootstrap::get_or_create_cipher or bootstrap::open_cipher instead of the keyring functions in \
             key_rotation"
        );
    }
    let config: EncryptionConfig = serde_json::from_value(stored)
        .map_err(crate::decode_error::json)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("{ENCRYPTION_CONFIG_KEY} is invalid")))?;
    ensure_known_format(config.format, ENCRYPTION_CONFIG_KEY)?;
    Ok((config, etag))
}

/// Every key this process currently has derived, active or retired.
/// Argon2id only ever runs once per key, at [`get_or_create_keyring`]/
/// [`rotate`] time -- not once per object opened, which is what
/// makes trying several retired keys on a read cheap instead of a
/// latency cliff that gets worse the further a caller falls behind on
/// re-encrypting old objects under the active key.
pub struct KeyRing {
    active_key_id: String,
    active_cipher: Cipher,
    /// The active key's *wrapping* cipher (passphrase-derived), kept
    /// alongside its data cipher because every edit to `EncryptionConfig`
    /// has to be re-authenticated under it -- see
    /// [`crate::encryption_conf`]. That is also the property worth having:
    /// only a holder of the passphrase can rewrite this bucket's key list.
    active_wrapper: Cipher,
    /// Of the bucket under its active key.
    fingerprint: BucketFingerprint,
    /// Most-recently-retired first.
    retired: Vec<(String, Cipher)>,
}

// Manual, no derive: same reasoning as `Cipher`'s own manual `Debug` --
// never want an accidental `{:?}` anywhere near a chance of printing key
// material, even indirectly through a struct that holds several `Cipher`s.
impl std::fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyRing")
            .field("active_key_id", &self.active_key_id)
            .field(
                "retired_key_ids",
                &self.retired.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl KeyRing {
    fn single(key_id: String, cipher: Cipher, wrapper: Cipher, fingerprint: BucketFingerprint) -> Self {
        KeyRing {
            active_key_id: key_id,
            active_cipher: cipher,
            active_wrapper: wrapper,
            fingerprint,
            retired: Vec::new(),
        }
    }

    pub fn active_key_id(&self) -> &str {
        &self.active_key_id
    }

    /// What to pin outside the bucket and pass to [`open_pinned_keyring`], so
    /// that another bucket under the same passphrase isn't taken for this one.
    /// It covers the active key: pin it again after every [`rotate`].
    pub fn fingerprint(&self) -> &BucketFingerprint {
        &self.fingerprint
    }

    /// Refuses to go on when `config` is no longer the one this ring was
    /// loaded from. The tag has to be written under the stored active key's
    /// wrapper, and this ring only holds that wrapper while it agrees on
    /// which key is active: signing with an older one leaves a config no
    /// passphrase opens.
    ///
    /// Also checks the stored tag, because the caller is about to write a new
    /// one over that same content: signing without looking would turn an
    /// edit made by anyone with bucket write access into an authentic one.
    fn ensure_current(&self, config: &EncryptionConfig) -> Result<()> {
        if self.active_key_id != config.active_key_id {
            crate::error::fail!(
                Conflict,
                "stale KeyRing: its active key is {}, but {ENCRYPTION_CONFIG_KEY} now names {} (another \
                 process rotated the key); reload the KeyRing and try again",
                self.active_key_id,
                config.active_key_id
            );
        }
        verify(
            &self.active_wrapper,
            &config.canonical()?,
            &config.mac,
            ENCRYPTION_CONFIG_KEY,
        )
    }

    /// Makes a stored new generation the active one, retiring the current.
    fn promote(&mut self, key_id: String, cipher: Cipher, wrapper: Cipher, fingerprint: BucketFingerprint) {
        let old_id = std::mem::replace(&mut self.active_key_id, key_id);
        let old_cipher = std::mem::replace(&mut self.active_cipher, cipher);
        self.active_wrapper = wrapper;
        self.fingerprint = fingerprint;
        self.retired.insert(0, (old_id, old_cipher));
    }

    /// The cipher to hand to everything else in this crate: it seals with the
    /// active key and opens with the retired ones too, active first and then
    /// most recently retired first.
    ///
    /// It holds the keys the ring has now. After a [`rotate`] or a
    /// [`Self::forget_retired`], ask for another and replace the old one
    /// wherever it went: that one goes on sealing with the key it had.
    ///
    /// # Errors
    ///
    /// None in practice, since no ring holds a cipher with encryption disabled;
    /// see [`Cipher::with_retired_keys`].
    pub fn cipher(&self) -> Result<Cipher> {
        self.active_cipher
            .with_retired_keys(self.retired.iter().map(|(_, cipher)| cipher))
    }

    /// The active key alone. It does **not** open what a retired key sealed, so
    /// it is only good for telling whether something was sealed under this one;
    /// for everything else use [`Self::cipher`].
    pub fn active_only(&self) -> &Cipher {
        &self.active_cipher
    }

    /// [`Cipher::open`] of [`Self::cipher`], for a single object. One generic
    /// error if no key opens it, to avoid leaking which key (if any) came close.
    pub fn open(&self, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        self.cipher()?.open(aad, sealed)
    }

    /// The cipher with every key but `key_id`, and that key's own if this ring
    /// has it: what an object needs `key_id` for is decided by both.
    fn split_off(&self, key_id: &str) -> Result<(Cipher, Option<&Cipher>)> {
        let others = self.active_cipher.with_retired_keys(
            self.retired
                .iter()
                .filter(|(id, _)| id != key_id)
                .map(|(_, cipher)| cipher),
        )?;
        let own = self
            .retired
            .iter()
            .find(|(id, _)| id == key_id)
            .map(|(_, cipher)| cipher);
        Ok((others, own))
    }

    /// Aggressive memory purge: drops a retired key's already-derived
    /// material from this process as soon as a caller decides it's safe --
    /// independent of that key's removal from `EncryptionConfig` on disk via
    /// [`forget_key`]. A [`Self::cipher`] taken before still holds it.
    pub fn forget_retired(&mut self, key_id: &str) {
        self.retired.retain(|(id, _)| id != key_id);
    }
}

/// Re-derives one key's wrapping key from its passphrase plus its stored
/// salt. Split out from [`unwrap_and_verify`] because the config's own
/// authentication tag has to be checked under the *active* key's wrapping
/// key before any key's data key is unwrapped.
fn wrapping_cipher(passphrase: &str, material: &KeyMaterial) -> Result<Cipher> {
    if material.wrapped_key.is_empty() {
        crate::error::fail!(
            Config,
            "{ENCRYPTION_CONFIG_KEY}: key {} has no wrapped data key. It was written by a version that \
             derived its data key straight from the passphrase; it needs migrating rather than being \
             opened as-is.",
            material.key_id
        );
    }
    if material.kdf_version != KDF_VERSION {
        crate::error::fail!(
            Config,
            "{ENCRYPTION_CONFIG_KEY}: key {} was derived with KDF parameter set {} but this build uses \
             {KDF_VERSION}; re-deriving with the current parameters would produce a different key, so \
             this is refused rather than surfacing as a wrong-passphrase error.",
            material.key_id,
            material.kdf_version
        );
    }
    let salt_bytes = BASE64
        .decode(&material.salt)
        .map_err(crate::redact::base64)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid salt (not base64)"))?;
    let salt: [u8; SALT_LEN] = salt_bytes.try_into().map_err(|bytes: Vec<u8>| {
        crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!(
            ".conf/encryption.json: salt has invalid length ({} bytes, expected {SALT_LEN})",
            bytes.len()
        ))
    })?;
    Cipher::derive(passphrase, &salt)
}

/// Unwraps one key's data key and checks it against that key's verifier.
fn unwrap_and_verify(wrapper: &Cipher, material: &KeyMaterial) -> Result<(Cipher, KeyDigest)> {
    let wrapped = BASE64
        .decode(&material.wrapped_key)
        .map_err(crate::redact::base64)
        .map_err(|e| {
            crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid wrapped key (not base64)")
        })?;
    // `Zeroizing` immediately, not after the length check: `wrapper.open`
    // hands back a plain `Vec<u8>` holding the real data key, and dropping a
    // `Vec` only frees its allocation, never wipes it -- an unwiped copy of
    // the key would otherwise sit in freed heap memory for as long as
    // something else happens to reuse that allocation.
    let opened = wrapper.open(WRAP_AAD, &wrapped).with_context(|| {
        format!(
            "the passphrase supplied for key {} doesn't match the one used to encrypt it \
             (check the passphrase config for this key)",
            material.key_id
        )
    });
    let key_bytes = Zeroizing::new(opened.map_err(|e| ErrorKind::Config.tag(e))?);
    if key_bytes.len() != KEY_LEN {
        crate::error::fail!(
            Corrupt,
            ".conf/encryption.json: key {} has a wrapped key of the wrong length",
            material.key_id
        );
    }
    let mut data_key = Zeroizing::new([0u8; KEY_LEN]);
    data_key.copy_from_slice(&key_bytes);
    let cipher = Cipher::from_key(&data_key, CipherAlgorithm::default());

    let verifier = BASE64
        .decode(&material.verifier)
        .map_err(crate::redact::base64)
        .map_err(|e| {
            crate::error::ErrorKind::Corrupt.context(e, ".conf/encryption.json: invalid verifier (not base64)")
        })?;
    cipher.open(VERIFIER_AAD, &verifier).map_err(|e| {
        let message = format!(
            "key {}'s unwrapped data key doesn't open its own verifier",
            material.key_id
        );
        ErrorKind::Corrupt.context(e, message)
    })?;
    Ok((cipher, KeyDigest::of(&data_key)))
}

/// A brand-new key generation: fresh id, fresh salt, fresh data key wrapped
/// under a wrapping key derived from `passphrase`. Returns the wrapping
/// cipher too, since whoever writes this material also has to authenticate
/// the config it goes into.
fn new_key_material(passphrase: &str) -> Result<(KeyMaterial, Cipher, Cipher, KeyDigest)> {
    ensure_passphrase_not_empty(passphrase)?;
    let key_id = random_key_id()?;
    let salt = random_salt()?;
    let wrapper = Cipher::derive(passphrase, &salt)?;
    let data_key = Cipher::random_key()?;
    let cipher = Cipher::from_key(&data_key, CipherAlgorithm::default());
    let material = KeyMaterial {
        key_id: key_id.clone(),
        kdf_version: KDF_VERSION,
        salt: BASE64.encode(salt),
        wrapped_key: BASE64.encode(wrapper.seal(WRAP_AAD, data_key.as_slice(), CompressionStrategy::None)?),
        verifier: BASE64.encode(cipher.seal(VERIFIER_AAD, VERIFIER_PLAINTEXT, CompressionStrategy::None)?),
        retired_at_ms: None,
    };
    Ok((material, cipher, wrapper, KeyDigest::of(&data_key)))
}

/// Derives (or creates, if the bucket is new) this bucket's [`KeyRing`].
/// `retired_passphrases` is `key_id -> passphrase` for every key
/// `EncryptionConfig` lists as retired -- the caller's own responsibility to
/// track (see this module's doc comment); a retired key with no matching
/// entry here fails bootstrap with a clear error naming it, rather than
/// silently building a `KeyRing` that can't actually open that key's old
/// objects.
pub async fn get_or_create_keyring(
    backend: &dyn Backend,
    passphrase: &str,
    retired_passphrases: &HashMap<String, String>,
) -> Result<KeyRing> {
    get_or_create_keyring_with_policy(backend, passphrase, retired_passphrases, BootstrapPolicy::default()).await
}

/// [`get_or_create_keyring`] with an explicit [`BootstrapPolicy`] -- same
/// reasoning as [`crate::bootstrap::get_or_create_cipher_with_policy`].
pub async fn get_or_create_keyring_with_policy(
    backend: &dyn Backend,
    passphrase: &str,
    retired_passphrases: &HashMap<String, String>,
    policy: BootstrapPolicy,
) -> Result<KeyRing> {
    load_keyring(backend, passphrase, retired_passphrases, Some(policy)).await
}

/// Opens this bucket's [`KeyRing`] only if it is the bucket the application
/// pinned (see [`KeyRing::fingerprint`]). Any other is refused, even one under
/// the same passphrases, which [`get_or_create_keyring`] can't tell apart.
///
/// Never creates a bucket: a pinned one that turns out to be empty isn't the one
/// that was pinned. A process that didn't do the last [`rotate`] needs the
/// fingerprint of the one that did. If it was lost (a crash between rotating
/// and storing it), check that the bucket was rotated before pinning again
/// what [`get_or_create_keyring`] opens.
pub async fn open_pinned_keyring(
    backend: &dyn Backend,
    passphrase: &str,
    retired_passphrases: &HashMap<String, String>,
    pinned: &BucketFingerprint,
) -> Result<KeyRing> {
    let ring = load_keyring(backend, passphrase, retired_passphrases, None).await?;
    ring.fingerprint.ensure_pinned(pinned)?;
    Ok(ring)
}

/// `create` is the policy for a bucket without a config; `None` never creates
/// one.
async fn load_keyring(
    backend: &dyn Backend,
    passphrase: &str,
    retired_passphrases: &HashMap<String, String>,
    create: Option<BootstrapPolicy>,
) -> Result<KeyRing> {
    for _ in 0..MAX_BOOTSTRAP_RETRIES {
        let (config, etag) = read_config(backend).await?;

        if etag.is_none() {
            let Some(policy) = create else {
                crate::error::fail!(
                    Config,
                    "this bucket has no {ENCRYPTION_CONFIG_KEY}: it was never bootstrapped, or the path is wrong. \
                     Refusing to create one -- use get_or_create_keyring if initializing is actually intended"
                );
            };
            // See `ensure_safe_to_initialize`: a missing config over a
            // non-empty bucket is either deletion by something hostile or a
            // deliberate adoption, and only the caller knows which.
            if ensure_safe_to_initialize(backend, policy, ENCRYPTION_CONFIG_KEY).await? == Initialization::AlreadyDone {
                continue;
            }
            let (material, cipher, wrapper, key) = new_key_material(passphrase)?;
            let mut config = EncryptionConfig {
                format: CONFIG_FORMAT,
                bucket_id: Some(new_bucket_id()?),
                active_key_id: material.key_id.clone(),
                keys: vec![material.clone()],
                mac: String::new(),
            };
            config.mac = authenticator(&wrapper, &config.canonical()?)?;
            match put_json_plain(backend, ENCRYPTION_CONFIG_KEY, &config, None).await? {
                Cas::Ok => {
                    let fingerprint = BucketFingerprint::new(config.bucket_id.as_deref(), &key);
                    return Ok(KeyRing::single(material.key_id, cipher, wrapper, fingerprint));
                }
                // Another instance bootstrapped the bucket first: discard
                // ours and read back the one that won.
                Cas::Conflict => continue,
            }
        }

        // The tag is written under the *active* key's wrapping key, so that
        // one has to be derived first -- and the whole config authenticated
        // -- before any key's data key is unwrapped. Without that ordering,
        // a repointed `active_key_id` or a trimmed `keys` list would be
        // acted on before anything checked it.
        let active_material = config
            .keys
            .iter()
            .find(|k| k.key_id == config.active_key_id)
            .ok_or_else(|| {
                ErrorKind::Corrupt.tag(anyhow::anyhow!(
                    ".conf/encryption.json: active_key_id doesn't match any key in `keys`"
                ))
            })?;
        let active_wrapper = wrapping_cipher(passphrase, active_material)?;
        verify(
            &active_wrapper,
            &config.canonical()?,
            &config.mac,
            ENCRYPTION_CONFIG_KEY,
        )?;

        let (active_cipher, active_key) = unwrap_and_verify(&active_wrapper, active_material)?;
        let mut retired = Vec::new();
        for material in &config.keys {
            if material.key_id == config.active_key_id {
                continue;
            }
            let retired_passphrase = retired_passphrases.get(&material.key_id).ok_or_else(|| {
                ErrorKind::Config.tag(anyhow::anyhow!(
                    "bucket has retired key {} with no matching passphrase supplied",
                    material.key_id
                ))
            })?;
            let wrapper = wrapping_cipher(retired_passphrase, material)?;
            let (cipher, _) = unwrap_and_verify(&wrapper, material)?;
            retired.push((material.key_id.clone(), cipher));
        }
        // Most-recently-retired first, matching `KeyRing::open`'s try order.
        retired.reverse();
        return Ok(KeyRing {
            active_key_id: config.active_key_id.clone(),
            active_cipher,
            active_wrapper,
            fingerprint: BucketFingerprint::new(config.bucket_id.as_deref(), &active_key),
            retired,
        });
    }
    crate::error::fail!(
        Conflict,
        "couldn't initialize bucket encryption after several attempts (high contention)"
    )
}

/// Promotes a brand-new key (derived from `new_passphrase`) to active and
/// retires the current one. Existing objects sealed under the old key stay
/// readable through a new [`KeyRing::cipher`], which has to replace the one in
/// use; [`reencrypt()`] moves them to the new key. Returns the new key's id. The
/// bucket's fingerprint changes with the key: an application that pins it has to
/// store [`KeyRing::fingerprint`] again afterwards. Fails, changing nothing, if
/// another process rotated since `ring` was loaded (reload it first) or if the
/// stored config doesn't authenticate.
///
/// Any other error is of the store. The change is never applied later, but it may have been
/// stored already if only the answer was lost: keep both passphrases until [`get_or_create_keyring`] has opened the bucket with
/// one of them.
pub async fn rotate(backend: &dyn Backend, ring: &mut KeyRing, new_passphrase: &str) -> Result<String> {
    // One key for every attempt, so that whichever of them landed is
    // recognisable by its id.
    let (material, new_cipher, new_wrapper, new_key) = new_key_material(new_passphrase)?;
    // One read more than there are writes: the last write can also be one that
    // landed and was reported as a conflict.
    for attempt in 0..=MAX_BOOTSTRAP_RETRIES {
        let (mut config, etag) = read_config(backend).await?;
        let etag = etag.ok_or_else(|| {
            ErrorKind::Config.tag(anyhow::anyhow!(
                "rotate called before this bucket's encryption was ever bootstrapped"
            ))
        })?;
        let fingerprint = BucketFingerprint::new(config.bucket_id.as_deref(), &new_key);
        if config.active_key_id == material.key_id {
            // Our own write, reported as a conflict because its response was
            // lost and the driver's retry found the etag already changed.
            // The id alone is readable by anyone, so the tag has to agree.
            verify(&new_wrapper, &config.canonical()?, &config.mac, ENCRYPTION_CONFIG_KEY)?;
            ring.promote(material.key_id.clone(), new_cipher, new_wrapper, fingerprint);
            return Ok(material.key_id);
        }
        ring.ensure_current(&config)?;
        if attempt == MAX_BOOTSTRAP_RETRIES {
            break;
        }

        for existing in &mut config.keys {
            if existing.key_id == config.active_key_id {
                existing.retired_at_ms = Some(now_ms(backend).await);
            }
        }
        config.active_key_id = material.key_id.clone();
        config.keys.push(material.clone());
        // Re-signed under the *new* active key, matching where
        // `get_or_create_keyring` will look for the tag on the next read.
        config.mac = String::new();
        config.mac = authenticator(&new_wrapper, &config.canonical()?)?;

        match put_json_plain(backend, ENCRYPTION_CONFIG_KEY, &config, Some(&etag)).await? {
            Cas::Ok => {
                ring.promote(material.key_id.clone(), new_cipher, new_wrapper, fingerprint);
                return Ok(material.key_id);
            }
            // Someone else rewrote the config concurrently: read it again.
            // A forgotten key is fine to build on, a rotation is not, and
            // `ensure_current` tells the two apart.
            Cas::Conflict => continue,
        }
    }
    crate::error::fail!(
        Conflict,
        "couldn't rotate the encryption key after several attempts (high contention)"
    )
}

/// What [`scan_key_usage`] found out about one key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyUsageReport {
    pub checked: u64,
    /// Objects this key sealed, whether or not their content can be read:
    /// one over the decompression limit counts.
    pub still_encrypted_under_this_key: u64,
    /// The keys of the objects that no key in the ring opens, so there is no
    /// telling what they need: damaged, never sealed by this crate, or sealed
    /// with an AAD other than their own key. Also those that the store has and can't
    /// give, as the `files` engine if the `.s3dbrev` of the object is damaged.
    ///
    /// Where [`Backend::hides_nested_keys`], one that ends in `/` is a directory of a database of
    /// [`crate::db`], such as `app/main/log/`, whose objects the store leaves out of its listings
    /// because of an object at `app/main/log`. They may need the key. It isn't in `checked`.
    pub unreadable: Capped<String>,
    /// Files with a write that the spool set aside (see [`crate::spool`]) and this
    /// key sealed. Not counted in the fields above, which are about objects.
    pub set_aside_under_this_key: Capped<PathBuf>,
    /// Such files that no key in the ring opens, or that aren't in the form the
    /// spool gives them, or are too large to be read
    /// ([`crate::SpooledBackend::with_max_queued_bytes`]). The last two are here whatever prefix was scanned, as they
    /// don't say what their key is.
    pub set_aside_unreadable: Capped<PathBuf>,
    /// Writes queued in the spool when it was looked at, whatever key sealed them: they
    /// may land at any time, and [`forget_key`] refuses over any of them. A spool file
    /// that can't be read counts as one, whatever prefix was scanned.
    pub queued: usize,
    /// The spool files that hold them.
    pub queued_files: Capped<PathBuf>,
    /// Spool files that couldn't be looked into, whatever prefix was scanned: another
    /// backend has them open, or they changed less than a minute ago. They may hold more
    /// of those writes, and [`forget_key`] refuses over any of them.
    pub unseen_files: Capped<PathBuf>,
}

impl KeyUsageReport {
    /// `true` when everything checked is known not to need the key. That says
    /// nothing about prefixes that weren't scanned, nor other machines' spools.
    pub fn is_unused(&self) -> bool {
        self.still_encrypted_under_this_key == 0
            && self.unreadable.is_empty()
            && self.set_aside_under_this_key.is_empty()
            && self.set_aside_unreadable.is_empty()
            && self.queued == 0
            && self.unseen_files.is_empty()
    }
}

/// Scans every object under `prefix` (`""` for the whole bucket), reporting how
/// many still need the retired key `key_id`. [`forget_key`] does this itself;
/// it is for finding out beforehand, or how far along [`reencrypt()`] is. It goes by
/// what the store lists, which isn't everything where [`Backend::hides_nested_keys`]:
/// finding that out may write a few small objects and remove them, and a warning is logged.
///
/// There, a database of [`crate::db`] is still found if the object that hides it is right at
/// its root. If that is further up, as `app` for a database at `app/main`, it is only found
/// with its root and a `/` as the prefix, `app/main/`: scan each of them that way too. If it is
/// at a directory of the database, as `app/main/log`, that directory is in
/// [`unreadable`](KeyUsageReport::unreadable).
///
/// Each object is opened with its own key as AAD, the way everything in this
/// crate is sealed: entries and all the records around them, indexes, blobs,
/// backups, [`Cipher::seal_stream`] objects and LSM SSTables, whose blocks and
/// footer are checked one by one. `.conf/encryption.json` isn't encrypted and
/// isn't counted, nor is what a check of how the store behaves left behind. The writes that a spool set aside are checked too, and the queued
/// ones counted, if it is the one under `backend`, as for [`reencrypt()`]. It waits for
/// the writes in progress through `backend` to end. No other data outside the bucket is
/// seen: the local log of an [`crate::lsm::Table`] and the spools of other backends.
///
/// Genuinely expensive: unlike a metadata lookup, there is no stored
/// marker of which key sealed a given object (AEAD ciphertext carries no
/// such signal by design), so the only way to know is to try opening each
/// one -- one extra `get` per object, on top of whatever this backend's
/// own listing costs. Only a large stream is spared the full download: its
/// first chunk (4 MiB) is enough, at the cost of a small extra range request
/// for every object longer than that. Meant for an occasional, deliberate
/// check, not a hot path.
pub async fn scan_key_usage(
    backend: &dyn Backend,
    ring: &KeyRing,
    key_id: &str,
    prefix: &str,
) -> Result<KeyUsageReport> {
    if !ring.retired.iter().any(|(id, _)| id == key_id) {
        crate::error::fail!(NotFound, "{key_id} isn't a retired key this KeyRing knows about");
    }
    let may_hide = warn_if_hidden(backend, "this scan").await;
    // Before the bucket, because a sweep moves those writes there: the other way round, one
    // in between would be in neither place.
    let mut queued = queue::look(backend, prefix).await?;
    let mut report = usage_of_stored(backend, ring, key_id, prefix, may_hide).await?;
    // A file that couldn't be looked into may have been delivered meanwhile, by its owner's
    // next sweep or another process, to a key that was already gone over. So if one was let
    // go of, everything is gone over again, but only once: where processes come and go all
    // the time there is always such a file, and this has to end.
    if queued.files.is_empty() && !queued.not_seen.is_empty() {
        let later = queue::look(backend, prefix).await?;
        if later.files.is_empty() && queued.may_have_landed(&later) {
            report = usage_of_stored(backend, ring, key_id, prefix, may_hide).await?;
        }
        queued = later;
    }
    report.queued = queued.writes;
    report.queued_files = queued.files;
    report.unseen_files = queued.not_seen;
    Ok(report)
}

/// [`scan_key_usage`] in the bucket and in what the spool set aside, but not in its queue.
/// Also for a key this ring no longer holds: what needs it can't be told from what is
/// damaged then, and is counted as unreadable. `may_hide` is whether the store may leave
/// objects below another one's key out of its listings.
async fn usage_of_stored(
    backend: &dyn Backend,
    ring: &KeyRing,
    key_id: &str,
    prefix: &str,
    may_hide: bool,
) -> Result<KeyUsageReport> {
    let (others, own) = ring.split_off(key_id)?;
    let mut report = KeyUsageReport::default();
    let mut objects = backend.list_prefix(prefix).await?;
    if may_hide {
        // Without the key, a database is lost whole.
        let hidden = hidden_objects(backend, &ring.cipher()?, prefix, &objects).await?;
        objects.extend(hidden.objects);
        // Nothing can tell what is in them, so they count as what can't be opened does.
        for directory in hidden.directories {
            report.unreadable.push(directory);
        }
    }
    for (key, size) in objects {
        if key == ENCRYPTION_CONFIG_KEY {
            continue;
        }
        // A cached copy could hide what another process wrote since.
        backend.evict(&key);
        let start = if size > Cipher::STREAM_START_LEN as u64 {
            stream_start(backend, &key).await
        } else {
            None
        };
        let object = match start {
            Some(start) => start,
            None => match read_object(backend, &key).await? {
                StoredObject::Gone => continue, // vanished between listing and reading
                StoredObject::Found { sealed, .. } => sealed,
                StoredObject::Damaged => {
                    report.checked += 1;
                    report.unreadable.push(key);
                    continue;
                }
            },
        };
        if leftovers::is_leftover(&key, &object) {
            continue;
        }
        report.checked += 1;
        if let Some(own) = own
            && stored::needs(own, &key, &object).await
        {
            report.still_encrypted_under_this_key += 1;
        } else if !stored::opens(&others, &key, &object).await {
            report.unreadable.push(key);
        }
    }
    set_aside::usage(backend, own, &others, prefix, &mut report).await?;
    Ok(report)
}

/// The start of the stream stored at `key`, enough to tell which key sealed
/// it. `None` when it isn't a stream, and also when it couldn't be read: the
/// object may have shrunk or vanished since it was listed, which `get_range`
/// reports like any other failure, so the caller's `get` has to settle it.
pub(crate) async fn stream_start(backend: &dyn Backend, key: &str) -> Option<Vec<u8>> {
    // Asked first because the rest of a large object that isn't a stream has
    // to be downloaded anyway, and this start of it would be read twice.
    let magic = backend.get_range(key, 0, STREAM_PROBE_LEN).await.ok()?;
    if !Cipher::is_stream_sealed(&magic) {
        return None;
    }
    let start = backend.get_range(key, 0, Cipher::STREAM_START_LEN as u64).await.ok()?;
    // Again, because it may have been overwritten between the two reads.
    Cipher::is_stream_sealed(&start).then_some(start)
}

/// Removes a retired key from `EncryptionConfig` for good, after checking the
/// whole bucket as [`scan_key_usage`] does: forgetting a key that an object
/// still needs is permanent, unrecoverable data loss.
///
/// **Have every process load the ring again first**, and flush LSM tables and
/// spools: this can't see what another process is about to write with the old
/// key, nor what is only on local disk, except in the spool under `backend` (see
/// [`Backend::as_spool`]). A log that [`crate::lsm::Table::open`] refuses is lost
/// with the key too, unless [`crate::lsm::Table::read_log`] has read it. See the
/// module doc for the whole order.
///
/// Of that spool it checks the writes set aside and the queue, whatever key the
/// queued ones need, once the writes and sweeps in progress through `backend` have
/// ended, those that their callers gave up on included; none is held up meanwhile. As in
/// [`crate::SpooledBackend::recover_pending`], files that another backend has open, or
/// modified less than a minute ago, can't be looked into. They may hold a write that needs
/// the key, so it refuses while there are any: stop the other processes that use the
/// directory of that spool over a minute before, or call this from the only one left. The
/// spool is looked at before going over the bucket and again right before the key goes.
///
/// A no-op (`Ok(())`) if `key_id` is already gone or was never retired. Doesn't
/// touch the in-memory `KeyRing`: [`KeyRing::forget_retired`] is separate, and
/// works before or after this.
///
/// # Errors
///
/// [`ErrorKind::InvalidInput`] for the active key, and
/// [`ErrorKind::Conflict`] while something still needs the key.
///
/// Changing nothing: when writes are queued in the spool (deliver them with
/// [`crate::SpooledBackend::recover_pending`]), when a file of it can't be looked into
/// yet, when an object, or a write that the
/// spool set aside, needs the key or can't be opened with any other ([`reencrypt()`]
/// takes care of the former, [`forget_key_unchecked`] is for when the latter are
/// known not to matter), when another process rotated since `ring` was loaded, or when the stored config
/// doesn't authenticate.
///
/// [`ErrorKind::Refused`], changing nothing, where [`Backend::hides_nested_keys`], as on
/// MinIO. An entry that an earlier version stored under a name such as `a.json/b` may need
/// the key there without any listing showing it. Run [`scan_key_usage`], make sure that
/// the bucket has no such names, which only the disks of the store can tell, and call
/// [`forget_key_unchecked`]. If the store can't be asked, the error is that one.
///
/// If a database of [`crate::db`] needs the key, there is no way to forget it yet, as
/// [`reencrypt()`] refuses such a bucket: keep its passphrase. Both errors name one
/// that is in the bucket.
///
/// [`ErrorKind::Conflict`], changing nothing, for 31 minutes after a runtime was shut down with a write of `backend` on
/// its way, or, with the `s3` and `r2` drivers, after a write got no answer: the store may still apply it.
///
/// Any other error is of the store. The removal isn't queued in the spool, so the key doesn't
/// go later, but it may be gone already if only the answer was lost: call this again.
pub async fn forget_key(backend: &dyn Backend, ring: &KeyRing, key_id: &str) -> Result<()> {
    let (config, etag) = read_config(backend).await?;
    if etag.is_none() {
        return ensure_no_config(backend).await;
    }
    if without_key(ring, config, key_id)?.is_none() {
        return Ok(());
    }
    queue::ensure_empty(backend, key_id).await?;
    ensure_none_on_its_way(backend, key_id).await?;
    // What goes by a listing can't answer for what the listing leaves out.
    let hides = backend.hides_nested_keys().await.with_context(|| {
        format!("not forgetting {key_id}: couldn't tell whether the store lists every object that may need it")
    })?;
    if hides {
        let database = match find_database(backend, &ring.cipher()?, hides).await? {
            Some(found) => format!(
                "{}, and reencrypt refuses to seal its objects again: keep the retired passphrase while any of them \
                 needs it",
                found.told("The bucket")
            ),
            None => "No database of s3db::db was found, but one can be hidden too".to_string(),
        };
        crate::error::fail!(
            Refused,
            "refusing to forget {key_id}: this store, as MinIO does, leaves an object below another one's key out of \
             its listings (`a.json/b.json` next to `a.json`), so an entry stored by an earlier version under a name \
             such as `a.json/b` may still need the key and nothing here can tell. {database}. Run scan_key_usage for \
             the whole bucket and also with the root of each s3db::db database as the prefix (`app/main/`): as \
             long as anything needs the key or is unreadable, keep the retired passphrase. After that, check that no name in \
             the bucket has a part before a \"/\" that ends in \".json\" or in the suffix of its collection, and then \
             call forget_key_unchecked"
        );
    }
    let report = usage_of_stored(backend, ring, key_id, "", hides).await?;
    // Going over the bucket may take long, and a file may have turned up since.
    queue::ensure_empty(backend, key_id).await?;
    ensure_none_on_its_way(backend, key_id).await?;
    if !report.is_unused() {
        let example = report.unreadable.kept().first();
        // It refuses a bucket with a database, so it is no way out there.
        let (run_reencrypt, database) = match find_database(backend, &ring.cipher()?, hides).await? {
            Some(found) => (
                "",
                format!(
                    " {}, so reencrypt refuses to seal anything in it again: keep the retired passphrase. What still \
                     needs the key is lost for good without it.",
                    found.told("The bucket")
                ),
            ),
            None => ("run reencrypt; ", String::new()),
        };
        let mut set_aside = String::new();
        if let Some(path) = report.set_aside_under_this_key.kept().first() {
            set_aside = format!(
                " Of the writes its spool set aside, {} are still encrypted under it ({run_reencrypt}{}, for one).",
                report.set_aside_under_this_key.total(),
                path.display()
            );
        }
        if let Some(path) = report.set_aside_unreadable.kept().first() {
            set_aside.push_str(&format!(
                " Of the writes its spool set aside, {} can't be opened with any other key ({}, for one): move \
                 those files elsewhere if they no longer matter.",
                report.set_aside_unreadable.total(),
                path.display()
            ));
        }
        crate::error::fail!(
            Conflict,
            "refusing to forget {key_id}: of {} objects, {} are still encrypted under it{} and {} can't be \
             read, or opened with any other key{}.{set_aside}{database} forget_key_unchecked skips this check",
            report.checked,
            report.still_encrypted_under_this_key,
            if database.is_empty() { " (run reencrypt)" } else { "" },
            report.unreadable.total(),
            example.map(|key| format!(" ({key}, for one)")).unwrap_or_default(),
        );
    }
    forget_key_unchecked(backend, ring, key_id).await
}

/// Fails while the driver knows of a write that the store may still carry out. No listing shows it, and it may be sealed
/// under the key.
async fn ensure_none_on_its_way(backend: &dyn Backend, key_id: &str) -> Result<()> {
    before_forgetting(backend.get_uncached(ENCRYPTION_CONFIG_KEY))
        .await
        .with_context(|| format!("not forgetting {key_id}"))?;
    Ok(())
}

/// [`forget_key`] without looking at a single object or file. **Whatever still
/// needs the key is lost for good.** For a bucket with objects that no key opens and
/// that are known not to matter, or when a leaked key has to go at any price.
///
/// That includes the writes queued in a spool and the spool files that can't be looked
/// into, over which [`forget_key`] refuses: this is the way out when a process that has one
/// open can't be stopped. A write in them that was sealed under the key is still delivered
/// later, as an object that nothing opens. To know what would be lost, run
/// [`scan_key_usage`] first.
///
/// If the store fails, the key doesn't go later, as with [`forget_key`].
pub async fn forget_key_unchecked(backend: &dyn Backend, ring: &KeyRing, key_id: &str) -> Result<()> {
    for _ in 0..MAX_BOOTSTRAP_RETRIES {
        let (config, etag) = read_config(backend).await?;
        let Some(etag) = etag else {
            return ensure_no_config(backend).await;
        };
        let Some(mut config) = without_key(ring, config, key_id)? else {
            return Ok(());
        };
        // Re-signed under the active key's wrapper -- `ring` is taken for
        // exactly this: rewriting the key list requires holding the
        // passphrase, not merely write access to the bucket.
        config.mac = String::new();
        config.mac = authenticator(&ring.active_wrapper, &config.canonical()?)?;
        match put_json_plain(backend, ENCRYPTION_CONFIG_KEY, &config, Some(&etag)).await? {
            Cas::Ok => return Ok(()),
            Cas::Conflict => continue,
        }
    }
    crate::error::fail!(
        Conflict,
        "couldn't forget key {key_id} after several attempts (high contention)"
    )
}

/// For a caller that found no list of keys, and so none to forget. Fails if that is because this backend can't see what
/// the bucket has.
async fn ensure_no_config(backend: &dyn Backend) -> Result<()> {
    before_removing(backend.get_uncached(ENCRYPTION_CONFIG_KEY)).await?;
    Ok(())
}

/// `config`, once checked, without the retired key `key_id`. `None` if it isn't
/// there, or was never retired.
fn without_key(ring: &KeyRing, mut config: EncryptionConfig, key_id: &str) -> Result<Option<EncryptionConfig>> {
    ring.ensure_current(&config)?;
    if key_id == config.active_key_id {
        crate::error::fail!(InvalidInput, "refusing to forget {key_id}: it's still the active key");
    }
    let before = config.keys.len();
    config.keys.retain(|k| k.key_id != key_id || k.retired_at_ms.is_none());
    Ok((config.keys.len() < before).then_some(config))
}

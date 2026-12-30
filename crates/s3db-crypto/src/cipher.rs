//! The `Cipher` type itself: the keyed AEAD instances (one per
//! [`CipherAlgorithm`]) and the small-object `seal`/`open` format, built on
//! [`crate::kdf`] for key derivation, [`crate::algorithm`] for the AEAD
//! dispatch, and [`crate::compression`] for the optional compression step.
//! [`crate::stream`] is the separate large-object format, sharing only
//! [`NONCE_LEN`] and this type with what's here.

use crate::algorithm::{self, CipherAlgorithm, EncryptionMode, Keyed, NONCE_FIELD_LEN, Scheme, Sealer};
use crate::compression::{self, CompressionStrategy};
use crate::kdf;
use crate::reseal_nonce::ResealNonceKey;
use crate::sealed_format::SealedFormat;
use crate::stream;
use anyhow::{Context, Result, bail};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite};
use zeroize::Zeroizing;

/// Bytes every sealed object reserves for its nonce, whichever algorithm
/// sealed it -- see [`NONCE_FIELD_LEN`] for why it's fixed rather than
/// per-algorithm.
pub(crate) const NONCE_LEN: usize = NONCE_FIELD_LEN;

/// Binds the one-byte header into the AEAD associated data, alongside the
/// caller's own `aad` (the object's S3 key). The header sits unencrypted
/// next to the nonce ([`Cipher::open`] needs to read it before it can even
/// attempt to decrypt) -- without this, a malicious storage provider could
/// flip it undetected and make `open` misinterpret compressed bytes as raw,
/// or claim an algorithm other than the one that actually sealed the object.
/// The `\0` separator is cheap insurance against `aad` + header colliding
/// with some other `aad` that happens to already end in that same byte.
fn header_bound_aad(aad: &str, header: u8) -> Vec<u8> {
    let mut bound = aad.as_bytes().to_vec();
    bound.push(0);
    bound.push(header);
    bound
}

/// Everything made from one data key.
struct Keys {
    /// One keyed instance per [`CipherAlgorithm`], indexed by
    /// [`CipherAlgorithm::index`].
    aeads: [Keyed; CipherAlgorithm::ALL.len()],
    reseal_nonce: ResealNonceKey,
}

impl Keys {
    fn new(key: &[u8; kdf::KEY_LEN]) -> Self {
        Keys {
            aeads: CipherAlgorithm::ALL.map(|algorithm| Keyed::new(algorithm, key)),
            reseal_nonce: ResealNonceKey::new(key),
        }
    }
}

#[derive(Clone)]
enum Inner {
    Encrypting {
        /// The AEADs of every [`CipherAlgorithm`] are built up front from
        /// the same derived key, so [`Cipher::open`] can read an object
        /// sealed by any algorithm regardless of which one this instance
        /// seals with -- that's what makes changing the default affect new
        /// writes only, never forcing a re-seal of what's already stored.
        ///
        /// Behind an `Arc` so `Cipher: Clone` is a refcount bump rather than
        /// a copy of the key material: a plain clone would scatter another
        /// set of expanded AEAD keys into a fresh allocation, and every one
        /// of those is a place the `zeroize` feature then has to wipe (and
        /// a place a core dump can find). One clone per request across a
        /// server's lifetime adds up to a lot of copies of the one secret
        /// worth protecting here.
        keys: Arc<Keys>,
        /// The algorithm [`Cipher::seal`] writes with. Never consulted on
        /// `open`: there the object's own header decides.
        active: CipherAlgorithm,
        /// How many nonces this key has handed out so far -- see
        /// [`AES_GCM_NONCE_BUDGET`]. `Arc` so the count is shared by every
        /// clone of this `Cipher` rather than reset by cloning it: the
        /// budget belongs to the *key*, and a per-clone counter would be
        /// trivially defeated by a caller that clones per request.
        nonces_issued: Arc<AtomicU64>,
        /// Keys [`Cipher::open`] tries after `keys`, and that nothing is ever
        /// sealed with -- see [`Cipher::with_retired_keys`].
        retired: Vec<Arc<Keys>>,
    },
    /// [`EncryptionMode::Disabled`]: no key was ever derived.
    Plaintext,
}

/// How many nonces one key may hand out before [`Cipher::seal`] refuses to
/// seal anything else with [`CipherAlgorithm::Aes256Gcm`].
///
/// AES-GCM's nonce is 96 bits and this crate picks it at random, so nonce
/// reuse is a birthday problem rather than an impossibility. Reuse under
/// GCM is not merely a confidentiality loss: two messages under the same
/// key and nonce leak the authentication subkey, which lets an attacker
/// forge tags for that key from then on. NIST SP 800-38D §8.3 caps a
/// random-IV key at 2^32 invocations, which holds the collision probability
/// at about 2^-32; that is the number used here.
///
/// [`CipherAlgorithm::XChaCha20Poly1305`] (the default) has a 192-bit
/// nonce and needs no budget at all -- a collision there stays
/// astronomically unlikely at any volume this crate could reach, so it is
/// deliberately not counted against anything.
///
/// **This counter starts at zero each time the process starts, unless a
/// caller seeds it.** By itself it bounds one process's usage of one
/// derived key, not that key's lifetime total across restarts -- this
/// crate has nowhere durable of its own to keep it. [`Cipher::nonces_issued`]/
/// [`Cipher::seed_nonces_issued`] are the escape hatch: a caller that
/// persists the count itself (alongside the key material it already
/// manages) can carry it across restarts and get the true lifetime bound
/// back. A deployment that doesn't bother is exactly today's behavior, and
/// one that seals at a rate and restart frequency where the distinction
/// matters should reach for the default algorithm instead either way.
const AES_GCM_NONCE_BUDGET: u64 = 1 << 32;

#[derive(Clone)]
pub struct Cipher(Inner);

// Manual, no derive: we don't want an accidental `{:?}` (log, panic message)
// to have the slightest chance of printing key material.
impl std::fmt::Debug for Cipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cipher({:?}, ..)", self.mode())
    }
}

impl Cipher {
    /// Derives the encryption key from a passphrase + salt, sealing with the
    /// default algorithm -- see `crate::kdf` for the derivation itself and
    /// its fixed parameters, [`CipherAlgorithm`] for what "default" means.
    ///
    /// The passphrase is used as the UTF-8 bytes given, with no Unicode
    /// normalisation: two ways of writing the same non-ASCII text derive
    /// different keys. Normalise it (NFC or NFKC) before passing it, the same
    /// way every time.
    pub fn derive(passphrase: &str, salt: &[u8; crate::kdf::SALT_LEN]) -> Result<Self> {
        Self::derive_with(passphrase, salt, CipherAlgorithm::default())
    }

    /// [`Self::derive`] with an explicit sealing algorithm. Only affects
    /// what this instance *writes*: the returned `Cipher` opens objects
    /// sealed by any supported algorithm either way.
    pub fn derive_with(
        passphrase: &str,
        salt: &[u8; crate::kdf::SALT_LEN],
        algorithm: CipherAlgorithm,
    ) -> Result<Self> {
        let key = kdf::derive(passphrase, salt)?;
        Ok(Cipher(Inner::Encrypting {
            keys: Arc::new(Keys::new(&key)),
            active: algorithm,
            nonces_issued: Arc::new(AtomicU64::new(0)),
            retired: Vec::new(),
        }))
    }

    /// A `Cipher` over raw key material that nothing derived from a
    /// passphrase — the other half of a wrap-a-data-key scheme, where the
    /// passphrase-derived key from [`Self::derive`] exists only to seal
    /// *this* key and never touches user data itself.
    ///
    /// That indirection is what makes changing a passphrase cheap: with the
    /// data key wrapped, a new passphrase re-seals 32 bytes, where deriving
    /// the data key straight from the passphrase would mean re-encrypting
    /// every object in the bucket to change it. See `s3db::bootstrap` for
    /// the storage side.
    ///
    /// No KDF runs here: `key` is used as-is, so it must be uniformly
    /// random ([`Self::random_key`]) or itself the output of a KDF. Passing
    /// a low-entropy value straight in would skip exactly the work
    /// [`Self::derive`] exists to do.
    pub fn from_key(key: &[u8; kdf::KEY_LEN], algorithm: CipherAlgorithm) -> Self {
        Cipher(Inner::Encrypting {
            keys: Arc::new(Keys::new(key)),
            active: algorithm,
            nonces_issued: Arc::new(AtomicU64::new(0)),
            retired: Vec::new(),
        })
    }

    /// This cipher, also able to open what each of `retired` sealed. It keeps
    /// sealing with its own key only, so it can take the place of the original
    /// everywhere: whatever it writes moves on to the current key, and what
    /// nobody has written since stays readable.
    ///
    /// Its own key is tried first and then the others in order, which only
    /// costs the authentication check of each miss. It accepts whatever any of
    /// those keys authenticates, so a key that leaked keeps its power to forge
    /// objects until it is left out here.
    ///
    /// # Errors
    ///
    /// If any of them has encryption disabled: there is no key to add, and
    /// accepting unencrypted objects too would let anyone who can write to the
    /// storage replace encrypted ones.
    pub fn with_retired_keys<'a>(&self, retired: impl IntoIterator<Item = &'a Cipher>) -> Result<Self> {
        let mut cipher = self.clone();
        for other in retired {
            let (
                Inner::Encrypting { retired, .. },
                Inner::Encrypting {
                    keys, retired: older, ..
                },
            ) = (&mut cipher.0, &other.0)
            else {
                bail!("a cipher with encryption disabled can't be combined with other keys");
            };
            retired.push(Arc::clone(keys));
            retired.extend(older.iter().cloned());
        }
        Ok(cipher)
    }

    /// The key material a pre-[`crate::KDF_VERSION`]-`1` bucket derived
    /// straight from its passphrase — see `crate::kdf::derive_legacy_v0`.
    /// Raw bytes rather than a built [`Cipher`] because its one caller
    /// (`s3db::bootstrap`'s migration) needs to *wrap* the key, not only
    /// seal with it.
    pub fn legacy_key_v0(passphrase: &str, salt: &[u8; kdf::SALT_LEN]) -> Result<Zeroizing<[u8; kdf::KEY_LEN]>> {
        kdf::derive_legacy_v0(passphrase, salt)
    }

    /// A fresh random key for [`Self::from_key`], wiped on drop.
    pub fn random_key() -> Result<Zeroizing<[u8; kdf::KEY_LEN]>> {
        kdf::random_key()
    }

    /// A `Cipher` that doesn't encrypt -- see [`EncryptionMode::Disabled`]
    /// for what that gives up. No passphrase, no key derivation, no Argon2id
    /// pass at startup.
    pub fn disabled() -> Self {
        Cipher(Inner::Plaintext)
    }

    /// Builds whichever `Cipher` `mode` calls for, so a caller that reads its
    /// mode from config doesn't have to branch. `passphrase`/`salt` are
    /// ignored (and no key is derived) under [`EncryptionMode::Disabled`].
    pub fn derive_for(mode: EncryptionMode, passphrase: &str, salt: &[u8; crate::kdf::SALT_LEN]) -> Result<Self> {
        match mode {
            EncryptionMode::Enabled { algorithm } => Self::derive_with(passphrase, salt, algorithm),
            EncryptionMode::Disabled => Ok(Self::disabled()),
        }
    }

    /// What this instance seals with.
    pub fn mode(&self) -> EncryptionMode {
        match &self.0 {
            Inner::Encrypting { active, .. } => EncryptionMode::Enabled { algorithm: *active },
            Inner::Plaintext => EncryptionMode::Disabled,
        }
    }

    /// A fresh random nonce field, counted against this key's
    /// [`AES_GCM_NONCE_BUDGET`].
    ///
    /// Every random nonce this crate issues comes from here -- [`Self::seal`]
    /// for the small-object format and [`crate::stream::seal_stream`] once per
    /// chunk -- so the budget covers both formats rather than only the one
    /// that happened to be written first. [`Self::reseal_version`] computes its
    /// own and counts it with [`Self::count_nonce`] all the same.
    ///
    /// The field is filled end to end even for an algorithm with a shorter
    /// nonce: the rest is authenticated all the same, and random beats
    /// zero-padding for telling two seals apart. Under [`EncryptionMode::Disabled`]
    /// there is no nonce at all, but the field stays so the header keeps its
    /// fixed offset -- `open` has to find it before it knows what sealed the
    /// object.
    pub(crate) fn issue_nonce(&self) -> Result<[u8; NONCE_LEN]> {
        self.count_nonce()?;
        let mut nonce_field = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce_field).context("system RNG unavailable")?;
        Ok(nonce_field)
    }

    /// Takes one nonce from this key's [`AES_GCM_NONCE_BUDGET`].
    fn count_nonce(&self) -> Result<()> {
        if let Inner::Encrypting {
            active: CipherAlgorithm::Aes256Gcm,
            nonces_issued,
            ..
        } = &self.0
        {
            // `fetch_add` rather than a load-then-store: several tasks can
            // seal concurrently through clones of this `Cipher`, and a
            // check that isn't atomic with the increment would let them all
            // pass the same final slot.
            let issued = nonces_issued.fetch_add(1, Ordering::Relaxed);
            if issued >= AES_GCM_NONCE_BUDGET {
                // Saturate rather than let the counter wrap back under the
                // budget after another 2^64 calls.
                nonces_issued.store(AES_GCM_NONCE_BUDGET, Ordering::Relaxed);
                bail!(
                    "refusing to seal: this key has issued its full budget of {AES_GCM_NONCE_BUDGET} \
                     AES-256-GCM nonces, past which a 96-bit random nonce is likely enough to repeat \
                     that a repeat would leak the authentication subkey. Rotate the encryption key, \
                     or switch this bucket to XChaCha20Poly1305, whose 192-bit nonce has no such bound."
                );
            }
        }
        Ok(())
    }

    /// How many nonces this key has handed out in this process so far,
    /// counted against `AES_GCM_NONCE_BUDGET` -- `0` under
    /// [`EncryptionMode::Disabled`] or any algorithm but
    /// [`CipherAlgorithm::Aes256Gcm`], since nothing else is tracked at all.
    ///
    /// The budget lives in memory only and resets to zero on every process
    /// restart (see `AES_GCM_NONCE_BUDGET`'s doc) -- this crate has
    /// nowhere durable of its own to keep it. A caller sealing under
    /// AES-256-GCM at a rate and restart frequency where that distinction
    /// matters can read this before shutting down and hand it back to
    /// [`Self::seed_nonces_issued`] right after re-deriving the same key on
    /// the next start, making the budget track this key's true lifetime
    /// total instead of resetting every restart. Doing nothing here is
    /// exactly today's behavior -- persisting this is opt-in, not a new
    /// requirement, and the default [`CipherAlgorithm::XChaCha20Poly1305`]
    /// never needs it.
    pub fn nonces_issued(&self) -> u64 {
        match &self.0 {
            Inner::Encrypting { nonces_issued, .. } => nonces_issued.load(Ordering::Relaxed),
            Inner::Plaintext => 0,
        }
    }

    /// Seeds this key's nonce-issuance counter -- the write half of
    /// [`Self::nonces_issued`]. Call it once, right after
    /// [`Self::derive`]/[`Self::derive_with`]/[`Self::from_key`], before
    /// sealing anything with the returned `Cipher`; a no-op under
    /// [`EncryptionMode::Disabled`] or any algorithm but
    /// [`CipherAlgorithm::Aes256Gcm`]. Also what lets a test reach the
    /// budget's edge without actually issuing four billion nonces.
    pub fn seed_nonces_issued(&self, count: u64) {
        if let Inner::Encrypting { nonces_issued, .. } = &self.0 {
            nonces_issued.store(count, Ordering::Relaxed);
        }
    }

    /// The sealer [`Self::seal`] writes with -- `pub(crate)` so
    /// [`crate::stream`] can stamp its own header with the same choice.
    pub(crate) fn sealer(&self) -> Sealer {
        match &self.0 {
            Inner::Encrypting { active, .. } => Sealer::Aead(Scheme::of(*active)),
            Inner::Plaintext => Sealer::Plaintext,
        }
    }

    /// Refuses an object whose sealer disagrees with this cipher's mode.
    ///
    /// Without this, [`EncryptionMode::Disabled`] would be a downgrade
    /// attack against every *enabled* deployment: anything able to write to
    /// the bucket could replace a sealed object with a plaintext one marked
    /// unencrypted, and a reader that just dispatched on the header would
    /// hand the content back as if nothing were wrong. An encrypting cipher
    /// accepts encrypted objects only; a disabled one accepts unencrypted
    /// objects only.
    pub(crate) fn accept(&self, sealer: Sealer) -> Result<()> {
        match (&self.0, sealer) {
            (Inner::Encrypting { .. }, Sealer::Plaintext) => {
                bail!("refusing an unencrypted object: this cipher has encryption enabled")
            }
            (Inner::Plaintext, Sealer::Aead(_)) => {
                bail!("refusing an encrypted object: this cipher has encryption disabled")
            }
            _ => Ok(()),
        }
    }

    /// Seals one buffer with [`Self::sealer`] -- the shared primitive under
    /// both [`Self::seal`] and [`crate::stream`]'s per-chunk framing.
    pub(crate) fn seal_chunk(&self, nonce_field: &[u8; NONCE_LEN], msg: &[u8], aad: &[u8]) -> Vec<u8> {
        match &self.0 {
            Inner::Encrypting { keys, active, .. } => {
                let aad = Scheme::of(*active).associated_data(aad, nonce_field);
                keys.aeads[active.index()].encrypt(nonce_field, msg, &aad)
            }
            Inner::Plaintext => msg.to_vec(),
        }
    }

    /// Reverses [`Self::seal_chunk`] for an object sealed by `sealer`, after
    /// checking that `sealer` is one this cipher's mode accepts at all.
    pub(crate) fn open_chunk(
        &self,
        sealer: Sealer,
        nonce_field: &[u8; NONCE_LEN],
        msg: &[u8],
        aad: &[u8],
    ) -> Result<Vec<u8>> {
        self.accept(sealer)?;
        match (&self.0, sealer) {
            (Inner::Encrypting { keys, retired, .. }, Sealer::Aead(scheme)) => {
                let aad = scheme.associated_data(aad, nonce_field);
                std::iter::once(keys)
                    .chain(retired)
                    .find_map(|keys| keys.aeads[scheme.algorithm().index()].decrypt(nonce_field, msg, &aad))
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "couldn't decrypt (wrong passphrase, or data was modified/moved from a different key)"
                        )
                    })
            }
            // `accept` above already rejected every other pairing.
            _ => Ok(msg.to_vec()),
        }
    }

    /// Encrypts `plaintext`, bound to `aad` (the object's S3 key). This
    /// stops a malicious storage provider from copying one object's
    /// ciphertext onto another and passing it off as valid: `open` with an
    /// `aad` different from the one used in `seal` fails authentication.
    ///
    /// Format: `nonce(24 bytes) || header(1 byte) || ciphertext+tag`. The
    /// header's high nibble records which [`CipherAlgorithm`] sealed the
    /// object (or that it isn't encrypted at all) and its low nibble whether
    /// the plaintext was compressed first (see [`CompressionStrategy`]); the
    /// whole byte is bound into the AEAD associated data, so neither half
    /// can be tampered with independently of the ciphertext. So is the part of
    /// the nonce field that AES-256-GCM doesn't use: no stored byte can change
    /// without [`Self::open`] failing.
    ///
    /// Up to v0.7.1 that part was left out, under another header. Those
    /// releases can't read what this writes with AES-256-GCM, and what they
    /// wrote still opens but without that check, until it is sealed again.
    ///
    /// Fallible only because of `Self::issue_nonce`'s budget (and a
    /// system RNG that won't produce bytes): the encryption itself cannot
    /// fail at any size this format allows.
    pub fn seal(&self, aad: &str, plaintext: &[u8], compression: CompressionStrategy) -> Result<Vec<u8>> {
        let (compression_code, payload) = compression::compress_for_seal(plaintext, compression);
        self.seal_payload(aad, compression_code, &payload)
    }

    /// Seals an already compressed (or not) payload, as `compression_code` says.
    fn seal_payload(&self, aad: &str, compression_code: u8, payload: &[u8]) -> Result<Vec<u8>> {
        let nonce_field = self.issue_nonce()?;
        let header = algorithm::pack_header(self.sealer().code(), compression_code);
        Ok(self.seal_as(&nonce_field, header, &header_bound_aad(aad, header), payload))
    }

    /// The layout of [`Self::seal`], its parts being settled.
    fn seal_as(&self, nonce_field: &[u8; NONCE_LEN], header: u8, bound_aad: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut ciphertext = self.seal_chunk(nonce_field, payload, bound_aad);
        let mut sealed = nonce_field.to_vec();
        sealed.push(header);
        sealed.append(&mut ciphertext);
        sealed
    }

    /// Opens what [`Self::seal`] sealed, dispatching on the algorithm its
    /// header names (and decompressing first if the header says so). Fails
    /// if the key, the `aad`, or the content aren't the originals — a single
    /// generic error on purpose, to avoid giving an attacker an "almost"
    /// signal (padding oracle).
    pub fn open(&self, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        let (compression_code, payload) = self.open_payload(aad, sealed)?;
        compression::decompress(compression_code, payload)
    }

    /// [`Self::open`] for recovering an object it refuses with "expands past
    /// the decompression limit". Up to v0.6.3, [`Self::seal`] under
    /// [`CompressionStrategy::Auto`] compressed data that no release would
    /// decompress again: over 16 MiB, or over 1 MiB and more than 1024 times
    /// its compressed size. The bytes are intact, so this reads them given the
    /// size to expect. Seal the result again to be done with it.
    ///
    /// `max_decompressed_bytes` replaces that limit, also where it is the
    /// lower of the two, and is how much memory a crafted object can make this
    /// use (the buffer may grow to about twice that). Crafting one takes the
    /// key, except under [`EncryptionMode::Disabled`], where being able to
    /// write to the storage is enough: name the size the data can really have,
    /// and don't use this for ordinary reads. Everything else is checked
    /// exactly as [`Self::open`] does.
    pub fn open_oversized(&self, aad: &str, sealed: &[u8], max_decompressed_bytes: usize) -> Result<Vec<u8>> {
        let (compression_code, payload) = self.open_payload(aad, sealed)?;
        compression::decompress_up_to(compression_code, payload, max_decompressed_bytes)
    }

    /// What a [`Self::seal`] object may start with, given only its first bytes: one answer for each key that this
    /// cipher opens with, for the bytes that follow the header. Empty if [`Self::open`] would refuse the header.
    ///
    /// **Nothing here is authenticated**: neither the key, nor the `aad`, nor whether this is a sealed object at all
    /// has been checked, so an answer may be noise, or whatever whoever wrote the bytes wanted it to be. It serves
    /// to rule out cheaply what can't be what is looked for, and everything else has to go through [`Self::open`].
    /// Never act on it otherwise, or show it. Of a compressed object these are the compressed bytes.
    #[doc(hidden)]
    #[must_use]
    pub fn unauthenticated_start(&self, sealed_start: &[u8]) -> Vec<Vec<u8>> {
        let Some((nonce_field, rest)) = sealed_start.split_first_chunk::<NONCE_LEN>() else {
            return Vec::new();
        };
        let Some((&header, body)) = rest.split_first() else {
            return Vec::new();
        };
        let (code, _) = algorithm::unpack_header(header);
        let Ok(sealer) = Sealer::from_code(code) else {
            return Vec::new();
        };
        if self.accept(sealer).is_err() {
            return Vec::new();
        }
        let (Inner::Encrypting { keys, retired, .. }, Sealer::Aead(scheme)) = (&self.0, sealer) else {
            return vec![body.to_vec()];
        };
        // Both algorithms add a stream to the plaintext, which what they make of zeros is. The tag after it goes.
        let zeros = vec![0; body.len()];
        std::iter::once(keys)
            .chain(retired)
            .map(|keys| {
                let stream = keys.aeads[scheme.algorithm().index()].encrypt(nonce_field, &zeros, &[]);
                body.iter()
                    .zip(stream)
                    .map(|(sealed, stream)| sealed ^ stream)
                    .collect()
            })
            .collect()
    }

    /// Whether this cipher holds the key that sealed `sealed` under `aad`.
    ///
    /// Not the same as [`Self::open`] succeeding: that one also decompresses,
    /// and refuses what expands past its limit. Such an object is still
    /// encrypted under this key and needs it, which is what this answers.
    pub fn authenticates(&self, aad: &str, sealed: &[u8]) -> bool {
        self.open_payload(aad, sealed).is_ok()
    }

    /// Seals a [`Self::seal`] object again under this cipher's current key,
    /// whichever of its keys opened it (see [`Self::with_retired_keys`]).
    ///
    /// The payload is never decompressed, so this also takes an object that
    /// [`Self::open`] refuses for its size, and both have the same length.
    pub fn reseal(&self, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        let (compression_code, payload) = self.open_payload(aad, sealed)?;
        self.seal_payload(aad, compression_code, &payload)
    }

    /// [`Self::reseal`] of the object that the storage calls `version` (its
    /// etag, say), leaving in the result what [`Self::is_reseal_of_version`]
    /// recognises. The layout is that of [`Self::seal`], and to anyone without
    /// the key it looks the same.
    ///
    /// The nonce isn't random but a keyed hash (HMAC-SHA256, under a key derived
    /// from this one) of `version`, `aad`, the header and the payload. Hence the
    /// same call gives the same bytes every time, and two calls that differ in
    /// anything have unrelated nonces. It counts as one in
    /// [`Self::nonces_issued`]. With [`EncryptionMode::Disabled`] there is no key
    /// and this is just [`Self::reseal`].
    pub fn reseal_version(&self, aad: &str, sealed: &[u8], version: &str) -> Result<Vec<u8>> {
        let (compression_code, payload) = self.open_payload(aad, sealed)?;
        let Inner::Encrypting { keys, .. } = &self.0 else {
            return self.seal_payload(aad, compression_code, &payload);
        };
        self.count_nonce()?;
        let header = algorithm::pack_header(self.sealer().code(), compression_code);
        let bound_aad = header_bound_aad(aad, header);
        let nonce_field = keys.reseal_nonce.nonce_field(&bound_aad, version, &payload);
        Ok(self.seal_as(&nonce_field, header, &bound_aad, &payload))
    }

    /// Whether `sealed` is what [`Self::reseal_version`] made of `version`, with
    /// any of the keys this cipher has. Always `false` with
    /// [`EncryptionMode::Disabled`], and for what [`Self::seal`] and
    /// [`Self::reseal`] wrote, also if the contents are the same.
    ///
    /// This lets whoever holds the key confirm a guess at `version`; without the
    /// key an object says nothing about it.
    ///
    /// # Errors
    ///
    /// If this cipher can't open it, since there is no telling then.
    pub fn is_reseal_of_version(&self, aad: &str, sealed: &[u8], version: &str) -> Result<bool> {
        let (_, payload) = self.open_payload(aad, sealed)?;
        let header = sealed[NONCE_LEN];
        let (Inner::Encrypting { keys, retired, .. }, Sealer::Aead(scheme)) =
            (&self.0, Sealer::from_code(algorithm::unpack_header(header).0)?)
        else {
            return Ok(false);
        };
        // The rest of the field, if any, anyone could have changed.
        let trusted = ..scheme.authenticated_nonce_len();
        let bound_aad = header_bound_aad(aad, header);
        Ok(std::iter::once(keys)
            .chain(retired)
            .any(|keys| keys.reseal_nonce.nonce_field(&bound_aad, version, &payload)[trusted] == sealed[trusted]))
    }

    /// [`Self::reseal`] for a [`Self::seal_stream`] object, one chunk at a time.
    /// The result is a new stream in the current format. Returns the plaintext
    /// length; on any error, what was written to `resealed` is incomplete and
    /// has to be discarded.
    pub async fn reseal_stream(
        &self,
        aad: &str,
        sealed: &mut (impl AsyncRead + Unpin + ?Sized),
        resealed: &mut (impl AsyncWrite + Unpin + ?Sized),
    ) -> Result<u64> {
        stream::reseal_stream(self, aad, sealed, resealed).await
    }

    /// Authenticates and decrypts a [`Self::seal`] object, leaving its payload
    /// compressed if it was. Returns the header's compression code with it.
    fn open_payload(&self, aad: &str, sealed: &[u8]) -> Result<(u8, Vec<u8>)> {
        if sealed.len() < NONCE_LEN + 1 {
            bail!("invalid ciphertext (too short)");
        }
        let (nonce_field, rest) = sealed.split_at(NONCE_LEN);
        let (header, ciphertext) = rest.split_at(1);
        let header = header[0];
        let nonce_field: &[u8; NONCE_LEN] = nonce_field.try_into().context("nonce has invalid length")?;
        let (sealer_code, compression_code) = algorithm::unpack_header(header);
        let sealer = Sealer::from_code(sealer_code)?;
        let combined_aad = header_bound_aad(aad, header);
        let payload = self.open_chunk(sealer, nonce_field, ciphertext, &combined_aad)?;
        Ok((compression_code, payload))
    }

    /// Streaming counterpart of [`Self::seal`] for objects too big to want
    /// fully buffered -- see `crate::stream` for the on-disk format and
    /// every failure mode it detects. A thin forward, the real logic lives
    /// there, not here.
    ///
    /// Chunks are bound to the stream they were sealed in, so a download that
    /// got part of one version of an object and part of another doesn't open.
    /// Up to v0.6.3 they weren't: those releases can't read what this writes,
    /// and what they wrote still opens but without that check, until it is
    /// sealed again. The same goes for v0.7.1 and older with AES-256-GCM, whose
    /// chunks leave part of their nonce field out as in [`Self::seal`].
    ///
    /// `plaintext_path` has to be a regular file that stays as long as it is
    /// while it is read. Anything else, a pipe included, is an error.
    ///
    /// The stream is written to a new `.s3db-download-*` file next to
    /// `sealed_path` and takes that name once it is whole: a call that fails or
    /// is dropped leaves `sealed_path` as it was. So `sealed_path` has to be
    /// missing or a regular file, or a link to either, in a directory that takes
    /// new files. A pipe, a device, an open descriptor by name such as
    /// `/dev/stdout` and a file that is a mount point are refused with nothing
    /// written. So is one that is `plaintext_path` itself, by that name, another
    /// one or a link, and one inside a directory where `s3db`, used by the same
    /// process, keeps data: a local bucket, a spool, a disk cache, or over
    /// the files of a log.
    pub async fn seal_stream(&self, aad: &str, plaintext_path: &Path, sealed_path: &Path) -> Result<()> {
        stream::seal_stream(self, aad, plaintext_path, sealed_path).await
    }

    /// Reverses [`Self::seal_stream`] -- see `crate::stream::open_stream`.
    /// `plaintext_path` is replaced only once every chunk has been
    /// authenticated, as `sealed_path` is by [`Self::seal_stream`], with the same
    /// limits to what it can be: unless this returns `Ok`, it is as it was. Both
    /// sync the new file before it takes the name and the directory after, and
    /// refuse a file system that can't; only if that last sync fails is the new
    /// file there with an error, which says so. A
    /// process that is killed can leave the `.s3db-download-*` file, with part of
    /// the plaintext. Both paths have to be of regular files: for a pipe there is
    /// [`Self::open_stream_to`]. A `plaintext_path` that is the file at
    /// `sealed_path`, by any name, is refused, as is one where `s3db` keeps data
    /// (see [`Self::seal_stream`]).
    pub async fn open_stream(&self, aad: &str, sealed_path: &Path, plaintext_path: &Path) -> Result<()> {
        stream::open_stream(self, aad, sealed_path, plaintext_path).await
    }

    /// [`Self::open_stream`] from any reader into any writer, holding one
    /// chunk (4 MiB) in memory and nothing on disk. Returns the plaintext
    /// length.
    ///
    /// Integrity is proven **per chunk, not for the whole object up front**:
    /// every byte written has been authenticated, in its position and against
    /// the object's total length, but a chunk further on may still turn out
    /// tampered with or missing. `plaintext` has by then received a correct
    /// beginning of the object, which the caller must discard: only `Ok` means
    /// the object was intact and complete. In particular, whoever reads the
    /// other end of a pipe can't tell a failure from the end of the data
    /// without this result. A stream of a single chunk is proven whole before
    /// its first byte is written. Where a partial result can't be taken back,
    /// use [`Self::open_stream_verified`].
    ///
    /// `sealed` has to reach end of file right after the object, since bytes
    /// past the last chunk are an error. `plaintext` is flushed, not shut down.
    ///
    /// Under [`EncryptionMode::Disabled`] there is nothing to authenticate
    /// with: only the framing, the lengths and that all chunks name the same
    /// stream are checked, which catches accidents but not a deliberate edit.
    pub async fn open_stream_to(
        &self,
        aad: &str,
        sealed: &mut (impl AsyncRead + Unpin + ?Sized),
        plaintext: &mut (impl AsyncWrite + Unpin + ?Sized),
    ) -> Result<u64> {
        stream::open_stream_to(self, aad, sealed, plaintext).await
    }

    /// [`Self::open_stream_to`] that proves the **whole** object, end
    /// included, before it writes the first byte. It reads and decrypts
    /// `sealed` twice from its current position, which is why it needs
    /// [`AsyncSeek`]: with the sealed object in a file, that file is the only
    /// copy on disk and no plaintext is stored.
    ///
    /// An object found damaged leaves `plaintext` untouched. After the first
    /// pass this can still fail partway through a write or a read, or because
    /// `sealed` was modified meanwhile; the second pass authenticates every
    /// chunk again, so even then nothing unauthenticated is written.
    pub async fn open_stream_verified(
        &self,
        aad: &str,
        sealed: &mut (impl AsyncRead + AsyncSeek + Unpin + ?Sized),
        plaintext: &mut (impl AsyncWrite + Unpin + ?Sized),
    ) -> Result<u64> {
        stream::open_stream_verified(self, aad, sealed, plaintext).await
    }

    /// How many bytes from the start of a [`Self::seal_stream`] object are
    /// always enough for [`Self::opens_stream_start`]. An object shorter than
    /// this has to be passed whole.
    pub const STREAM_START_LEN: usize = stream::STREAM_START_LEN;

    /// Whether this cipher holds the key that sealed a [`Self::seal_stream`]
    /// object, judged by its first chunk alone. `sealed` is the object or a
    /// prefix of it that includes that chunk whole. Says nothing about the
    /// chunks after it: only [`Self::open_stream`] proves a stream intact.
    pub async fn opens_stream_start(&self, aad: &str, sealed: &[u8]) -> bool {
        stream::opens_stream_start(self, aad, sealed).await
    }

    /// `true` if `prefix` (as little as an object's first 8 bytes) was
    /// sealed by [`Self::seal_stream`] rather than [`Self::seal`] -- lets a
    /// caller handling objects of unknown provenance (any object under a
    /// prefix, not just ones it wrote itself) pick the matching
    /// `open`/`open_stream` without needing out-of-band knowledge of which
    /// format a given key used. See `stream::is_stream_sealed`.
    pub fn is_stream_sealed(prefix: &[u8]) -> bool {
        stream::is_stream_sealed(prefix)
    }

    /// Which format `sealed` is in, by the bytes that name it: its first 25 are
    /// enough. Takes no key and proves nothing: anyone who can write to the
    /// storage can change those bytes, after which the object no longer opens.
    /// For finding what older releases left in a bucket, see
    /// [`SealedFormat::is_current`].
    ///
    /// `None` if no release wrote such an object. The parts of an LSM SSTable
    /// are sealed one by one, so the file as a whole is in none.
    pub fn sealed_format(sealed: &[u8]) -> Option<SealedFormat> {
        SealedFormat::of(sealed)
    }
}

#[cfg(test)]
#[path = "../tests/unit/cipher.rs"]
mod tests;

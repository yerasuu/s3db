//! The pieces [`crate::bootstrap`] and [`crate::key_rotation`] both need to
//! keep `.conf/encryption.json` honest.
//!
//! That object is the one thing in a bucket that stays unencrypted on
//! purpose: it holds the derivation salt, and the salt has to be readable
//! *before* the key that decrypts everything else can be derived. Being
//! unencrypted is fine -- a salt isn't secret. Being **unauthenticated** was
//! not: without the two mechanisms in this module, anything able to write to
//! the bucket (a compromised credential, or the storage provider itself --
//! precisely the adversary [`Cipher`]'s AAD binding and downgrade guard
//! exist to defend against) could
//!
//! 1. **tamper** with the file -- swap the salt, point `active_key_id` at a
//!    different entry, reorder `keys` -- with nothing to notice; or
//! 2. **delete** it outright, at which point bootstrap saw a bucket with no
//!    encryption config, did what it does for a brand-new bucket, and
//!    generated a fresh salt. Every object already sealed under the old key
//!    became permanently unopenable while new writes proceeded happily under
//!    a new one. No error, no warning: a one-request, unauthenticated way to
//!    render a bucket's entire contents unreadable.
//!
//! `authenticator`/`verify` close (1); `ensure_safe_to_initialize`
//! closes (2).
//!
//! ## What is still not covered
//!
//! **Rollback.** An attacker who keeps a byte-for-byte copy of an older
//! version of this file and restores it later presents a genuinely valid
//! MAC, because it genuinely was valid once. Detecting that needs a
//! monotonic counter held somewhere the attacker can't also roll back, which
//! is state this crate has nowhere to put -- the bucket is the only durable
//! thing it owns, and that is exactly what's assumed hostile here. A caller
//! that needs rollback protection has to pin something out of band: object
//! versioning with retention, or a [`crate::BucketFingerprint`], which catches a
//! rollback to before a key rotation.
//!
//! **Deleting and emptying.** Removing the config of a bucket that holds objects
//! is refused, as above, but removing everything leaves what looks like a new
//! bucket. See [`crate::bootstrap`] for this and for what can be done to other
//! objects without it showing.
//!
//! **Swapping the whole bucket.** The tag proves that a holder of the
//! passphrase wrote the config, not that it belongs to *this* bucket. Whoever
//! hosts two buckets under one passphrase can serve either as the other, config
//! included, and everything in it authenticates. The random bucket id in the
//! config can't reveal that by itself, since it is swapped along with the rest.
//! Only an application that pins the bucket's [`crate::BucketFingerprint`]
//! outside the bucket detects it, by opening with
//! [`crate::bootstrap::open_pinned_cipher`] or
//! [`crate::key_rotation::open_pinned_keyring`]. Use a different passphrase for
//! every bucket as well: then another bucket's config doesn't authenticate at
//! all, pinned or not.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::cipher::CompressionStrategy;
use crate::nesting::PROBE_PREFIX;
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;

/// AAD for the authenticator tag. Distinct from the verifier's AAD so a
/// value from one can never be replayed as the other.
const MAC_AAD_PREFIX: &str = ".conf/encryption.json#mac\0";

/// The format new configs are written in, shared by both shapes. Raise it
/// whenever a field is added: the tag covers the fields this build knows, so
/// one it doesn't know reads as a wrong passphrase unless the number says
/// otherwise first. Configs from v0.6.3 and older carry none, which is `0`.
pub(crate) const CONFIG_FORMAT: u32 = 1;

/// Whether a caller will accept creating a brand-new encryption config in a
/// bucket that already holds objects.
///
/// The default is [`Self::RequireEmptyBucket`], and it is the default
/// because the dangerous case and the innocent case are indistinguishable
/// from inside this crate: "the config is missing and there are objects
/// here" is what a first run against a pre-existing bucket looks like, and
/// it is *also* exactly what an attacker deleting the config looks like.
/// Only the operator knows which. Refusing by default puts that decision
/// where the knowledge is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum BootstrapPolicy {
    /// Refuse to write a new encryption config unless the bucket is empty.
    #[default]
    RequireEmptyBucket,
    /// Write a new encryption config even though the bucket already holds
    /// objects -- for deliberately adopting a bucket that was already in use
    /// for something else. Anything already sealed under a *different* key
    /// stays unreadable; this only says the caller knows that.
    AllowNonEmptyBucket,
}

/// What [`ensure_safe_to_initialize`] found, when it doesn't refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Initialization {
    Safe,
    /// Another instance stored a config after the caller found none: read that
    /// one instead of creating another.
    AlreadyDone,
}

/// Refuses to initialize encryption over a bucket that already has objects
/// in it, unless `policy` says otherwise.
///
/// Only ever reached when `.conf/encryption.json` is absent, which for a
/// healthy deployment happens exactly once, against an empty bucket. A bucket
/// that isn't empty may be a large one that lost its config, so this stops at
/// the first page with an object in it: one is enough to refuse, and the rest of
/// the page only makes the error more useful.
///
/// Probe objects don't count. An instance starting at the same time writes one
/// before it stores the config, and one left behind (a process that died, or
/// credentials that can't delete) would block initialization for ever.
pub(crate) async fn ensure_safe_to_initialize(
    backend: &dyn Backend,
    policy: BootstrapPolicy,
    config_key: &str,
) -> Result<Initialization> {
    if policy == BootstrapPolicy::AllowNonEmptyBucket {
        return Ok(Initialization::Safe);
    }
    let mut after: Option<String> = None;
    let mut limit = 3;
    let existing = loop {
        let mut page = backend
            .list_page("", after.as_deref(), limit)
            .await
            .context("listing the bucket to check whether it is safe to initialize encryption")?;
        page.entries.retain(|(key, _)| !is_probe(key));
        if !page.entries.is_empty() {
            break page.entries;
        }
        let Some(next) = page.next_after else {
            return Ok(Initialization::Safe);
        };
        after = Some(next);
        // Nothing bounds how many were left behind.
        limit = 1000;
    };
    // The listing is later than the caller's read, so these objects can be the
    // config, and the first writes, of an instance that started at the same
    // time. Read again rather than looked for in the page, which is too short to
    // be sure to include it.
    let (_, etag) = backend
        .get(config_key)
        .await
        .with_context(|| format!("checking whether another instance has just created {config_key}"))?;
    if etag.is_some() {
        return Ok(Initialization::AlreadyDone);
    }
    let sample: Vec<&str> = existing.iter().map(|(key, _)| key.as_str()).collect();
    crate::error::fail!(
        Config,
        "refusing to initialize bucket encryption: {config_key} does not exist, but the bucket \
         already holds objects (e.g. {sample:?}). Either this config was deleted -- in which \
         case generating a new salt here would leave everything already sealed permanently \
         unreadable, and the old config must be restored instead -- or this bucket was genuinely \
         in use for something else first, in which case pass \
         BootstrapPolicy::AllowNonEmptyBucket to say so explicitly."
    )
}

/// Whether `key` is an object this crate writes only to find out how a store
/// behaves, and which holds nothing of anybody's.
pub(crate) fn is_probe(key: &str) -> bool {
    key.strip_prefix(PROBE_PREFIX).is_some_and(|rest| rest.starts_with('/'))
}

/// Refuses to wrap a key under an empty passphrase: the salt sits next to the
/// wrapped key in the clear, so anyone who can read the bucket could unwrap it.
/// Only for wrapping keys being created -- opening has to keep accepting `""`, or
/// buckets created before this check would be locked out.
pub(crate) fn ensure_passphrase_not_empty(passphrase: &str) -> Result<()> {
    if passphrase.is_empty() {
        crate::error::fail!(
            Config,
            "refusing to protect an encryption key with an empty passphrase: anyone able to read the \
             bucket could derive it (set `passphrase` in the config)"
        );
    }
    Ok(())
}

/// Refuses a config written by a later version. Goes before the tag check,
/// which can only fail on one and would blame the passphrase.
pub(crate) fn ensure_known_format(format: u32, config_key: &str) -> Result<()> {
    if format > CONFIG_FORMAT {
        crate::error::fail!(
            Config,
            "{config_key} is in format {format}, written by a newer version of s3db: this one knows up to \
             {CONFIG_FORMAT}. Upgrade to open this bucket; nothing was changed."
        );
    }
    Ok(())
}

/// Keeps `format` out of a config that has none, because the tag covers the
/// serialized record: writing a zero would stop every existing tag verifying.
pub(crate) fn is_unversioned(format: &u32) -> bool {
    *format == 0
}

/// Random rather than a name the caller picks, so that no two buckets share one
/// by mistake.
pub(crate) fn new_bucket_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).context("couldn't generate a bucket id (system RNG)")?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// A tag over `canonical` that only a holder of `cipher`'s key can produce.
///
/// Built out of [`Cipher::seal`] rather than a separate MAC primitive:
/// sealing an *empty* plaintext with `canonical` as the associated data
/// yields nothing but a nonce, a header, and an authentication tag over
/// those bytes -- which is precisely a MAC, using the AEAD this crate
/// already depends on instead of adding a second construction (and a second
/// dependency) to audit.
pub(crate) fn authenticator(cipher: &Cipher, canonical: &[u8]) -> Result<String> {
    let aad = mac_aad(canonical);
    Ok(BASE64.encode(cipher.seal(&aad, b"", CompressionStrategy::None)?))
}

/// Checks a tag [`authenticator`] produced over the same `canonical` bytes.
pub(crate) fn verify(cipher: &Cipher, canonical: &[u8], mac: &str, config_key: &str) -> Result<()> {
    if mac.is_empty() {
        crate::error::fail!(
            Corrupt,
            "{config_key} carries no authentication tag. Either it predates authentication of this \
             file (in which case it needs migrating) or it was replaced by something that couldn't \
             produce one -- refusing to trust it either way."
        );
    }
    let sealed = BASE64.decode(mac).map_err(crate::redact::base64).map_err(|e| {
        crate::error::ErrorKind::Corrupt.context(e, format!("{config_key}: authentication tag isn't base64"))
    })?;
    let aad = mac_aad(canonical);
    // Deliberately leads with the passphrase rather than with tampering.
    // This check cannot distinguish the two -- both come down to "the key
    // that would verify this tag isn't the key we derived" -- and of the
    // two, a mistyped passphrase is overwhelmingly the one an operator is
    // actually looking at. Leading with "your file was tampered with" would
    // send almost every real occurrence down the wrong path.
    let opened = cipher.open(&aad, &sealed).with_context(|| {
        format!(
            "{config_key} doesn't match the passphrase supplied for it. Either the configured \
             passphrase isn't the one this bucket was initialized with (check `passphrase` in the \
             config), or this file was modified by something that doesn't hold the passphrase -- \
             unencrypted is not the same as unauthenticated, and this check can't tell the two cases \
             apart."
        )
    });
    // `Config` for the same reason the text leads with the passphrase.
    let opened = opened.map_err(|e| crate::error::ErrorKind::Config.tag(e))?;
    if !opened.is_empty() {
        crate::error::fail!(Corrupt, "{config_key}: authentication tag has unexpected content");
    }
    Ok(())
}

/// The associated data a tag covers: a fixed prefix plus the canonical bytes
/// themselves. `canonical` is JSON, so it's valid UTF-8 by construction --
/// but it's rebuilt through `String::from_utf8_lossy` rather than assumed,
/// since a malformed tag is a much better outcome than a panic on a file an
/// attacker controls.
fn mac_aad(canonical: &[u8]) -> String {
    format!("{MAC_AAD_PREFIX}{}", String::from_utf8_lossy(canonical))
}

#[cfg(test)]
#[path = "../tests/unit/encryption_conf.rs"]
mod tests;

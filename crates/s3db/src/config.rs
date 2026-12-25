use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

/// A credential field.
///
/// [`Zeroizing`] so the secret is wiped from memory when the config (or a
/// backend that cloned it out) is dropped, rather than lingering in freed
/// heap for anything that later reads it -- a core dump, a swapped page, an
/// allocator reusing the block. It is not a substitute for the `Debug` impls
/// below, which stay hand-written and redacted: zeroizing controls *when*
/// the bytes stop existing, not who can print them while they do.
///
/// **These structs still derive `Serialize`, and serializing one writes
/// every secret in the clear.** That is inherent to a config type that has
/// to round-trip through a file, and deliberately not papered over with
/// `skip_serializing` (which would silently produce a config that can't
/// authenticate). Treat a serialized `BackendConfig` as secret material and
/// give it file permissions to match.
pub type Secret = Zeroizing<String>;

/// Which storage driver a bucket entry uses, and that driver's own
/// connection parameters — tagged on `driver` so every entry shares the
/// same top-level shape no matter which backend it points at.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "driver", rename_all = "snake_case")]
#[non_exhaustive]
pub enum BackendConfig {
    S3(S3Params),
    R2(R2Params),
    Local(LocalParams),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct S3Params {
    /// The literal S3 bucket name — deliberately a separate field from
    /// whatever local name a caller's config uses to refer to this entry.
    pub bucket: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: Secret,
    #[serde(default)]
    pub path_style: bool,
    /// A plain `http://` `endpoint_url` is refused by default -- credentials
    /// and every object's body would ride cleartext on the wire. Set this to
    /// opt in explicitly (a local MinIO/dev endpoint with no TLS in front of
    /// it, say); real S3/R2 and any `https://` endpoint are unaffected
    /// either way.
    #[serde(default)]
    pub allow_insecure_http: bool,
    /// Lets entries and blobs be deleted on an endpoint that ignores `If-Match` on
    /// `DELETE`, as MinIO does and R2 may. Off by default: every such delete is an
    /// error there. Where the endpoint honours the condition this changes nothing.
    ///
    /// With it, the object is looked at again and, if it is still the version to be
    /// deleted, deleted with a plain request. **A write that lands between those two
    /// requests is lost**, although it was reported as successful: the new value is
    /// deleted with the old one, and unlike the old one it isn't archived, so
    /// [`crate::Collection::restore`] can't bring it back. Nothing reports it. Set
    /// this only if nobody writes to a name while it is being deleted or expires, or
    /// if losing that write is acceptable.
    ///
    /// It covers [`crate::Collection::delete`], `delete_without_archive` and
    /// `retry_pending_purge`, [`crate::Blob::delete`], [`crate::ttl::expire_due`], and
    /// [`crate::gc::sweep`] when it finishes a delete, also one that failed before this
    /// was set. It doesn't cover the rebalance of a [`crate::ShardedIndex`] nor direct
    /// calls to [`crate::Backend::delete_cas`], which stay errors.
    #[serde(default)]
    pub allow_unconditional_delete: bool,
}

impl S3Params {
    /// AWS itself: no endpoint, no region override, virtual-hosted addressing and
    /// TLS required. Set the public fields for anything else.
    pub fn new(bucket: impl Into<String>, access_key_id: impl Into<String>, secret_access_key: Secret) -> Self {
        S3Params {
            bucket: bucket.into(),
            region: None,
            endpoint_url: None,
            access_key_id: access_key_id.into(),
            secret_access_key,
            path_style: false,
            allow_insecure_http: false,
            allow_unconditional_delete: false,
        }
    }

    /// Sets [`Self::allow_unconditional_delete`], which can lose a write: read there
    /// what it costs.
    #[must_use]
    pub fn with_allow_unconditional_delete(mut self, allow_unconditional_delete: bool) -> Self {
        self.allow_unconditional_delete = allow_unconditional_delete;
        self
    }
}

impl std::fmt::Debug for S3Params {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Params")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("endpoint_url", &self.endpoint_url)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"REDACTED")
            .field("path_style", &self.path_style)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("allow_unconditional_delete", &self.allow_unconditional_delete)
            .finish()
    }
}

/// Cloudflare R2 — same S3 API as [`S3Params`] underneath (see
/// [`crate::s3::S3Backend::new_r2`]), but a narrower field set: no
/// `endpoint_url`/`region`/`path_style` to fill in by hand, R2's account id
/// determines all three.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct R2Params {
    /// The literal R2 bucket name — same reasoning as [`S3Params::bucket`].
    pub bucket: String,
    /// Cloudflare account id: `<account_id>.r2.cloudflarestorage.com` is
    /// this bucket's S3-compatible endpoint.
    pub account_id: String,
    pub access_key_id: String,
    pub secret_access_key: Secret,
    /// As [`S3Params::allow_unconditional_delete`], at the same cost: **a write that
    /// lands while its name is being deleted can be lost.** Cloudflare doesn't list
    /// conditional deletes as supported, so expect to need this on R2.
    #[serde(default)]
    pub allow_unconditional_delete: bool,
}

impl R2Params {
    pub fn new(
        bucket: impl Into<String>,
        account_id: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: Secret,
    ) -> Self {
        R2Params {
            bucket: bucket.into(),
            account_id: account_id.into(),
            access_key_id: access_key_id.into(),
            secret_access_key,
            allow_unconditional_delete: false,
        }
    }

    /// Sets [`Self::allow_unconditional_delete`], which can lose a write: read there
    /// what it costs.
    #[must_use]
    pub fn with_allow_unconditional_delete(mut self, allow_unconditional_delete: bool) -> Self {
        self.allow_unconditional_delete = allow_unconditional_delete;
        self
    }
}

impl std::fmt::Debug for R2Params {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("R2Params")
            .field("bucket", &self.bucket)
            .field("account_id", &self.account_id)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"REDACTED")
            .field("allow_unconditional_delete", &self.allow_unconditional_delete)
            .finish()
    }
}

/// Plain local filesystem directory — no external storage provider at all,
/// see `crate::local`'s module doc for the CAS/single-machine tradeoffs
/// that come with it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct LocalParams {
    /// Filesystem directory this driver reads/writes under — same `bucket`
    /// field name every other driver uses for its own physical storage
    /// target, so every config entry shares one shape regardless of driver,
    /// even though a directory isn't literally a "bucket".
    pub bucket: String,
    /// Which on-disk representation this directory uses. Defaults to
    /// [`LocalEngine::Files`] — the format every existing deployment already
    /// has on disk — so upgrading this crate never silently reinterprets a
    /// directory nobody asked to migrate. See `crate::local`'s module doc
    /// for what `Redb` gives up the file format for.
    #[serde(default)]
    pub engine: LocalEngine,
}

impl LocalParams {
    /// Takes the engine, unlike a config file that may leave it out: the default
    /// there is the deprecated one, kept only for directories that predate the
    /// field.
    pub fn new(bucket: impl Into<String>, engine: LocalEngine) -> Self {
        LocalParams {
            bucket: bucket.into(),
            engine,
        }
    }
}

/// [`LocalParams::engine`]'s two on-disk representations for the `local`
/// driver. Not additive/mergeable: a directory is entirely one or the other,
/// never a mix, so changing this on a directory that already has data needs
/// an explicit migration (`s3db-local-migrate`), not just flipping the
/// field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[allow(deprecated)] // the `#[default]` variant below is itself deprecated
#[non_exhaustive]
pub enum LocalEngine {
    /// One real file per key plus its CAS sidecars (`<key>.s3dbrev`,
    /// `<key>.s3dblock`) — see [`crate::FilesBackend`]. The long-standing
    /// default; every directory that predates this field is one of these.
    /// Still the default for that reason (a config that omits `engine` must
    /// keep meaning "this existing Files-format directory," never silently
    /// reinterpret it as `Redb`), but deprecated: migrate an existing
    /// directory with `s3db-local-migrate` and point new deployments at
    /// [`LocalEngine::Redb`] instead.
    #[default]
    #[deprecated(
        note = "one real file plus two CAS sidecars per key -- migrate with `s3db-local-migrate` to `LocalEngine::Redb` (a single file, real ACID CAS)"
    )]
    Files,
    /// A single `redb` database file — see [`crate::RedbBackend`].
    /// Real ACID transactions, native range scans, no CAS emulation.
    /// Several processes can have it open and write to it.
    ///
    /// It refuses a directory with data of the [`Self::Files`] engine, told by its version
    /// counters, its lock files or `.conf/encryption.json`. Any other file is taken for an
    /// unrelated one: the database is created next to it, and a bucket copied without all
    /// three opens as an empty one.
    Redb,
}

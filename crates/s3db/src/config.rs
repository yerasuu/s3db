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

/// `max_get_bytes` of any driver when a config leaves it out.
pub(crate) const DEFAULT_MAX_GET_BYTES: u64 = 256 * 1024 * 1024;
/// The least that `max_get_bytes` can be: with room to spare for the largest objects that this
/// crate reads whole without saying how long they are, the records of [`crate::db`] among them.
pub(crate) const MIN_MAX_GET_BYTES: u64 = 32 * 1024 * 1024;

/// `max_list_bytes` when a config leaves it out: some 8 million keys of 100 bytes.
pub(crate) const DEFAULT_MAX_LIST_BYTES: u64 = 1024 * 1024 * 1024;
/// The least that `max_list_bytes` can be, some 250000 keys: this crate lists directories of its own whole.
pub(crate) const MIN_MAX_LIST_BYTES: u64 = 32 * 1024 * 1024;

fn default_max_list_bytes() -> u64 {
    DEFAULT_MAX_LIST_BYTES
}

pub(crate) fn ensure_max_list_bytes(max_list_bytes: u64) -> anyhow::Result<()> {
    crate::error::check!(
        Config,
        max_list_bytes >= MIN_MAX_LIST_BYTES,
        "max_list_bytes is {max_list_bytes}, and it takes {MIN_MAX_LIST_BYTES} at least to list what s3db stores"
    );
    Ok(())
}

fn default_max_get_bytes() -> u64 {
    DEFAULT_MAX_GET_BYTES
}

pub(crate) fn ensure_max_get_bytes(max_get_bytes: u64) -> anyhow::Result<()> {
    crate::error::check!(
        Config,
        max_get_bytes >= MIN_MAX_GET_BYTES,
        "max_get_bytes is {max_get_bytes}, and it takes {MIN_MAX_GET_BYTES} at least to read what s3db stores"
    );
    Ok(())
}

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
    /// The largest object that [`crate::Backend::get`] takes into memory, 256 MiB if not
    /// set and 32 MiB at least. A larger one is an error, [`crate::ErrorKind::Refused`],
    /// also when the server gives a wrong length or none, so that neither a server nor
    /// whoever can write to the bucket is able to use up the memory of this process.
    ///
    /// It is for each read, and several can be under way. Ranges and streams aren't
    /// limited, nor are the SSTables that [`crate::Table::compact`] reads. Raise it to
    /// read larger objects of your own whole.
    #[serde(default = "default_max_get_bytes")]
    pub max_get_bytes: u64,
    /// How much memory the keys that one [`crate::Backend::list_prefix`] returns may take, 1 GiB
    /// if not set and 32 MiB at least. Each takes its length and 32 bytes, so by default there
    /// is room for some 8 million of 100 bytes. A longer listing is an error,
    /// [`crate::ErrorKind::Refused`], and never a part of it, so that a server that lists new
    /// keys for ever isn't able to use up the memory of this process.
    ///
    /// Raise it for a bucket with more objects than that. [`crate::Backend::list_page`] isn't
    /// limited, as it holds one page, but what this crate gathers from several is, such as the
    /// members that [`crate::MultiIndex::members`] returns, and also the values that
    /// [`crate::Collection::list_all`] and [`crate::MultiIndex::members_with`] load.
    #[serde(default = "default_max_list_bytes")]
    pub max_list_bytes: u64,
    /// Time servers (SNTP, over UDP), each as `host` or `host:port`, 123 if not said. Without any none is ever asked, and
    /// there is no default.
    ///
    /// They tell which clock is wrong when that of this machine and that of the store differ, see [`crate::clock_skew`]. For
    /// a server of your own, as MinIO, have one here, or two if it runs on the same machine as the application, which then
    /// has the same clock. They are asked once an hour, when the time is needed. **Give all the machines that use the
    /// bucket the same ones.**
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub time_servers: Vec<String>,
    /// **Experimental, and not for the only copy of anything.** For a server that takes all the conditional writes made at
    /// the same time, as MEGA S4 does, to which nothing is written otherwise. It is never turned on by itself.
    ///
    /// The bucket is then written in a layout of its own, which nothing else reads, not even this crate without this field.
    /// So it has to be empty to begin with, **every process that uses it needs the same value**, and to begin or to stop
    /// using it is to copy the data to another bucket. That layout may change in any release. All of them have to have the
    /// same [`Self::endpoint_url`] too.
    ///
    /// **A confirmed write is lost without a sign if a listing of the server ever lacks what was stored before it.** That
    /// is tried out before the first write, and the server is turned down if it happens then, but no more than that can
    /// be found out. A server with conditional writes, as AWS S3, R2 or MinIO, needs none of this.
    ///
    /// Each operation takes several requests, a batch delete as many for each key, and reading or listing may have to
    /// write. The queue of [`crate::SpooledBackend::enqueue`] and [`crate::key_rotation::forget_key`] can't be used with it
    /// yet: they fail with [`crate::ErrorKind::Refused`]. A call that is dropped, or whose process dies, can leave what it
    /// replaced or deleted in the bucket, and a [`crate::Backend::put_stream`] its file. **Run [`crate::arbitration::sweep`]
    /// now and then**, once a day for example: nothing else removes that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experimental_arbitration: Option<Arbitration>,
}

/// [`S3Params::experimental_arbitration`]: how writers of the same key are kept from losing each other's writes where the
/// server doesn't.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Arbitration {
    /// Every writer leaves a claim of its own and lists the key, which tells who goes first. In a config, `"ballots"`.
    Ballots,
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
            max_get_bytes: DEFAULT_MAX_GET_BYTES,
            max_list_bytes: DEFAULT_MAX_LIST_BYTES,
            time_servers: Vec::new(),
            experimental_arbitration: None,
        }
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
            .field("max_get_bytes", &self.max_get_bytes)
            .field("max_list_bytes", &self.max_list_bytes)
            .field("time_servers", &self.time_servers)
            .field("experimental_arbitration", &self.experimental_arbitration)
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
    /// See [`S3Params::max_get_bytes`].
    #[serde(default = "default_max_get_bytes")]
    pub max_get_bytes: u64,
    /// See [`S3Params::max_list_bytes`].
    #[serde(default = "default_max_list_bytes")]
    pub max_list_bytes: u64,
    /// See [`S3Params::time_servers`]. R2's own clock is believed without any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub time_servers: Vec<String>,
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
            max_get_bytes: DEFAULT_MAX_GET_BYTES,
            max_list_bytes: DEFAULT_MAX_LIST_BYTES,
            time_servers: Vec::new(),
        }
    }
}

impl std::fmt::Debug for R2Params {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("R2Params")
            .field("bucket", &self.bucket)
            .field("account_id", &self.account_id)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"REDACTED")
            .field("max_get_bytes", &self.max_get_bytes)
            .field("max_list_bytes", &self.max_list_bytes)
            .field("time_servers", &self.time_servers)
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
    /// How much memory, in bytes, the [`LocalEngine::Redb`] engine keeps pages of its database in:
    /// 64 MiB if not set. It is of each open backend, so several of them add up. Pages that don't
    /// fit are read again from the file, which the system caches as well, so more of it helps
    /// little. A write goes beyond it by its own size. The [`LocalEngine::Files`] engine has no
    /// such memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redb_cache_bytes: Option<usize>,
    /// The largest object that is taken into memory, as [`S3Params::max_get_bytes`]: 256 MiB if
    /// not set and 32 MiB at least. [`crate::build_backend`] refuses less, and an engine that is
    /// made without it takes 32 MiB then.
    ///
    /// With the [`LocalEngine::Redb`] engine it is also for
    /// [`put_stream`](crate::Backend::put_stream), [`get_stream`](crate::Backend::get_stream) and
    /// [`get_stream_to`](crate::Backend::get_stream_to), which hold the object in memory there,
    /// and for all that one [`range`](crate::RangeBackend::range) returns together.
    #[serde(default = "default_max_get_bytes")]
    pub max_get_bytes: u64,
    /// See [`S3Params::max_list_bytes`]: 1 GiB if not set and 32 MiB at least.
    /// [`crate::build_backend`] refuses less, and an engine that is made without it takes 32 MiB
    /// then.
    #[serde(default = "default_max_list_bytes")]
    pub max_list_bytes: u64,
}

impl LocalParams {
    /// Takes the engine, unlike a config file that may leave it out: the default
    /// there is the deprecated one, kept only for directories that predate the
    /// field.
    pub fn new(bucket: impl Into<String>, engine: LocalEngine) -> Self {
        LocalParams {
            bucket: bucket.into(),
            engine,
            redb_cache_bytes: None,
            max_get_bytes: DEFAULT_MAX_GET_BYTES,
            max_list_bytes: DEFAULT_MAX_LIST_BYTES,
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
    ///
    /// Takes no writes on a file system that refuses to sync directories, as
    /// [`LocalEngine::Redb`].
    #[default]
    #[deprecated(
        note = "one real file plus two CAS sidecars per key -- migrate with `s3db-local-migrate` to `LocalEngine::Redb` (a single file, real ACID CAS)"
    )]
    Files,
    /// A single `redb` database file — see [`crate::RedbBackend`].
    /// Real ACID transactions, native range scans, no CAS emulation.
    /// Several processes can have it open and write to it.
    ///
    /// Needs a file system that syncs directories. On one that refuses to, such as an SMB
    /// share, every write fails with [`crate::ErrorKind::Config`], as a power loss could take
    /// the database away. One that is there can be read, with a warning in the log.
    ///
    /// It refuses a directory with data of the [`Self::Files`] engine, told by its version
    /// counters, its lock files or `.conf/encryption.json`. Any other file is taken for an
    /// unrelated one: the database is created next to it, and a bucket copied without all
    /// three opens as an empty one.
    Redb,
}

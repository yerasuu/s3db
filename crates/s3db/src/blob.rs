//! Values too big for one object, split across several.
//!
//! [`crate::payload::put_json`] caps a single object at
//! [`MAX_OBJECT_BYTES`] on purpose: this crate's profile is small, uniform,
//! typed entities, and `Cipher::seal` buffers whatever it's handed. A caller
//! with something genuinely bigger — a scraped HTML page, a rendered
//! document, an attachment — had exactly two options, and neither was one:
//! raise a limit that exists for good reasons, or drop to
//! `Backend::put_stream` (the `streaming` feature), which is raw bytes at a
//! raw key with no encryption, no CAS, no history, and no tombstone.
//!
//! [`Blob`] is the middle: a value that spans several objects but is still
//! addressed, encrypted, and compare-and-swapped as *one* thing. It needs no
//! feature flag and no driver support beyond [`Backend`]'s required surface,
//! so it works identically on S3, R2, and a local directory.
//!
//! ```text
//! <prefix>/<name>.json                      manifest (sealed, CAS'd, the blob's identity)
//! <prefix>/.parts/<name>/<generation>/0000  sealed part
//! <prefix>/.parts/<name>/<generation>/0001  ...
//! <prefix>/.parts/<name>/<generation>/mark  how far its write is, gone once it ends
//! ```
//!
//! **Why parts are never overwritten.** Each write puts its parts under a
//! fresh random `generation` and only then CAS-writes the manifest that
//! names it. Overwriting parts in place would let a reader that fetched the
//! manifest a moment earlier assemble part 0 of the new value with part 1 of
//! the old one — a torn read that no amount of CAS on the manifest prevents,
//! because the tearing happens below it. With generations the old parts stay
//! whole and readable until they're swept, so the worst case degrades from
//! "silently wrong bytes" to "a read that fails because the generation it
//! was promised is gone", which is [`Backend::delete`]'s familiar
//! best-effort tolerance rather than a correctness hole.
//!
//! **Order of operations.** Parts first, manifest last: a crash mid-write
//! leaves orphan parts that nothing references and no reader can see, which
//! is the failure mode worth having. The reverse order would publish a
//! manifest pointing at parts that don't exist yet.
//!
//! **A sweep and a write that is still running.** By age alone they can't be told apart
//! from outside: the upload may be slow, or the two clocks disagree. So age only says
//! which generations a sweep tries for, and the generation's mark, written with
//! compare-and-swap, says who gets it. The writer moves it from "uploading" to
//! "publishing" right before it writes the manifest, and a sweep moves it to "swept"
//! before it deletes anything. Only one of them can, and a writer that lost uploads
//! again, so the manifest of a stored blob is never replaced by one without parts.
//!
//! Once a write is publishing, a sweep needs to know that its manifest can't land any
//! more:
//!
//! - One that replaces a blob names the etag it replaces. It is dead once the manifest
//!   has another one, and it is left alone until then.
//! - One that creates a blob has no such etag, as the name may be free again later. The
//!   sweep takes the mark and reads the manifest after that, and the writer publishes and
//!   reads the mark after that, so at least one of them sees the other. If it is the
//!   writer, it stores the value again. It puts no earlier value at risk.
//!
//! **In memory, not streamed.** [`Blob::get`] assembles the whole value in
//! memory and [`Blob::put`] takes it that way, bounded by
//! [`Blob::max_total_bytes`]. A value too big to hold at all is what
//! `put_stream`/`get_stream` are for; this is for the wide middle ground
//! between one object and a file.

use crate::backend::{Backend, Cas, delete_marking, is_clash, is_refused};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::collection::{MAX_UPDATE_ATTEMPTS, UPDATE_BASE_BACKOFF};
use crate::error::{ErrorKind, UnreadableObject, is_corrupt};
use crate::naming::{ensure_creatable, validate_path, validate_segment};
use crate::nesting::{ENTRY_SUFFIX, may_create, may_nest};
use crate::payload::{
    MAX_OBJECT_BYTES, SweepReport, delete_best_effort, get_cached_record, get_record_or_default, list_all_keys,
    open_record, put_json, sweep_matching,
};
use crate::queued_at::{Look, before_removing_key, is_queued};
use crate::record_format::{RecordFormat, open_readable};
use crate::record_keys::stored_as;
use crate::store_clock::not_ahead;
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;

/// Default ceiling on one blob's assembled size. A guard against an
/// application bug (a runaway generated document, an unbounded scrape), not
/// a statement about what object storage can hold: raise it deliberately
/// with [`Blob::with_max_total_bytes`] for a caller that really does handle
/// values this large, and reach for `put_stream` rather than raising it past
/// what the process can hold at once.
pub const DEFAULT_MAX_BLOB_BYTES: usize = 64 * 1024 * 1024;

/// Bytes of plaintext per part. Deliberately equal to
/// [`MAX_OBJECT_BYTES`]: parts are what the rest of this crate calls
/// objects, and sizing them the same keeps one memory profile across the
/// whole crate instead of two.
pub const DEFAULT_PART_BYTES: usize = MAX_OBJECT_BYTES;

/// How many parts one [`Blob::get`] fetches at a time. Same reasoning as
/// [`crate::MemoryBudget`], expressed as a count because a part's size is
/// already fixed by the manifest.
const PART_FETCH_CONCURRENCY: usize = 8;

/// The youngest a generation of parts can be for the orphan sweeps to remove it.
/// A write still uploading is indistinguishable from an abandoned one, and
/// removing its parts would leave a blob that can't be read.
pub const MIN_ORPHAN_PART_AGE: Duration = Duration::from_secs(60);

/// How many times one [`Blob::put`] uploads a value that orphan sweeps keep taking.
const MAX_UPLOADS: u32 = 3;

/// Next to the parts of a generation. As long as the name of a part, so that a blob
/// whose parts fit in the store has room for it too.
const MARK_NAME: &str = "mark";

/// How far the write of one generation is. See the module doc.
#[derive(Debug, Default, Serialize, Deserialize)]
struct WriteMark {
    #[serde(default)]
    format: RecordFormat,
    stage: Stage,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Stage {
    #[default]
    Uploading,
    /// Its manifest may be on its way, in place of the one with this etag.
    Publishing { replaces: Option<String> },
    /// A sweep has taken its parts.
    Swept,
}

impl WriteMark {
    fn new(stage: Stage) -> Self {
        WriteMark {
            format: RecordFormat::CURRENT,
            stage,
        }
    }
}

/// What a sweep may do with a generation, once the mark of its write has been seen to.
enum Taken {
    /// Another sweep, or its writer, moved the mark first.
    No,
    /// Nothing can publish it, unless it already is.
    Yes,
    /// Nor can anything publish this one, unless the manifest still has this etag.
    UnlessStored(String),
}

/// What [`Blob::compare`] finds.
pub(crate) enum Held {
    Nothing,
    Same,
    /// The blob with this etag, which has other contents. Or `damage`, why they can't be read.
    Other {
        etag: String,
        damage: Option<anyhow::Error>,
    },
}

/// What became of one upload.
enum Upload {
    Done(Cas),
    /// A sweep took its parts. `published` is the etag of the manifest that names them,
    /// if it got to be stored.
    Swept {
        published: Option<String>,
    },
}

/// A blob's identity: what its parts are and where they live. Sealed and
/// CAS-written like any other entry, so a truncated or re-pointed blob is
/// not something a storage provider can forge, and `parts`/`total_len` are
/// an authenticated statement about what a complete read must find.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct BlobManifest {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    /// Assembled plaintext length. [`Blob::get`] checks what it read
    /// against this rather than trusting that every part showed up.
    pub total_len: u64,
    /// Plaintext bytes per part; the last part may be shorter.
    pub part_bytes: u32,
    pub parts: u32,
    /// Which generation of parts this manifest names — see the module doc
    /// for why a write never reuses one.
    pub generation: String,
    pub written_at_ms: u64,
}

/// A set of blobs sharing one key prefix — [`crate::Collection`]'s shape for
/// values that don't fit in a single object.
#[derive(Debug, Clone)]
pub struct Blob {
    prefix: Cow<'static, str>,
    part_bytes: usize,
    max_total_bytes: usize,
}

impl Blob {
    pub const fn new(prefix: &'static str) -> Self {
        Blob {
            prefix: Cow::Borrowed(prefix),
            part_bytes: DEFAULT_PART_BYTES,
            max_total_bytes: DEFAULT_MAX_BLOB_BYTES,
        }
    }

    pub fn new_owned(prefix: String) -> Self {
        Blob {
            prefix: Cow::Owned(prefix),
            part_bytes: DEFAULT_PART_BYTES,
            max_total_bytes: DEFAULT_MAX_BLOB_BYTES,
        }
    }

    /// Overrides [`DEFAULT_PART_BYTES`]. Capped at [`MAX_OBJECT_BYTES`] when
    /// read back (see `Self::effective_part_bytes`) so a mis-set value
    /// can't produce parts this crate's own limits would reject on write.
    pub const fn with_part_bytes(mut self, bytes: usize) -> Self {
        self.part_bytes = bytes;
        self
    }

    pub const fn with_max_total_bytes(mut self, bytes: usize) -> Self {
        self.max_total_bytes = bytes;
        self
    }

    /// The same limits over another namespace.
    pub(crate) fn with_prefix(&self, prefix: Cow<'static, str>) -> Self {
        Blob { prefix, ..self.clone() }
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Plaintext bytes per part as asked for; a write caps it at [`MAX_OBJECT_BYTES`].
    pub const fn part_bytes(&self) -> usize {
        self.part_bytes
    }

    pub const fn max_total_bytes(&self) -> usize {
        self.max_total_bytes
    }

    fn effective_part_bytes(&self) -> usize {
        self.part_bytes.clamp(1, MAX_OBJECT_BYTES)
    }

    /// This blob's manifest key — the key that *is* the blob, as far as CAS
    /// and etags are concerned.
    pub fn manifest_key(&self, name: &str) -> Result<String> {
        validate_path(name, "blob name")?;
        Ok(format!("{}/{name}.json", self.prefix))
    }

    /// Prefix holding every generation of `name`'s parts. Under `.parts/`,
    /// which [`validate_path`] forbids a name from reaching (no component
    /// may start with `.`), so a blob name can never collide with it — the
    /// same reserved-namespace discipline as `Collection`'s `.history/` and
    /// `.deleted/`.
    fn parts_prefix(&self, name: &str) -> Result<String> {
        validate_path(name, "blob name")?;
        Ok(format!("{}/.parts/{name}", self.prefix))
    }

    fn mark_key(&self, name: &str, generation: &str) -> Result<String> {
        Ok(format!("{}/{generation}/{MARK_NAME}", self.parts_prefix(name)?))
    }

    /// The manifest of `name` as it is stored now, and its etag. The default if there is
    /// none.
    async fn stored_manifest(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<(BlobManifest, Option<String>)> {
        let key = self.manifest_key(name)?;
        let stored = get_record_or_default(backend, &key, cipher).await?;
        Self::with_own_generation(&key, stored)
    }

    /// The manifest at `key` as [`Self::record_if_readable`] gives it.
    async fn manifest_if_readable(
        backend: &dyn Backend,
        cipher: &Cipher,
        key: &str,
    ) -> Result<Result<(BlobManifest, Option<String>)>> {
        let stored = Self::record_if_readable(backend, cipher, key).await?;
        Ok(stored.and_then(|stored| Self::with_own_generation(key, stored)))
    }

    /// The record at `key` as it is stored now, the default if there is none, for a
    /// caller that goes on without one it can't read: that error is the inner one.
    ///
    /// # Errors
    ///
    /// If the store failed to give it.
    async fn record_if_readable<T: DeserializeOwned + Default>(
        backend: &dyn Backend,
        cipher: &Cipher,
        key: &str,
    ) -> Result<Result<(T, Option<String>)>> {
        let stored = match backend.get_uncached(key).await {
            Ok(stored) => stored,
            // No other attempt gets a different answer, so failing here would keep every
            // later sweep from the blobs after this one.
            Err(error) if is_corrupt(&error) || is_refused(&error) => return Ok(Err(error)),
            Err(error) => return Err(error),
        };
        Ok(open_record(key, stored, cipher))
    }

    /// `stored`, read from `key`, unless its generation reaches out of its blob's parts.
    /// Without encryption anyone who can write to the bucket can store any manifest, and
    /// `b/<generation>` in the one of `a` names the parts of the blob `a/b`.
    fn with_own_generation(
        key: &str,
        stored: (BlobManifest, Option<String>),
    ) -> Result<(BlobManifest, Option<String>)> {
        if stored.1.is_some() && !Self::is_generation(&stored.0.generation) {
            crate::error::fail!(
                Corrupt,
                "{key}: the generation in this blob manifest can't be one of its own"
            );
        }
        Ok(stored)
    }

    /// Whether this is a single component of a key, as every generation is.
    fn is_generation(generation: &str) -> bool {
        validate_segment(generation, "blob generation").is_ok()
    }

    fn part_key(&self, name: &str, generation: &str, index: u32) -> Result<String> {
        Ok(format!("{}/{generation}/{index:04}", self.parts_prefix(name)?))
    }

    /// A fresh generation id: `<millis>-<128 random bits>`, hex, so it's
    /// always a safe path component.
    ///
    /// The random half is what keeps two concurrent writers from picking the
    /// same generation and quietly interleaving parts. The timestamp half is
    /// what makes [`Self::sweep_orphan_parts`] possible at all: nothing in
    /// [`Backend`] reports an object's mtime (deliberately -- it isn't part
    /// of that trait's minimal surface), so a generation that no manifest
    /// names any more has to carry its own age, or a sweep could not tell an
    /// abandoned write from one still in flight. Fixed width and
    /// millis-first, so the id also sorts chronologically.
    fn new_generation() -> Result<String> {
        let mut raw = [0u8; 16];
        getrandom::fill(&mut raw).context("generating a blob generation id")?;
        let random: String = raw.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(format!("{:013}-{random}", now_ms()))
    }

    /// How long ago the generation id says its write started, or `None` if
    /// the id isn't one [`Self::new_generation`] produced.
    fn generation_age_ms(generation: &str, now: u64) -> Option<u64> {
        let (millis, _random) = generation.split_once('-')?;
        let written: u64 = millis.parse().ok()?;
        Some(now.saturating_sub(written))
    }

    /// Compare-and-swap write of a whole value. `expected_etag = None` means
    /// "must not exist yet"; otherwise pass the etag from [`Self::get`] or
    /// [`Self::head`].
    ///
    /// On [`Cas::Conflict`] the parts this call wrote are swept before
    /// returning: nothing references them, and leaving them behind would
    /// make every lost race cost storage until a GC pass noticed. They are kept,
    /// for [`Self::sweep_orphan_parts`], when the manifest can't be read to make
    /// sure of that: a retried write can conflict with itself, and
    /// [`Cas::Conflict`] then means that the caller has to read the blob again.
    ///
    /// [`Cas::Ok`] means that the parts were all there: if an orphan sweep takes them
    /// while this is still writing, they are uploaded again.
    ///
    /// # Errors
    ///
    /// Besides a failed write, when `body` is over [`Self::max_total_bytes`] or
    /// this would create a blob whose name is longer than 512 bytes. One already
    /// stored under such a name can still be read, overwritten and deleted. Also
    /// when the manifest now stored is damaged: [`Self::delete`] removes that one.
    /// [`ErrorKind::Conflict`] when orphan sweeps took the parts every time: their
    /// minimum age is shorter than this upload takes. An error never leaves the blob that
    /// was there without its parts. A new one may be there without them if a sweep took
    /// them as it was published and storing it again failed: write it again or delete it.
    /// [`crate::ErrorKind::Refused`] for a new name that the store may leave out of its
    /// listings, as in a [`crate::Collection`].
    pub async fn put(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        body: &[u8],
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        if expected_etag.is_none() {
            ensure_creatable(backend, &self.manifest_key(name)?, name, "blob name").await?;
        }
        self.put_any_name(backend, cipher, name, None, body, expected_etag)
            .await
    }

    /// [`Self::put`] for a name some bucket already accepted: a backup has to
    /// be able to copy it, and to bring it back. `whose` goes into the manifest: the name
    /// it had there, for a backup that has it at another one.
    pub(crate) async fn put_any_name(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        whose: Option<&str>,
        body: &[u8],
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        if body.len() > self.max_total_bytes {
            crate::error::fail!(
                InvalidInput,
                "{}: blob is {} bytes, over this blob's {}-byte ceiling",
                self.manifest_key(name)?,
                body.len(),
                self.max_total_bytes
            );
        }
        if expected_etag.is_none()
            && may_nest(&self.prefix, name, ENTRY_SUFFIX)
            && may_create(backend, &self.manifest_key(name)?).await? == Cas::Conflict
        {
            return Ok(Cas::Conflict);
        }
        // Uncached, or the parts of a blob another process stored since would be
        // left behind once this write replaces it.
        let mut previous = self.stored_manifest(backend, cipher, name).await?.0.generation;
        let mut expected = expected_etag.map(str::to_string);
        let mut has_landed = false;
        for _ in 0..MAX_UPLOADS {
            let generation = Self::new_generation()?;
            let upload = self.upload(backend, cipher, (name, whose), &generation, body, expected.as_deref());
            match upload.await? {
                Upload::Done(Cas::Ok) => {
                    // The manifest now names the new generation, so the previous
                    // one is unreachable. Best-effort: a reader that fetched the old
                    // manifest before this point may still be assembling from it,
                    // and the same tolerance every other delete in this crate has
                    // applies -- a sweep that doesn't land leaves storage to
                    // reclaim, not a wrong answer.
                    if !previous.is_empty() && previous != generation {
                        let _ = self.sweep_generations(backend, name, [previous]).await;
                    }
                    return Ok(Cas::Ok);
                }
                // Somebody replaced or deleted what this call had already stored.
                Upload::Done(Cas::Conflict) if has_landed => return Ok(Cas::Ok),
                Upload::Done(Cas::Conflict) => return Ok(Cas::Conflict),
                Upload::Swept { published } => {
                    tracing::warn!(target: "s3db::blob", prefix = %self.prefix, name = %crate::redact::name(name), "an orphan sweep took the parts of a blob that was being written, uploading them again");
                    if published.is_some() {
                        has_landed = true;
                        expected = published;
                        previous = generation;
                    }
                }
            }
        }
        crate::error::fail!(
            Conflict,
            "{}: orphan sweeps took the parts of this blob {MAX_UPLOADS} times while it was being written, give them a longer minimum age",
            self.manifest_key(name)?
        )
    }

    /// Stores `body` as `generation` of a blob, parts first and manifest last. `whose` is
    /// that of [`Self::put_any_name`].
    async fn upload(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, whose): (&str, Option<&str>),
        generation: &str,
        body: &[u8],
        expected_etag: Option<&str>,
    ) -> Result<Upload> {
        let part_bytes = self.effective_part_bytes();
        // Before any part: a generation without a mark is one that nobody will publish.
        let mark_key = self.mark_key(name, generation)?;
        let uploading = WriteMark::new(Stage::Uploading);
        if put_json(backend, &mark_key, &uploading, None, cipher).await? == Cas::Conflict {
            crate::error::fail!(Conflict, "{mark_key}: already exists (generation collision)");
        }
        let mut parts: u32 = 0;
        for (index, chunk) in body.chunks(part_bytes).enumerate() {
            let index = u32::try_from(index).context("blob has more parts than a u32 can index")?;
            let key = self.part_key(name, generation, index)?;
            let sealed = cipher.seal(&key, chunk, CompressionStrategy::None)?;
            // A fresh generation means a fresh key, so this is a create, not
            // an overwrite: a `Conflict` here would mean two writers drew
            // the same 128-bit generation, which is worth failing loudly
            // over rather than silently interleaving parts.
            if backend.put_cas(&key, sealed, None).await? == Cas::Conflict {
                crate::error::fail!(Conflict, "{key}: blob part already exists (generation collision)");
            }
            parts = index + 1;
        }

        let manifest = BlobManifest {
            format: RecordFormat::CURRENT,
            total_len: body.len() as u64,
            part_bytes: u32::try_from(part_bytes).context("part size does not fit a u32")?,
            parts,
            generation: generation.to_string(),
            written_at_ms: now_ms(),
        };
        let manifest_key = self.manifest_key(name)?;
        let stored = stored_as(whose, &manifest);
        let own = || [generation.to_string()];
        match self.start_publishing(backend, cipher, &mark_key, expected_etag).await {
            Ok(true) => {}
            // No manifest has been sent, so nothing can name these parts.
            outcome => {
                let _ = self.sweep_generations(backend, name, own()).await;
                return outcome.map(|_| Upload::Swept { published: None });
            }
        }
        let written = put_json(backend, &manifest_key, &stored, expected_etag, cipher);
        let mut cas = match written.await {
            // The store will never have it there, so nothing can name these parts. After any
            // other error the manifest may have landed.
            Err(error) if is_refused(&error) || is_clash(&error) => {
                let _ = self.sweep_generations(backend, name, own()).await;
                return Err(error);
            }
            written => written?,
        };
        if cas == Cas::Conflict {
            // Perhaps with this very write, landed without a reply and sent
            // again: deleting its parts would destroy the blob now stored.
            match self.stored_manifest(backend, cipher, name).await {
                Ok((stored, _)) if stored.generation == generation => cas = Cas::Ok,
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(target: "s3db::blob", prefix = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(e.as_ref()), "couldn't read the manifest a write conflicted with, its parts are left for the orphan sweep");
                    return Ok(Upload::Done(Cas::Conflict));
                }
            }
        }
        if cas == Cas::Conflict {
            let _ = self.sweep_generations(backend, name, own()).await;
            return Ok(Upload::Done(Cas::Conflict));
        }
        // Only the mark of a creation can have been taken since, see the module doc.
        if expected_etag.is_none() {
            let (mark, found) = get_record_or_default::<WriteMark>(backend, &mark_key, cipher).await?;
            if found.is_none() || !matches!(mark.stage, Stage::Publishing { .. }) {
                let (stored, etag) = self.stored_manifest(backend, cipher, name).await?;
                if stored.generation == generation {
                    return Ok(Upload::Swept { published: etag });
                }
            }
        }
        delete_best_effort(backend, &mark_key).await;
        Ok(Upload::Done(Cas::Ok))
    }

    /// Takes the mark of a write away from the sweeps. `false` if one had it first.
    async fn start_publishing(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        mark_key: &str,
        replaces: Option<&str>,
    ) -> Result<bool> {
        let (mark, etag) = get_record_or_default::<WriteMark>(backend, mark_key, cipher).await?;
        let Some(etag) = etag.filter(|_| mark.stage == Stage::Uploading) else {
            return Ok(false);
        };
        let publishing = WriteMark::new(Stage::Publishing {
            replaces: replaces.map(str::to_string),
        });
        match put_json(backend, mark_key, &publishing, Some(&etag), cipher).await? {
            Cas::Ok => Ok(true),
            // Perhaps with itself, sent twice: nobody else writes this stage.
            Cas::Conflict => {
                let (mark, etag) = get_record_or_default::<WriteMark>(backend, mark_key, cipher).await?;
                Ok(etag.is_some() && mark.stage == publishing.stage)
            }
        }
    }

    /// Reads the manifest without fetching a single part — size and write
    /// time for the cost of one `get`, and the etag to pass back to
    /// [`Self::put`].
    pub async fn head(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<(Option<BlobManifest>, Option<String>)> {
        let key = self.manifest_key(name)?;
        let (manifest, etag) = Self::with_own_generation(&key, get_cached_record(backend, &key, cipher).await?)?;
        Ok((etag.is_some().then_some(manifest), etag))
    }

    /// Assembles the whole value. `None` means the blob doesn't exist.
    ///
    /// A blob whose manifest exists but whose parts don't (a generation
    /// swept out from under an in-flight read, a partially deleted blob) is
    /// an `Err`, not a `None`: "gone" and "here but broken" are different
    /// facts and a caller retrying the first would loop forever on the
    /// second. The assembled length is checked against the manifest's
    /// `total_len`, so a short read fails rather than returning truncated
    /// bytes.
    pub async fn get(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        name: &str,
    ) -> Result<(Option<Vec<u8>>, Option<String>)> {
        let head = self.head(backend.as_ref(), cipher, name).await?;
        self.assemble(backend, cipher, name, head).await
    }

    /// [`Self::get`] by a manifest no cache answered, for a backup and its
    /// restore. Parts need no such care: none is ever written twice.
    pub(crate) async fn get_uncached(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        name: &str,
    ) -> Result<(Option<Vec<u8>>, Option<String>)> {
        let (manifest, etag) = self.stored_manifest(backend.as_ref(), cipher, name).await?;
        let manifest = etag.is_some().then_some(manifest);
        self.assemble(backend, cipher, name, (manifest, etag)).await
    }

    /// What is stored as `name`, next to `body`. Uncached, and one part at a time.
    ///
    /// # Errors
    ///
    /// Also when its manifest can't be read.
    pub(crate) async fn compare(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        body: &[u8],
    ) -> Result<Held> {
        let (manifest, etag) = self.stored_manifest(backend, cipher, name).await?;
        let Some(etag) = etag else {
            return Ok(Held::Nothing);
        };
        Ok(match self.has_parts(backend, cipher, name, &manifest, body).await {
            Ok(true) => Held::Same,
            Ok(false) => Held::Other { etag, damage: None },
            Err(error) if is_corrupt(&error) => Held::Other {
                etag,
                damage: Some(error),
            },
            Err(error) => return Err(error),
        })
    }

    /// Whether the parts that `manifest` names are exactly `body`. Not if one is missing.
    async fn has_parts(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        manifest: &BlobManifest,
        body: &[u8],
    ) -> Result<bool> {
        if manifest.total_len != body.len() as u64 {
            return Ok(false);
        }
        let mut rest = body;
        for index in 0..manifest.parts {
            let key = self.part_key(name, &manifest.generation, index)?;
            let (sealed, found) = backend.get(&key).await?;
            if found.is_none() {
                return Ok(false);
            }
            let plain = cipher
                .open(&key, &sealed)
                .map_err(|e| crate::error::ErrorKind::Corrupt.tag(e))?;
            match rest.strip_prefix(plain.as_slice()) {
                Some(left) => rest = left,
                None => return Ok(false),
            }
        }
        Ok(rest.is_empty())
    }

    /// The value `head` names, from its parts.
    async fn assemble(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        name: &str,
        (manifest, etag): (Option<BlobManifest>, Option<String>),
    ) -> Result<(Option<Vec<u8>>, Option<String>)> {
        let Some(manifest) = manifest else {
            return Ok((None, etag));
        };

        // Without encryption nothing vouches for the manifest, so its `parts`
        // and `total_len` only say when to stop: memory and tasks grow with the
        // parts that really arrive, and the first one missing ends the read.
        let mut set = JoinSet::new();
        let mut chunks = BTreeMap::new();
        let mut received = 0u64;
        let mut next = 0;
        loop {
            while next < manifest.parts && set.len() < PART_FETCH_CONCURRENCY {
                let index = next;
                let key = self.part_key(name, &manifest.generation, index)?;
                let backend = Arc::clone(backend);
                let cipher = Arc::clone(cipher);
                set.spawn(async move {
                    let (sealed, found) = backend.get(&key).await?;
                    if found.is_none() {
                        crate::error::fail!(Corrupt, "{key}: blob part is missing");
                    }
                    let plain = cipher
                        .open(&key, &sealed)
                        .map_err(|e| crate::error::ErrorKind::Corrupt.tag(e))?;
                    Ok::<(u32, Vec<u8>), anyhow::Error>((index, plain))
                });
                next += 1;
            }
            let Some(joined) = set.join_next().await else { break };
            let (index, plain) = joined.context("blob part fetch panicked")??;
            received += plain.len() as u64;
            if received > manifest.total_len {
                crate::error::fail!(
                    Corrupt,
                    "blob {name}: its parts hold more than the {} bytes its manifest declares",
                    manifest.total_len
                );
            }
            chunks.insert(index, plain);
        }

        let mut body = Vec::with_capacity(chunks.values().map(Vec::len).sum());
        for chunk in chunks.into_values() {
            body.extend_from_slice(&chunk);
        }
        if body.len() as u64 != manifest.total_len {
            crate::error::fail!(
                Corrupt,
                "blob {name}: assembled {} bytes but its manifest declares {}",
                body.len(),
                manifest.total_len
            );
        }
        Ok((Some(body), etag))
    }

    /// Removes the blob: its manifest, then the parts it names.
    ///
    /// A hard delete, unlike [`crate::Collection::delete`]'s tombstone: a
    /// soft-deleted blob would keep its parts around to be restorable, which
    /// for values this size is a storage decision a caller should make
    /// explicitly (copy it elsewhere first) rather than inherit by default.
    /// The manifest goes first, so a partial delete leaves unreferenced
    /// parts rather than a blob that reads as present but broken.
    ///
    /// Any other part under the name is left alone, since it may belong to a
    /// write in progress, which looks just like one that died: its manifest
    /// isn't there yet. [`Self::sweep_orphan_parts`] tells them apart by age. It
    /// also finishes the job when the returned [`SweepReport`] isn't complete or
    /// this call was interrupted: once the manifest is gone, calling this again
    /// finds nothing to delete.
    ///
    /// A manifest that can't be read (damaged, or sealed with another key) is
    /// removed all the same, and its parts are left for that sweep. One that was
    /// [queued](crate::SpooledBackend::enqueue) before is dropped, and so are its parts left.
    ///
    /// # Errors
    ///
    /// When the manifest's removal isn't confirmed. No part was deleted then,
    /// and calling this again picks up from there. On a backend
    /// from outside this crate without [`Backend::delete_cas`] that is always.
    pub async fn delete(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<SweepReport> {
        let manifest_key = self.manifest_key(name)?;
        // Of every manifest this call found and that is no longer there. A
        // generation is only ever published once, so nothing can name them
        // again.
        let mut retired = BTreeSet::new();
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            // Uncached, or a blob another process has created since it was last
            // looked for would be reported as deleted and stay there.
            let (read, queued) = before_removing_key(Look::ForAny, backend.get_uncached(&manifest_key)).await;
            let (sealed, etag) = read?;
            let Some(etag) = etag else {
                if queued.drop_all(backend).await? == Cas::Ok {
                    return self.sweep_generations(backend, name, retired).await;
                }
                tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                continue;
            };
            let manifest = open_readable::<BlobManifest>(&manifest_key, &sealed, cipher)?.and_then(|manifest| {
                if Self::is_generation(&manifest.generation) {
                    Ok(manifest)
                } else {
                    Err(anyhow::anyhow!("{manifest_key} names no generation of parts"))
                }
            });
            let generation = match manifest {
                Ok(manifest) => Some(manifest.generation),
                Err(error) => {
                    tracing::warn!(target: "s3db::blob", prefix = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "deleting a blob whose manifest can't be read, its parts are left for the orphan sweep");
                    None
                }
            };
            match delete_marking(backend, &manifest_key, &etag).await {
                Ok(Cas::Ok) => {
                    retired.extend(generation);
                    return self.sweep_generations(backend, name, retired).await;
                }
                // Replaced or gone, perhaps by this very request if it was
                // retried. Either way that manifest is no longer the blob's.
                Ok(Cas::Conflict) => retired.extend(generation),
                // The request may have landed and only its reply been lost.
                Err(e) => match before_removing_key(Look::ForAny, backend.get_uncached(&manifest_key)).await {
                    (Ok((_, current)), queued) if current.as_ref() != Some(&etag) => {
                        retired.extend(generation);
                        if queued.drop_all(backend).await? == Cas::Ok {
                            return self.sweep_generations(backend, name, retired).await;
                        }
                    }
                    _ => return Err(e),
                },
            }
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "{manifest_key}: too many CAS conflicts (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// Every generation with parts of `name` itself. The same listing carries
    /// those of any blob nested under it (`{name}/...`), told apart by depth: a
    /// part is always exactly `{generation}/{index}` below its own blob's name.
    async fn generations(&self, backend: &dyn Backend, name: &str) -> Result<BTreeSet<String>> {
        let parts_prefix = format!("{}/", self.parts_prefix(name)?);
        Ok(list_all_keys(backend, &parts_prefix)
            .await?
            .into_iter()
            .filter_map(|key| {
                let (generation, index) = key.strip_prefix(&parts_prefix)?.split_once('/')?;
                (!index.contains('/')).then(|| generation.to_string())
            })
            .collect())
    }

    /// Only what is right below a generation, as its parts are: `a/2024-05` is a blob name
    /// as good as any, so what is stored under one generation of `a` may be the parts of a
    /// nested blob.
    async fn sweep_generations(
        &self,
        backend: &dyn Backend,
        name: &str,
        generations: impl IntoIterator<Item = String>,
    ) -> Result<SweepReport> {
        let parts_prefix = self.parts_prefix(name)?;
        let mut report = SweepReport::default();
        for generation in generations {
            let prefix = format!("{parts_prefix}/{generation}/");
            let is_part = |key: &str| key.strip_prefix(&prefix).is_some_and(|index| !index.contains('/'));
            report.add(sweep_matching(backend, &prefix, is_part).await?);
        }
        Ok(report)
    }

    /// Every blob name under this prefix, sorted. Skips the `.parts/`
    /// namespace, same as [`crate::Collection::list_names`] skips its own
    /// bookkeeping prefixes.
    pub async fn list_names(&self, backend: &dyn Backend) -> Result<Vec<String>> {
        let scan_prefix = format!("{}/", self.prefix);
        let mut names: Vec<String> = list_all_keys(backend, &scan_prefix)
            .await?
            .into_iter()
            .filter_map(|key| {
                let rest = key.strip_prefix(&scan_prefix)?;
                if rest.starts_with(".parts/") {
                    return None;
                }
                rest.strip_suffix(".json").map(str::to_string)
            })
            .collect();
        names.sort();
        Ok(names)
    }

    fn orphan_age_ms(min_age: Duration) -> Result<u64> {
        if min_age < MIN_ORPHAN_PART_AGE {
            crate::error::fail!(
                InvalidInput,
                "an orphan sweep needs a minimum age of at least {MIN_ORPHAN_PART_AGE:?}, not {min_age:?}"
            );
        }
        Ok(u64::try_from(min_age.as_millis()).unwrap_or(u64::MAX))
    }

    /// Sweeps parts belonging to generations no manifest names any more --
    /// the orphans a crash between "parts written" and "manifest CAS'd"
    /// leaves behind, and any generation whose post-write cleanup didn't
    /// land.
    ///
    /// Skips generations younger than `min_age`, counted from when their write
    /// started, so give it more than your slowest upload takes. An error below
    /// [`MIN_ORPHAN_PART_AGE`]. A write that is still running loses no data to a sweep that
    /// comes too early, whatever the clocks say: it has to upload its parts again, and
    /// fails if that keeps happening. Writers of releases before 0.8.0 don't notice, and
    /// publish a blob without parts.
    ///
    /// While a write of the blob's manifest is [queued](crate::SpooledBackend::enqueue), by any process that shares the
    /// spool directory, all its parts stay, as that manifest may name any of them. The first sweep after it has been
    /// delivered removes those that aren't in use.
    ///
    /// The parts of a write that was cut off right as it was replacing a blob stay until
    /// that blob is next written or deleted: until then, its manifest might still land.
    ///
    /// [`ErrorKind::Config`], with nothing deleted, if this machine's clock is more than five minutes ahead of the
    /// store's, as in [`crate::gc::sweep`].
    ///
    /// Also an error if the blob's manifest can't be read, since only it says which parts
    /// are in use. If it is the mark of a write that can't be read, the parts of that write
    /// are kept and the mark is in [`SweepReport::unreadable`].
    pub async fn sweep_orphan_parts(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        min_age: Duration,
    ) -> Result<SweepReport> {
        let min_age_ms = Self::orphan_age_ms(min_age)?;
        // Uncached: next to an older manifest, the parts of the blob stored now
        // look like orphans. Empty if there is no blob, which no generation is.
        let live = self.stored_manifest(backend, cipher, name).await?.0.generation;
        let mut report = self.sweep_all_but(backend, cipher, name, &live, min_age_ms).await?;
        report.unreadable.sort_by_key(|left| left.key.clone());
        Ok(report)
    }

    /// Sweeps the generations of `name` that are old enough and that nothing can publish
    /// any more, except `live`.
    async fn sweep_all_but(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        live: &str,
        min_age_ms: u64,
    ) -> Result<SweepReport> {
        let generations = not_ahead(self.generations(backend, name)).await?;
        let now = now_ms();
        let orphans = generations
            .into_iter()
            .filter(|generation| generation != live)
            // A generation id this version didn't write (`None`) is left
            // alone: without an age there's no way to tell it from an
            // in-flight write, and the cost of keeping it is storage, while
            // the cost of removing it could be someone else's blob.
            .filter(|generation| Self::generation_age_ms(generation, now).is_some_and(|age| age >= min_age_ms))
            .collect::<Vec<_>>();
        let mut report = SweepReport::default();
        let manifest_key = self.manifest_key(name)?;
        if orphans.is_empty() || is_queued(backend, &manifest_key).await? {
            return Ok(report);
        }
        let mut taken = Vec::new();
        for generation in orphans {
            let mark_key = self.mark_key(name, &generation)?;
            match Self::take(backend, cipher, &mark_key).await? {
                Ok(outcome) => taken.push((generation, outcome)),
                Err(error) => self.leave_unreadable(name, mark_key, &error, &mut report),
            }
        }
        if taken.is_empty() {
            return Ok(report);
        }
        // Again, after the marks: what was published before they were taken is in use. In this order, as what is queued
        // may be delivered in between.
        if is_queued(backend, &manifest_key).await? {
            return Ok(report);
        }
        let (stored, etag) = match Self::manifest_if_readable(backend, cipher, &manifest_key).await? {
            Ok(stored) => stored,
            Err(error) => {
                self.leave_unreadable(name, manifest_key, &error, &mut report);
                return Ok(report);
            }
        };
        let dead = taken.into_iter().filter_map(|(generation, taken)| {
            let is_dead = match taken {
                Taken::No => false,
                Taken::Yes => true,
                Taken::UnlessStored(replaced) => etag.as_ref() != Some(&replaced),
            };
            (is_dead && generation != stored.generation).then_some(generation)
        });
        report.add(self.sweep_generations(backend, name, dead).await?);
        Ok(report)
    }

    /// Takes a generation away from its writer, by its mark. The inner error is why the
    /// mark can't be read.
    async fn take(backend: &dyn Backend, cipher: &Cipher, mark_key: &str) -> Result<Result<Taken>> {
        let (mark, etag) = match Self::record_if_readable::<WriteMark>(backend, cipher, mark_key).await? {
            Ok(stored) => stored,
            Err(error) => return Ok(Err(error)),
        };
        let Some(etag) = etag else {
            // Its writer is done with it, or it never had one: older releases write none.
            return Ok(Ok(Taken::Yes));
        };
        match mark.stage {
            Stage::Swept => return Ok(Ok(Taken::Yes)),
            Stage::Publishing { replaces: Some(etag) } => return Ok(Ok(Taken::UnlessStored(etag))),
            Stage::Uploading | Stage::Publishing { replaces: None } => {}
        }
        let swept = WriteMark::new(Stage::Swept);
        let taken = put_json(backend, mark_key, &swept, Some(&etag), cipher).await?;
        Ok(Ok(match taken {
            Cas::Ok => Taken::Yes,
            Cas::Conflict => Taken::No,
        }))
    }

    /// Sweeps orphan parts across every blob under this `Blob`'s prefix in
    /// one pass, instead of requiring the caller to already know and loop
    /// over every `name` individually. [`Self::sweep_orphan_parts`] says what it leaves. Derives names directly from the
    /// `.parts/` key structure rather than [`Self::list_names`] (which reads
    /// every manifest) -- cheaper, and it's the shape a large corpus
    /// actually needs: hundreds of thousands of blobs, where enumerating
    /// names first would be its own expensive scan before the real one
    /// starts.
    ///
    /// A blob whose manifest can't be read keeps all its parts, since only the manifest
    /// says which are in use. So does what is stored where parts go, but under a name no
    /// blob can have. Neither is an error nor stops the rest of the sweep: they are in
    /// [`SweepReport::unreadable`], under the key of the manifest or that of the stray
    /// object, as is the mark of a write that can't be read, and the report is not [complete](SweepReport::is_complete).
    /// One of kind [`ErrorKind::Config`] is of a newer version of this crate: leave it
    /// alone and sweep with that version. A manifest sealed under another key looks like a
    /// damaged one. If it isn't that, [`Self::delete`] gives the blob up, and a later sweep
    /// removes its parts.
    ///
    /// # Errors
    ///
    /// When `min_age` is below [`MIN_ORPHAN_PART_AGE`], this machine's clock is ahead of the store's as in
    /// [`Self::sweep_orphan_parts`], or the store fails to list, give or delete something.
    pub async fn sweep_all_orphan_parts(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        min_age: Duration,
    ) -> Result<SweepReport> {
        // Also checked here: with nothing to sweep it would pass unnoticed.
        let min_age_ms = Self::orphan_age_ms(min_age)?;
        let parts_root = format!("{}/.parts/", self.prefix);
        let mut names = BTreeSet::new();
        let mut report = SweepReport::default();
        for key in list_all_keys(backend, &parts_root).await? {
            // From the right: the name itself may have several components.
            let name = key
                .strip_prefix(&parts_root)
                .and_then(|rest| rest.rsplit_once('/'))
                .and_then(|(part, _index)| part.rsplit_once('/'))
                .map(|(name, _generation)| name);
            let Some(name) = name else { continue };
            if names.contains(name) {
                continue;
            }
            match validate_path(name, "blob name") {
                Ok(()) => {
                    names.insert(name.to_string());
                }
                Err(error) => {
                    // Its own class would blame the caller, who gave no name.
                    let error = ErrorKind::Corrupt.context(error, format!("{key} can't be a part of any blob"));
                    self.leave_unreadable(name, key.clone(), &error, &mut report);
                }
            }
        }

        for name in names {
            let manifest_key = self.manifest_key(&name)?;
            // Uncached, as in `sweep_orphan_parts`.
            match Self::manifest_if_readable(backend, cipher, &manifest_key).await? {
                Ok((live, _etag)) => {
                    let swept = self.sweep_all_but(backend, cipher, &name, &live.generation, min_age_ms);
                    report.add(swept.await?);
                }
                Err(error) => self.leave_unreadable(&name, manifest_key, &error, &mut report),
            }
        }
        report.unreadable.sort_by_key(|left| left.key.clone());
        Ok(report)
    }

    /// Adds what is at `key` to the report of an orphan sweep, and says so in the log.
    fn leave_unreadable(&self, name: &str, key: String, error: &anyhow::Error, report: &mut SweepReport) {
        tracing::warn!(target: "s3db::blob", prefix = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't tell which parts of a blob are in use, they are kept");
        report.unreadable.push(UnreadableObject::new(key, error));
    }
}

#[cfg(test)]
#[path = "../tests/unit/blob.rs"]
mod tests;

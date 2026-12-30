//! Streaming seal/open for objects too big to want fully buffered (git
//! packs) -- a completely separate on-disk format from [`crate::Cipher::seal`]/
//! [`crate::Cipher::open`]'s (chunked, no compression -- see this
//! module's own reasoning below), isolated here so changing the chunking
//! scheme, chunk size, or framing never touches the small-object path at
//! all.

use crate::Cipher;
use crate::algorithm::{Scheme, Sealer};
use crate::blocking::{self, FileReader, FileWriter};
use crate::cipher::NONCE_LEN;
use anyhow::{Context, Result, bail};
use std::fmt::Display;
use std::fs::File;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, AsyncWrite, AsyncWriteExt};

/// Header for [`seal_stream`]'s output: an 8-byte magic, so [`open_stream`]
/// fails with a clear "not a stream" error instead of a confusing AEAD
/// failure if ever pointed at the wrong kind of blob.
///
/// The first seven bytes are fixed and date from before this crate stood on
/// its own -- every stream object already sealed in a live bucket carries
/// them, so renaming would make all of those unreadable for nothing but
/// cosmetics. The eighth byte is the [`Scheme`] that sealed the stream
/// together with the [`Format`] of what follows (see [`STREAM_KINDS`]): every
/// release looks that byte up and refuses one it doesn't know, so an older one
/// rejects a newer stream by name instead of misreading its header.
const STREAM_MAGIC_PREFIX: &[u8; 7] = b"GQCSTRM";
const STREAM_MAGIC_LEN: usize = STREAM_MAGIC_PREFIX.len() + 1;

/// How the chunks of a stream are tied together. Only [`Format::Bound`] is
/// ever written; the other one stays readable for the objects that have it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    /// Chunks authenticate their index and the total length, but not which
    /// stream they are from: two streams of the same length under the same key
    /// and AAD -- two versions of one object -- can have chunks swapped
    /// without that being noticed.
    Unbound,
    /// The header carries a random [`StreamId`] that every chunk authenticates.
    Bound,
}

/// The magic's last byte, one entry per [`Format`] and [`Sealer`] that were
/// ever written together. Permanent, same rule as [`Scheme::code`]: never
/// renumbered, never reused. One table rather than two matches, so a new entry
/// can't be added to the write side and forgotten on the read side.
const STREAM_KINDS: [(u8, Format, Sealer); 7] = [
    (b'0', Format::Unbound, Sealer::Plaintext),
    (b'1', Format::Unbound, Sealer::Aead(Scheme::XChaCha20Poly1305)),
    (b'2', Format::Unbound, Sealer::Aead(Scheme::Aes256GcmLooseField)),
    (b'a', Format::Bound, Sealer::Plaintext),
    (b'b', Format::Bound, Sealer::Aead(Scheme::XChaCha20Poly1305)),
    (b'c', Format::Bound, Sealer::Aead(Scheme::Aes256GcmLooseField)),
    (b'd', Format::Bound, Sealer::Aead(Scheme::Aes256Gcm)),
];

/// The last byte of the magic [`seal_stream`] writes.
fn magic_suffix(sealer: Sealer) -> u8 {
    STREAM_KINDS
        .into_iter()
        .find_map(|(byte, format, s)| (format == Format::Bound && s == sealer).then_some(byte))
        .expect("every sealer that writes has a stream magic byte")
}

fn kind_from_magic(magic: &[u8; STREAM_MAGIC_LEN]) -> Result<(Format, Sealer)> {
    let byte = magic[STREAM_MAGIC_PREFIX.len()];
    STREAM_KINDS
        .into_iter()
        .find_map(|(b, format, sealer)| (b == byte).then_some((format, sealer)))
        .with_context(|| {
            format!(
                "invalid ciphertext (stream sealed by an unknown cipher algorithm or in an unknown format {byte:#x})"
            )
        })
}

fn stream_magic(sealer: Sealer) -> [u8; STREAM_MAGIC_LEN] {
    let mut magic = [0u8; STREAM_MAGIC_LEN];
    magic[..STREAM_MAGIC_PREFIX.len()].copy_from_slice(STREAM_MAGIC_PREFIX);
    magic[STREAM_MAGIC_PREFIX.len()] = magic_suffix(sealer);
    magic
}

/// What a [`Format::Bound`] stream is told apart by. Random, and as long as an
/// XChaCha20 nonce, so that no two streams ever share one by chance. As long
/// as the nonce field too, so that an unencrypted chunk can carry it there
/// (see [`seal_stream`]).
type StreamId = [u8; NONCE_LEN];

/// Plaintext bytes per chunk in [`seal_stream`]'s framing. Bounds peak
/// memory for sealing/opening a pack to roughly this, regardless of the
/// pack's actual size.
const STREAM_CHUNK_LEN: usize = 4 * 1024 * 1024;

/// The longest a header and first chunk get, whatever sealed them: magic,
/// total length, stream id, then the chunk's own length, nonce, ciphertext and
/// tag. See [`crate::Cipher::STREAM_START_LEN`].
pub(crate) const STREAM_START_LEN: usize = STREAM_MAGIC_LEN
    + 8
    + size_of::<StreamId>()
    + 4
    + NONCE_LEN
    + STREAM_CHUNK_LEN
    + Sealer::Aead(Scheme::XChaCha20Poly1305).tag_len();

/// How many chunks a [`seal_stream`]/[`open_stream`] stream of `total_len`
/// plaintext bytes is framed into. A zero-byte file is still exactly one
/// (empty) chunk, never zero — `open_stream` always expects at least one
/// chunk frame.
fn stream_chunk_count(total_len: u64) -> u64 {
    if total_len == 0 {
        1
    } else {
        total_len.div_ceil(STREAM_CHUNK_LEN as u64)
    }
}

/// `true` if `prefix` (as little as the sealed object's first 7 bytes —
/// callers don't need to read more than that to decide) starts with
/// [`STREAM_MAGIC_PREFIX`] — for a caller that has to handle objects sealed
/// by either format without knowing ahead of time which one a given object
/// used (a re-encrypting sweep over every object under a prefix, say,
/// regardless of whether each one is a large blob sealed by
/// [`seal_stream`] or a small record sealed by [`crate::Cipher::seal`]).
///
/// Deliberately doesn't check the magic's algorithm byte: a stream sealed by
/// an algorithm this build doesn't know is still a stream, and routing it to
/// [`open_stream`] gets the caller a clear error about the algorithm instead
/// of a baffling AEAD failure from [`crate::Cipher::open`].
pub(crate) fn is_stream_sealed(prefix: &[u8]) -> bool {
    prefix.starts_with(STREAM_MAGIC_PREFIX.as_slice())
}

/// The format a stream's magic names, for [`crate::Cipher::sealed_format`].
/// `None` if `prefix` is shorter than the magic or names none.
pub(crate) fn format_of(prefix: &[u8]) -> Option<crate::SealedFormat> {
    let magic = prefix.get(..STREAM_MAGIC_LEN)?.try_into().ok()?;
    let (format, sealer) = kind_from_magic(magic).ok()?;
    let layout = match format {
        Format::Unbound => crate::SealedLayout::UnboundStream,
        Format::Bound => crate::SealedLayout::BoundStream,
    };
    Some(crate::SealedFormat::new(sealer, layout))
}

/// Streaming counterpart of [`crate::Cipher::seal`], for objects too big to
/// want fully buffered (pack files) — bounds peak memory to roughly one
/// chunk (see [`STREAM_CHUNK_LEN`]) regardless of `plaintext_path`'s size.
/// Not a variant of the same on-disk format: output starts with the 8-byte
/// magic (see [`STREAM_MAGIC_PREFIX`]) followed by the total plaintext
/// length (`u64` LE) and a random [`StreamId`], then as many chunks as that
/// length takes, each `[len: u32 LE][nonce: 24 bytes][ciphertext+tag]` and
/// independently AEAD-sealed with a fresh random nonce and an AAD that
/// binds `aad`, the stream id, the declared total length, and this chunk's
/// index — which is what makes reordering, truncating, or duplicating
/// chunks, or taking them from another stream, all detectable by
/// [`open_stream`] (see its doc comment). Deliberately no
/// compression here -- what goes through this path is always an
/// already-compressed git pack, a second pass would buy nothing but CPU.
pub(crate) async fn seal_stream(cipher: &Cipher, aad: &str, plaintext_path: &Path, sealed_path: &Path) -> Result<()> {
    let (input, total_len) = blocking::open_source(plaintext_path)
        .await
        .with_context(|| format!("opening {}", plaintext_path.display()))?;
    let num_chunks = stream_chunk_count(total_len);
    let input = Arc::new(input);
    // Before anything is written, and again before the last chunk is.
    ensure_ends_at(&input, total_len, plaintext_path).await?;
    let output = blocking::create(sealed_path)
        .await
        .with_context(|| format!("creating {}", sealed_path.display()))?;
    let (mut reader, mut output) = (FileReader::new(Arc::clone(&input)), FileWriter::new(output));

    let (header, id) = write_header(cipher, total_len, &mut output).await?;
    let sealer = header.sealer;

    let mut remaining = total_len;
    for idx in 0..num_chunks {
        let chunk_len = remaining.min(STREAM_CHUNK_LEN as u64) as usize;
        let mut plain = vec![0u8; chunk_len];
        reader
            .read_exact(&mut plain)
            .await
            .with_context(|| format!("reading chunk {idx} of {}", plaintext_path.display()))?;
        remaining -= chunk_len as u64;
        // A stream that stopped at the length the file had would open as whole.
        if idx + 1 == num_chunks {
            ensure_ends_at(&input, total_len, plaintext_path).await?;
        }

        write_chunk(cipher, aad, &header, id, idx, &plain, &mut output).await?;
    }
    // `FileWriter::poll_write` returns as soon as it has *taken* the bytes,
    // not once they've actually landed — the write only gets
    // awaited to completion on the next operation on this handle. Without
    // this, the very last `write_all` above can still be in flight when
    // this function returns, racing the `metadata` check below (and any
    // caller reading `sealed_path` right after) against a write that
    // hasn't finished yet.
    output.flush().await?;
    drop(output);

    // Belt-and-suspenders, same reasoning as `open_stream`'s own per-chunk
    // length check: the sealed size is fully determined by
    // `total_len`/`num_chunks` (each chunk adds exactly 4 + NONCE_LEN + 16
    // bytes of framing/tag overhead on top of its own plaintext), so any
    // mismatch means a bug in this accounting itself and produced a
    // truncated ciphertext that would otherwise upload successfully and
    // only fail much later, confusingly, whenever something next tries to
    // read it (exactly the failure this caught in practice: a repo's
    // `.idx` landing as a bare 16-byte header with no chunk data at all —
    // before the missing `flush()` above was found and fixed).
    let actual_len = blocking::on_path(sealed_path, std::fs::metadata)
        .await
        .with_context(|| format!("verifying size of {}", sealed_path.display()))?
        .len();
    let header_len = (STREAM_MAGIC_LEN + 8 + id.len()) as u64;
    let expected_len = header_len + num_chunks * (4 + NONCE_LEN as u64 + sealer.tag_len() as u64) + total_len;
    if actual_len != expected_len {
        bail!(
            "incomplete sealing: {} ended up at {actual_len} bytes, expected {expected_len} \
             (not uploaded)",
            sealed_path.display()
        );
    }
    Ok(())
}

async fn ensure_ends_at(source: &Arc<File>, len: u64, path: &Path) -> Result<()> {
    let source = Arc::clone(source);
    let ends = blocking::run_io(move || blocking::ends_at(&source, len))
        .await
        .with_context(|| format!("checking size of {}", path.display()))?;
    if !ends {
        bail!(
            "{} isn't {len} bytes long: it changed while it was read, or doesn't say its length",
            path.display()
        );
    }
    Ok(())
}

/// Starts a [`Format::Bound`] stream of `total_len` bytes with a fresh id.
async fn write_header(
    cipher: &Cipher,
    total_len: u64,
    output: &mut (impl AsyncWrite + Unpin + ?Sized),
) -> Result<(Header, StreamId)> {
    let sealer = cipher.sealer();
    let mut id: StreamId = [0u8; NONCE_LEN];
    // Not `Cipher::issue_nonce`: this never reaches the AEAD as a nonce, so
    // it must not use up the budget of those.
    getrandom::fill(&mut id).context("system RNG unavailable")?;
    output.write_all(&stream_magic(sealer)).await?;
    output.write_all(&total_len.to_le_bytes()).await?;
    output.write_all(&id).await?;
    let header = Header {
        sealer,
        total_len,
        id: Some(id),
    };
    Ok((header, id))
}

/// Seals `plain` as chunk `idx` of the stream `header` and `id` started.
async fn write_chunk(
    cipher: &Cipher,
    aad: &str,
    header: &Header,
    id: StreamId,
    idx: u64,
    plain: &[u8],
    output: &mut (impl AsyncWrite + Unpin + ?Sized),
) -> Result<()> {
    // With no AEAD to authenticate the id, the chunk carries it itself, in
    // the field that has no nonce to hold. No protection from someone who
    // edits the object, but chunks mixed up by accident are still noticed.
    let nonce_bytes = match header.sealer {
        Sealer::Plaintext => id,
        Sealer::Aead(_) => cipher.issue_nonce()?,
    };
    let ciphertext = cipher.seal_chunk(&nonce_bytes, plain, header.chunk_aad(aad, idx).as_bytes());

    output.write_all(&(ciphertext.len() as u32).to_le_bytes()).await?;
    output.write_all(&nonce_bytes).await?;
    output.write_all(&ciphertext).await?;
    Ok(())
}

/// What a stream says about itself before its first chunk. None of it is
/// authenticated until a chunk opens: each one binds the length and the id,
/// and can only be opened with the algorithm that sealed it.
struct Header {
    sealer: Sealer,
    total_len: u64,
    /// `None` in a [`Format::Unbound`] stream.
    id: Option<StreamId>,
}

impl Header {
    /// What chunk `idx` is authenticated against. The two formats can't
    /// produce the same bytes whatever `aad` is, because the field before the
    /// last two is `stream` in one and 48 hex digits in the other: a chunk
    /// never opens under a header relabelled as the other format.
    fn chunk_aad(&self, aad: &str, idx: u64) -> String {
        let total_len = self.total_len;
        match &self.id {
            None => format!("{aad}\0stream\0{total_len}\0{idx}"),
            Some(id) => {
                let id: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
                format!("{aad}\0bound-stream\0{id}\0{total_len}\0{idx}")
            }
        }
    }
}

/// Reads a stream's header, of either format.
async fn read_header(cipher: &Cipher, input: &mut (impl AsyncRead + Unpin + ?Sized)) -> Result<Header> {
    let mut magic = [0u8; STREAM_MAGIC_LEN];
    input
        .read_exact(&mut magic)
        .await
        .context("invalid ciphertext (not an s3db stream, incomplete header)")?;
    if &magic[..STREAM_MAGIC_PREFIX.len()] != STREAM_MAGIC_PREFIX.as_slice() {
        bail!("invalid ciphertext (not an s3db stream)");
    }
    let (format, sealer) = kind_from_magic(&magic)?;
    // Fail on a mode mismatch before reading a single chunk, so the error
    // names the real problem instead of surfacing as a decrypt failure.
    cipher.accept(sealer)?;
    let mut total_len_bytes = [0u8; 8];
    input
        .read_exact(&mut total_len_bytes)
        .await
        .context("invalid ciphertext (incomplete stream header)")?;
    let id = match format {
        Format::Unbound => None,
        Format::Bound => {
            let mut id: StreamId = [0u8; NONCE_LEN];
            input
                .read_exact(&mut id)
                .await
                .context("invalid ciphertext (incomplete stream header)")?;
            Some(id)
        }
    };
    Ok(Header {
        sealer,
        total_len: u64::from_le_bytes(total_len_bytes),
        id,
    })
}

/// Reads and opens chunk `idx`, which must be the next one in `input` and
/// below [`stream_chunk_count`] of the header's length.
async fn read_chunk(
    cipher: &Cipher,
    aad: &str,
    input: &mut (impl AsyncRead + Unpin + ?Sized),
    header: &Header,
    idx: u64,
) -> Result<Vec<u8>> {
    let &Header { sealer, total_len, id } = header;
    let num_chunks = stream_chunk_count(total_len);
    let remaining = total_len - idx * STREAM_CHUNK_LEN as u64;
    let mut len_bytes = [0u8; 4];
    input
        .read_exact(&mut len_bytes)
        .await
        .with_context(|| format!("truncated ciphertext (chunk {idx} of {num_chunks})"))?;
    let ciphertext_len = u32::from_le_bytes(len_bytes) as usize;
    // The declared per-chunk length is storage-controlled, read before
    // any AEAD check runs — bound it against the max this chunk could
    // legitimately be (plaintext chunk size + tag) so a malicious
    // storage provider can't force a multi-GiB allocation per chunk.
    let expected_ciphertext_len = remaining.min(STREAM_CHUNK_LEN as u64) as usize + sealer.tag_len();
    if ciphertext_len > expected_ciphertext_len {
        bail!("invalid ciphertext (chunk {idx} of {num_chunks} declares an oversized length)");
    }

    let mut nonce_bytes = [0u8; NONCE_LEN];
    input
        .read_exact(&mut nonce_bytes)
        .await
        .with_context(|| format!("truncated ciphertext (chunk {idx} of {num_chunks})"))?;

    let mut ciphertext = vec![0u8; ciphertext_len];
    input
        .read_exact(&mut ciphertext)
        .await
        .with_context(|| format!("truncated ciphertext (chunk {idx} of {num_chunks})"))?;

    // Nothing below looks at the id of an unencrypted chunk.
    if sealer == Sealer::Plaintext && id.is_some_and(|id| id != nonce_bytes) {
        bail!("invalid ciphertext (chunk {idx} of {num_chunks} belongs to another stream)");
    }
    let plain = cipher
        .open_chunk(sealer, &nonce_bytes, &ciphertext, header.chunk_aad(aad, idx).as_bytes())
        .context(
            "couldn't decrypt (wrong passphrase, a chunk out of order or from another stream, \
             or the data was modified)",
        )?;

    // Belt-and-suspenders: every chunk but the last must be exactly
    // STREAM_CHUNK_LEN, the last exactly whatever's left. A chunk that
    // decrypts validly but at the wrong length would mean `seal_stream`
    // itself framed it inconsistently with the declared total_len —
    // this can't happen from tampering alone (the AEAD tag already
    // ties the ciphertext to this exact plaintext), but it's a cheap,
    // direct check on the one invariant this whole scheme depends on.
    let expected_len = remaining.min(STREAM_CHUNK_LEN as u64) as usize;
    if plain.len() != expected_len {
        bail!("invalid ciphertext (inconsistent chunk size at {idx})");
    }
    Ok(plain)
}

/// Whether `cipher` opens the first chunk of the stream `sealed` starts with.
/// One chunk settles which key sealed a stream, because they all share it, so
/// the caller neither needs the rest nor a file to write the plaintext to.
pub(crate) async fn opens_stream_start(cipher: &Cipher, aad: &str, mut sealed: &[u8]) -> bool {
    let Ok(header) = read_header(cipher, &mut sealed).await else {
        return false;
    };
    read_chunk(cipher, aad, &mut sealed, &header, 0).await.is_ok()
}

/// Deletes [`open_stream`]'s output unless the whole stream proved good. A
/// guard rather than a cleanup on the error path, so that dropping the future
/// midway counts too.
struct DiscardUnlessComplete<'a> {
    path: &'a Path,
    complete: bool,
}

impl Drop for DiscardUnlessComplete<'_> {
    fn drop(&mut self) {
        if self.complete {
            return;
        }
        // Resolved first so that a symlink loses the file holding the
        // plaintext, not just the link; and only a regular file, so that a
        // device or pipe the caller named is never unlinked.
        if let Ok(target) = std::fs::canonicalize(self.path)
            && target.is_file()
        {
            let _ = std::fs::remove_file(target);
        }
    }
}

/// No trailing bytes are allowed after the declared final chunk: catches an
/// appended or duplicated extra one.
async fn ensure_ended(input: &mut (impl AsyncRead + Unpin + ?Sized)) -> Result<()> {
    let mut probe = [0u8; 1];
    match input.read(&mut probe).await {
        Ok(0) => Ok(()),
        Ok(_) => bail!("invalid ciphertext (extra bytes after last chunk)"),
        Err(e) => Err(e).context("verifying end of stream"),
    }
}

/// See [`crate::Cipher::reseal_stream`].
pub(crate) async fn reseal_stream(
    cipher: &Cipher,
    aad: &str,
    input: &mut (impl AsyncRead + Unpin + ?Sized),
    output: &mut (impl AsyncWrite + Unpin + ?Sized),
) -> Result<u64> {
    let old = read_header(cipher, input).await?;
    let (new, id) = write_header(cipher, old.total_len, output).await?;
    for idx in 0..stream_chunk_count(old.total_len) {
        let plain = read_chunk(cipher, aad, input, &old, idx).await?;
        write_chunk(cipher, aad, &new, id, idx, &plain, output).await?;
    }
    ensure_ended(input).await?;
    output.flush().await.context("flushing the resealed stream")?;
    Ok(old.total_len)
}

/// Opens every chunk of `input` into `output`, each one written only once it
/// has been authenticated. Returns the plaintext length. `output_name` is what
/// a failed write is reported against.
async fn copy_opened(
    cipher: &Cipher,
    aad: &str,
    input: &mut (impl AsyncRead + Unpin + ?Sized),
    output: &mut (impl AsyncWrite + Unpin + ?Sized),
    output_name: impl Display,
) -> Result<u64> {
    let header = read_header(cipher, input).await?;
    let total_len = header.total_len;
    let num_chunks = stream_chunk_count(total_len);
    for idx in 0..num_chunks {
        let plain = read_chunk(cipher, aad, input, &header, idx).await?;
        if idx + 1 == num_chunks {
            // Before that chunk is written, so that a consumer never holds the
            // complete plaintext of a stream that is then rejected.
            ensure_ended(input).await?;
        }
        output
            .write_all(&plain)
            .await
            .with_context(|| format!("writing {output_name}"))?;
    }
    Ok(total_len)
}

/// [`open_stream`] between any reader and writer. See
/// [`crate::Cipher::open_stream_to`] for what a failure leaves behind.
pub(crate) async fn open_stream_to(
    cipher: &Cipher,
    aad: &str,
    sealed: &mut (impl AsyncRead + Unpin + ?Sized),
    plaintext: &mut (impl AsyncWrite + Unpin + ?Sized),
) -> Result<u64> {
    let total_len = copy_opened(cipher, aad, sealed, plaintext, "the plaintext").await?;
    plaintext.flush().await.context("flushing the plaintext")?;
    Ok(total_len)
}

/// [`open_stream_to`] over a source it can read twice: once to prove all of
/// it, once to hand it out. The second pass authenticates again because the
/// source may have changed in between.
pub(crate) async fn open_stream_verified(
    cipher: &Cipher,
    aad: &str,
    sealed: &mut (impl AsyncRead + AsyncSeek + Unpin + ?Sized),
    plaintext: &mut (impl AsyncWrite + Unpin + ?Sized),
) -> Result<u64> {
    let start = sealed.stream_position().await.context("locating the sealed stream")?;
    copy_opened(cipher, aad, sealed, &mut tokio::io::sink(), "nothing").await?;
    sealed
        .seek(SeekFrom::Start(start))
        .await
        .context("rewinding the sealed stream")?;
    open_stream_to(cipher, aad, sealed, plaintext).await
}

/// Reverses [`seal_stream`]. Fails the same ways [`crate::Cipher::open`]
/// does (wrong key, tampered content), plus explicitly on:
/// - a missing/wrong [`STREAM_MAGIC_PREFIX`] (not a stream blob at all, or a plain
///   [`crate::Cipher::seal`]-format one);
/// - a truncated stream (fewer than the header's declared chunk count, or
///   a chunk frame cut off mid-way) — reaching EOF early always surfaces
///   as an error here, never a silently-short output file;
/// - a reordered chunk (each chunk's AAD binds its own index, so a chunk
///   read at position `idx` that was actually sealed at a different index
///   fails to decrypt);
/// - a chunk of another stream, even one of the same length sealed with the
///   same key and AAD (each chunk's AAD binds the stream's id too). A stream
///   written before there were ids opens without this check;
/// - trailing bytes after the last expected chunk (an appended/duplicated
///   chunk) — checked explicitly once the expected chunk count has been
///   read.
///
/// `plaintext_path` is overwritten as chunks open, so most failures show up
/// with some plaintext already there. It is deleted then, and also when the
/// returned future is dropped before finishing.
pub(crate) async fn open_stream(cipher: &Cipher, aad: &str, sealed_path: &Path, plaintext_path: &Path) -> Result<()> {
    // Its length isn't needed, the header says it: opened this way so that a pipe is refused and not waited for.
    let (input, _) = blocking::open_source(sealed_path)
        .await
        .with_context(|| format!("opening {}", sealed_path.display()))?;
    let output = blocking::create(plaintext_path)
        .await
        .with_context(|| format!("creating {}", plaintext_path.display()))?;
    let mut guard = DiscardUnlessComplete {
        path: plaintext_path,
        complete: false,
    };
    // Rebound so that it is dropped, and the file closed, before the guard
    // runs: NFS keeps a file deleted while open, under another name.
    let (mut input, mut output) = (FileReader::new(Arc::new(input)), FileWriter::new(output));

    let total_len = copy_opened(cipher, aad, &mut input, &mut output, plaintext_path.display()).await?;
    // Same reasoning as `seal_stream`'s matching `flush()`: the last
    // `write_all` above can still be taken-but-not-landed at this point,
    // racing the `metadata` check below (and any caller reading
    // `plaintext_path` right after this returns) against a write that
    // hasn't finished.
    output.flush().await?;
    drop(output);

    // Belt-and-suspenders, mirroring `seal_stream`'s own post-write check:
    // every `plain.len()` above was already verified against `total_len`'s
    // accounting before being handed to `write_all`, but that only proves
    // the bytes handed to the writer were correct — not that they actually
    // landed on `plaintext_path`.
    let actual_len = blocking::on_path(plaintext_path, std::fs::metadata)
        .await
        .with_context(|| format!("verifying size of {}", plaintext_path.display()))?
        .len();
    if actual_len != total_len {
        bail!(
            "incomplete write: {} ended up at {actual_len} bytes, expected {total_len}",
            plaintext_path.display()
        );
    }
    guard.complete = true;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/stream.rs"]
mod tests;

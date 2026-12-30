//! Files that are too large to be read or written in one job, a part in each.

use super::{on_path, run_io};
use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// How much of a file a job reads or writes. A part that has to be rescued takes some time to
/// begin, so there mustn't be too many.
const PART: usize = 256 * 1024;

/// `Sync` because the body of a request has to be.
type Job<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + Sync>>;

/// The next part of `file`, of `limit` bytes at most. Empty at its end.
async fn read_part(file: Arc<File>, limit: u64) -> io::Result<Vec<u8>> {
    run_io(move || {
        let limit = limit.min(PART as u64);
        let mut part = Vec::with_capacity(limit as usize);
        file.as_ref().take(limit).read_to_end(&mut part)?;
        Ok(part)
    })
    .await
}

/// Passes on what is left of `file`, and flushes `dest`.
pub(crate) async fn copy_to(file: File, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> io::Result<()> {
    let file = Arc::new(file);
    loop {
        let part = read_part(Arc::clone(&file), u64::MAX).await?;
        if part.is_empty() {
            return dest.flush().await;
        }
        dest.write_all(&part).await?;
    }
}

/// What `add` makes of `sum` with each part of the first `len` bytes of the file at `path`, in order. It runs along with
/// the read, so it may take its time too.
pub(crate) async fn fold_file<T: Send + 'static>(
    path: &Path,
    len: u64,
    mut sum: T,
    add: impl Fn(&mut T, &[u8]) + Copy + Send + 'static,
) -> io::Result<T> {
    let file = Arc::new(on_path(path, File::open).await?);
    let mut left = len;
    while left > 0 {
        let file = Arc::clone(&file);
        let (added, read) = run_io(move || {
            let mut part = Vec::with_capacity(left.min(PART as u64) as usize);
            file.as_ref().take(left.min(PART as u64)).read_to_end(&mut part)?;
            add(&mut sum, &part);
            Ok((sum, part.len() as u64))
        })
        .await?;
        sum = added;
        // Shorter than it was. Whoever sends it notices.
        if read == 0 {
            break;
        }
        left = left.saturating_sub(read);
    }
    Ok(sum)
}

/// Writes to a file. As with `tokio::fs::File`, what a write says is that its bytes were
/// taken: whether they got to the file, only the next call or a flush does.
pub(crate) struct FileWriter {
    file: Arc<File>,
    /// What has been taken for the next job, up to [`PART`].
    taken: Vec<u8>,
    writing: Option<Job<()>>,
}

impl FileWriter {
    pub(crate) fn new(file: File) -> Self {
        FileWriter {
            file: Arc::new(file),
            taken: Vec::new(),
            writing: None,
        }
    }

    /// Waits for the write that is under way.
    fn poll_written(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(writing) = &mut self.writing else {
            return Poll::Ready(Ok(()));
        };
        let written = ready!(writing.as_mut().poll(cx));
        self.writing = None;
        Poll::Ready(written)
    }

    /// Begins to write what has been taken. Only with no other write under way.
    fn begin_write(&mut self) {
        let (file, part) = (Arc::clone(&self.file), std::mem::take(&mut self.taken));
        self.writing = Some(Box::pin(run_io(move || file.as_ref().write_all(&part))));
    }
}

impl AsyncWrite for FileWriter {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        if self.taken.len() >= PART {
            ready!(self.poll_written(cx))?;
            self.begin_write();
        }
        // Also what gets the job going, and tells of its error early.
        if let Poll::Ready(written) = self.poll_written(cx) {
            written?;
        }
        let taken = bytes.len().min(PART - self.taken.len());
        self.taken.extend_from_slice(&bytes[..taken]);
        Poll::Ready(Ok(taken))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_written(cx))?;
        if self.taken.is_empty() {
            return Poll::Ready(Ok(()));
        }
        self.begin_write();
        self.poll_written(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

/// The first `len` bytes of the file at `path`, read as they are sent and again for every
/// attempt. In place of `ByteStream::from_path`, which reads on the pool alone.
pub(crate) fn upload_body(path: PathBuf, len: u64) -> ByteStream {
    ByteStream::new(SdkBody::retryable(move || {
        SdkBody::from_body_1_x(FileBody {
            source: Source::Unopened(path.clone()),
            len,
            left: len,
        })
    }))
}

struct FileBody {
    source: Source,
    len: u64,
    left: u64,
}

enum Source {
    /// Until it is asked for: many of these are made and never sent.
    Unopened(PathBuf),
    Opening(Job<File>),
    Open(Arc<File>),
    Reading(Arc<File>, Job<Vec<u8>>),
    /// At its end, or failed.
    Ended,
}

impl Body for FileBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        loop {
            self.source = match std::mem::replace(&mut self.source, Source::Ended) {
                Source::Unopened(path) => Source::Opening(Box::pin(async move { on_path(&path, File::open).await })),
                Source::Opening(mut opening) => match opening.as_mut().poll(cx) {
                    Poll::Ready(file) => Source::Open(Arc::new(file?)),
                    Poll::Pending => {
                        self.source = Source::Opening(opening);
                        return Poll::Pending;
                    }
                },
                Source::Open(file) if self.left > 0 => {
                    let reading = read_part(Arc::clone(&file), self.left);
                    Source::Reading(file, Box::pin(reading))
                }
                Source::Reading(file, mut reading) => match reading.as_mut().poll(cx) {
                    Poll::Ready(part) => {
                        let part = part?;
                        // Short of its length, which whoever sends it notices.
                        if part.is_empty() {
                            return Poll::Ready(None);
                        }
                        self.left = self.left.saturating_sub(part.len() as u64);
                        self.source = Source::Open(file);
                        return Poll::Ready(Some(Ok(Frame::data(part.into()))));
                    }
                    Poll::Pending => {
                        self.source = Source::Reading(file, reading);
                        return Poll::Pending;
                    }
                },
                Source::Open(_) | Source::Ended => return Poll::Ready(None),
            };
        }
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len)
    }
}

//! Files that are too large to be read in one job, a part in each.

use super::{PART, ends_at, read_part, run_io};
use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use md5::{Digest, Md5};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// `Sync` because the body of a request has to be.
type Job<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + Sync>>;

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

/// What `add` makes of `sum` with each part of the first `len` bytes of `file`, in order. It runs along with the read,
/// so it may take its time too.
pub(crate) async fn fold_file<T: Send + 'static>(
    file: Arc<File>,
    len: u64,
    mut sum: T,
    add: impl Fn(&mut T, &[u8]) + Copy + Send + 'static,
) -> io::Result<T> {
    let mut at = 0;
    while at < len {
        let file = Arc::clone(&file);
        let (added, read) = run_io(move || {
            let mut part = vec![0; (len - at).min(PART as u64) as usize];
            let read = loop {
                match file.read_at(&mut part, at) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    read => break read?,
                }
            };
            add(&mut sum, &part[..read]);
            Ok((sum, read as u64))
        })
        .await?;
        sum = added;
        // Shorter than it was. Whoever sends it notices.
        if read == 0 {
            break;
        }
        at += read;
    }
    Ok(sum)
}

/// The first `len` bytes of `file`, read as they are sent and again for every attempt. In place of
/// `ByteStream::from_path`, which reads on the pool alone and opens the path anew each time.
///
/// Fails, and sets `changed`, instead of passing on the last part of a file that isn't `len` bytes long any more.
pub(crate) fn upload_body(
    file: Arc<File>,
    len: u64,
    changed: Arc<AtomicBool>,
    passed_on: Option<PassedOn>,
) -> ByteStream {
    ByteStream::new(SdkBody::retryable(move || {
        let mut body = FileBody {
            file: Arc::clone(&file),
            changed: Arc::clone(&changed),
            len,
            left: len,
            reading: None,
            digest: passed_on.as_ref().map(|_| Md5::new()),
            passed_on: passed_on.clone(),
        };
        // Nobody asks an empty one for a part.
        body.tell_if_done();
        SdkBody::from_body_1_x(body)
    }))
}

/// The MD5 of what the last attempt of an [`upload_body`] passed on, once that was all of it. Taken on the way, as the
/// file would have to be read twice otherwise, and may be another one the second time.
#[derive(Clone, Default)]
pub(crate) struct PassedOn(Arc<Mutex<Option<[u8; 16]>>>);

impl PassedOn {
    pub(crate) fn md5(&self) -> Option<[u8; 16]> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, md5: [u8; 16]) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(md5);
    }
}

/// What is read of a file for one frame, and the digest up to there.
type Part = (Vec<u8>, Option<Md5>);

/// The part of `file` that has `left` bytes to go of `len`. `None` if the file changed its length.
async fn body_part(file: Arc<File>, len: u64, left: u64, mut digest: Option<Md5>) -> io::Result<Option<Part>> {
    run_io(move || {
        let mut part = vec![0; left.min(PART as u64) as usize];
        match file.read_exact_at(&mut part, len - left) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        if part.len() as u64 == left && !ends_at(&file, len)? {
            return Ok(None);
        }
        if let Some(digest) = &mut digest {
            digest.update(&part);
        }
        Ok(Some((part, digest)))
    })
    .await
}

struct FileBody {
    file: Arc<File>,
    changed: Arc<AtomicBool>,
    len: u64,
    left: u64,
    reading: Option<Job<Option<Part>>>,
    /// Of what was passed on, if it has to be told.
    digest: Option<Md5>,
    passed_on: Option<PassedOn>,
}

impl FileBody {
    fn tell_if_done(&mut self) {
        if self.left == 0
            && let (Some(passed_on), Some(digest)) = (&self.passed_on, self.digest.take())
        {
            passed_on.set(digest.finalize().into());
        }
    }
}

impl Body for FileBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = &mut *self;
        if this.left == 0 {
            return Poll::Ready(None);
        }
        let (file, len, left) = (&this.file, this.len, this.left);
        let digest = &mut this.digest;
        let reading = this
            .reading
            .get_or_insert_with(|| Box::pin(body_part(Arc::clone(file), len, left, digest.take())));
        let part = ready!(reading.as_mut().poll(cx));
        this.reading = None;
        let Some((part, digest)) = part? else {
            this.changed.store(true, Ordering::Relaxed);
            return Poll::Ready(Some(Err(io::Error::other("the source changed while it was sent"))));
        };
        this.digest = digest;
        this.left -= part.len() as u64;
        this.tell_if_done();
        Poll::Ready(Some(Ok(Frame::data(part.into()))))
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len)
    }
}

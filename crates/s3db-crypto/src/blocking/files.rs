//! Files that are too large to be read or written in one job, a part in each.

use super::run_io;
use std::fs::File;
use std::io::{self, Read, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// How much of a file a job reads or writes. A part that has to be rescued takes some time to
/// begin, so there mustn't be too many.
pub const PART: usize = 256 * 1024;

/// `Sync` because the body of a request has to be.
type Job<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + Sync>>;

/// The next part of `file`, of `limit` bytes and [`PART`] at most. Empty at its end.
pub async fn read_part(file: Arc<File>, limit: u64) -> io::Result<Vec<u8>> {
    run_io(move || {
        let limit = limit.min(PART as u64);
        let mut part = Vec::with_capacity(limit as usize);
        file.as_ref().take(limit).read_to_end(&mut part)?;
        Ok(part)
    })
    .await
}

/// Reads a file from where it is.
pub struct FileReader {
    file: Arc<File>,
    /// What has been read, and how much of it was passed on.
    part: Vec<u8>,
    passed_on: usize,
    reading: Option<Job<Vec<u8>>>,
}

impl FileReader {
    pub fn new(file: File) -> Self {
        FileReader {
            file: Arc::new(file),
            part: Vec::new(),
            passed_on: 0,
            reading: None,
        }
    }
}

impl AsyncRead for FileReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, into: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if into.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.passed_on == this.part.len() {
            let file = &this.file;
            let reading = this
                .reading
                .get_or_insert_with(|| Box::pin(read_part(Arc::clone(file), PART as u64)));
            let read = ready!(reading.as_mut().poll(cx));
            this.reading = None;
            (this.part, this.passed_on) = (read?, 0);
        }
        // Nothing at the end of the file.
        let left = &this.part[this.passed_on..];
        let passed_on = left.len().min(into.remaining());
        into.put_slice(&left[..passed_on]);
        this.passed_on += passed_on;
        Poll::Ready(Ok(()))
    }
}

/// Writes to a file. As with `tokio::fs::File`, what a write says is that its bytes were
/// taken: whether they got to the file, only the next call or a flush does.
pub struct FileWriter {
    file: Arc<File>,
    /// What has been taken for the next job, up to [`PART`].
    taken: Vec<u8>,
    writing: Option<Job<()>>,
}

impl FileWriter {
    pub fn new(file: File) -> Self {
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

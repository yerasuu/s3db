//! Files that are too large to be read or written in one job, a part in each.

use super::{nap, on_path, run_io};
use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileExt, FileTypeExt, OpenOptionsExt};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::thread;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// How much of a file a job reads or writes. A part that has to be rescued takes some time to
/// begin, so there mustn't be too many.
pub const PART: usize = 256 * 1024;

/// Has the kernel answer at once when a pipe or a device isn't ready, which means nothing for a file. Linux gives it
/// another value on a few architectures.
const O_NONBLOCK: i32 = if cfg!(any(
    target_arch = "mips",
    target_arch = "mips32r6",
    target_arch = "mips64",
    target_arch = "mips64r6"
)) {
    0o200
} else if cfg!(any(target_arch = "sparc", target_arch = "sparc64")) {
    0x4000
} else {
    0o4000
};
/// The error of opening a pipe that nobody has open to read, with [`O_NONBLOCK`].
const ENXIO: i32 = 6;
/// How long a job stays with a pipe that was being read a moment ago: it is ready again much sooner than after a nap.
const LINGER: Duration = Duration::from_millis(5);
const BLINK: Duration = Duration::from_micros(100);
/// The most naps in a row between two tries.
const MAX_NAPS: u32 = 16;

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

/// Opens the file that an upload or a stream reads, and says how long it is. Anything but a regular file is an
/// [`io::ErrorKind::InvalidInput`]: a pipe or a device has no length to tell, and would pass for empty.
pub async fn open_source(path: &Path) -> io::Result<(File, u64)> {
    on_path(path, |path| {
        let not_a_file = || io::Error::new(io::ErrorKind::InvalidInput, "not a regular file");
        // Without it, opening a pipe waits for somebody to write to it.
        let file = match OpenOptions::new().read(true).custom_flags(O_NONBLOCK).open(&path) {
            Ok(file) => file,
            // Such as a socket, which can't be opened at all.
            Err(_) if std::fs::metadata(&path).is_ok_and(|found| !found.is_file()) => return Err(not_a_file()),
            Err(e) => return Err(e),
        };
        // Of what was opened: the path may name something else by now.
        let found = file.metadata()?;
        if !found.is_file() {
            return Err(not_a_file());
        }
        Ok((file, found.len()))
    })
    .await
}

/// Whether `file` still ends after `len` bytes. Not so if it grew or shrank since [`open_source`], nor for the files of
/// `/proc`, which say they are empty. Blocks.
pub fn ends_at(file: &File, len: u64) -> io::Result<bool> {
    Ok(file.metadata()?.len() == len && file.read_at(&mut [0], len)? == 0)
}

/// `tokio::fs::File::create` of a file that is there already, but for pipes: it waits without a thread until somebody opens the other end, and what it
/// returns is for [`FileWriter`] alone, as a write to it doesn't wait. A file that `check` turns down is left as it was.
pub async fn create(
    path: &Path,
    check: impl Fn(&File, &Metadata) -> io::Result<()> + Clone + Send + 'static,
) -> io::Result<File> {
    let mut naps = 1;
    loop {
        let check = check.clone();
        let opened = on_path(path, move |path| {
            let mut options = OpenOptions::new();
            // Not emptied by opening it: `check` comes first. Nor created: what gets here is
            // there, and a name that leads elsewhere by now must not leave a file behind.
            options.write(true).custom_flags(O_NONBLOCK);
            let opened = match options.open(&path) {
                // Also what a socket says, and always will.
                Err(e)
                    if e.raw_os_error() == Some(ENXIO)
                        && std::fs::metadata(&path).is_ok_and(|found| found.file_type().is_fifo()) =>
                {
                    return Ok(None);
                }
                opened => opened?,
            };
            let found = opened.metadata()?;
            check(&opened, &found)?;
            // A pipe or a device has nothing to empty.
            if found.is_file() && found.len() != 0 {
                opened.set_len(0)?;
            }
            Ok(Some(opened))
        });
        if let Some(file) = opened.await? {
            return Ok(file);
        }
        take_naps(&mut naps).await?;
    }
}

/// Each time for longer.
async fn take_naps(naps: &mut u32) -> io::Result<()> {
    for _ in 0..*naps {
        nap().await?;
    }
    *naps = (*naps * 2).min(MAX_NAPS);
    Ok(())
}

/// Writes all of `part`. While a pipe from [`create`] is full no job waits for whoever reads it, who may be waiting for
/// one of ours: with every thread taken that way nothing would go on.
async fn write_part(file: Arc<File>, mut part: Vec<u8>) -> io::Result<()> {
    let (mut written, mut naps) = (0, 1);
    loop {
        let (file, before) = (Arc::clone(&file), written);
        (part, written) =
            run_io(move || write_while_ready(&file, &part, before).map(|written| (part, written))).await?;
        if written == part.len() {
            return Ok(());
        }
        if written > before {
            naps = 1;
        }
        take_naps(&mut naps).await?;
    }
}

/// Writes what is left of `part` after `written`, until `file` takes no more. Returns how much is written then.
fn write_while_ready(mut file: &File, part: &[u8], mut written: usize) -> io::Result<usize> {
    // Not before it took something: those that nobody reads would share out the threads.
    let mut last_taken = None;
    while written < part.len() {
        match file.write(&part[written..]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(taken) => {
                written += taken;
                last_taken = Some(Instant::now());
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if last_taken.is_none_or(|at| at.elapsed() >= LINGER) {
                    break;
                }
                thread::sleep(BLINK);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(written)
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
    pub fn new(file: Arc<File>) -> Self {
        FileReader {
            file,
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
        self.writing = Some(Box::pin(write_part(file, part)));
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

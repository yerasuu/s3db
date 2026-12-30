//! A process may die at any point of creating the file of its queue. What it leaves is nobody's debt, but
//! only if the file itself shows that nothing was queued in it.

use redb::{BackendError, StorageBackend, backends::FileBackend};
use s3db::{Backend, LocalBackend, LocalEngine, LocalParams, RecoveryReport, SpooledBackend};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

/// A file that takes no more changes after the first `left`, as when its process is killed.
#[derive(Debug)]
struct Stops {
    file: FileBackend,
    left: AtomicUsize,
}

impl Stops {
    fn goes_on(&self) -> Result<(), BackendError> {
        self.left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
            .map(|_| ())
            .map_err(|_| BackendError::Io(std::io::Error::other("killed")))
    }
}

impl StorageBackend for Stops {
    fn len(&self) -> Result<u64, BackendError> {
        self.file.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.file.read(offset, out)
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.goes_on()?;
        self.file.set_len(len)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        self.goes_on()
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.goes_on()?;
        self.file.write(offset, data)
    }
}

/// Whether the file was finished.
fn create(path: &Path, changes: usize) -> bool {
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path);
    let stops = Stops {
        file: FileBackend::new(file.unwrap()),
        left: AtomicUsize::new(changes),
    };
    redb::Builder::new().create_with_backend(stops).is_ok()
}

fn age(path: &Path) {
    let file = std::fs::File::options().write(true).open(path).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
}

fn store(dir: &Path) -> Arc<dyn Backend> {
    let root = dir.join("store").to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)))
}

fn spool_files(spool: &Path) -> Vec<PathBuf> {
    let paths = std::fs::read_dir(spool).unwrap().map(|entry| entry.unwrap().path());
    paths.filter(|path| path.is_file()).collect()
}

#[tokio::test]
async fn a_file_that_was_never_finished_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let backend = SpooledBackend::new(store(dir.path()), &spool);
    let mut half_made = 0;
    for changes in 0.. {
        let path = spool.join(format!("{changes:032x}.redb"));
        let is_finished = create(&path, changes);
        age(&path);
        let report = backend.recover_pending().await.unwrap();
        assert_eq!(report, RecoveryReport::default(), "after {changes} changes");
        assert_eq!(spool_files(&spool), [] as [PathBuf; 0], "after {changes} changes");
        if is_finished {
            break;
        }
        half_made += 1;
    }
    assert!(half_made > 2, "{half_made}");
}

/// The start of a file may be what is damaged, and the writes be there.
#[tokio::test]
async fn a_file_that_may_hold_a_write_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let model = dir.path().join("model");
    let dead = SpooledBackend::new(store.clone(), &model);
    dead.enqueue("k", b"value".to_vec(), None).await.unwrap();
    drop(dead);
    let whole = std::fs::read(&spool_files(&model)[0]).unwrap();
    let mut without_magic = whole.clone();
    without_magic[..9].fill(0);
    let mut without_header = whole.clone();
    without_header[..4096].fill(0);
    let mut one_byte = vec![0; whole.len()];
    *one_byte.last_mut().unwrap() = 1;
    let mut one_byte_of_header = vec![0; whole.len()];
    one_byte_of_header[4000] = 1;
    let cut = whole[..4096].to_vec();
    for (name, contents) in [
        ("magic", without_magic),
        ("header", without_header),
        ("byte", one_byte),
        ("header-byte", one_byte_of_header),
        ("cut", cut),
    ] {
        let spool = dir.path().join(name);
        std::fs::create_dir(&spool).unwrap();
        let file = spool.join("00.redb");
        std::fs::write(&file, &contents).unwrap();
        let backend = SpooledBackend::new(store.clone(), &spool);
        for sweep in 0..2 {
            age(&file);
            let report = backend.recover_pending().await.unwrap();
            assert_eq!(report.still_pending, 1, "{name}, sweep {sweep}");
            assert!(std::fs::read(&file).unwrap() == contents, "{name}, sweep {sweep}");
        }
    }
}

/// It is made where it can block, which goes on whether or not anybody still waits for it.
#[tokio::test]
async fn a_caller_that_leaves_while_the_file_is_created_leaves_no_other_one() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let backend = SpooledBackend::new(store(dir.path()), &spool);
    {
        let mut first = std::pin::pin!(backend.enqueue("k", b"first".to_vec(), None));
        assert!(futures::poll!(&mut first).is_pending());
    }
    backend.enqueue("k", b"value".to_vec(), None).await.unwrap();
    // The file that was asked for first would be there by now.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let queues = |path: &PathBuf| path.extension().is_some_and(|extension| extension == "redb");
    let files = spool_files(&spool).into_iter().filter(queues).count();
    assert_eq!(files, 1);
}

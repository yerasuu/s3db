//! A bucket, and a spool directory that several processes share: which of them has queued a write.

use s3db::{LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub fn store(dir: &Path) -> Arc<LocalBackend> {
    let bucket = dir.join("store").to_string_lossy().into_owned();
    let params = LocalParams::new(bucket, LocalEngine::Redb);
    Arc::new(LocalBackend::new(&params))
}

pub fn spooled(store: &Arc<LocalBackend>, dir: &Path) -> Arc<SpooledBackend> {
    Arc::new(SpooledBackend::new(store.clone(), dir.join("spool")))
}

/// So that the files of processes that are gone can be adopted.
fn age_files(dir: &Path) {
    for entry in std::fs::read_dir(dir.join("spool")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "redb") {
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
        }
    }
}

/// Whose queue has the write.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Queue {
    Own,
    /// Of a process that is gone, long enough ago to be adopted.
    Gone,
    /// Of another one that goes on.
    Running,
}

pub const QUEUES: [Queue; 3] = [Queue::Own, Queue::Gone, Queue::Running];

impl Queue {
    /// The backend to work with, and the one that delivers the write, which may be the same.
    pub async fn with(
        self,
        store: &Arc<LocalBackend>,
        dir: &Path,
        (key, body, etag): (&str, Vec<u8>, Option<&str>),
    ) -> [Arc<SpooledBackend>; 2] {
        let backend = spooled(store, dir);
        let other = if self == Queue::Own {
            backend.clone()
        } else {
            spooled(store, dir)
        };
        other.enqueue(key, body, etag).await.unwrap();
        if self == Queue::Gone {
            drop(other);
            age_files(dir);
            return [backend.clone(), backend];
        }
        [backend, other]
    }
}

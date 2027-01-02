//! The log that a spool keeps for a key, in its `order` directory, doesn't grow with all that was ever queued while
//! another process has a queue in the directory, and compacting it loses nothing that a queued write needs.

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

struct Setup {
    dir: tempfile::TempDir,
    store: Arc<dyn Backend>,
}

impl Setup {
    fn new() -> Setup {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("data").to_string_lossy().into_owned();
        let store = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
        Setup { dir, store }
    }

    /// As another process would open it: a queue of its own in the same directory.
    fn process(&self) -> SpooledBackend {
        SpooledBackend::new(Arc::clone(&self.store), self.dir.path().join("spool"))
    }

    /// One that keeps a queue file in the directory, so that no sweep of another forgets the order of anything.
    async fn long_running(&self) -> SpooledBackend {
        let process = self.process();
        process.enqueue("other", b"value".to_vec(), None).await.unwrap();
        process
    }

    fn log_len(&self) -> u64 {
        let hash: String = Sha256::digest("k").iter().map(|byte| format!("{byte:02x}")).collect();
        let order: PathBuf = Path::new(self.dir.path()).join("spool/order");
        std::fs::metadata(order.join(format!("{hash}.log"))).unwrap().len()
    }

    async fn etag(&self) -> String {
        self.store.get("k").await.unwrap().1.unwrap()
    }
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
#[tokio::test]
async fn the_log_of_a_key_stays_short_next_to_a_long_running_process() {
    let setup = Setup::new();
    let _live = setup.long_running().await;
    let writer = setup.process();
    assert_eq!(
        setup.store.put_cas("k", b"first".to_vec(), None).await.unwrap(),
        Cas::Ok
    );

    for n in 0..150u32 {
        let etag = setup.etag().await;
        writer
            .enqueue("k", n.to_be_bytes().to_vec(), Some(&etag))
            .await
            .unwrap();
        let report = writer.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.set_aside), (1, 0), "{n}: {report:?}");
    }
    assert!(setup.log_len() < 24 * 1024, "{} bytes", setup.log_len());

    // Writes that aren't queued are recorded there too.
    for n in 0..1500u32 {
        let etag = setup.etag().await;
        let put = writer.put_cas("k", n.to_be_bytes().to_vec(), Some(&etag)).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    assert!(setup.log_len() < 24 * 1024, "{} bytes", setup.log_len());
}
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// Of many updates queued on the same version, each goes over the one before it, and one that another process queued
/// last goes over them all. What it takes to tell must stay.
#[tokio::test]
async fn a_write_queued_in_another_process_still_goes_over_the_others_once_the_log_is_compacted() {
    let setup = Setup::new();
    assert_eq!(
        setup.store.put_cas("k", b"first".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    let first = setup.etag().await;
    let writer = setup.process();
    for n in 0..150u32 {
        writer
            .enqueue("k", n.to_be_bytes().to_vec(), Some(&first))
            .await
            .unwrap();
    }
    let live = setup.process();
    live.enqueue("k", b"last".to_vec(), Some(&first)).await.unwrap();

    let report = writer.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.set_aside), (150, 0), "{report:?}");
    assert_eq!(setup.store.get("k").await.unwrap().0, 149u32.to_be_bytes());
    assert!(setup.log_len() < 24 * 1024, "{} bytes", setup.log_len());

    let report = live.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.set_aside), (1, 0), "{report:?}");
    assert_eq!(setup.store.get("k").await.unwrap().0, b"last");
}
}

/// A write that expects a version from the middle of those that went over each other: what it takes to get down to
/// that version has to stay.
#[tokio::test]
async fn the_way_back_to_what_a_queued_write_expects_stays() {
    let setup = Setup::new();
    assert_eq!(
        setup.store.put_cas("k", b"first".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    let first = setup.etag().await;
    let _live = setup.long_running().await;
    let writer = setup.process();
    let queue = async |range: std::ops::Range<u32>| {
        for n in range {
            writer
                .enqueue("k", n.to_be_bytes().to_vec(), Some(&first))
                .await
                .unwrap();
        }
    };
    queue(0..10).await;
    assert_eq!(writer.recover_pending().await.unwrap().resolved, 10);
    // What a caller reads here.
    let middle = setup.etag().await;
    queue(10..150).await;
    let live = setup.process();
    live.enqueue("k", b"last".to_vec(), Some(&middle)).await.unwrap();

    assert_eq!(writer.recover_pending().await.unwrap().resolved, 140);
    let report = live.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.set_aside), (1, 0), "{report:?}");
    assert_eq!(setup.store.get("k").await.unwrap().0, b"last");
}

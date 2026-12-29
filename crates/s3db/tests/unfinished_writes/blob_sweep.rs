//! Orphan sweeps that run while a blob is being written: whatever the order, a blob that
//! was reported stored can be read, and one that was there before isn't lost.
//!
//! The age of an upload comes from the clock, so each test waits for the minimum age, once
//! for all its cases.

use crate::store::Store;
use futures::future::join_all;
use s3db::{Backend, Blob, Cas, Cipher, CipherAlgorithm, ErrorKind, MIN_ORPHAN_PART_AGE, SweepReport, list_all_keys};
use std::sync::Arc;
use std::time::Duration;

static FILES: Blob = Blob::new("files").with_part_bytes(4);
const OLD: &[u8] = b"the old value";
const NEW: &[u8] = b"the new one";
/// More than any write here sends.
const REQUESTS: std::ops::Range<usize> = 0..24;

struct Setup {
    store: Arc<Store>,
    backend: Arc<dyn Backend>,
    cipher: Arc<Cipher>,
}

impl Setup {
    /// With the blob `a` there already if `has_old`.
    async fn new(has_old: bool) -> Setup {
        let store = Arc::new(Store::default());
        let setup = Setup {
            backend: store.clone(),
            store,
            cipher: Arc::new(Cipher::from_key(&[7; 32], CipherAlgorithm::default())),
        };
        if has_old {
            assert_eq!(setup.put(OLD, None).await.unwrap(), Cas::Ok);
        }
        setup
    }

    async fn put(&self, body: &[u8], etag: Option<&str>) -> anyhow::Result<Cas> {
        FILES.put(self.store.as_ref(), &self.cipher, "a", body, etag).await
    }

    async fn read(&self) -> Option<Vec<u8>> {
        FILES.get(&self.backend, &self.cipher, "a").await.unwrap().0
    }

    async fn etag(&self) -> Option<String> {
        FILES.head(self.store.as_ref(), &self.cipher, "a").await.unwrap().1
    }

    async fn sweep(&self) -> SweepReport {
        FILES
            .sweep_all_orphan_parts(self.store.as_ref(), &self.cipher, MIN_ORPHAN_PART_AGE)
            .await
            .unwrap()
    }

    /// Everything next to the parts in use.
    async fn leftovers(&self) -> Vec<String> {
        let manifest = FILES.head(self.store.as_ref(), &self.cipher, "a").await.unwrap().0;
        let live = manifest.map(|manifest| manifest.generation).unwrap_or_default();
        let mut keys = list_all_keys(self.store.as_ref(), "files/.parts/").await.unwrap();
        keys.retain(|key| live.is_empty() || !key.contains(&live) || key.ends_with("/mark"));
        keys
    }
}

async fn wait_min_age() {
    tokio::time::sleep(MIN_ORPHAN_PART_AGE + Duration::from_millis(500)).await;
}

/// A whole sweep in the middle of one request of a write. Whether it removed anything, or
/// nothing if the write has no such request.
async fn sweep_during(request: usize, has_landed: bool, replaces: bool) -> Option<bool> {
    let when = format!("request {request}, landed: {has_landed}, replaces: {replaces}");
    let s = Setup::new(replaces).await;
    let etag = s.etag().await;
    s.store.hold_nth(request, has_landed);
    let mut put = Box::pin(s.put(NEW, etag.as_deref()));
    tokio::select! {
        _ = &mut put => return None,
        () = s.store.wait_held() => {}
    }
    wait_min_age().await;
    let removed = s.sweep().await.confirmed > 0;
    if replaces {
        let there = s.read().await;
        assert!([Some(OLD), Some(NEW)].contains(&there.as_deref()), "{when}");
    }
    s.store.let_go();
    assert_eq!(put.await.unwrap(), Cas::Ok, "{when}");
    assert_eq!(s.read().await.as_deref(), Some(NEW), "{when}");
    assert_eq!(s.leftovers().await, Vec::<String>::new(), "{when}");
    Some(removed)
}

#[tokio::test]
async fn a_sweep_at_any_point_of_a_write_loses_nothing() {
    for_every_point(async |request, has_landed| {
        let (created, replaced) = tokio::join!(
            sweep_during(request, has_landed, false),
            sweep_during(request, has_landed, true)
        );
        let both = [created, replaced];
        both.iter().any(Option::is_some).then_some(both.contains(&Some(true)))
    })
    .await;
}

/// Runs `case` for each request of a write, held before and after it is done, all at once.
async fn for_every_point(case: impl AsyncFn(usize, bool) -> Option<bool>) {
    let case = &case;
    let points = REQUESTS.flat_map(|request| [(request, false), (request, true)]);
    let outcomes = join_all(points.map(|(request, has_landed)| case(request, has_landed))).await;
    assert!(outcomes.contains(&Some(true)), "no sweep removed anything");
    assert_eq!(
        outcomes.last(),
        Some(&None),
        "a write has more requests than were tried"
    );
}

/// The writer dies instead, and the blob that was there is whole whatever is left of the
/// new one. What was kept in case the manifest still landed goes once it can't.
#[tokio::test]
async fn a_write_cut_off_at_any_point_leaves_the_blob_that_was_there() {
    for_every_point(async |request, has_landed| {
        let when = format!("request {request}, landed: {has_landed}");
        let s = Setup::new(true).await;
        let etag = s.etag().await;
        s.store.hold_nth(request, has_landed);
        tokio::select! {
            _ = s.put(NEW, etag.as_deref()) => return None,
            () = s.store.wait_held() => {}
        }
        wait_min_age().await;
        let removed = s.sweep().await.confirmed > 0;
        let there = s.read().await;
        assert!([Some(OLD), Some(NEW)].contains(&there.as_deref()), "{when}");

        let etag = s.etag().await;
        assert_eq!(s.put(NEW, etag.as_deref()).await.unwrap(), Cas::Ok, "{when}");
        assert!(s.sweep().await.is_complete(), "{when}");
        assert_eq!(s.read().await.as_deref(), Some(NEW), "{when}");
        assert_eq!(s.leftovers().await, Vec::<String>::new(), "{when}");
        Some(removed)
    })
    .await;
}

/// Parts that go every time, as sweeps with too short an age take them, are an error and
/// not a blob without them.
#[tokio::test]
async fn an_upload_swept_every_time_is_an_error() {
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let in_use = list_all_keys(s.store.as_ref(), "files/.parts/").await.unwrap();
    let sweeps = async {
        loop {
            s.store.hold_write("/0001", false);
            s.store.wait_held().await;
            let mut parts = list_all_keys(s.store.as_ref(), "files/.parts/").await.unwrap();
            parts.retain(|key| !in_use.contains(key));
            let _ = s.store.delete_many(&parts).await.unwrap();
            s.store.let_go();
        }
    };
    let failed = tokio::select! {
        // The first write has to be held before it is made.
        biased;
        () = sweeps => unreachable!(),
        put = s.put(NEW, etag.as_deref()) => put.unwrap_err(),
    };
    assert_eq!(ErrorKind::of(&failed), ErrorKind::Conflict, "{failed:#}");
    assert_eq!(s.read().await.as_deref(), Some(OLD));
    assert_eq!(s.leftovers().await, Vec::<String>::new());
}

/// Without its mark nothing says whether a write has ended.
#[tokio::test]
async fn parts_with_a_damaged_mark_are_kept_and_reported() {
    let s = Setup::new(false).await;
    let mark = "files/.parts/a/0000000000001-deadbeef/mark";
    for key in [mark, "files/.parts/a/0000000000001-deadbeef/0000"] {
        let stored = s.store.put_cas(key, b"garbage".to_vec(), None).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }
    let one = FILES.sweep_orphan_parts(s.store.as_ref(), &s.cipher, "a", MIN_ORPHAN_PART_AGE);
    for report in [one.await.unwrap(), s.sweep().await] {
        assert_eq!((report.confirmed, report.is_complete()), (0, false));
        let keys: Vec<_> = report.unreadable.iter().map(|object| object.key.as_str()).collect();
        assert_eq!(keys, [mark]);
    }
    assert_eq!(s.leftovers().await.len(), 2);
}

use crate::faulty::{Fault, Faulty, Op};
use s3db::ErrorKind;
use s3db::MIN_ORPHAN_PART_AGE;
use s3db::{Backend, Blob, BlobManifest, Cas, Cipher, list_all_keys, put_json};
use std::sync::Arc;
use tokio::sync::oneshot;

const DOCS: Blob = Blob::new("docs");
const MANIFEST: &str = "docs/a.json";
/// `a/2024-05` has a component that starts like a generation id does.
const NESTED: [&str; 2] = ["a/b", "a/2024-05"];

async fn put(backend: &Faulty, cipher: &Cipher, name: &str) {
    let cas = DOCS.put(backend, cipher, name, name.as_bytes(), None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn read(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, name: &str) -> Option<Vec<u8>> {
    let backend: Arc<dyn Backend> = backend.clone();
    DOCS.get(&backend, cipher, name).await.unwrap().0
}

/// A part no manifest names, written long ago.
async fn orphan(backend: &Faulty, name: &str) -> String {
    let key = format!("docs/.parts/{name}/0000000000001-deadbeef/0000");
    assert_eq!(backend.put_cas(&key, b"orphan".to_vec(), None).await.unwrap(), Cas::Ok);
    key
}

#[tokio::test]
async fn deleting_a_blob_leaves_the_ones_nested_under_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;
    for name in NESTED {
        put(&backend, &cipher, name).await;
    }

    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());

    assert_eq!(read(&backend, &cipher, "a").await, None);
    for name in NESTED {
        assert_eq!(read(&backend, &cipher, name).await.as_deref(), Some(name.as_bytes()));
    }
    let parts = list_all_keys(backend.as_ref(), "docs/.parts/a/").await.unwrap();
    assert_eq!(parts.len(), NESTED.len(), "{parts:?}");
}

#[tokio::test]
async fn a_blob_whose_manifest_was_not_deleted_keeps_its_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;

    backend.next(Op::DeleteCas, MANIFEST, Fault::Fail);
    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.is_err());
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"a"[..]));

    // The manifest went and the reply didn't: nothing names the parts any more.
    backend.next(Op::DeleteCas, MANIFEST, Fault::LandThenFail);
    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());
    assert_eq!(
        list_all_keys(backend.as_ref(), "docs/").await.unwrap(),
        Vec::<String>::new()
    );
}

/// The put has its parts stored when the delete starts, and publishes its
/// manifest once the delete is over: until then nothing shows they are in use.
#[tokio::test]
async fn a_put_that_publishes_after_the_delete_keeps_its_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;
    let (old, _) = DOCS.head(backend.as_ref(), &cipher, "a").await.unwrap();

    let (parts_stored, wait_for_parts) = oneshot::channel();
    let (deleted, wait_for_delete) = oneshot::channel();
    let publish = async move {
        parts_stored.send(()).unwrap();
        wait_for_delete.await.unwrap();
    };
    backend.next(Op::Put, MANIFEST, Fault::After(Box::pin(publish)));
    let (writer, writer_cipher) = (backend.clone(), cipher.clone());
    let writer = tokio::spawn(async move { DOCS.put(writer.as_ref(), &writer_cipher, "a", b"new", None).await });
    wait_for_parts.await.unwrap();

    let report = DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    assert!(report.is_complete() && report.confirmed == 1, "{report:?}");
    let old_parts = format!("docs/.parts/a/{}/", old.unwrap().generation);
    assert!(list_all_keys(backend.as_ref(), &old_parts).await.unwrap().is_empty());

    deleted.send(()).unwrap();
    assert_eq!(writer.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"new"[..]));
}

/// The delete meets a newer blob than the one it read, and takes that one.
#[tokio::test]
async fn a_delete_that_loses_to_an_overwrite_deletes_what_that_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;

    let (writer, writer_cipher) = (backend.sibling(), cipher.clone());
    let overwrite = async move {
        let (_, etag) = DOCS.head(writer.as_ref(), &writer_cipher, "a").await.unwrap();
        let cas = DOCS
            .put(writer.as_ref(), &writer_cipher, "a", b"new", etag.as_deref())
            .await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, MANIFEST, Fault::After(Box::pin(overwrite)));

    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());
    assert!(list_all_keys(backend.as_ref(), "docs/").await.unwrap().is_empty());
}

/// A damaged manifest must not make its blob undeletable, and one naming a
/// nested blob as its generation must not take that blob's parts along.
#[tokio::test]
async fn a_blob_with_a_broken_or_forged_manifest_is_deleted_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let cipher = Arc::new(Cipher::disabled());
    put(&backend, &cipher, "a/b").await;
    let forged = {
        let mut built = BlobManifest::default();
        built.generation = "b".to_string();
        built
    };
    assert_eq!(
        put_json(backend.as_ref(), MANIFEST, &forged, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());
    assert_eq!(
        backend.put_cas(MANIFEST, b"damaged".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());

    assert_eq!(DOCS.list_names(backend.as_ref()).await.unwrap(), ["a/b"]);
    assert_eq!(read(&backend, &cipher, "a/b").await.as_deref(), Some(&b"a/b"[..]));
}

#[tokio::test]
async fn the_orphan_sweep_reaches_nested_names_and_spares_live_ones() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    for name in NESTED {
        put(&backend, &cipher, name).await;
    }
    let mut orphans = Vec::new();
    for name in ["a", "a/b", "x/y/z"] {
        orphans.push(orphan(&backend, name).await);
    }

    let report = DOCS
        .sweep_orphan_parts(backend.as_ref(), &cipher, "a", MIN_ORPHAN_PART_AGE)
        .await
        .unwrap();
    assert_eq!(report.confirmed, 1, "only the part of `a` itself");
    let report = DOCS
        .sweep_all_orphan_parts(backend.as_ref(), &cipher, MIN_ORPHAN_PART_AGE)
        .await
        .unwrap();
    assert_eq!(report.confirmed, 2);

    for key in orphans {
        assert_eq!(backend.get(&key).await.unwrap().1, None, "{key}");
    }
    for name in NESTED {
        assert_eq!(read(&backend, &cipher, name).await.as_deref(), Some(name.as_bytes()));
    }
}

#[tokio::test]
async fn the_orphan_sweep_reports_a_bad_blob_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "z").await;
    let kept = [orphan(&backend, "a").await, orphan(&backend, "b").await];
    let damaged = backend.put_cas(MANIFEST, b"damaged".to_vec(), None).await;
    assert_eq!(damaged.unwrap(), Cas::Ok);
    let mut escaping = BlobManifest::default();
    escaping.generation = "c/d".to_string();
    let cas = put_json(backend.as_ref(), "docs/b.json", &escaping, None, &cipher).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    // No blob can have the name that either is under.
    let strays = ["docs/.parts/.x/0000000000001-deadbeef/0000", "docs/.parts/y//g/0000"];
    for key in strays {
        assert_eq!(backend.put_cas(key, b"stray".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let swept = [orphan(&backend, "c").await, orphan(&backend, "z").await];

    let docs = DOCS;
    let sweep = || docs.sweep_all_orphan_parts(backend.as_ref(), &cipher, MIN_ORPHAN_PART_AGE);
    let report = sweep().await.unwrap();

    assert_eq!((report.confirmed, report.remaining), (2, 0), "{report:?}");
    assert!(!report.is_complete());
    let left: Vec<_> = report.unreadable.iter().map(|left| left.key.as_str()).collect();
    assert_eq!(left, [strays[0], strays[1], MANIFEST, "docs/b.json"]);
    for left in &report.unreadable {
        assert_eq!(left.kind, ErrorKind::Corrupt, "{left:?}");
        assert!(left.error.contains(&left.key), "{left:?}");
    }
    for key in swept {
        assert_eq!(backend.get(&key).await.unwrap().1, None, "{key}");
    }
    for key in kept.iter().map(String::as_str).chain(strays) {
        assert!(backend.get(key).await.unwrap().1.is_some(), "{key}");
    }
    assert_eq!(read(&backend, &cipher, "z").await.as_deref(), Some(&b"z"[..]));

    // Without the damaged manifests nothing names those parts, and the strays gone the
    // sweep has nothing to report.
    for name in ["a", "b"] {
        assert!(
            DOCS.delete(backend.as_ref(), &cipher, name)
                .await
                .unwrap()
                .is_complete()
        );
    }
    for key in strays {
        assert_eq!(backend.delete(key).await.unwrap().confirmed, 1);
    }
    let report = sweep().await.unwrap();
    assert!(report.is_complete() && report.confirmed == 2, "{report:?}");
}

/// Nothing tells what a manifest says that the store didn't give, so it isn't one that
/// can't be read.
#[tokio::test]
async fn the_orphan_sweep_fails_when_the_store_does() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let key = orphan(&backend, "a").await;
    let docs = DOCS;
    let sweep = || docs.sweep_all_orphan_parts(backend.as_ref(), &cipher, MIN_ORPHAN_PART_AGE);

    for (op, at) in [
        (Op::Get, MANIFEST),
        (Op::List, "docs/.parts/"),
        (Op::List, "docs/.parts/a/"),
    ] {
        backend.next(op, at, Fault::Fail);
        assert!(sweep().await.is_err(), "{op:?} {at}");
        assert!(!backend.has_faults(), "{op:?} {at}");
        assert!(backend.get(&key).await.unwrap().1.is_some(), "{op:?} {at}");
    }

    let report = sweep().await.unwrap();
    assert!(report.is_complete() && report.confirmed == 1, "{report:?}");
}

/// Without encryption anyone who can write to the bucket can store any
/// manifest, and one must not be able to take the reader down.
#[tokio::test]
async fn a_forged_manifest_is_an_error_whatever_sizes_it_declares() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let backend: Arc<dyn Backend> = backend;
    let cipher = Arc::new(Cipher::disabled());
    assert_eq!(
        DOCS.put(backend.as_ref(), &cipher, "a", b"real", None).await.unwrap(),
        Cas::Ok
    );
    let (real, _) = DOCS.head(backend.as_ref(), &cipher, "a").await.unwrap();
    let real = real.unwrap();

    let forgeries = [
        (u64::MAX, 0),
        (u64::MAX, 1),
        (u64::MAX, u32::MAX),
        (3, 1),
        (0, 1),
        (5, 1),
    ];
    for (total_len, parts) in forgeries {
        let forged = {
            let mut built = real.clone();
            built.total_len = total_len;
            built.parts = parts;
            built
        };
        let (_, etag) = backend.get(MANIFEST).await.unwrap();
        assert_eq!(
            put_json(backend.as_ref(), MANIFEST, &forged, etag.as_deref(), &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        let read = DOCS.get(&backend, &cipher, "a").await;
        let error = read.expect_err("a forged manifest was read");
        assert_eq!(
            ErrorKind::of(&error),
            ErrorKind::Corrupt,
            "{total_len} bytes in {parts} parts: {error:#}"
        );
    }
}

/// More parts than are fetched at once, each with content that tells its place.
#[tokio::test]
async fn a_blob_of_many_parts_is_assembled_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let blob = DOCS.with_part_bytes(3);
    let body: Vec<u8> = (0..100).collect();
    assert_eq!(
        blob.put(backend.as_ref(), &cipher, "a", &body, None).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(read(&backend, &cipher, "a").await, Some(body));
}

/// A client that repeats a write by itself answers `Conflict` when the first one
/// had landed. `reads_fail` is how many reads of the manifest fail from then on.
async fn put_that_conflicts_with_itself(
    backend: &Arc<Faulty>,
    cipher: &Cipher,
    body: &[u8],
    reads_fail: usize,
) -> anyhow::Result<Cas> {
    let etag = backend.get(MANIFEST).await?.1;
    backend.next(Op::Put, MANIFEST, Fault::LandThenConflict);
    // The one that comes before the write.
    backend.next(Op::Get, MANIFEST, Fault::After(Box::pin(async {})));
    for _ in 0..reads_fail {
        backend.next(Op::Get, MANIFEST, Fault::Fail);
    }
    let cas = DOCS.put(backend.as_ref(), cipher, "a", body, etag.as_deref()).await;
    assert!(!backend.has_faults());
    cas
}

#[tokio::test]
async fn a_put_that_conflicts_with_its_own_write_is_a_success() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    for body in [&b"created"[..], b"overwritten"] {
        let cas = put_that_conflicts_with_itself(&backend, &cipher, body, 0).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
        assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(body));
        let parts = list_all_keys(backend.as_ref(), "docs/.parts/a/").await.unwrap();
        assert_eq!(parts.len(), 1, "the replaced parts are gone: {parts:?}");
    }
}

/// Nothing tells whose manifest it is: the parts may be in use.
#[tokio::test]
async fn a_put_that_cannot_look_into_its_conflict_keeps_its_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let cas = put_that_conflicts_with_itself(&backend, &cipher, b"new", 1).await;
    assert_eq!(cas.unwrap(), Cas::Conflict);
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"new"[..]));
}

#[tokio::test]
async fn a_put_that_loses_to_another_removes_its_own_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;
    let cas = DOCS.put(backend.as_ref(), &cipher, "a", b"late", None).await.unwrap();
    assert_eq!(cas, Cas::Conflict);
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"a"[..]));
    let parts = list_all_keys(backend.as_ref(), "docs/.parts/a/").await.unwrap();
    assert_eq!(parts.len(), 1, "{parts:?}");
}

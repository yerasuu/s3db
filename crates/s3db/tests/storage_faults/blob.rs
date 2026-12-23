use crate::faulty::{Fault, Faulty, Op};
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
    backend.put_cas(&key, b"orphan".to_vec(), None).await.unwrap();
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

    assert!(DOCS.delete(backend.as_ref(), "a").await.unwrap().is_complete());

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
    assert!(DOCS.delete(backend.as_ref(), "a").await.is_err());
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"a"[..]));

    // The manifest went and the reply didn't: the next call finishes.
    backend.next(Op::DeleteCas, MANIFEST, Fault::LandThenFail);
    assert!(DOCS.delete(backend.as_ref(), "a").await.is_err());
    assert!(DOCS.delete(backend.as_ref(), "a").await.unwrap().is_complete());
    assert_eq!(
        list_all_keys(backend.as_ref(), "docs/").await.unwrap(),
        Vec::<String>::new()
    );
}

/// The put has its parts stored when the delete starts and publishes its
/// manifest as soon as the old one is gone.
#[tokio::test]
async fn a_put_that_lands_during_the_delete_keeps_its_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, "a").await;

    let (parts_stored, wait_for_parts) = oneshot::channel();
    let (manifest_deleted, wait_for_delete) = oneshot::channel();
    let publish = async move {
        parts_stored.send(()).unwrap();
        wait_for_delete.await.unwrap();
    };
    backend.next(Op::Put, MANIFEST, Fault::After(Box::pin(publish)));
    let (writer, writer_cipher) = (backend.clone(), cipher.clone());
    let writer = tokio::spawn(async move { DOCS.put(writer.as_ref(), &writer_cipher, "a", b"new", None).await });
    wait_for_parts.await.unwrap();

    // The delete reads the manifest once before removing it and once after.
    backend.next(Op::Get, MANIFEST, Fault::After(Box::pin(async {})));
    let land = async move {
        manifest_deleted.send(()).unwrap();
        assert_eq!(writer.await.unwrap().unwrap(), Cas::Ok);
    };
    backend.next(Op::Get, MANIFEST, Fault::After(Box::pin(land)));

    DOCS.delete(backend.as_ref(), "a").await.unwrap();
    assert_eq!(read(&backend, &cipher, "a").await.as_deref(), Some(&b"new"[..]));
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
        .sweep_orphan_parts(backend.as_ref(), &cipher, "a", 60_000)
        .await
        .unwrap();
    assert_eq!(report.confirmed, 1, "only the part of `a` itself");
    let report = DOCS
        .sweep_all_orphan_parts(backend.as_ref(), &cipher, 60_000)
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

/// Without encryption anyone who can write to the bucket can store any
/// manifest, and one must not be able to take the reader down.
#[tokio::test]
async fn a_forged_manifest_is_an_error_whatever_sizes_it_declares() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let backend: Arc<dyn Backend> = backend;
    let cipher = Arc::new(Cipher::disabled());
    DOCS.put(backend.as_ref(), &cipher, "a", b"real", None).await.unwrap();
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
        let forged = BlobManifest {
            total_len,
            parts,
            ..real.clone()
        };
        let (_, etag) = backend.get(MANIFEST).await.unwrap();
        put_json(backend.as_ref(), MANIFEST, &forged, etag.as_deref(), &cipher)
            .await
            .unwrap();
        let read = DOCS.get(&backend, &cipher, "a").await;
        assert!(read.is_err(), "{total_len} bytes in {parts} parts");
    }
}

/// More parts than are fetched at once, each with content that tells its place.
#[tokio::test]
async fn a_blob_of_many_parts_is_assembled_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let blob = DOCS.with_part_bytes(3);
    let body: Vec<u8> = (0..100).collect();
    blob.put(backend.as_ref(), &cipher, "a", &body, None).await.unwrap();
    assert_eq!(read(&backend, &cipher, "a").await, Some(body));
}

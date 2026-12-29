//! A `get_range` of no bytes is an empty result wherever a longer one could
//! start, and fails like any other read elsewhere. The S3 driver's half is in
//! `s3_requests.rs`.
#![allow(deprecated)]

use s3db::{Backend, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};

#[tokio::test]
async fn both_local_engines_answer_an_empty_range_alike() {
    let files_dir = tempfile::tempdir().unwrap();
    let redb_dir = tempfile::tempdir().unwrap();
    let params = |dir: &tempfile::TempDir, engine| LocalParams::new(dir.path().to_string_lossy().into_owned(), engine);
    let files = FilesBackend::new(&params(&files_dir, LocalEngine::Files));
    let redb = RedbBackend::new(&params(&redb_dir, LocalEngine::Redb));
    let backends: [&dyn Backend; 2] = [&files, &redb];
    for backend in backends {
        // Before anything is stored, and then beside another key.
        for _ in 0..2 {
            let error = backend.get_range("missing", 0, 0).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
            // Conflicts on the second pass, when `k` is already there.
            let _ = backend.put_cas("k", b"short".to_vec(), None).await.unwrap();
        }
        for offset in [0, 3, 5] {
            assert_eq!(backend.get_range("k", offset, 0).await.unwrap(), b"");
        }
        let error = backend.get_range("k", 6, 0).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    }
}

/// Offsets and lengths come from stored manifests and block indexes, so they can be anything. The ones around
/// `u32::MAX` are those a 32-bit build would truncate into the object; on 64 bits only the overflow can go wrong.
#[tokio::test]
async fn both_local_engines_refuse_a_range_past_the_end_alike() {
    let files_dir = tempfile::tempdir().unwrap();
    let redb_dir = tempfile::tempdir().unwrap();
    let params = |dir: &tempfile::TempDir, engine| LocalParams::new(dir.path().to_string_lossy().into_owned(), engine);
    let files = FilesBackend::new(&params(&files_dir, LocalEngine::Files));
    let redb = RedbBackend::new(&params(&redb_dir, LocalEngine::Redb));
    let backends: [&dyn Backend; 2] = [&files, &redb];
    let wraps = u64::from(u32::MAX);
    for backend in backends {
        let _ = backend.put_cas("k", b"short".to_vec(), None).await.unwrap();
        for (offset, len) in [
            (4, 2),
            (wraps, 2),
            (wraps + 1, 2),
            (0, wraps + 3),
            (u64::MAX, 2),
            (2, u64::MAX),
        ] {
            let error = backend.get_range("k", offset, len).await.unwrap_err();
            assert_eq!(
                ErrorKind::of(&error),
                ErrorKind::InvalidInput,
                "{offset}+{len}: {error:#}"
            );
        }
        assert_eq!(backend.get_range("k", 1, 3).await.unwrap(), b"hor");
    }
}

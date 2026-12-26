//! Entries stored under an etag that already names an older archived value, as
//! the `local` engines of 0.6.3 and earlier left them: they numbered a name
//! created again after a delete from 1 once more.

use s3db::ErrorKind;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, GcConfig, LocalBackend, LocalEngine, LocalParams, gc, put_json,
};
use serde::Serialize;
use std::path::Path;
use std::time::Duration;

const DOCS: Collection = Collection::new("docs");
/// Long before any clock this runs on.
const RETIRED_AT_MS: u64 = 1_000;

#[derive(Serialize)]
struct Timestamp {
    archived_at_ms: u64,
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// `docs/acct` holding 2, with the 1 it held in an earlier life archived under
/// the etag it has now. Returns that etag.
async fn reused(root: &Path) -> (LocalBackend, String) {
    let backend = LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let created = DOCS.put(&backend, &cipher(), "acct", &2u32, None).await.unwrap();
    assert_eq!(created, Cas::Ok);
    let (_, etag) = backend.get("docs/acct.json").await.unwrap();
    let etag = etag.unwrap();
    let archive = format!("docs/.history/acct/{etag}");
    assert_eq!(
        put_json(&backend, &format!("{archive}.json"), &1u32, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    let timestamp = Timestamp {
        archived_at_ms: RETIRED_AT_MS,
    };
    assert_eq!(
        put_json(&backend, &format!("{archive}.meta.json"), &timestamp, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    (backend, etag)
}

/// Both values are in the history, each with the time it was retired.
async fn assert_both_kept(backend: &LocalBackend, etag: &str) {
    let older = format!("{etag}.2");
    assert_eq!(
        DOCS.list_versions(backend, "acct").await.unwrap(),
        [etag, older.as_str()]
    );
    for (version, value) in [(etag, 2), (&older, 1)] {
        let archived = DOCS.get_version::<u32>(backend, &cipher(), "acct", version).await;
        assert_eq!(archived.unwrap(), Some(value), "{version}");
    }
    let retired_at = async |version| {
        DOCS.version_timestamp(backend, &cipher(), "acct", version)
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!(retired_at(&older).await, RETIRED_AT_MS);
    assert!(retired_at(etag).await > RETIRED_AT_MS);
}

#[tokio::test]
async fn restore_brings_back_the_value_that_was_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, etag) = reused(dir.path()).await;

    DOCS.delete(&backend, &cipher(), "acct").await.unwrap();
    assert_both_kept(&backend, &etag).await;
    DOCS.restore::<u32>(&backend, &cipher(), "acct").await.unwrap();

    assert_eq!(DOCS.get(&backend, &cipher(), "acct").await.unwrap().0, Some(2u32));
}

#[tokio::test]
async fn an_overwritten_value_is_archived_under_its_own_etag() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, etag) = reused(dir.path()).await;

    let cas = DOCS.put(&backend, &cipher(), "acct", &3u32, Some(&etag)).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    assert_both_kept(&backend, &etag).await;

    // Retention goes by when each value was retired, not by its etag.
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::from_secs(3600));
        built
    };
    assert!(
        gc::sweep(&backend, &cipher(), &DOCS, &config)
            .await
            .unwrap()
            .is_complete()
    );
    assert_eq!(DOCS.list_versions(&backend, "acct").await.unwrap(), [etag]);
}

/// With no way to keep both values, the live one stays where it is.
#[tokio::test]
async fn an_archive_that_does_not_open_is_not_written_over() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, etag) = reused(dir.path()).await;
    let archive = format!("docs/.history/acct/{etag}.json");
    let (mut body, archive_etag) = backend.get(&archive).await.unwrap();
    *body.last_mut().unwrap() ^= 1;
    assert_eq!(
        backend
            .put_cas(&archive, body.clone(), archive_etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );

    let error = DOCS.delete(&backend, &cipher(), "acct").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);

    assert_eq!(DOCS.get(&backend, &cipher(), "acct").await.unwrap().0, Some(2u32));
    assert_eq!(backend.get(&archive).await.unwrap().0, body);
}

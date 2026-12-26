use s3db::Cas;
use s3db::ErrorKind;
use s3db::backend::Backend;
use s3db::cipher::Cipher;
use s3db::migrate::*;

use crate::common;
use s3db::collection::Collection;
use std::sync::Arc;

fn test_backend_and_cipher(root: &std::path::Path) -> (Arc<dyn Backend>, Arc<Cipher>) {
    let backend = common::files_backend(root);
    let cipher = Cipher::derive("test passphrase", &[13u8; s3db::cipher::SALT_LEN]).unwrap();
    (Arc::new(backend), Arc::new(cipher))
}

const WORKS: Collection = Collection::new("works");

/// The shape before the migration: one `name` field.
#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct WorkV1 {
    name: String,
}

/// The shape after: `name` split into `title` and a language stamp that has
/// no sensible `Default` and so can't be handled by serde tolerance alone.
#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct WorkV2 {
    title: String,
    lang: String,
}

async fn seed(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, count: u32) {
    for n in 0..count {
        assert_eq!(
            WORKS
                .put(
                    backend.as_ref(),
                    cipher,
                    &format!("w{n:04}"),
                    &WorkV1 {
                        name: format!("work {n}"),
                    },
                    None,
                )
                .await
                .unwrap(),
            Cas::Ok
        );
    }
}

#[tokio::test]
async fn a_migration_rewrites_every_entry_and_records_itself() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 3).await;

    let report = s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(
        backend.as_ref(),
        &cipher,
        &WORKS,
        1,
        "split name into title+lang",
        |old| {
            Ok(Rewrite::Write(WorkV2 {
                title: old.name,
                lang: "en".to_string(),
            }))
        },
    )
    .await
    .unwrap();

    assert!(report.ran);
    assert_eq!((report.scanned, report.rewritten), (3, 3));
    assert!(report.is_clean(), "{report:?}");

    let (migrated, _etag) = WORKS.get::<WorkV2>(backend.as_ref(), &cipher, "w0001").await.unwrap();
    assert_eq!(
        migrated,
        Some(WorkV2 {
            title: "work 1".to_string(),
            lang: "en".to_string()
        })
    );

    let state = s3db::migrate::schema_state(backend.as_ref(), &cipher, &WORKS)
        .await
        .unwrap();
    assert_eq!(state.version, 1);
    assert_eq!(state.applied.len(), 1);
    assert_eq!(state.applied[0].entries_rewritten, 3);
    assert_eq!(state.in_progress, None, "a finished pass leaves no cursor");
}

#[tokio::test]
async fn a_second_run_of_the_same_version_does_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 2).await;

    for _ in 0..2 {
        let report =
            s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
                Ok(Rewrite::Write(WorkV2 {
                    title: old.name,
                    lang: "en".to_string(),
                }))
            })
            .await
            .unwrap();
        // The second call must not feed already-migrated entries back through
        // the transform, which is exactly what an unversioned rewrite would do.
        if !report.ran {
            assert_eq!(report.scanned, 0);
            return;
        }
    }
    panic!("the second run should have been skipped as already applied");
}

#[tokio::test]
async fn keep_leaves_an_entry_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 4).await;
    let (_before, etag_before) = WORKS.get::<WorkV1>(backend.as_ref(), &cipher, "w0000").await.unwrap();

    let report = s3db::migrate::migrate_entries::<WorkV1, WorkV1, _>(
        backend.as_ref(),
        &cipher,
        &WORKS,
        1,
        "touch only work 3",
        |old| {
            if old.name.ends_with('3') {
                Ok(Rewrite::Write(WorkV1 {
                    name: "touched".to_string(),
                }))
            } else {
                Ok(Rewrite::Keep)
            }
        },
    )
    .await
    .unwrap();

    assert_eq!((report.rewritten, report.unchanged), (1, 3));
    let (_after, etag_after) = WORKS.get::<WorkV1>(backend.as_ref(), &cipher, "w0000").await.unwrap();
    assert_eq!(
        etag_after, etag_before,
        "Keep must not write, so the etag must not move"
    );
}

/// The resume path: a cursor left by an interrupted run means the transform
/// only ever sees entries it hasn't already converted.
#[tokio::test]
async fn an_interrupted_pass_resumes_from_its_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 4).await;

    // Simulate a crash after w0000/w0001 were rewritten: their new shape is
    // stored, and the bookkeeping records the cursor but not the version.
    for n in 0..2 {
        let name = format!("w{n:04}");
        let (_old, etag) = WORKS.get::<WorkV1>(backend.as_ref(), &cipher, &name).await.unwrap();
        assert_eq!(
            WORKS
                .put(
                    backend.as_ref(),
                    &cipher,
                    &name,
                    &WorkV2 {
                        title: format!("work {n}"),
                        lang: "en".to_string(),
                    },
                    etag.as_deref(),
                )
                .await
                .unwrap(),
            Cas::Ok
        );
    }
    let interrupted = {
        let mut outer = s3db::migrate::SchemaState::default();
        outer.version = 0;
        outer.applied = Vec::new();
        outer.in_progress = Some({
            let mut built = s3db::migrate::InProgress::default();
            built.version = 1;
            built.name = "v1".to_string();
            built.started_at_ms = 1;
            built.last_name = Some("w0001".to_string());
            built.entries_rewritten = 2;
            built.pending = None;
            built
        });
        outer
    };
    assert_eq!(
        s3db::payload::put_json(
            backend.as_ref(),
            &format!("{}/.schema.json", WORKS.prefix),
            &interrupted,
            None,
            &cipher,
        )
        .await
        .unwrap(),
        Cas::Ok
    );

    let report =
        s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
            // Anything already converted would arrive here with an empty `name`
            // (WorkV2 has no such field), which this refuses -- so the test fails
            // loudly if the resume re-scans what already landed.
            if old.name.is_empty() {
                anyhow::bail!("transform saw an already-migrated entry");
            }
            Ok(Rewrite::Write(WorkV2 {
                title: old.name,
                lang: "en".to_string(),
            }))
        })
        .await
        .unwrap();

    assert_eq!(report.scanned, 2, "only the entries after the cursor");
    assert_eq!(report.rewritten, 2);
    let state = s3db::migrate::schema_state(backend.as_ref(), &cipher, &WORKS)
        .await
        .unwrap();
    assert_eq!(state.version, 1);
    assert_eq!(
        state.applied[0].entries_rewritten, 4,
        "the record counts the whole migration, not just this run"
    );
}

#[tokio::test]
async fn a_cursor_from_a_different_version_is_refused_not_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 1).await;
    assert_eq!(
        s3db::payload::put_json(
            backend.as_ref(),
            &format!("{}/.schema.json", WORKS.prefix),
            &{
                let mut outer = s3db::migrate::SchemaState::default();
                outer.version = 0;
                outer.applied = Vec::new();
                outer.in_progress = Some({
                    let mut built = s3db::migrate::InProgress::default();
                    built.version = 7;
                    built.name = "someone else".to_string();
                    built.started_at_ms = 1;
                    built.last_name = None;
                    built.entries_rewritten = 0;
                    built.pending = None;
                    built
                });
                outer
            },
            None,
            &cipher,
        )
        .await
        .unwrap(),
        Cas::Ok
    );

    let err = s3db::migrate::migrate_entries::<WorkV1, WorkV1, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
        Ok(Rewrite::Write(old))
    })
    .await
    .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert!(err.to_string().contains("unfinished migration"), "{err}");
}

#[tokio::test]
async fn baseline_adopts_an_existing_collection_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 2).await;

    s3db::migrate::baseline(backend.as_ref(), &cipher, &WORKS, 3, "data already at v3")
        .await
        .unwrap();

    let skipped =
        s3db::migrate::migrate_entries::<WorkV1, WorkV1, _>(backend.as_ref(), &cipher, &WORKS, 3, "v3", |_old| {
            anyhow::bail!("must not run")
        })
        .await
        .unwrap();
    assert!(!skipped.ran, "a baselined version must not re-run");

    let err = s3db::migrate::baseline(backend.as_ref(), &cipher, &WORKS, 1, "backwards")
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::InvalidInput, "{:#}", err);
    assert!(err.to_string().contains("refusing to lower"), "{err}");
}

#[tokio::test]
async fn version_zero_is_rejected_as_a_migration() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let err =
        s3db::migrate::migrate_entries::<WorkV1, WorkV1, _>(backend.as_ref(), &cipher, &WORKS, 0, "nope", |old| {
            Ok(Rewrite::Write(old))
        })
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::InvalidInput, "{:#}", err);
    assert!(err.to_string().contains("version 0"), "{err}");
}

#[tokio::test]
async fn require_max_known_version_allows_a_binary_that_is_current_or_ahead() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 2).await;
    assert!(
        s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
            Ok(Rewrite::Write(WorkV2 {
                title: old.name,
                lang: "en".to_string(),
            }))
        })
        .await
        .unwrap()
        .is_clean()
    );

    // Exactly caught up, and ahead of what's recorded -- both fine.
    s3db::migrate::require_max_known_version(backend.as_ref(), &cipher, &WORKS, 1)
        .await
        .unwrap();
    s3db::migrate::require_max_known_version(backend.as_ref(), &cipher, &WORKS, 5)
        .await
        .unwrap();
}

/// The scenario this guards against: an old binary, built before a
/// migration existed, started up again against a collection that migration
/// already ran on. Without this check the old binary's own `Collection::get`
/// calls would deserialize the migrated (new-shape) entries into its own
/// stale struct with no error, serde quietly leaving the removed/renamed
/// field at its default.
#[tokio::test]
async fn require_max_known_version_refuses_a_binary_older_than_the_recorded_migration() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 2).await;
    assert!(
        s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
            Ok(Rewrite::Write(WorkV2 {
                title: old.name,
                lang: "en".to_string(),
            }))
        })
        .await
        .unwrap()
        .is_clean()
    );

    // This binary's code only knows about version 0 (as if it predated the
    // migration above) -- it must refuse rather than let its caller read
    // WorkV2-shaped data as WorkV1.
    let err = s3db::migrate::require_max_known_version(backend.as_ref(), &cipher, &WORKS, 0)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    assert!(err.to_string().contains("rollback"), "{err}");
}

/// More entries than one page, so the cursor path is exercised end to end.
#[tokio::test]
async fn a_pass_spanning_several_pages_migrates_all_of_them() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 450).await;

    let report =
        s3db::migrate::migrate_entries::<WorkV1, WorkV2, _>(backend.as_ref(), &cipher, &WORKS, 1, "v1", |old| {
            Ok(Rewrite::Write(WorkV2 {
                title: old.name,
                lang: "en".to_string(),
            }))
        })
        .await
        .unwrap();

    assert_eq!((report.scanned, report.rewritten), (450, 450));
    let (last, _etag) = WORKS.get::<WorkV2>(backend.as_ref(), &cipher, "w0449").await.unwrap();
    assert_eq!(last.unwrap().lang, "en", "the last page must be migrated too");
}

/// The bookkeeping object must not look like an entry to the very pass that
/// maintains it.
#[tokio::test]
async fn the_schema_object_is_not_itself_migrated() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    seed(&backend, &cipher, 2).await;
    s3db::migrate::baseline(backend.as_ref(), &cipher, &WORKS, 1, "seed")
        .await
        .unwrap();

    let report =
        s3db::migrate::migrate_entries::<WorkV1, WorkV1, _>(backend.as_ref(), &cipher, &WORKS, 2, "v2", |old| {
            Ok(Rewrite::Write(old))
        })
        .await
        .unwrap();

    assert_eq!(report.scanned, 2, "only the two real entries: {report:?}");
    assert_eq!(WORKS.list_names(backend.as_ref()).await.unwrap().len(), 2);
}

/// Entries stored before nesting had a limit: a migration is the only thing that
/// still reads them.
#[tokio::test]
async fn entries_nested_too_deeply_to_read_are_flattened_by_a_migration() {
    use serde_json::Value;
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let mut plain = vec![0x91; 300];
    plain.push(0xc0);
    for name in ["kept", "deleted"] {
        let key = WORKS.key(name).unwrap();
        let sealed = cipher.seal(&key, &plain, s3db::cipher::CompressionStrategy::None);
        assert_eq!(backend.put_cas(&key, sealed.unwrap(), None).await.unwrap(), Cas::Ok);
    }
    WORKS.delete(backend.as_ref(), &cipher, "deleted").await.unwrap();

    let restored = WORKS.restore::<Value>(backend.as_ref(), &cipher, "deleted").await;
    let error = format!("{:#}", restored.unwrap_err());
    assert!(error.contains("nests"), "{error}");
    assert_eq!(backend.get("works/deleted.json").await.unwrap().1, None);

    let flatten = |_: Value| Ok(Rewrite::Write("flat"));
    let entries = migrate_entries(backend.as_ref(), &cipher, &WORKS, 1, "flatten", flatten).await;
    assert_eq!(entries.unwrap().rewritten, 1);
    let archives = migrate_history(backend.as_ref(), &cipher, &WORKS, 1, "flatten", flatten).await;
    assert_eq!(archives.unwrap().rewritten, 1);
    WORKS
        .restore::<Value>(backend.as_ref(), &cipher, "deleted")
        .await
        .unwrap();
    for name in ["kept", "deleted"] {
        let (value, _) = WORKS.get::<Value>(backend.as_ref(), &cipher, name).await.unwrap();
        assert_eq!(value, Some("flat".into()));
    }
}

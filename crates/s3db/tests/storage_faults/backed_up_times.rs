//! Taking a backup of a collection in which the record of when a version was archived
//! can't be read.

use crate::faulty::Faulty;
use crate::history_undated::{UNREADABLE, WIDGETS, overwrite, overwritten, time_key, time_of, unreadable};
use anyhow::Result;
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::{Backend, BackupManifest, Cas, Cipher, ErrorKind, get_json, put_json};
use serde_json::Value;

async fn back_up(live: &dyn Backend, stored: &dyn Backend, cipher: &Cipher) -> Result<BackupManifest> {
    backup_collection(
        Source::new(live, cipher),
        Destination::new(stored, cipher),
        &WIDGETS,
        "daily",
        BackupOptions::default(),
    )
    .await
}

/// Copied, it would only show when the backup is needed.
#[tokio::test]
async fn a_backup_fails_at_a_time_that_cannot_be_read() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = Faulty::new(&dir.path().join("live"));
        let version = overwritten(live.as_ref(), &cipher).await;
        let key = time_key(&version);
        overwrite(live.as_ref(), &key, unreadable(what, &cipher, &key)).await;
        let before = live.get(&key).await.unwrap();
        let (stored, _) = Faulty::new(&dir.path().join("backup"));

        let error = back_up(live.as_ref(), stored.as_ref(), &cipher).await.expect_err(what);

        let kind = if what == "newer format" {
            ErrorKind::Config
        } else {
            ErrorKind::Corrupt
        };
        assert_eq!(ErrorKind::of(&error), kind, "{what}: {error:#}");
        assert!(format!("{error:#}").contains(&key), "{what}: {error:#}");
        assert_eq!(live.get(&key).await.unwrap(), before, "{what}");

        // What the documentation says to do about it.
        live.delete(&key).await.unwrap().ensure_complete().unwrap();
        let taken = back_up(live.as_ref(), stored.as_ref(), &cipher).await;
        assert!(taken.is_ok(), "{what}: {taken:?}");
    }
}

/// Only the time that counts goes into the backup, once.
#[tokio::test]
async fn a_backup_keeps_the_time_that_counts_of_two() {
    for spoiled in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = Faulty::new(&dir.path().join("live"));
        let version = overwritten(live.as_ref(), &cipher).await;
        let archived_at = time_of(live.as_ref(), &cipher, &version).await;
        let usual = time_key(&version);
        let short = usual.replace(".meta.json", ".time");
        let (mut record, _) = get_json::<Value>(live.as_ref(), &usual, &cipher).await.unwrap();
        if spoiled {
            overwrite(live.as_ref(), &usual, unreadable("damaged", &cipher, &usual)).await;
        } else {
            record["archived_at_ms"] = 1.into();
        }
        assert_eq!(
            put_json(live.as_ref(), &short, &record, None, &cipher).await.unwrap(),
            Cas::Ok
        );
        let (stored, _) = Faulty::new(&dir.path().join("backup"));

        let manifest = back_up(live.as_ref(), stored.as_ref(), &cipher).await.unwrap();
        assert_eq!(manifest.history_objects, 2, "{spoiled}");
        let (fresh, _) = Faulty::new(&dir.path().join("fresh"));
        restore_collection(
            Source::new(stored.as_ref(), &cipher),
            Destination::new(fresh.as_ref(), &cipher),
            &WIDGETS,
            "daily",
            RestoreOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(
            time_of(fresh.as_ref(), &cipher, &version).await,
            archived_at,
            "{spoiled}"
        );
    }
}

/// As left by a release that copied both times of a version, cut off before the manifest.
#[tokio::test]
async fn an_interrupted_backup_with_both_times_of_a_version_is_finished() {
    for spoiled in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = Faulty::new(&dir.path().join("live"));
        let version = overwritten(live.as_ref(), &cipher).await;
        let archived_at = time_of(live.as_ref(), &cipher, &version).await;
        let usual = time_key(&version);
        let short = usual.replace(".meta.json", ".time");
        let (record, _) = get_json::<Value>(live.as_ref(), &usual, &cipher).await.unwrap();
        let mut outdated = record.clone();
        outdated["archived_at_ms"] = 1.into();
        if spoiled {
            overwrite(live.as_ref(), &usual, unreadable("damaged", &cipher, &usual)).await;
        }
        let counts = if spoiled { &record } else { &outdated };
        let stored_short = put_json(live.as_ref(), &short, counts, None, &cipher).await;
        assert_eq!(stored_short.unwrap(), Cas::Ok);
        let (stored, _) = Faulty::new(&dir.path().join("backup"));
        for key in [&usual, &short] {
            let copy = format!(".conf/backups/daily/{key}");
            let put = put_json(stored.as_ref(), &copy, &outdated, None, &cipher).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        }

        let manifest = back_up(live.as_ref(), stored.as_ref(), &cipher).await.unwrap();
        assert_eq!(manifest.history_objects, 3, "{spoiled}");
        let (fresh, _) = Faulty::new(&dir.path().join("fresh"));
        let restored = restore_collection(
            Source::new(stored.as_ref(), &cipher),
            Destination::new(fresh.as_ref(), &cipher),
            &WIDGETS,
            "daily",
            RestoreOptions::default(),
        )
        .await;

        assert_eq!(restored.unwrap().undated_versions, 0, "{spoiled}");
        let time = time_of(fresh.as_ref(), &cipher, &version).await;
        assert_eq!(time, archived_at, "{spoiled}");
    }
}

/// Only its own twin explains a time, so any other object is still somebody else's.
#[tokio::test]
async fn an_interrupted_backup_with_the_time_of_a_version_that_is_gone_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = Faulty::new(&dir.path().join("live"));
    overwritten(live.as_ref(), &cipher).await;
    let (stored, _) = Faulty::new(&dir.path().join("backup"));
    let stray = format!(".conf/backups/daily/{}", time_key("123"));
    let put = put_json(stored.as_ref(), &stray, &1u32, None, &cipher).await;
    assert_eq!(put.unwrap(), Cas::Ok);

    let error = back_up(live.as_ref(), stored.as_ref(), &cipher).await.unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

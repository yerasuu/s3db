//! Restoring a backup in which the record of when a version was archived can't be
//! read: a damaged one costs that time and nothing else, one of a newer version
//! stops the restore.

use crate::faulty::{Fault, Faulty, Op};
use crate::history_undated::{
    HOUR, UNREADABLE, WIDGETS, back_up, overwrite, overwritten, remove, sweep_older_than, time_key, time_of,
    unreadable, value_key,
};
use anyhow::Result;
use s3db::backup::{Destination, OnExisting, RestoreOptions, RestoreReport, Source, restore_collection};
use s3db::{Backend, Cas, Cipher, ErrorKind, list_all_keys};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const NEWER: &str = "newer format";

struct Backup {
    live: Arc<Faulty>,
    stored: Arc<Faulty>,
    cipher: Arc<Cipher>,
    /// The version of `a` that was overwritten, and the one that was then deleted.
    versions: [String; 2],
}

impl Backup {
    async fn new(dir: &Path) -> Self {
        let (live, cipher) = Faulty::new(&dir.join("live"));
        let overwritten = overwritten(live.as_ref(), &cipher).await;
        WIDGETS.delete(live.as_ref(), &cipher, "a").await.unwrap();
        let mut deleted = WIDGETS.list_versions(live.as_ref(), "a").await.unwrap();
        deleted.retain(|version| *version != overwritten);
        let [deleted] = deleted.try_into().unwrap();
        let (stored, _) = Faulty::new(&dir.join("backup"));
        back_up(live.as_ref(), stored.as_ref(), &cipher).await;
        Backup {
            live,
            stored,
            cipher,
            versions: [overwritten, deleted],
        }
    }

    /// Makes every time in the backup `what`, at the key a store without room for
    /// the usual one has it if `short`.
    async fn spoil(&self, what: &str, short: bool) {
        for version in &self.versions {
            let usual = format!(".conf/backups/daily/{}", time_key(version));
            remove(self.stored.as_ref(), &usual).await;
            let key = if short {
                usual.replace(".meta.json", ".time")
            } else {
                usual
            };
            let body = unreadable(what, &self.cipher, &key);
            assert_eq!(self.stored.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
        }
    }

    async fn restore(&self, dest: &dyn Backend) -> Result<RestoreReport> {
        restore_collection(
            Source::new(self.stored.as_ref(), &self.cipher),
            Destination::new(dest, &self.cipher),
            &WIDGETS,
            "daily",
            RestoreOptions::default().on_existing(OnExisting::Overwrite),
        )
        .await
    }

    /// Both versions are in `dest` without a time, which no sweep takes for old.
    async fn assert_back_undated(&self, dest: &dyn Backend, case: &str) {
        let left = list_all_keys(dest, "widgets/.restore").await.unwrap();
        assert_eq!(left, Vec::<String>::new(), "{case}");
        for version in &self.versions {
            assert_eq!(time_of(dest, &self.cipher, version).await, None, "{case}");
        }
        let report = sweep_older_than(dest, &self.cipher, HOUR).await;
        assert_eq!(
            (report.history_versions_dated, report.history_versions_pruned),
            (2, 0),
            "{case}"
        );
        for (version, value) in self.versions.iter().zip([1u32, 2]) {
            let kept = WIDGETS.get_version(dest, &self.cipher, "a", version).await;
            assert_eq!(kept.unwrap(), Some(value), "{case}");
        }
        WIDGETS.restore::<u32>(dest, &self.cipher, "a").await.unwrap();
        let (value, _) = WIDGETS.get::<u32>(dest, &self.cipher, "a").await.unwrap();
        assert_eq!(value, Some(2), "{case}");
    }
}

#[tokio::test]
async fn a_damaged_time_in_the_backup_costs_only_that_time() {
    for what in UNREADABLE.into_iter().filter(|what| *what != NEWER) {
        for short in [false, true] {
            let case = format!("{what}, short key: {short}");
            let dir = tempfile::tempdir().unwrap();
            let backup = Backup::new(dir.path()).await;
            backup.spoil(what, short).await;
            let (fresh, _) = Faulty::new(&dir.path().join("fresh"));

            let restored = backup.restore(fresh.as_ref()).await;

            assert!(restored.is_ok(), "{case}: {restored:?}");
            assert_eq!(restored.unwrap().undated_versions, 2, "{case}");
            backup.assert_back_undated(fresh.as_ref(), &case).await;
        }
    }
}

/// What the destination knows of its own versions is worth more than nothing.
#[tokio::test]
async fn a_damaged_time_in_the_backup_leaves_the_one_the_collection_has() {
    let dir = tempfile::tempdir().unwrap();
    let backup = Backup::new(dir.path()).await;
    let live = backup.live.as_ref();
    let mut times = Vec::new();
    for version in &backup.versions {
        times.push(time_of(live, &backup.cipher, version).await);
    }
    assert!(times.iter().all(Option::is_some));
    backup.spoil("damaged", false).await;

    let report = backup.restore(live).await.unwrap();

    assert_eq!(report.undated_versions, 2);
    for (version, time) in backup.versions.iter().zip(times) {
        assert_eq!(time_of(live, &backup.cipher, version).await, time);
    }
}

/// Left there, no sweep could ever tell the age of that version.
#[tokio::test]
async fn a_time_in_the_backup_replaces_a_damaged_one_of_the_collection() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let backup = Backup::new(dir.path()).await;
        let live = backup.live.as_ref();
        let version = &backup.versions[0];
        let archived_at = time_of(live, &backup.cipher, version).await;
        assert!(archived_at.is_some());
        let key = time_key(version);
        overwrite(live, &key, unreadable(what, &backup.cipher, &key)).await;
        let before = live.get(&key).await.unwrap();

        let restored = backup.restore(live).await;

        if what == NEWER {
            let error = restored.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
            assert_eq!(live.get(&key).await.unwrap(), before);
            continue;
        }
        assert!(restored.is_ok(), "{what}: {restored:?}");
        assert_eq!(time_of(live, &backup.cipher, version).await, archived_at, "{what}");
        let report = sweep_older_than(live, &backup.cipher, Duration::ZERO).await;
        assert_eq!(report.history_times_unreadable, 0, "{what}");
        assert!(live.get(&value_key(version)).await.unwrap().1.is_none(), "{what}");
    }
}

#[tokio::test]
async fn a_newer_time_in_the_backup_is_refused_before_anything_is_written() {
    for short in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backup = Backup::new(dir.path()).await;
        backup.spoil(NEWER, short).await;
        let (fresh, _) = Faulty::new(&dir.path().join("fresh"));

        let error = backup.restore(fresh.as_ref()).await.unwrap_err();

        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{short}: {error:#}");
        assert!(format!("{error:#}").contains("newer version of s3db"), "{error:#}");
        let written = list_all_keys(fresh.as_ref(), "").await.unwrap();
        assert_eq!(written, Vec::<String>::new(), "{short}");
    }
}

/// The backup is only checked as a whole before the first write.
#[tokio::test]
async fn a_restore_under_way_when_a_time_is_damaged_can_be_finished() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let backup = Backup::new(dir.path()).await;
        let (fresh, _) = Faulty::new(&dir.path().join("fresh"));
        fresh.next(Op::Put, &value_key(&backup.versions[0]), Fault::Fail);
        assert!(backup.restore(fresh.as_ref()).await.is_err());
        assert!(!fresh.has_faults(), "{what}");
        remove_times(fresh.as_ref()).await;
        backup.spoil(what, false).await;

        let restored = backup.restore(fresh.as_ref()).await;

        if what == NEWER {
            // Left for the version that reads it.
            let error = restored.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        } else {
            assert!(restored.is_ok(), "{what}: {restored:?}");
            assert_eq!(restored.unwrap().undated_versions, 2, "{what}");
            backup.assert_back_undated(fresh.as_ref(), what).await;
        }
    }
}

/// Those that came back before the restore was cut off, so that every version
/// depends on what the backup holds afterwards.
async fn remove_times(backend: &dyn Backend) {
    for key in list_all_keys(backend, "widgets/.history/").await.unwrap() {
        if key.ends_with(".meta.json") {
            remove(backend, &key).await;
        }
    }
}

#[tokio::test]
async fn a_restore_of_a_whole_backup_reports_no_time_lost() {
    let dir = tempfile::tempdir().unwrap();
    let backup = Backup::new(dir.path()).await;
    let (fresh, _) = Faulty::new(&dir.path().join("fresh"));

    let report = backup.restore(fresh.as_ref()).await.unwrap();

    assert_eq!(report.undated_versions, 0);
    assert_eq!(report.manifest.backup_id, "daily");
}

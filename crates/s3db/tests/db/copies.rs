//! What copies or rewrites the entries of a collection leaves alone a database below it, which
//! it would take for more entries when their keys end in nothing of their own.

use crate::store::{Store, cipher, objects, put, redb};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, RestoreProgress, Source, backup_collection,
    restore_collection,
};
use s3db::db::{Database, NewDatabase, Options};
use s3db::migrate::{Rewrite, migrate_entries, schema_state};
use s3db::{Backend, Cas, Collection, CompressionStrategy, ErrorKind, MigrationReport, put_json};
use std::sync::Arc;

const BARE: Collection = Collection::new_with_suffix("app", "");
/// The same names as [`BARE`], at keys that no database has.
const NAMED: Collection = Collection::new("app");
const ID: &str = "backup-1";
const RECORD: &str = "main/log/0000000000000000/0001";
const UNIQUE: &str = "00000000000000000007-0123456789abcdef0123456789abcdef";

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Newer {
    format: u32,
    unheard_of: bool,
}

async fn create_database(db: &Arc<dyn Backend>, root: &str) {
    let new = NewDatabase::new(10).with_retention(10);
    let created = Database::open_or_create(Arc::clone(db), cipher(), root, new, Options::default());
    created
        .await
        .unwrap()
        .create_table("notes", std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

async fn put_entry(db: &dyn Backend, collection: &Collection, name: &str) {
    let created = collection.put(db, &cipher(), name, &"an entry", None).await;
    assert_eq!(created.unwrap(), Cas::Ok, "{name}");
}

async fn put_sealed(db: &dyn Backend, key: &str) {
    let sealed = cipher().seal(key, b"whatever", CompressionStrategy::None).unwrap();
    put(db, key, &sealed).await;
}

async fn back_up(db: &dyn Backend, collection: &Collection) -> anyhow::Result<()> {
    let cipher = cipher();
    let (from, to) = (Source::new(db, &cipher), Destination::new(db, &cipher));
    backup_collection(from, to, collection, ID, BackupOptions::default()).await?;
    Ok(())
}

/// From one bucket into another, over whatever is there.
async fn restore(from: &dyn Backend, to: &dyn Backend, collection: &Collection) -> anyhow::Result<()> {
    let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    let cipher = cipher();
    let (source, destination) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    restore_collection(source, destination, collection, ID, options).await?;
    Ok(())
}

async fn migrate(db: &dyn Backend, collection: &Collection) -> anyhow::Result<MigrationReport> {
    let again = |old: String| Ok(Rewrite::Write(format!("{old}, migrated")));
    migrate_entries(db, &cipher(), collection, 1, "again", again).await
}

#[track_caller]
fn assert_refused<T>(result: anyhow::Result<T>, root: &str) {
    let Err(error) = result else {
        panic!("not refused: {root}");
    };
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains(&format!("{root:?}")), "{error:#}");
}

#[tokio::test]
async fn a_collection_with_a_database_below_is_neither_copied_nor_migrated() {
    let hashed = BARE.with_hash_prefix(4);
    for (collection, root) in [
        (BARE, "app/main"),
        (BARE, "app"),
        (Collection::new_with_suffix("app/main", ""), "app/main"),
        (Collection::new_with_suffix("app/main/log", ""), "app/main"),
        (Collection::new_with_suffix("app", "MAT"), "app/main"),
        (Collection::new_with_suffix("app", "/FORMAT"), "app/main"),
        (hashed, "app/main"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        create_database(&db, root).await;
        // Listed first, so the first one that either would write.
        put_entry(db.as_ref(), &collection, "a").await;
        let before = objects(db.as_ref()).await;

        assert_refused(back_up(db.as_ref(), &collection).await, root);
        assert_refused(migrate(db.as_ref(), &collection).await, root);
        assert_eq!(objects(db.as_ref()).await, before, "{collection:?}");
    }
}

#[tokio::test]
async fn nor_is_one_with_what_is_left_of_a_database() {
    for (suffix, key) in [
        ("", RECORD.to_string()),
        ("", "main/log/0000000000000012/3456".to_string()),
        ("7", "main/ckpt/00000000000000000007".to_string()),
        ("", format!("main/blob/{UNIQUE}")),
        (".sst", format!("main/sst/{UNIQUE}.sst")),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        put_sealed(db.as_ref(), &format!("app/{key}")).await;
        let before = objects(db.as_ref()).await;
        let collection = Collection::new_with_suffix("app", suffix);

        assert_refused(back_up(db.as_ref(), &collection).await, "app/main");
        assert_refused(migrate(db.as_ref(), &collection).await, "app/main");
        assert_eq!(objects(db.as_ref()).await, before, "{key}");
    }
}

#[tokio::test]
async fn a_backup_with_the_objects_of_a_database_is_not_restored() {
    for name in ["main/FORMAT", RECORD] {
        let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (from, to) = (redb(from.path()), redb(to.path()));
        // As an earlier release left it: the backup of one looks the same as that of the other.
        let value = Newer {
            format: 9,
            unheard_of: true,
        };
        let created = NAMED.put(from.as_ref(), &cipher(), name, &value, None).await;
        assert_eq!(created.unwrap(), Cas::Ok);
        put_entry(from.as_ref(), &NAMED, "a").await;
        back_up(from.as_ref(), &NAMED).await.unwrap();

        assert_refused(restore(from.as_ref(), to.as_ref(), &BARE).await, "app/main");
        assert_eq!(objects(to.as_ref()).await, []);

        // Nor is one that was left halfway gone on with.
        let mut begun = RestoreProgress::default();
        begun.backup_id = ID.to_string();
        let stored = put_json(to.as_ref(), "app/.restore.json", &begun, None, &cipher()).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        let before = objects(to.as_ref()).await;
        assert_refused(restore(from.as_ref(), to.as_ref(), &BARE).await, "app/main");
        assert_eq!(objects(to.as_ref()).await, before);
        to.delete("app/.restore.json").await.unwrap().ensure_complete().unwrap();

        // Where they can't be taken for a database, they are entries like any other.
        restore(from.as_ref(), to.as_ref(), &NAMED).await.unwrap();
        assert_eq!(NAMED.list_names(to.as_ref()).await.unwrap(), ["a", name]);
    }
}

#[tokio::test]
async fn nothing_is_restored_next_to_a_database() {
    let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (from, to) = (redb(from.path()), redb(to.path()));
    put_entry(from.as_ref(), &BARE, "a").await;
    back_up(from.as_ref(), &BARE).await.unwrap();
    create_database(&to, "app/main").await;
    let before = objects(to.as_ref()).await;

    assert_refused(restore(from.as_ref(), to.as_ref(), &BARE).await, "app/main");
    assert_eq!(objects(to.as_ref()).await, before);
}

#[tokio::test]
async fn entries_that_only_look_like_a_database_are_copied_and_migrated() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (db, to) = (redb(dir.path()), redb(other.path()));
    let mut names = vec!["FORMAT", "log/2026/0001", "log/FORMAT", "main/ckpt/7", "z"];
    for name in &names {
        put_entry(db.as_ref(), &BARE, name).await;
    }
    back_up(db.as_ref(), &BARE).await.unwrap();
    restore(db.as_ref(), to.as_ref(), &BARE).await.unwrap();
    names.sort_unstable();
    assert_eq!(BARE.list_names(to.as_ref()).await.unwrap(), names);

    let report = migrate(db.as_ref(), &BARE).await.unwrap();
    assert_eq!((report.is_clean(), report.rewritten), (true, names.len() as u64));
}

/// Nor does it cost them anything: the names of no database end in `.json`.
#[tokio::test]
async fn a_database_does_not_get_in_the_way_of_entries_that_end_in_json() {
    let mut requests = Vec::new();
    // No database can be below the second one.
    for prefix in ["app", "a.b"] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        create_database(&db, "app/main").await;
        let collection = Collection::new(prefix);
        for name in ["a", "main/FORMAT", RECORD] {
            put_entry(db.as_ref(), &collection, name).await;
        }
        let store = Store::over(&db);
        back_up(store.as_ref(), &collection).await.unwrap();
        restore(store.as_ref(), store.as_ref(), &collection).await.unwrap();
        assert_eq!(migrate(store.as_ref(), &collection).await.unwrap().rewritten, 3);
        requests.push(store.requests());
        let state = schema_state(db.as_ref(), &cipher(), &collection).await.unwrap();
        assert_eq!(state.version, 1);
        Database::open(db, cipher(), "app/main", Options::default())
            .await
            .unwrap();
    }
    assert_eq!(requests[0], requests[1]);
}

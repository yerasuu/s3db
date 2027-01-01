//! Committing and reading back, with one handle and with several.

use super::log::{Edit, append, create_table, records};
use super::open::{create, open};
use super::store::{Store, objects, redb};
use s3db::db::{Batch, Database, Snapshot, Version};
use s3db::{Backend, ErrorKind};
use std::sync::Arc;
use std::time::Duration;

/// Longer than any test takes, also those that make a commit insist for long with the clock paused.
pub const WAIT: Duration = Duration::from_secs(600);

pub fn one(table: &str, key: &str, value: &str) -> Batch {
    let mut batch = Batch::new();
    batch.put(table, key, value);
    batch
}

pub async fn read(snapshot: &Snapshot, table: &str, key: &str) -> Option<String> {
    let row = snapshot.get(table, key).await.unwrap()?;
    Some(String::from_utf8(row.value).unwrap())
}

/// A bucket with a database that has the table `t`.
pub async fn with_table() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = create(Arc::clone(&backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    (dir, backend, database)
}

#[tokio::test]
async fn what_is_committed_is_read_back_also_after_reopening() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("T", WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch
        .put("t", "kept", "first")
        .put("t", "empty", "")
        .put("t", "gone", "x")
        .put("T", "kept", "in the other table")
        .put("t", [0, 255], [255, 0]);
    let first = database.commit(batch, WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch
        .delete("t", "gone")
        .put("t", "gone too", "x")
        .delete("t", "gone too")
        .delete("t", "back")
        .put("t", "back", "yes")
        .delete("t", "never there");
    assert_eq!(batch.len(), 4);
    let second = database.commit(batch, WAIT).await.unwrap();
    assert_eq!((first.lsn(), first.index(), second.lsn(), second.index()), (3, 0, 4, 0));
    assert!(first < second);

    for snapshot in [database.snapshot(), open(backend).await.unwrap().snapshot()] {
        assert_eq!(snapshot.lsn(), 4);
        assert_eq!(read(&snapshot, "t", "kept").await.unwrap(), "first");
        assert_eq!(read(&snapshot, "T", "kept").await.unwrap(), "in the other table");
        assert_eq!(read(&snapshot, "t", "empty").await.unwrap(), "");
        assert_eq!(read(&snapshot, "t", "back").await.unwrap(), "yes");
        for absent in ["gone", "gone too", "never there", "KEPT", ""] {
            assert_eq!(snapshot.get("t", absent).await.unwrap(), None, "{absent:?}");
        }
        let row = snapshot.get("t", [0, 255]).await.unwrap().unwrap();
        assert_eq!((row.value, row.version), (vec![255, 0], first));
        assert_eq!(snapshot.get("t", "back").await.unwrap().unwrap().version, second);
        let unknown = snapshot.get("users", "kept").await.unwrap_err();
        assert_eq!(ErrorKind::of(&unknown), ErrorKind::NotFound);
    }
}

#[tokio::test]
async fn a_snapshot_does_not_change_while_others_write() {
    let (_dir, backend, database) = with_table().await;
    let other = open(backend).await.unwrap();
    let mut taken = vec![database.snapshot()];
    for round in 0..6 {
        let writer = if round % 2 == 0 { &database } else { &other };
        let mut batch = one("t", "k", &round.to_string());
        if round == 3 {
            batch.delete("t", "k");
        }
        writer.commit(batch, WAIT).await.unwrap();
        taken.push(database.latest().await.unwrap());
    }
    database.create_table("later", WAIT).await.unwrap();
    // Dropping one must not take what the others read.
    drop(taken.remove(3));
    let mut seen = Vec::new();
    for snapshot in &taken {
        seen.push(read(snapshot, "t", "k").await);
        assert!(snapshot.get("later", "k").await.is_err());
    }
    let expected = [None, Some("0"), Some("1"), None, Some("4"), Some("5")];
    assert_eq!(seen, expected.map(|value| value.map(str::to_string)));
    drop(database);
    assert_eq!(read(&taken[1], "t", "k").await.unwrap(), "0", "it outlives its handle");
}

#[tokio::test]
async fn handles_that_alternate_leave_no_gap() {
    let (_dir, backend, database) = with_table().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    let mut versions = Vec::new();
    for round in 0..10 {
        let key = round.to_string();
        versions.push(database.commit(one("t", &key, "a"), WAIT).await.unwrap().lsn());
        versions.push(other.commit(one("t", &key, "b"), WAIT).await.unwrap().lsn());
    }
    assert_eq!(versions, (2..=21).collect::<Vec<u64>>());
    assert_eq!(records(backend.as_ref()).await.len(), 21);
    assert_eq!(database.snapshot().lsn(), 20, "nobody follows the log on its own");
    assert_eq!(read(&database.snapshot(), "t", "9").await.unwrap(), "a");
    assert_eq!(read(&database.latest().await.unwrap(), "t", "9").await.unwrap(), "b");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handles_that_write_at_once_lose_nothing() {
    let (_dir, backend, _) = with_table().await;
    let writers = (0..4).map(|writer| {
        let backend = Arc::clone(&backend);
        tokio::spawn(async move {
            let database = open(backend).await.unwrap();
            let mut committed = Vec::new();
            for round in 0..15 {
                let key = format!("{writer}-{round}");
                let version = database.commit(one("t", &key, &key), WAIT).await.unwrap();
                committed.push((key, version));
            }
            committed
        })
    });
    let committed = futures::future::join_all(writers).await;
    let committed: Vec<(String, Version)> = committed.into_iter().flat_map(Result::unwrap).collect();
    assert_eq!(records(backend.as_ref()).await.len(), 61);
    let snapshot = open(backend).await.unwrap().snapshot();
    for (key, version) in committed {
        let row = snapshot.get("t", &key).await.unwrap().unwrap();
        assert_eq!((row.value, row.version), (key.into_bytes(), version));
    }
}

/// Also when the first one has to look for its table, and while others take positions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_commits_of_a_handle_keep_the_order_they_were_asked_in() {
    let (_dir, backend, database) = with_table().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    other.create_table("new", WAIT).await.unwrap();
    let rival = tokio::spawn(async move {
        for _ in 0..30 {
            other.commit(one("t", "rival", "x"), WAIT).await.unwrap();
        }
    });
    let commits = (0..30).map(|number| {
        let table = if number % 7 == 0 { "new" } else { "t" };
        let (database, batch) = (database.clone(), one(table, "last", &number.to_string()));
        async move { database.commit(batch, WAIT).await.unwrap() }
    });
    let versions = futures::future::join_all(commits).await;
    rival.await.unwrap();
    assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
    let latest = database.latest().await.unwrap();
    assert_eq!(read(&latest, "t", "last").await.unwrap(), "29");
    assert_eq!(read(&latest, "new", "last").await.unwrap(), "28");
}

#[tokio::test]
async fn a_table_of_another_process_is_found_by_its_name() {
    let (_dir, backend, database) = with_table().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    other.create_table("theirs", WAIT).await.unwrap();
    let version = database.commit(one("theirs", "k", "v"), WAIT).await.unwrap();
    assert_eq!(version.lsn(), 3);

    let before = objects(backend.as_ref()).await;
    let mut batch = one("t", "k", "v");
    batch.put("nobody's", "k", "v");
    let invalid = database.commit(batch, WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&invalid), ErrorKind::InvalidInput);
    let mut batch = one("t", "k", "v");
    batch.put("nobodys", "k", "v");
    let unknown = database.commit(batch, WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&unknown), ErrorKind::NotFound, "{unknown:#}");
    assert_eq!(
        objects(backend.as_ref()).await,
        before,
        "not even the row of the other table"
    );
}

#[tokio::test]
async fn creating_a_table_that_exists_writes_nothing() {
    let (_dir, backend, database) = with_table().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    other.create_table("theirs", WAIT).await.unwrap();
    // The first time it finds out by losing the position.
    for _ in 0..2 {
        database.create_table("theirs", WAIT).await.unwrap();
        database.create_table("t", WAIT).await.unwrap();
    }
    let edits: Vec<Edit> = records(backend.as_ref())
        .await
        .into_iter()
        .flat_map(|r| r.edits)
        .collect();
    assert_eq!(edits, [create_table("t"), create_table("theirs")]);

    let created =
        futures::future::join_all([&database, &other, &database, &other].map(|d| d.create_table("both", WAIT)));
    created.await.into_iter().for_each(Result::unwrap);
    assert_eq!(records(backend.as_ref()).await.len(), 3);
}

#[tokio::test]
async fn the_limits_are_checked_before_any_request() {
    let (_dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    let requests = store.requests();
    let longest = "a".repeat(64);

    let mut too_many = Batch::new();
    let mut too_big = Batch::new();
    for number in 0..=10_000_u32 {
        too_many.delete("t", number.to_be_bytes());
    }
    for number in 0..16_u8 {
        too_big.put("t", [number], vec![0; 1024 * 1024]);
    }
    let long_name = "a".repeat(65);
    let mut value_too_long = Batch::new();
    value_too_long.put("t", "k", vec![0; 1024 * 1024 + 1]);
    for (what, batch) in [
        ("empty", Batch::new()),
        ("no key", one("t", "", "v")),
        ("long key", one("t", &"k".repeat(1025), "v")),
        ("long value", value_too_long),
        ("too many", too_many),
        ("too big", too_big),
        ("no table", one("", "k", "v")),
        ("long table", one(&long_name, "k", "v")),
        ("table", one("a/b", "k", "v")),
    ] {
        let error = database.commit(batch, WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{what}: {error:#}");
    }
    for name in ["", ".", "a b", "ñ", "a\n", &long_name] {
        let error = database.create_table(name, WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{name:?}");
    }
    assert_eq!(store.requests(), requests);

    database.create_table(&longest, WAIT).await.unwrap();
    let mut most = Batch::new();
    for number in 0..10_000_u32 {
        most.put(&longest, number.to_be_bytes(), "");
    }
    database.commit(most, WAIT).await.unwrap();
    let mut biggest = Batch::new();
    for number in 0..15_u8 {
        biggest.put("t", [number], vec![number; 1024 * 1024]);
    }
    // What is left once the keys are counted.
    biggest.put("t", vec![15; 1024], vec![15; 1024 * 1024 - 1024 - 15]);
    database.commit(biggest, WAIT).await.unwrap();
    let snapshot = open(backend).await.unwrap().snapshot();
    assert_eq!(
        snapshot.get("t", [14]).await.unwrap().unwrap().value,
        vec![14; 1024 * 1024]
    );
}

#[tokio::test]
async fn a_database_has_a_limit_of_tables() {
    let (_dir, backend, database) = with_table().await;
    let edits = (1..4095).map(|number| create_table(&format!("t{number}"))).collect();
    append(backend.as_ref(), Vec::new(), edits).await;
    database.create_table("the_last", WAIT).await.unwrap();
    let error = database.create_table("one_more", WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    database.create_table("t4094", WAIT).await.unwrap();
    database.commit(one("the_last", "k", "v"), WAIT).await.unwrap();
    assert_eq!(
        records(backend.as_ref()).await.last().unwrap().txns[0].writes[0].0,
        4096
    );
}

#[tokio::test]
async fn neither_keys_nor_values_are_shown() {
    let (_dir, _, database) = with_table().await;
    let batch = one("t", "secret-key", "secret-value");
    let mut shown = format!("{batch:?}");
    database.commit(batch, WAIT).await.unwrap();
    let snapshot = database.snapshot();
    let row = snapshot.get("t", "secret-key").await.unwrap();
    shown += &format!("{database:?} {snapshot:?} {row:?}");
    let long = database
        .commit(one("t", &"secret".repeat(200), "v"), WAIT)
        .await
        .unwrap_err();
    shown += &format!("{long:?} {long:#}");
    assert!(!shown.contains("secret"), "{shown}");
}

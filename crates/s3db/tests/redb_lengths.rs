//! The lengths that a `redb` bucket keeps apart from its objects are always those of the objects, also in a database of
//! an older version.

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableError};
use s3db::{Backend, BatchOp, BatchOutcome, Cas, ErrorKind, LocalEngine, LocalParams, RedbBackend};
use std::path::Path;

/// As every version before 0.9.0 has them, the second one since 0.7.0.
const ROWS: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("s3db");
const OLD_FLOOR: TableDefinition<(), u64> = TableDefinition::new("s3db_etag_floor");
/// Higher than the clock gives, for what comes after it to show that it was looked at.
const AHEAD: u64 = 1 << 60;
const LIMIT: usize = 32 << 20;

fn open(root: &Path) -> RedbBackend {
    let mut params = LocalParams::new(root.to_str().unwrap(), LocalEngine::Redb);
    params.max_get_bytes = LIMIT as u64;
    RedbBackend::new(&params)
}

fn database(root: &Path) -> Database {
    Database::create(root.join("s3db.redb")).unwrap()
}

/// Changes the objects as a version up to 0.6.3 does.
fn write_as_0_6_3(root: &Path, put: &[(&str, &[u8])], delete: &[&str]) {
    let db = database(root);
    let txn = db.begin_write().unwrap();
    {
        let mut rows = txn.open_table(ROWS).unwrap();
        for (key, body) in put {
            rows.insert(key, (7, *body)).unwrap();
        }
        for key in delete {
            assert!(rows.remove(key).unwrap().is_some());
        }
    }
    txn.commit().unwrap();
}

/// A bucket of 0.8.1, which deleted an object of version [`AHEAD`].
fn old_bucket(root: &Path) {
    write_as_0_6_3(root, &[("a", b"1"), ("b/c", b"four"), ("b/d", b"")], &[]);
    let db = database(root);
    let txn = db.begin_write().unwrap();
    txn.open_table(OLD_FLOOR).unwrap().insert((), AHEAD).unwrap();
    txn.commit().unwrap();
}

fn listed(entries: &[(&str, u64)]) -> Vec<(String, u64)> {
    entries.iter().map(|(key, len)| (key.to_string(), *len)).collect()
}

/// What is listed is what there is.
async fn assert_lengths(root: &Path, case: &str) {
    let listed = open(root).list_prefix("").await.unwrap();
    let db = database(root);
    let read = db.begin_read().unwrap();
    let rows = read.open_table(ROWS).unwrap();
    let there: Vec<_> = rows
        .iter()
        .unwrap()
        .map(|row| row.unwrap())
        .map(|(key, row)| (key.value().to_string(), row.value().1.len() as u64))
        .collect();
    assert_eq!(listed, there, "{case}");
}

async fn etag(bucket: &RedbBackend, key: &str) -> String {
    bucket.get(key).await.unwrap().1.unwrap()
}

#[tokio::test]
async fn every_write_keeps_the_length() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for key in ["a", "b", "c", "d", "e", "f"] {
        assert_eq!(open(root).put_cas(key, vec![1; 10], None).await.unwrap(), Cas::Ok);
    }
    assert_lengths(root, "created").await;
    let of_a = etag(&open(root), "a").await;
    assert_eq!(
        open(root).put_cas("a", vec![1; 5000], Some(&of_a)).await.unwrap(),
        Cas::Ok
    );
    assert_lengths(root, "replaced").await;
    for expected in [None, Some(of_a.as_str())] {
        assert_eq!(
            open(root).put_cas("a", vec![1; 3], expected).await.unwrap(),
            Cas::Conflict
        );
        assert_lengths(root, "not replaced").await;
    }
    assert_eq!(open(root).delete("b").await.unwrap().confirmed, 1);
    assert_lengths(root, "deleted").await;
    let of_c = etag(&open(root), "c").await;
    assert_eq!(open(root).delete_cas("c", &of_a).await.unwrap(), Cas::Conflict);
    assert_eq!(open(root).delete_cas("c", &of_c).await.unwrap(), Cas::Ok);
    assert_lengths(root, "deleted by its etag").await;
    let keys = ["d", "not there"].map(String::from);
    assert_eq!(open(root).delete_many(&keys).await.unwrap().confirmed, 2);
    assert_lengths(root, "deleted together").await;

    let batch = |etag: Option<String>| {
        vec![
            BatchOp::put("e".to_string(), vec![1; 77], etag),
            BatchOp::put("g".to_string(), vec![1; 78], None),
            BatchOp::delete("f".to_string()),
        ]
    };
    let bucket = open(root);
    let atomic = bucket.as_atomic().unwrap();
    assert_eq!(atomic.commit_batch(batch(None)).await.unwrap(), BatchOutcome::Conflict);
    let of_e = etag(&bucket, "e").await;
    assert_eq!(
        atomic.commit_batch(batch(Some(of_e))).await.unwrap(),
        BatchOutcome::Applied
    );
    drop(bucket);
    assert_lengths(root, "a batch").await;
    assert_eq!(
        open(root).list_prefix("").await.unwrap(),
        listed(&[("a", 5000), ("e", 77), ("g", 78)])
    );
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_stream_keeps_the_length() {
    let dir = tempfile::tempdir().unwrap();
    let (root, source) = (dir.path().join("bucket"), dir.path().join("source"));
    for len in [100, 10_000, 1] {
        std::fs::write(&source, vec![1; len]).unwrap();
        open(&root).put_stream("k", &source).await.unwrap();
        assert_eq!(open(&root).list_prefix("").await.unwrap(), listed(&[("k", len as u64)]));
    }
}

#[tokio::test]
async fn loaded_objects_have_a_length() {
    let dir = tempfile::tempdir().unwrap();
    let entries = vec![
        ("a".to_string(), vec![1; 10], None),
        ("b".to_string(), vec![1; 20], Some("5".to_string())),
    ];
    assert_eq!(open(dir.path()).bulk_load_with_etags(entries, 0).await.unwrap(), 2);
    assert_lengths(dir.path(), "loaded").await;
}

#[tokio::test]
async fn a_database_of_an_older_version_is_read_and_gets_its_lengths_with_the_first_write() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    old_bucket(root);
    let all = [("a", 1), ("b/c", 4), ("b/d", 0)];
    let bucket = open(root);
    assert_eq!(bucket.list_prefix("").await.unwrap(), listed(&all));
    assert_eq!(
        bucket.list_page("b", None, 1).await.unwrap().entries,
        listed(&all[1..2])
    );
    assert_eq!(bucket.get("b/c").await.unwrap(), (b"four".to_vec(), Some("7".into())));
    assert_eq!(bucket.get("none").await.unwrap(), (Vec::new(), None));
    assert_eq!(bucket.get_range("b/c", 1, 2).await.unwrap(), b"ou");
    assert_eq!(bucket.as_range().unwrap().range("a", "b/d").await.unwrap().len(), 2);
    drop(bucket);
    // Reading changes nothing in it.
    let db = database(root);
    db.begin_read().unwrap().open_table(OLD_FLOOR).unwrap();
    drop(db);

    // One that is refused has recorded them all the same.
    let refused = open(root).put_cas("a", b"new".to_vec(), None).await.unwrap();
    assert_eq!(refused, Cas::Conflict);
    assert_eq!(open(root).list_prefix("").await.unwrap(), listed(&all));
    assert_eq!(open(root).put_cas("new", b"22".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_lengths(root, "after the first write").await;
    let created: u64 = etag(&open(root), "new").await.parse().unwrap();
    assert!(created > AHEAD, "the highest version deleted was lost: {created}");
}

/// It would leave the lengths of what it replaces.
#[tokio::test]
async fn an_older_version_can_read_the_database_and_not_write_to_it() {
    let dir = tempfile::tempdir().unwrap();
    old_bucket(dir.path());
    assert_eq!(open(dir.path()).delete("a").await.unwrap().confirmed, 1);
    let db = database(dir.path());
    let txn = db.begin_write().unwrap();
    let opened = txn.open_table(OLD_FLOOR).map(drop);
    assert!(
        matches!(opened, Err(TableError::TableTypeMismatch { .. })),
        "{opened:?}"
    );
    drop(txn);
    let read = db.begin_read().unwrap();
    let rows = read.open_table(ROWS).unwrap();
    assert_eq!(rows.get("b/c").unwrap().unwrap().value(), (7, b"four".as_slice()));
}

/// Up to 0.6.3 there was nothing that they could be stopped by.
#[tokio::test]
async fn what_0_6_3_creates_and_deletes_afterwards_is_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    old_bucket(root);
    assert_eq!(open(root).delete("a").await.unwrap().confirmed, 1);
    write_as_0_6_3(root, &[("z", b"333")], &[]);
    let all = [("b/c", 4), ("b/d", 0), ("z", 3)];
    assert_eq!(open(root).list_prefix("").await.unwrap(), listed(&all));
    assert_eq!(open(root).get("z").await.unwrap().0, b"333");
    write_as_0_6_3(root, &[], &["b/c", "b/d"]);
    assert_eq!(open(root).list_prefix("").await.unwrap(), listed(&all[2..]));
    assert_eq!(open(root).put_cas("new", vec![1; 9], None).await.unwrap(), Cas::Ok);
    assert_lengths(root, "recorded again").await;
    // The highest version deleted is still there.
    assert!(etag(&open(root), "new").await.parse::<u64>().unwrap() > AHEAD);
}

#[tokio::test]
async fn the_limit_holds_in_a_database_of_an_older_version() {
    let dir = tempfile::tempdir().unwrap();
    let large = vec![7; LIMIT + 1];
    write_as_0_6_3(dir.path(), &[("large", &large), ("small", b"1")], &[]);
    for is_recorded in [false, true] {
        let bucket = open(dir.path());
        if is_recorded {
            assert_eq!(bucket.put_cas("new", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        let refused = bucket.get("large").await.map(drop).unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
        assert_eq!(bucket.get("small").await.unwrap().0, b"1");
        assert_eq!(bucket.get_range("large", LIMIT as u64, 1).await.unwrap(), [7]);
        let range = bucket.as_range().unwrap();
        assert_eq!(range.range("m", "z").await.unwrap().len(), 1 + usize::from(is_recorded));
        let refused = range.range("a", "z").await.map(drop).unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    }
}

/// Of several that come to an older database at once, one records the lengths and none of their writes is lost.
#[tokio::test]
async fn several_can_begin_to_write_at_once() {
    let dir = tempfile::tempdir().unwrap();
    old_bucket(dir.path());
    let writes = (0..8).map(|n| {
        let bucket = open(dir.path());
        tokio::spawn(async move { bucket.put_cas(&format!("new{n}"), vec![1; n], None).await })
    });
    let writes: Vec<_> = writes.collect();
    for write in writes {
        assert_eq!(write.await.unwrap().unwrap(), Cas::Ok);
    }
    assert_eq!(open(dir.path()).list_prefix("").await.unwrap().len(), 11);
    assert_lengths(dir.path(), "after all").await;
}

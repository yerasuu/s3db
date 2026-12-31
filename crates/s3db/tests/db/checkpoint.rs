//! Checkpoints: what is stored, that opening from one is like reading the whole log, and what
//! becomes of a handle, or of a listing, that is behind a log that was trimmed.

use crate::bucket::Memory;
use crate::commit::{WAIT, one, read, with_table};
use crate::flush::{insert, replace};
use crate::log::{
    Edit, HEADER, IdempotencyKey, Record, Sst, Txn, append, create_table, digested, key as log_key, next, opened,
    records, sealed, sealed_bytes, txn, undigested,
};
use crate::open::{create, open};
use crate::outcomes::{assert_not_stored, hold};
use crate::sst::named;
use crate::store::{Fault, Op, Store, objects, put, redb};
use anyhow::Result;
use s3db::db::{Batch, Database};
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

pub const PREFIX: &str = "app/main/ckpt/";

pub fn key(lsn: u64) -> String {
    format!("{PREFIX}{lsn:020}")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub requires: u32,
    pub database: ByteBuf,
    pub applied: u64,
    pub flushed: u64,
    pub digest: ByteBuf,
    pub next_table: u32,
    pub tables: Vec<Table>,
    pub sst: Vec<Sst>,
    pub retired: Vec<Retired>,
    pub options: Kept,
    pub committed: u64,
    pub keys_since: u64,
    pub keys: Vec<Remembered>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Table {
    id: u32,
    name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Retired {
    name: String,
    at: u64,
    committed: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Kept {
    pub key_window: u64,
    pub retention: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Remembered {
    pub at: (u64, u32),
    pub number: u64,
    pub key: IdempotencyKey,
}

pub async fn stored(backend: &dyn Backend, lsn: u64) -> Checkpoint {
    let (body, etag) = backend.get(&key(lsn)).await.unwrap();
    assert!(etag.is_some(), "no checkpoint at {lsn}");
    let plain = opened(&key(lsn), &body);
    let found = rmp_serde::from_slice(&plain).unwrap();
    assert_eq!(
        plain,
        rmp_serde::to_vec_named(&found).unwrap(),
        "the documented encoding"
    );
    found
}

/// The object of the position `lsn` that says `checkpoint`, true or not.
pub fn forged(lsn: u64, checkpoint: &impl Serialize) -> Vec<u8> {
    sealed(&key(lsn), checkpoint)
}

/// The positions of those that are stored, in order.
pub async fn listed(backend: &dyn Backend) -> Vec<u64> {
    let found = backend.list_prefix(PREFIX).await.unwrap();
    let mut found: Vec<u64> = found
        .iter()
        .map(|(key, _)| key[PREFIX.len()..].parse().unwrap())
        .collect();
    found.sort_unstable();
    found
}

/// What section 4.3 of the document says that is left of a record, whose stored bytes these are.
pub fn remnant(record: &Record, stored: &[u8]) -> Vec<u8> {
    #[derive(Serialize)]
    struct Remnant<'a> {
        database: &'a ByteBuf,
        lsn: u64,
        id: &'a ByteBuf,
        digest: ByteBuf,
    }
    let left = Remnant {
        database: &record.database,
        lsn: record.lsn,
        id: &record.id,
        digest: ByteBuf::from(Sha256::digest(stored).to_vec()),
    };
    let sealed = sealed(&format!("{}#remnant", log_key(record.lsn)), &left);
    digested([HEADER, undigested(&sealed)].concat())
}

/// Leaves a remnant in the place of the records `positions`, whoever needs them.
pub async fn trim(backend: &dyn Backend, positions: std::ops::RangeInclusive<u64>) {
    for lsn in positions {
        let (body, etag) = backend.get(&log_key(lsn)).await.unwrap();
        if body.starts_with(b"s3db remnant 1\n\0") {
            continue;
        }
        let record = rmp_serde::from_slice(&opened(&log_key(lsn), &body)).unwrap();
        let trimmed = backend
            .put_cas(&log_key(lsn), remnant(&record, &body), etag.as_deref())
            .await;
        assert_eq!(trimmed.unwrap(), Cas::Ok, "{lsn}");
    }
}

/// Changes the object at `key`, which is there.
pub async fn overwrite(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let (_, etag) = backend.get(key).await.unwrap();
    assert_eq!(backend.put_cas(key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
}

/// A store that leaves out of its listings the checkpoints before or after some positions, or the SSTs.
#[derive(Debug)]
struct Hiding {
    inner: Arc<dyn Backend>,
    shown: std::ops::Range<u64>,
    shows_ssts: bool,
    listings: Mutex<usize>,
}

fn showing(inner: &Arc<dyn Backend>, shown: std::ops::Range<u64>) -> Arc<Hiding> {
    Arc::new(Hiding {
        inner: Arc::clone(inner),
        shown,
        shows_ssts: true,
        listings: Mutex::default(),
    })
}

pub fn hiding_ssts(inner: &Arc<dyn Backend>) -> Arc<dyn Backend> {
    Arc::new(Hiding {
        inner: Arc::clone(inner),
        shown: 0..u64::MAX,
        shows_ssts: false,
        listings: Mutex::default(),
    })
}

#[async_trait::async_trait]
impl Backend for Hiding {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let mut listed = self.inner.list_prefix(prefix).await?;
        if prefix == PREFIX {
            *self.listings.lock().unwrap() += 1;
            listed.retain(|(key, _)| self.shown.contains(&key[PREFIX.len()..].parse().unwrap()));
        }
        if !self.shows_ssts {
            listed.retain(|(key, _)| !key.ends_with(".sst"));
        }
        Ok(listed)
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn bytes(text: &str) -> ByteBuf {
    ByteBuf::from(text.as_bytes())
}

pub fn own(id: u8) -> IdempotencyKey {
    IdempotencyKey::Own {
        id: ByteBuf::from([id; 16]),
        created: 1,
    }
}

fn client(id: u8) -> IdempotencyKey {
    IdempotencyKey::Client {
        id: ByteBuf::from([id; 16]),
        request: ByteBuf::from([5; 16]),
    }
}

pub fn keyed(key: IdempotencyKey, row: &str, value: &str) -> Txn {
    Txn {
        key: Some(key),
        ..txn(&[(1, row, Some(value))])
    }
}

pub async fn put_row(database: &Database, key: &str, value: &str) {
    database.commit(one("t", key, value), WAIT).await.unwrap();
}

/// Position 1 creates `t`, 2 to 4 write to it, 5 flushes them, 6 writes `late` and 7 is what
/// the checkpoint is of.
pub async fn with_checkpoint() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_table().await;
    write_checkpoint(&database).await;
    (dir, backend, database)
}

/// [`with_checkpoint`] and one of position 8 after it, so that all that was flushed can be trimmed.
pub async fn with_two_checkpoints() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_checkpoint().await;
    assert_eq!(another_checkpoint(&database).await, 8);
    (dir, backend, database)
}

/// Stores a checkpoint of a position of its own, which creates a table: trimming goes by the one before the
/// newest. Which one.
pub async fn another_checkpoint(database: &Database) -> u64 {
    let next = database.latest().await.unwrap().lsn() + 1;
    database.create_table(&format!("at-{next}"), WAIT).await.unwrap();
    let at = database.checkpoint().await.unwrap();
    assert!(at >= next);
    at
}

/// [`with_checkpoint`] in memory, for tests that make many.
pub async fn with_checkpoint_in_memory() -> (Arc<dyn Backend>, Database) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = create(Arc::clone(&backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    write_checkpoint(&database).await;
    (backend, database)
}

pub async fn write_checkpoint(database: &Database) {
    for (key, value) in [("a", "1"), ("b", "2"), ("a", "3")] {
        put_row(database, key, value).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    put_row(database, "late", "4").await;
    database.create_table("u", WAIT).await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 7);
}

pub async fn has_all(database: &Database) {
    let snapshot = database.latest().await.unwrap();
    for (key, value) in [("a", "3"), ("b", "2"), ("late", "4")] {
        assert_eq!(read(&snapshot, "t", key).await.unwrap(), value, "{key}");
    }
    assert_eq!(snapshot.get("u", "none").await.unwrap(), None);
}

#[tokio::test]
async fn a_checkpoint_is_stored_as_documented() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("a", WAIT).await.unwrap();
    for value in ["1", "2", "3"] {
        put_row(&database, "k", value).await;
        assert!(database.flush(WAIT).await.unwrap());
    }
    let mut sst = named(backend.as_ref()).await;
    let mut names: Vec<String> = sst.iter().map(|sst| sst.name.clone()).collect();
    names.truncate(2);
    let remove = |name: &String| Edit::Tables {
        from: 7,
        to: 7,
        remove: vec![name.clone()],
        add: Vec::new(),
    };
    let options = Edit::Options {
        key_window: 3,
        retention: 50,
    };
    // In the order of their positions and not of their names, but in that one within a position.
    append(backend.as_ref(), vec![keyed(own(1), "gone", "x")], vec![options]).await;
    append(
        backend.as_ref(),
        vec![Txn::default(), keyed(own(2), "x", "x"), keyed(client(2), "y", "y")],
        vec![remove(&names[1]), remove(&names[0])],
    )
    .await;
    append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
    append(backend.as_ref(), vec![keyed(client(1), "z", "z")], Vec::new()).await;
    // It follows the log first.
    assert_eq!(database.checkpoint().await.unwrap(), 12);
    assert_eq!(listed(backend.as_ref()).await, [12]);

    names.sort();
    let found = stored(backend.as_ref(), 12).await;
    let (last, _) = backend.get(&log_key(12)).await.unwrap();
    let expected = Checkpoint {
        requires: 1,
        database: records(backend.as_ref()).await[0].database.clone(),
        applied: 12,
        flushed: 7,
        digest: ByteBuf::from(Sha256::digest(&last).to_vec()),
        next_table: 3,
        // By identifier and not by name.
        tables: vec![
            Table {
                id: 1,
                name: "t".to_string(),
            },
            Table {
                id: 2,
                name: "a".to_string(),
            },
        ],
        sst: vec![sst.remove(2)],
        retired: names
            .into_iter()
            .map(|name| Retired {
                name,
                at: 10,
                committed: 7,
            })
            .collect(),
        options: Kept {
            key_window: 3,
            retention: 50,
        },
        // The one of position 9 is forgotten, as there were three more transactions.
        committed: 8,
        keys_since: 10,
        keys: vec![
            Remembered {
                at: (10, 1),
                number: 6,
                key: own(2),
            },
            Remembered {
                at: (10, 2),
                number: 7,
                key: client(2),
            },
            Remembered {
                at: (12, 0),
                number: 8,
                key: client(1),
            },
        ],
    };
    assert_eq!(found, expected);
}

/// Byte by byte, so that these tests and the crate can't be wrong in the same way.
#[tokio::test]
async fn the_bytes_of_a_checkpoint_are_the_documented_ones() {
    let (_dir, backend, database) = with_table().await;
    assert_eq!(database.checkpoint().await.unwrap(), 1);
    let (body, _) = backend.get(&key(1)).await.unwrap();
    let plain = opened(&key(1), &body);
    let (first, _) = backend.get(&log_key(1)).await.unwrap();
    let id = &records(backend.as_ref()).await[0].database;
    let expected = [
        b"\x8d\xa8requires\x01\xa8database\xc4\x10".as_slice(),
        id,
        b"\xa7applied\x01\xa7flushed\x00\xa6digest\xc4\x20",
        &Sha256::digest(&first),
        b"\xaanext_table\x02\xa6tables\x91\x82\xa2id\x01\xa4name\xa1t\xa3sst\x90\xa7retired\x90",
        b"\xa7options\x82\xaakey_window\xcd\x03\xe8\xa9retention\x64\xa9committed\x00\xaakeys_since\x01\xa4keys\x90",
    ]
    .concat();
    assert_eq!(plain, expected);
}

#[tokio::test]
async fn a_database_without_commits_has_nothing_to_store() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = create(Arc::clone(&backend)).await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 0);
    assert_eq!(objects(backend.as_ref()).await.len(), 1);
    database.create_table("t", WAIT).await.unwrap();
    assert_eq!(open(backend).await.unwrap().checkpoint().await.unwrap(), 1);
}

/// After any history, a handle that starts from a checkpoint knows the same as one that reads the
/// whole log, also of what is not seen until later. If the two states were different, so would be
/// the checkpoints that they make of them, and the second one says so.
#[tokio::test]
async fn opening_from_a_checkpoint_is_like_reading_the_whole_log() {
    let (_dir, backend, database) = with_table().await;
    let unseen = showing(&backend, 0..0);
    let mut used = 0_u8;
    for round in 0..60_usize {
        let row = (round * 7 % 11).to_string();
        match round * 5 % 12 {
            0 | 1 => {
                let mut batch = Batch::new();
                batch.delete("t", row.as_str());
                database.commit(batch, WAIT).await.unwrap();
            }
            2 | 3 => drop(database.flush(WAIT).await.unwrap()),
            4 => {
                let name = format!("t{round}");
                database.create_table(&name, WAIT).await.unwrap();
                database.commit(one(&name, &row, "new"), WAIT).await.unwrap();
            }
            5 | 6 => {
                used += 1;
                append(backend.as_ref(), vec![keyed(own(used), &row, "own")], Vec::new()).await;
            }
            7 => {
                let options = Edit::Options {
                    key_window: 3 + round as u64 % 5,
                    retention: 2 + round as u64 % 7,
                };
                append(backend.as_ref(), Vec::new(), vec![options]).await;
            }
            8 => {
                // As a compaction would, but for its result.
                let last = stored(backend.as_ref(), *listed(backend.as_ref()).await.last().unwrap()).await;
                let remove = last.sst.iter().take(1).map(|sst| sst.name.clone()).collect();
                let change = Edit::Tables {
                    from: last.flushed,
                    to: last.flushed,
                    remove,
                    add: Vec::new(),
                };
                append(backend.as_ref(), Vec::new(), vec![change]).await;
            }
            9 => {
                let mut large = one("t", &row, &round.to_string());
                large.put("t", "~padding", vec![b'x'; 64 * 1024]);
                database.commit(large, WAIT).await.unwrap();
            }
            _ => put_row(&database, &row, &round.to_string()).await,
        }
        // Some start further behind, with records on top of the checkpoint.
        if round % 4 == 1 {
            database.checkpoint().await.unwrap();
        }

        let from_checkpoint = open(Arc::clone(&backend)).await.unwrap();
        let whole = open(unseen.clone()).await.unwrap();
        let (a, b) = (from_checkpoint.snapshot(), whole.snapshot());
        assert_eq!(a.lsn(), b.lsn(), "{round}");
        for row in 0..11 {
            let row = row.to_string();
            assert_eq!(
                a.get("t", &row).await.unwrap(),
                b.get("t", &row).await.unwrap(),
                "{round}"
            );
        }
        let at = whole.checkpoint().await.unwrap();
        assert_eq!(from_checkpoint.checkpoint().await.unwrap(), at, "{round}");
        if round % 4 != 1 {
            let _ = backend.delete(&key(at)).await.unwrap();
        }
    }
    let last = stored(backend.as_ref(), *listed(backend.as_ref()).await.last().unwrap()).await;
    assert!(
        last.sst.len() > 1 && last.next_table > 3 && last.flushed > 20,
        "{last:?}"
    );
}

#[tokio::test]
async fn opening_from_a_checkpoint_reads_only_what_it_does_not_have() {
    let (_dir, backend, database) = with_checkpoint().await;
    put_row(&database, "later", "5").await;
    let store = Store::over(&backend);
    let opened = open(store.clone()).await.unwrap();
    // `FORMAT` twice, the checkpoint, the records 5 to 8, that there is no more, and both listings. The last ones
    // are asked for four at once, so two more may be behind the end.
    let requests = store.requests();
    assert!((10..=12).contains(&requests), "{requests}");
    has_all(&opened).await;
    assert_eq!(read(&opened.snapshot(), "t", "later").await.unwrap(), "5");

    // Conditions go by rows of the three places: an SST, the log before the checkpoint and after it.
    for (key, value) in [("a", "3"), ("late", "4"), ("later", "5")] {
        assert_not_stored(opened.commit(insert(key, "x"), WAIT).await, ErrorKind::Conflict);
        let row = opened.snapshot().get("t", key).await.unwrap().unwrap();
        assert_eq!(row.value, value.as_bytes());
        opened.commit(replace(key, "new", row.version), WAIT).await.unwrap();
    }
    opened.commit(insert("fresh", "x"), WAIT).await.unwrap();
    // And what is flushed from there on has them all.
    assert!(opened.flush(WAIT).await.unwrap());
    let after = open(backend).await.unwrap().snapshot();
    for (key, value) in [
        ("a", "new"),
        ("b", "2"),
        ("late", "new"),
        ("later", "new"),
        ("fresh", "x"),
    ] {
        assert_eq!(read(&after, "t", key).await.unwrap(), value);
    }
}

#[tokio::test]
async fn a_checkpoint_of_a_log_without_rows_is_as_good_as_any() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("u", WAIT).await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 2);
    assert_eq!(stored(backend.as_ref(), 2).await.flushed, 0);
    let opened = open(Arc::clone(&backend)).await.unwrap();
    put_row(&opened, "k", "v").await;
    assert_eq!(
        read(&open(backend).await.unwrap().snapshot(), "t", "k").await.unwrap(),
        "v"
    );
}

/// Dropping the records that a checkpoint covers changes nothing for anybody.
#[tokio::test(start_paused = true)]
async fn a_trimmed_log_is_opened_and_written_to() {
    let (_dir, backend, database) = with_checkpoint().await;
    trim(backend.as_ref(), 1..=4).await;
    has_all(&database).await;
    let opened = open(Arc::clone(&backend)).await.unwrap();
    has_all(&opened).await;
    put_row(&opened, "more", "5").await;
    assert!(database.flush(WAIT).await.unwrap());
    let at = opened.checkpoint().await.unwrap();
    assert_eq!(at, 9);
    trim(backend.as_ref(), 1..=8).await;
    // What is left of the older one doesn't get in the way.
    assert_eq!(listed(backend.as_ref()).await, [7, 9]);
    let store = Store::over(&backend);
    open(store.clone()).await.unwrap();
    // `FORMAT` twice, the newest checkpoint, its record 9, that there is no more, and both listings.
    assert_eq!(store.requests(), 7);
    for database in [&database, &opened, &open(backend).await.unwrap()] {
        has_all(database).await;
        assert_eq!(read(&database.snapshot(), "t", "more").await.unwrap(), "5");
    }
}

/// A listing only proposes: one that leaves keys out ends in a longer read or in an error.
#[tokio::test(start_paused = true)]
async fn a_listing_that_hides_checkpoints_never_shows_less_than_there_is() {
    let (_dir, backend, database) = with_checkpoint().await;
    put_row(&database, "more", "5").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 9);
    for shown in [0..8, 8..10, 0..0] {
        has_all(&open(showing(&backend, shown)).await.unwrap()).await;
    }
    // With what the older one needs trimmed, only the newest one will do.
    trim(backend.as_ref(), 1..=8).await;
    has_all(&open(showing(&backend, 8..10)).await.unwrap()).await;
    for (shown, listings) in [(0..8, 9), (0..0, 9)] {
        let hiding = showing(&backend, shown.clone());
        let error = open(hiding.clone()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{shown:?}: {error:#}");
        // The one that finds the older one or none, and 8 that find nothing new.
        assert_eq!(*hiding.listings.lock().unwrap(), listings, "{shown:?}");
    }
    // With the last record trimmed as well nothing covers it.
    trim(backend.as_ref(), 9..=9).await;
    let error = open(Arc::clone(&backend)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

/// Whoever is behind starts again from a checkpoint, and what it had taken out stays as it was.
#[tokio::test(start_paused = true)]
async fn a_handle_that_was_left_behind_goes_on_from_a_checkpoint() {
    let (_dir, backend, database) = with_table().await;
    put_row(&database, "k", "old").await;
    let behind = open(Arc::clone(&backend)).await.unwrap();
    let flushed_too = behind.snapshot();
    assert!(behind.flush(WAIT).await.unwrap());
    put_row(&behind, "k", "newer").await;
    put_row(&behind, "only here", "x").await;
    let before = behind.snapshot();

    let mut batch = one("t", "k", "newest");
    batch.delete("t", "only here");
    let last = database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    put_row(&database, "late", "y").await;
    database.create_table("u", WAIT).await.unwrap();
    let at = database.checkpoint().await.unwrap();
    trim(backend.as_ref(), 1..=last.lsn()).await;
    put_row(&database, "after", "z").await;

    // Several find out at once, and none goes back.
    let looks = futures::future::join_all((0..8).map(|_| behind.latest())).await;
    for look in looks {
        let look = look.unwrap();
        assert_eq!(look.lsn(), at + 1);
        assert_eq!(read(&look, "t", "k").await.unwrap(), "newest");
        assert_eq!(read(&look, "t", "only here").await, None);
        assert_eq!(read(&look, "t", "late").await.unwrap(), "y");
        assert_eq!(read(&look, "t", "after").await.unwrap(), "z");
        assert_eq!(look.get("u", "k").await.unwrap(), None);
    }
    for (snapshot, k, only) in [(&flushed_too, "old", None), (&before, "newer", Some("x"))] {
        assert_eq!(read(snapshot, "t", "k").await.unwrap(), k);
        assert_eq!(read(snapshot, "t", "only here").await.as_deref(), only);
        assert_eq!(read(snapshot, "t", "late").await, None);
        assert!(ErrorKind::of(&snapshot.get("u", "k").await.unwrap_err()) == ErrorKind::NotFound);
    }
    drop(flushed_too);
    assert_eq!(read(&before, "t", "k").await.unwrap(), "newer");
    drop(before);

    assert_not_stored(behind.commit(insert("k", "x"), WAIT).await, ErrorKind::Conflict);
    behind.commit(replace("k", "x", last), WAIT).await.unwrap();
    assert!(behind.flush(WAIT).await.unwrap());
    let after = database.latest().await.unwrap();
    for (key, value) in [("k", "x"), ("late", "y"), ("after", "z")] {
        assert_eq!(read(&after, "t", key).await.unwrap(), value);
    }
}

/// One that doesn't cover what was trimmed is of no use, so its records aren't read.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_does_not_cover_a_remnant_costs_one_read() {
    let (_dir, backend, database) = with_table().await;
    let behind = Store::over(&backend);
    let handle = open(behind.clone()).await.unwrap();
    for value in ["1", "2", "3"] {
        put_row(&database, "k", value).await;
    }
    database.checkpoint().await.unwrap();
    trim(backend.as_ref(), 1..=2).await;
    let before = behind.requests();
    let error = handle.latest().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // The remnant, the listing that has it, the checkpoint, and 8 listings with nothing else. After the first
    // of these, `FORMAT`: whether the database was destroyed.
    assert_eq!(behind.requests() - before, 12);
    assert_eq!(handle.snapshot().lsn(), 1);
}

/// One call finds the checkpoint while another one of the same handle gets past it.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_is_loaded_late_does_not_take_the_handle_back() {
    let (_dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let behind = open(store.clone()).await.unwrap();
    let database = open(Arc::clone(&backend)).await.unwrap();
    put_row(&database, "k", "v").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    trim(backend.as_ref(), 1..=2).await;
    for value in ["w", "x"] {
        put_row(&database, "k", value).await;
    }

    let (release, held) = hold();
    store.next(Op::Get, &key(3), held);
    let slow = tokio::spawn({
        let behind = behind.clone();
        async move { behind.latest().await.unwrap().lsn() }
    });
    while store.has_faults() {
        tokio::task::yield_now().await;
    }
    assert_eq!(behind.latest().await.unwrap().lsn(), 5);
    // Whoever goes back to position 3 reads this again.
    store.next(Op::Get, &log_key(4), Fault::Refuse);
    release.send(()).unwrap();
    assert_eq!(slow.await.unwrap(), 5);
    assert!(store.has_faults());
    assert_eq!(read(&behind.snapshot(), "t", "k").await.unwrap(), "x");
}

/// One call finds the remnant once another one of the same handle is past all the checkpoints.
#[tokio::test(start_paused = true)]
async fn a_remnant_that_is_read_late_needs_no_checkpoint() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    let behind = open(store.clone()).await.unwrap();
    put_row(&database, "k", "v").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    trim(backend.as_ref(), 1..=2).await;
    put_row(&database, "k", "w").await;

    let (release, held) = hold();
    store.next(Op::Get, &log_key(2), held);
    let slow = tokio::spawn({
        let behind = behind.clone();
        async move { behind.latest().await.map(|snapshot| snapshot.lsn()) }
    });
    while store.has_faults() {
        tokio::task::yield_now().await;
    }
    assert_eq!(behind.latest().await.unwrap().lsn(), 4);
    release.send(()).unwrap();
    assert_eq!(slow.await.unwrap().unwrap(), 4);
}

/// The one it had found is gone, and by then another call of the handle is past what it needed.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_is_not_looked_for_once_the_handle_is_past_it() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    let behind = open(store.clone()).await.unwrap();
    put_row(&database, "k", "v").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    assert_eq!(another_checkpoint(&database).await, 4);
    assert_eq!(database.trim().await.unwrap(), 2);

    let (release, held) = hold();
    store.next(Op::Get, &key(4), held);
    let slow = tokio::spawn({
        let behind = behind.clone();
        async move { behind.latest().await.map(|snapshot| snapshot.lsn()) }
    });
    while store.has_faults() {
        tokio::task::yield_now().await;
    }
    put_row(&database, "k", "w").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 6);
    assert_eq!(another_checkpoint(&database).await, 7);
    assert!(database.trim().await.unwrap() > 0);
    assert_eq!(listed(backend.as_ref()).await, [6, 7]);
    assert_eq!(behind.latest().await.unwrap().lsn(), 7);
    store.next(Op::List, PREFIX, Fault::Refuse);
    release.send(()).unwrap();
    assert_eq!(slow.await.unwrap().unwrap(), 7);
    assert!(store.has_faults());
}

/// What the handle itself writes behind the position that was found empty isn't a hole.
#[tokio::test(start_paused = true)]
async fn commits_of_the_same_handle_while_the_end_is_looked_for_are_no_hole() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    let behind = open(store.clone()).await.unwrap();
    put_row(&database, "k", "v").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    trim(backend.as_ref(), 1..=2).await;

    let (release, held) = hold();
    store.next(Op::List, "app/main/log/", held);
    let slow = tokio::spawn({
        let behind = behind.clone();
        async move { behind.latest().await.map(|snapshot| snapshot.lsn()) }
    });
    while store.has_faults() {
        tokio::task::yield_now().await;
    }
    for value in ["w", "x"] {
        put_row(&behind, "k", value).await;
    }
    release.send(()).unwrap();
    assert_eq!(slow.await.unwrap().unwrap(), 5);
}

/// It has to look at the log for the table or for the condition, and finds a remnant there.
#[tokio::test(start_paused = true)]
async fn a_commit_that_looks_at_a_trimmed_log_goes_by_the_checkpoint() {
    for looks_for_a_table in [true, false] {
        let (_dir, backend, database) = with_table().await;
        put_row(&database, "k", "v").await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        let mut gone = Batch::new();
        gone.delete("t", "k").put("t", "other", "x");
        database.commit(gone, WAIT).await.unwrap();
        database.create_table("u", WAIT).await.unwrap();
        put_row(&database, "other", "y").await;
        assert!(database.flush(WAIT).await.unwrap());
        database.checkpoint().await.unwrap();
        trim(backend.as_ref(), 1..=5).await;
        let batch = match looks_for_a_table {
            true => one("u", "k", "w"),
            false => insert("k", "w"),
        };
        assert_eq!(behind.commit(batch, WAIT).await.unwrap().lsn(), 7);
        assert_eq!(read(&behind.snapshot(), "t", "other").await.unwrap(), "y");
    }
}

#[tokio::test(start_paused = true)]
async fn a_commit_sent_to_a_trimmed_position_goes_to_the_end_of_the_log() {
    let (_dir, backend, database) = with_table().await;
    let behind = open(Arc::clone(&backend)).await.unwrap();
    put_row(&database, "k", "v").await;
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    trim(backend.as_ref(), 1..=2).await;
    assert_eq!(behind.commit(one("t", "k", "w"), WAIT).await.unwrap().lsn(), 4);
    assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "w");
}

#[tokio::test(start_paused = true)]
async fn two_that_store_the_same_position_store_the_same() {
    let (_dir, backend, database) = with_checkpoint().await;
    let before = objects(backend.as_ref()).await;
    let other = open(showing(&backend, 0..0)).await.unwrap();
    let (a, b) = tokio::join!(database.checkpoint(), other.checkpoint());
    assert_eq!((a.unwrap(), b.unwrap()), (7, 7));
    assert_eq!(objects(backend.as_ref()).await, before);
    put_row(&database, "more", "5").await;
    let (a, b) = tokio::join!(database.checkpoint(), other.checkpoint());
    assert_eq!((a.unwrap(), b.unwrap()), (8, 8));
}

/// A later version may store more, and it isn't damage. Anything else that isn't the same is.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_says_something_else_is_not_taken_for_the_own_one() {
    #[derive(Serialize)]
    struct Extended {
        #[serde(flatten)]
        known: Checkpoint,
        shard: Option<u8>,
    }
    let (_dir, backend, database) = with_checkpoint().await;
    // Nothing else has what these said.
    trim(backend.as_ref(), 1..=4).await;
    let sound = stored(backend.as_ref(), 7).await;
    let mut other = sound.clone();
    other.options.retention += 1;
    let extended = |requires| {
        let known = Checkpoint {
            requires,
            ..sound.clone()
        };
        forged(7, &Extended { known, shard: None })
    };
    for (what, body, expected, opens) in [
        ("other options", forged(7, &other), ErrorKind::Corrupt, true),
        ("unknown field", extended(1), ErrorKind::Corrupt, false),
        ("newer", extended(2), ErrorKind::Config, false),
    ] {
        overwrite(backend.as_ref(), &key(7), body).await;
        let error = database.checkpoint().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), expected, "{what}: {error:#}");
        let opened = open(Arc::clone(&backend)).await;
        assert_eq!(opened.is_ok(), opens, "{what}");
        if let Err(error) = opened {
            assert_eq!(ErrorKind::of(&error), expected, "{what}: {error:#}");
        }
        // Whoever has no need for it goes on.
        has_all(&database).await;
    }
    // The same inside another seal is the same. It is the only one, so another one comes after it.
    let plain = rmp_serde::to_vec_named(&sound).unwrap();
    overwrite(backend.as_ref(), &key(7), sealed_bytes(&key(7), &plain)).await;
    assert_eq!(database.checkpoint().await.unwrap(), 8);
    has_all(&open(backend).await.unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_breaks_the_rules_is_damage() {
    type Forge = fn(&mut Checkpoint);
    let forgeries: [(&str, Forge); 38] = [
        ("version 0", |c| c.requires = 0),
        ("other database", |c| c.database = ByteBuf::from([3; 16])),
        ("short database", |c| c.database = ByteBuf::from([3; 15])),
        ("other position", |c| c.applied = 6),
        ("later position", |c| c.applied = u64::MAX),
        ("nothing only in the log", |c| c.flushed = 7),
        ("flushed past the end", |c| c.flushed = u64::MAX),
        // Its SST has later rows.
        ("flushed too little", |c| c.flushed = 4),
        ("other record", |c| c.digest = ByteBuf::from([3; 32])),
        ("next table taken", |c| c.next_table = 2),
        ("next table with a gap", |c| c.next_table = 4),
        ("a table less", |c| drop(c.tables.pop())),
        ("table 0", |c| c.tables[0].id = 0),
        ("tables unsorted", |c| c.tables.reverse()),
        ("a name twice", |c| c.tables[1].name = "t".to_string()),
        ("an SST twice", |c| c.sst.push(c.sst[0].clone())),
        ("an SST without rows", |c| c.sst[0].rows = 0),
        ("an SST with its keys the other way round", |c| {
            c.sst[0].min = (1, bytes("z"));
        }),
        ("an SST with a version 0", |c| c.sst[0].oldest = (0, 0)),
        ("an SST with later rows", |c| c.sst[0].newest = (6, 0)),
        ("a path for a name", |c| c.sst[0].name.insert_str(0, "../")),
        ("retired later", |c| c.retired[0].at = 8),
        ("retired after more transactions than there were", |c| {
            c.retired[0].committed = 5
        }),
        ("retired for too long", |c| {
            (c.options.retention, c.retired[0].committed) = (1, 3);
        }),
        ("retired twice", |c| c.retired.push(c.retired[0].clone())),
        ("no window", |c| c.options.key_window = 0),
        ("no retention", |c| c.options.retention = 0),
        ("keys since later", |c| c.keys_since = 8),
        ("keys since 0", |c| c.keys_since = 0),
        ("a key twice", |c| {
            let mut again = c.keys[0].clone();
            again.at.1 += 1;
            again.number += 1;
            c.keys.push(again);
        }),
        ("a key of later", |c| c.keys[0].at.0 = 8),
        ("a key of before", |c| c.keys_since = 7),
        ("a key of no transaction", |c| c.keys[0].number = 0),
        ("a key of a transaction to come", |c| c.keys[0].number = 5),
        ("a key after more transactions than there were", |c| c.keys[0].at.1 = 3),
        ("a key past the window", |c| c.options.key_window = 1),
        ("two keys of one place", |c| {
            let mut other = c.keys[0].clone();
            (other.number, other.key) = (other.number + 1, own(2));
            c.keys.push(other);
        }),
        ("two keys whose numbers don't fit", |c| {
            let mut other = c.keys[0].clone();
            (other.at.0, other.key) = (6, own(2));
            c.keys.push(other);
        }),
    ];
    let (_dir, backend, database) = with_table().await;
    for (key, value) in [("a", "1"), ("b", "2")] {
        put_row(&database, key, value).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    let retire = Edit::Tables {
        from: 3,
        to: 3,
        remove: vec![named(backend.as_ref()).await[0].name.clone()],
        add: Vec::new(),
    };
    append(
        backend.as_ref(),
        vec![keyed(own(1), "a", "3"), txn(&[(1, "b", Some("4"))])],
        vec![retire, create_table("u")],
    )
    .await;
    assert!(database.flush(WAIT).await.unwrap());
    append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
    let at = database.checkpoint().await.unwrap();
    assert_eq!(at, 7);
    let sound = stored(backend.as_ref(), at).await;
    assert_eq!(
        (sound.flushed, sound.sst.len(), sound.retired.len(), sound.keys.len()),
        (5, 1, 1, 1)
    );
    // Nothing else has what these said.
    trim(backend.as_ref(), 1..=5).await;
    for (what, forge) in forgeries {
        let mut wrong = sound.clone();
        forge(&mut wrong);
        assert_ne!(wrong, sound, "{what}");
        overwrite(backend.as_ref(), &key(at), forged(at, &wrong)).await;
        let error = open(Arc::clone(&backend)).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    }
    let trailing = [rmp_serde::to_vec_named(&sound).unwrap(), vec![0]].concat();
    overwrite(backend.as_ref(), &key(at), sealed_bytes(&key(at), &trailing)).await;
    assert_eq!(
        ErrorKind::of(&open(Arc::clone(&backend)).await.unwrap_err()),
        ErrorKind::Corrupt
    );
    // Authentic, of another position.
    let moved = sealed_bytes(&key(at + 1), &trailing[..trailing.len() - 1]);
    put(backend.as_ref(), &key(at + 1), &moved).await;
    assert_eq!(ErrorKind::of(&open(backend).await.unwrap_err()), ErrorKind::Corrupt);
}

/// The records between what is flushed and the checkpoint, which it needs, aren't the ones it had.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_whose_records_are_not_there_is_damage() {
    for lost in 5..=7 {
        let (_dir, backend, _) = with_checkpoint().await;
        let _ = backend.delete(&log_key(lost)).await.unwrap();
        let error = open(backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{lost}: {error:#}");
        assert!(format!("{error:#}").contains(&log_key(lost)), "{error:#}");
    }
    for replaced in 5..=7 {
        let (_dir, backend, _) = with_checkpoint().await;
        let mut record = records(backend.as_ref()).await.remove(replaced - 1);
        record.id = ByteBuf::from([8; 16]);
        let at = log_key(record.lsn);
        overwrite(backend.as_ref(), &at, sealed(&at, &record)).await;
        let error = open(backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{replaced}: {error:#}");
    }
    // One that is lost after it is found like in any other log, also by who jumps there.
    let (_dir, backend, database) = with_checkpoint().await;
    let behind = open(Arc::clone(&backend)).await.unwrap();
    for value in ["1", "2"] {
        put_row(&database, "k", value).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    let at = database.checkpoint().await.unwrap();
    assert_eq!(at, 10);
    for value in ["3", "4"] {
        put_row(&database, "k", value).await;
    }
    trim(backend.as_ref(), 1..=9).await;
    let _ = backend.delete(&log_key(11)).await.unwrap();
    for error in [behind.latest().await.unwrap_err(), open(backend).await.unwrap_err()] {
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert!(format!("{error:#}").contains(&log_key(11)), "{error:#}");
    }
    assert_eq!(
        behind.snapshot().lsn(),
        at,
        "and not less than what it is known to have"
    );
}

/// What is under `ckpt/` with a name that no checkpoint has is nobody's, and is passed over.
#[tokio::test]
async fn only_the_exact_name_of_a_checkpoint_is_one() {
    let (_dir, backend, _) = with_checkpoint().await;
    for name in [
        "8",
        "+0000000000000000009",
        "99999999999999999999",
        "0000000000000000000009",
        "x/00000000000000000009",
    ] {
        put(backend.as_ref(), &format!("{PREFIX}{name}"), b"junk").await;
    }
    has_all(&open(backend).await.unwrap()).await;
}

#[tokio::test]
async fn the_newest_checkpoint_is_found_behind_a_page_of_other_keys() {
    let (_dir, backend, _) = with_checkpoint().await;
    trim(backend.as_ref(), 1..=4).await;
    let others = (0..1001).map(|number| {
        let backend = Arc::clone(&backend);
        async move { put(backend.as_ref(), &format!("{}-{number}", key(1)), b"").await }
    });
    futures::future::join_all(others).await;
    has_all(&open(backend).await.unwrap()).await;
}

/// The last position that there can be. Without encryption anybody can write this.
#[tokio::test(start_paused = true)]
async fn a_forged_checkpoint_at_the_end_of_all_positions_overflows_nothing() {
    let (_dir, backend, _) = with_table().await;
    let last = u64::MAX - 1;
    let mut record = next(backend.as_ref(), vec![txn(&[(1, "k", Some("v"))])], Vec::new()).await;
    record.lsn = last;
    let body = sealed(&log_key(last), &record);
    put(backend.as_ref(), &log_key(last), &body).await;
    let first = Checkpoint {
        requires: 1,
        database: record.database.clone(),
        applied: last,
        flushed: last - 1,
        digest: ByteBuf::from(Sha256::digest(&body).to_vec()),
        next_table: 2,
        tables: vec![Table {
            id: 1,
            name: "t".to_string(),
        }],
        sst: Vec::new(),
        retired: Vec::new(),
        options: Kept {
            key_window: u64::MAX,
            retention: u64::MAX,
        },
        committed: 1,
        keys_since: 1,
        keys: Vec::new(),
    };
    put(backend.as_ref(), &key(last), &forged(last, &first)).await;
    let database = open(Arc::clone(&backend)).await.unwrap();
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    for _ in 0..2 {
        assert!(database.commit(one("t", "k", "w"), WAIT).await.is_err());
        assert_eq!(database.snapshot().lsn(), last);
    }
    // By now there is a record in the one after it, which nobody can go on from. Nor can a
    // checkpoint be of it.
    let (after, _) = backend.get(&log_key(u64::MAX)).await.unwrap();
    let after = Checkpoint {
        applied: u64::MAX,
        flushed: last,
        digest: ByteBuf::from(Sha256::digest(&after).to_vec()),
        ..first
    };
    for with_checkpoint in [false, true] {
        if with_checkpoint {
            put(backend.as_ref(), &key(u64::MAX), &forged(u64::MAX, &after)).await;
        }
        let error = open(Arc::clone(&backend)).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}

/// While one opens, others go on: the checkpoint that it found is deleted, or its records trimmed.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_is_replaced_while_it_is_loaded_leads_to_the_next_one() {
    for (op, at, deletes) in [
        (Op::Get, key(7), true),
        (Op::Get, log_key(5), true),
        (Op::Get, log_key(7), false),
        (Op::Get, log_key(8), true),
    ] {
        let (_dir, backend, database) = with_checkpoint().await;
        let store = Store::over(&backend);
        let rival = Arc::clone(&backend);
        let maintain = async move {
            put_row(&database, "more", "5").await;
            assert!(database.flush(WAIT).await.unwrap());
            put_row(&database, "more", "6").await;
            assert_eq!(database.checkpoint().await.unwrap(), 10);
            trim(rival.as_ref(), 1..=8).await;
            if deletes {
                let _ = rival.delete(&key(7)).await.unwrap();
            }
        };
        store.next(op, &at, Fault::After(Box::pin(maintain)));
        let opened = open(store.clone()).await.unwrap();
        assert!(!store.has_faults(), "{at}");
        assert_eq!(opened.snapshot().lsn(), 10, "{at}");
        has_all(&opened).await;
        assert_eq!(read(&opened.snapshot(), "t", "more").await.unwrap(), "6");
    }
}

/// What became of a checkpoint, from what it was. `None` if it was deleted.
pub type Damage = fn(&[u8]) -> Option<Vec<u8>>;

pub const DAMAGES: [(&str, Damage); 5] = [
    ("missing", |_| None),
    ("empty", |_| Some(Vec::new())),
    ("junk", |_| Some(b"junk".to_vec())),
    ("cut short", |sound| Some(sound[..sound.len() - 1].to_vec())),
    ("with another byte", |sound| {
        let mut body = sound.to_vec();
        let last = body.len() - 1;
        body[last] ^= 1;
        Some(body)
    }),
];

pub async fn damage(backend: &dyn Backend, lsn: u64, damage: Damage) {
    let (sound, _) = backend.get(&key(lsn)).await.unwrap();
    match damage(&sound) {
        None => drop(backend.delete(&key(lsn)).await.unwrap()),
        Some(body) => overwrite(backend, &key(lsn), body).await,
    }
}

/// The one before it, and the records after that one, are kept for this.
#[tokio::test(start_paused = true)]
async fn a_trimmed_database_whose_newest_checkpoint_is_damaged_opens_from_the_one_before() {
    for (what, change) in DAMAGES {
        let (_dir, backend, database) = with_two_checkpoints().await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        put_row(&database, "more", "5").await;
        assert!(database.flush(WAIT).await.unwrap());
        assert_eq!(database.checkpoint().await.unwrap(), 10);
        put_row(&database, "more", "6").await;
        assert!(database.flush(WAIT).await.unwrap());
        assert_eq!(database.checkpoint().await.unwrap(), 12);
        assert_eq!(database.trim().await.unwrap(), 9, "{what}");
        assert_eq!(listed(backend.as_ref()).await, [10, 12]);
        put_row(&database, "last", "7").await;
        damage(backend.as_ref(), 12, change).await;

        let opened = open(Arc::clone(&backend)).await.unwrap();
        // Also whoever was left behind the records that were trimmed.
        for database in [&opened, &behind, &database] {
            has_all(database).await;
            assert_eq!(database.snapshot().lsn(), 13, "{what}");
            for (row, value) in [("more", "6"), ("last", "7")] {
                assert_eq!(read(&database.snapshot(), "t", row).await.unwrap(), value, "{what}");
            }
        }
        // It doesn't count as one of the two, so what it had stays in the log until there is another one.
        assert_eq!(opened.trim().await.unwrap(), 0, "{what}");
        assert!(opened.flush(WAIT).await.unwrap());
        assert_eq!(opened.checkpoint().await.unwrap(), 14);
        assert_eq!(opened.trim().await.unwrap(), 0, "{what}");
        assert_eq!(another_checkpoint(&opened).await, 15);
        assert_eq!(opened.trim().await.unwrap(), 4, "{what}");
        assert_eq!(listed(backend.as_ref()).await, [14, 15], "{what}");
        let reopened = open(backend).await.unwrap();
        has_all(&reopened).await;
        assert_eq!(read(&reopened.snapshot(), "t", "last").await.unwrap(), "7", "{what}");
    }
}

/// Nothing was trimmed, so nobody needs it.
#[tokio::test(start_paused = true)]
async fn a_damaged_checkpoint_of_a_whole_log_is_done_without() {
    for (what, change) in DAMAGES {
        let (_dir, backend, _) = with_checkpoint().await;
        damage(backend.as_ref(), 7, change).await;
        let store = Store::over(&backend);
        let opened = open(store.clone()).await.unwrap();
        has_all(&opened).await;
        assert_eq!(opened.snapshot().lsn(), 7, "{what}");
        put_row(&opened, "more", "5").await;
        assert_eq!(opened.checkpoint().await.unwrap(), 8, "{what}");
        has_all(&open(backend).await.unwrap()).await;
    }
}

/// It is damaged and yet it tells that there was a record where it is of.
#[tokio::test(start_paused = true)]
async fn a_log_that_ends_before_a_damaged_checkpoint_lost_records() {
    for is_trimmed in [false, true] {
        let (_dir, backend, database) = with_two_checkpoints().await;
        if is_trimmed {
            assert_eq!(database.trim().await.unwrap(), 4);
        }
        overwrite(backend.as_ref(), &key(8), b"junk".to_vec()).await;
        has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
        let _ = backend.delete(&log_key(8)).await.unwrap();
        let error = open(backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert!(format!("{error:#}").contains(&key(8)), "{error:#}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_trimmed_database_without_a_checkpoint_that_can_be_read_does_not_open() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    assert_eq!(database.trim().await.unwrap(), 4);
    let (older, _) = backend.get(&key(7)).await.unwrap();
    for lsn in [7, 8] {
        overwrite(backend.as_ref(), &key(lsn), b"junk".to_vec()).await;
    }
    let error = open(Arc::clone(&backend)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // Either of the two is enough.
    overwrite(backend.as_ref(), &key(7), older).await;
    has_all(&open(backend).await.unwrap()).await;
}

/// It isn't damage, and whoever wrote it may have written records that this version can't read.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_of_a_newer_version_is_not_passed_over() {
    let (_dir, backend, _) = with_two_checkpoints().await;
    let newer = Checkpoint {
        requires: 3,
        ..stored(backend.as_ref(), 8).await
    };
    overwrite(backend.as_ref(), &key(8), forged(8, &newer)).await;
    let error = open(backend).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
}

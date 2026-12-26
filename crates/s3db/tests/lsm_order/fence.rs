//! Opening a table to write shuts out, in the store, every writer before.

use crate::store::{Answer, Op, Store};
use anyhow::Result;
use s3db::lsm::{LeaseRecord, WriterLease};
use s3db::{
    Acknowledge, Backend, Cas, Cipher, ErrorKind, MemValue, Table, TableConfig, WriterAccess, get_json_uncached,
    put_json,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const ROOT: &str = "t";
const LEASE: &str = "t/WRITER-LEASE.json";
const TTL: Duration = Duration::from_secs(600);

/// Hosts on one bucket, each with its own disk.
struct Hosts {
    store: Arc<Store>,
    dir: tempfile::TempDir,
}

impl Hosts {
    fn new() -> Self {
        Hosts {
            store: Arc::new(Store::default()),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn log(&self, host: &str) -> PathBuf {
        self.dir.path().join(format!("{host}.wal"))
    }

    fn config(&self, host: &str) -> TableConfig {
        TableConfig::new(self.store.clone(), Cipher::disabled(), ROOT, self.log(host))
    }

    async fn lease(&self, host: &str) -> Result<WriterLease> {
        WriterLease::acquire(self.store.as_ref(), &Cipher::disabled(), ROOT, host, TTL).await
    }

    async fn open(&self, host: &str) -> Result<Table> {
        Table::open(
            self.config(host),
            WriterAccess::Leased(self.lease(host).await?),
            Acknowledge::InLocalLog,
        )
        .await
    }

    /// Dates the stored lease a day back. That is what a host whose clock is ahead sees,
    /// or what a holder whose own was set back stores. The holder still trusts it.
    async fn expire_for_others(&self) {
        let cipher = Cipher::disabled();
        let (mut record, etag) = get_json_uncached::<LeaseRecord>(self.store.as_ref(), LEASE, &cipher)
            .await
            .unwrap();
        record.renewed_at_ms -= 86_400_000;
        let dated = put_json(self.store.as_ref(), LEASE, &record, etag.as_deref(), &cipher).await;
        assert_eq!(dated.unwrap(), Cas::Ok);
    }

    /// `a` with one flushed row, whose lease looks expired to everyone else.
    async fn doubtful_holder(&self) -> Table {
        let a = self.open("a").await.unwrap();
        put(&a, "seed", "1").await;
        a.flush().await.unwrap();
        self.expire_for_others().await;
        a
    }

    async fn delete_lease(&self) {
        let deleted = self.store.delete(LEASE).await.unwrap();
        deleted.ensure_complete().unwrap();
    }

    async fn published(&self, key: &str) -> Option<String> {
        let reader = Table::open_read_only(self.config("none")).await.unwrap();
        let value = reader.get(key.as_bytes()).await.unwrap();
        value.map(|bytes| String::from_utf8(bytes).unwrap())
    }
}

async fn put(table: &Table, key: &str, value: &str) {
    table.put(key.into(), value.into()).await.unwrap();
}

fn assert_conflict<T>(what: &str, answer: Result<T>) {
    let error = answer.err().unwrap_or_else(|| panic!("{what} went on"));
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{what}: {error:#}");
}

/// Both hosts think the table is theirs, and the one replaced publishes first.
#[tokio::test]
async fn clocks_that_disagree_never_put_an_old_row_over_a_new_one() {
    let hosts = Hosts::new();
    let a = hosts.doubtful_holder().await;
    let b = hosts.open("b").await.unwrap();
    put(&b, "k", "older").await;
    put(&a, "k", "newer").await;
    let first = a.flush().await;
    b.flush().await.unwrap();
    // Either order would do, as long as nobody was told of a row that isn't there.
    assert_conflict("the replaced writer's flush", first);
    assert_eq!(hosts.published("k").await.as_deref(), Some("older"));
}

#[tokio::test]
async fn a_replaced_holder_is_told_and_finds_its_rows_in_its_log() {
    for flushed in [true, false] {
        let hosts = Hosts::new();
        let a = hosts.doubtful_holder().await;
        put(&a, "before", "a").await;
        let b = hosts.open("b").await.unwrap();
        put(&a, "after", "a").await;
        a.delete(b"seed".to_vec()).await.unwrap();
        put(&b, "k", "b").await;
        if flushed {
            b.flush().await.unwrap();
        }

        assert_conflict("flush", a.flush().await);
        assert_conflict("put", a.put(b"k".to_vec(), b"a".to_vec()).await);
        assert_conflict("compact", a.compact().await);
        drop(a);
        let rows = Table::read_log(&hosts.config("a")).await.unwrap().rows;
        assert_eq!(rows.get(b"before".as_slice()), Some(&MemValue::Put(b"a".to_vec())));
        assert_eq!(rows.get(b"after".as_slice()), Some(&MemValue::Put(b"a".to_vec())));
        assert_eq!(rows.get(b"seed".as_slice()), Some(&MemValue::Tombstone));

        b.release_lease().await;
        assert_conflict("replaying the log", hosts.open("a").await);
        let log = Table::read_log(&hosts.config("a")).await.unwrap();
        assert_eq!(log.rows, rows, "flushed: {flushed}");
        assert_eq!(hosts.published("seed").await.as_deref(), Some("1"));
    }
}

/// The write of the manifest was on its way when the other one opened the table.
#[tokio::test]
async fn a_flush_that_arrives_after_the_table_changed_hands_is_refused() {
    let hosts = Hosts::new();
    let a = hosts.doubtful_holder().await;
    put(&a, "k", "a").await;
    hosts.store.hold_next(Op::Put, "MANIFEST.json");
    let taking_over = async {
        hosts.store.wait_held().await;
        let b = hosts.open("b").await.unwrap();
        put(&b, "k", "b").await;
        hosts.store.let_go();
        b
    };
    let (flushed, b) = tokio::join!(a.flush(), taking_over);
    assert_conflict("the late flush", flushed);
    assert_eq!(hosts.published("k").await, None);
    b.flush().await.unwrap();
    assert_eq!(hosts.published("k").await.as_deref(), Some("b"));
}

/// The other way round: what arrives late is the opening.
#[tokio::test]
async fn a_flush_that_lands_while_another_one_opens_the_table_is_under_its_rows() {
    let hosts = Hosts::new();
    let a = hosts.doubtful_holder().await;
    put(&a, "k", "a").await;
    hosts.store.hold_next(Op::Put, "MANIFEST.json");
    let flushing = async {
        hosts.store.wait_held().await;
        a.flush().await.unwrap();
        hosts.store.let_go();
    };
    let (b, ()) = tokio::join!(hosts.open("b"), flushing);
    let b = b.unwrap();
    assert_eq!(b.get(b"k").await.unwrap(), Some(b"a".to_vec()));
    put(&b, "k", "b").await;
    b.flush().await.unwrap();
    assert_eq!(hosts.published("k").await.as_deref(), Some("b"));
    put(&a, "k", "late").await;
    assert_conflict("the replaced writer's flush", a.flush().await);
}

#[tokio::test]
async fn a_replaced_holder_does_not_compact() {
    let hosts = Hosts::new();
    let a = hosts.doubtful_holder().await;
    put(&a, "k", "a").await;
    a.flush().await.unwrap();
    hosts.store.hold_next(Op::Put, "MANIFEST.json");
    let taking_over = async {
        hosts.store.wait_held().await;
        let b = hosts.open("b").await.unwrap();
        put(&b, "k", "b").await;
        b.flush().await.unwrap();
        hosts.store.let_go();
        b
    };
    let (compacted, b) = tokio::join!(a.compact(), taking_over);
    assert_conflict("the late compaction", compacted);
    assert_conflict("the next one", a.compact().await);
    assert_eq!(hosts.published("k").await.as_deref(), Some("b"));
    assert_eq!(b.compact().await.unwrap().sstables_before, 3);
    assert_eq!(hosts.published("k").await.as_deref(), Some("b"));
    assert_eq!(hosts.published("seed").await.as_deref(), Some("1"));
}

/// The lease is where the generations are counted, so without it they start over from
/// the clock of whoever comes next.
#[tokio::test]
async fn deleting_the_lease_lets_nobody_back_in() {
    let hosts = Hosts::new();
    let a = hosts.doubtful_holder().await;
    put(&a, "k", "a").await;
    for host in ["b", "c"] {
        hosts.delete_lease().await;
        let next = hosts.open(host).await.unwrap();
        put(&next, "k", host).await;
    }
    hosts.delete_lease().await;
    assert_conflict("the first writer's flush", a.flush().await);
    drop(a);
    for host in ["a", "b"] {
        assert_conflict("an earlier log", hosts.open(host).await);
        hosts.delete_lease().await;
    }
    let c = hosts.open("c").await.unwrap();
    c.flush().await.unwrap();
    assert_eq!(hosts.published("k").await.as_deref(), Some("c"));
}

/// The answer to the write that shuts the others out doesn't say what it did.
#[tokio::test]
async fn an_opening_with_a_wrong_answer_keeps_the_rows_of_its_log() {
    for answer in [Answer::Lost, Answer::Conflict] {
        let hosts = Hosts::new();
        let a = hosts.open("a").await.unwrap();
        put(&a, "k", "a").await;
        drop(a);
        hosts.store.answer_next("MANIFEST.json", answer);
        let opened = hosts.open("a").await;
        assert_eq!(opened.is_err(), answer == Answer::Lost, "{answer:?}");
        drop(opened);
        let a = hosts.open("a").await.unwrap();
        a.flush().await.unwrap();
        assert_eq!(hosts.published("k").await.as_deref(), Some("a"), "{answer:?}");
    }
}

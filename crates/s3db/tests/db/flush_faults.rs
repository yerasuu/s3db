//! Flushing, and reading what was flushed, on a store that fails, and a process that dies on the
//! way. The clock is paused.

use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::{rival, through_store};
use super::flush::{insert, replace};
use super::large::large;
use super::log::{key, records};
use super::open::open;
use super::outcomes::{assert_not_stored, hold, unknown};
use super::sst::{key as sst_key, named};
use super::store::{Dying, Fault, Op, Store};
use anyhow::Result;
use s3db::db::Batch;
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind, ListPage};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SHORT: Duration = Duration::from_secs(5);

/// What becomes of a write under `sst/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Upload {
    Dropped,
    /// Stored all the same.
    LostReply,
    Refused,
    /// There is never an answer.
    Hangs,
}

/// A store whose first writes under `sst/` fail, which no other name can tell.
pub struct Uploads {
    inner: Arc<dyn Backend>,
    failures: Mutex<usize>,
    how: Upload,
    /// Those that got no answer.
    pub unanswered: Mutex<Vec<String>>,
}

impl std::fmt::Debug for Uploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Uploads")
    }
}

impl Uploads {
    pub fn over(inner: &Arc<dyn Backend>, failures: usize, how: Upload) -> Arc<Self> {
        Arc::new(Uploads {
            inner: Arc::clone(inner),
            failures: Mutex::new(failures),
            how,
            unanswered: Mutex::default(),
        })
    }
}

#[async_trait::async_trait]
impl Backend for Uploads {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let fails = key.contains("/sst/") && {
            let mut left = self.failures.lock().unwrap();
            let fails = *left > 0;
            *left -= usize::from(fails);
            fails
        };
        if !fails {
            return self.inner.put_cas(key, body, expected_etag).await;
        }
        self.unanswered.lock().unwrap().push(key.to_string());
        match self.how {
            Upload::Dropped => {}
            Upload::LostReply => {
                let _ = self.inner.put_cas(key, body, expected_etag).await?;
            }
            Upload::Refused => return Err(s3db::backend::permanent(anyhow::anyhow!("injected refusal"))),
            Upload::Hangs => std::future::pending().await,
        }
        anyhow::bail!("injected lost reply")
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
        self.inner.list_prefix(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// It may arrive later, so a record that named it could be sent before it is there.
#[tokio::test(start_paused = true)]
async fn an_upload_without_an_answer_is_never_named() {
    for how in [Upload::Dropped, Upload::LostReply] {
        for (failures, is_flushed) in [(1, true), (4, true), (5, false)] {
            let (_dir, backend, database) = with_table().await;
            database.commit(one("t", "k", "v"), WAIT).await.unwrap();
            let store = Uploads::over(&backend, failures, how);
            let database = open(store.clone()).await.unwrap();
            match database.flush(WAIT).await {
                Ok(done) => assert!(done && is_flushed),
                Err(error) => {
                    assert!(!is_flushed);
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Unavailable, "{error:#}");
                }
            }
            let unanswered = store.unanswered.lock().unwrap().clone();
            assert_eq!(unanswered.len(), failures);
            let named = named(backend.as_ref()).await;
            assert_eq!(named.len(), usize::from(is_flushed));
            assert!(named.iter().all(|sst| !unanswered.contains(&sst_key(&sst.name))));
            assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_flush_ends_like_a_commit() {
    // Without an answer to its record.
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    store.next(Op::Put, &key(3), Fault::LandThenFail);
    store.next(Op::Get, &key(3), Fault::Refuse);
    // The first look at that position is that of the flush, before it stores anything.
    let error = database.flush(WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    let looks = Fault::After(Box::pin(std::future::ready(())));
    store.next(Op::Get, &key(3), looks);
    store.next(Op::Get, &key(3), Fault::Refuse);
    let doubt = unknown(&database.flush(WAIT).await.unwrap_err());
    assert_eq!(doubt.lsn(), 3);
    assert!(database.settle(&doubt, WAIT).await.unwrap());
    assert_eq!(named(backend.as_ref()).await.len(), 1);
    assert!(!database.flush(WAIT).await.unwrap());
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");

    // Out of time before and after its record is sent, and refused.
    let next = database.commit(one("t", "k", "w"), WAIT).await.unwrap().lsn() + 1;
    let (release, held) = hold();
    store.next(Op::Get, &key(next), held);
    let error = database.flush(SHORT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unavailable, "{error:#}");
    drop(release);
    store.next(Op::Put, &key(next), Fault::Refuse);
    let error = database.flush(WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    let (release, held) = hold();
    store.next(Op::Put, &key(next), held);
    let doubt = unknown(&database.flush(SHORT).await.unwrap_err());
    release.send(()).unwrap();
    assert!(database.settle(&doubt, WAIT).await.unwrap());
    let after = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&after, "t", "k").await.unwrap(), "w");
}

#[tokio::test(start_paused = true)]
async fn a_flush_that_loses_its_position_goes_to_the_next_one() {
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    store.next(Op::Put, &key(3), rival(&backend, "theirs"));
    let (flushed, committed) = tokio::join!(database.flush(WAIT), async {
        tokio::time::sleep(SHORT).await;
        database.commit(one("t", "late", "v"), WAIT).await
    });
    assert!(flushed.unwrap());
    committed.unwrap();
    // What it didn't store stays in the log.
    let sst = named(backend.as_ref()).await.remove(0);
    assert_eq!((sst.rows, sst.newest), (1, (2, 0)));
    for database in [database, open(backend).await.unwrap()] {
        let snapshot = database.snapshot();
        for (key, value) in [("k", "v"), ("rival", "theirs"), ("late", "v")] {
            assert_eq!(read(&snapshot, "t", key).await.unwrap(), value);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_of_an_sst_that_fails_is_repeated_and_never_says_that_there_is_no_row() {
    let (_dir, backend, store, database) = through_store().await;
    let version = database.commit(large("k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let at = sst_key(&named(backend.as_ref()).await[0].name);
    let fail = || (0..3).for_each(|_| store.next(Op::Range, &at, Fault::Fail));
    // The footer. The other row is in another block, so that of `k` isn't in memory yet.
    fail();
    assert!(read(&database.snapshot(), "t", "~padding").await.is_some());
    assert!(!store.has_faults());

    let fresh = open(store.clone()).await.unwrap();
    for database in [&database, &fresh] {
        store.go_down(Dying::Before);
        let error = database.snapshot().get("t", "k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        for batch in [insert("k", "x"), replace("k", "x", version)] {
            assert_not_stored(database.commit(batch, WAIT).await, ErrorKind::Unavailable);
        }
        store.go_down(Dying::Refused);
        let error = database.snapshot().get("t", "k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert_not_stored(database.commit(insert("k", "x"), WAIT).await, ErrorKind::Refused);
        store.come_back();
        // The block, and for the new handle the footer.
        fail();
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
        assert!(!store.has_faults());
    }
    fresh.commit(replace("k", "w", version), WAIT).await.unwrap();
    assert_eq!(records(backend.as_ref()).await.len(), 4);
}

/// Only the commit that needs it fails, and the others keep their order.
#[tokio::test(start_paused = true)]
async fn an_sst_that_can_not_be_read_only_matters_to_who_needs_it() {
    let (_dir, backend, _store, database) = through_store().await;
    let first = database.commit(one("t", "a", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let second = database.commit(one("t", "b", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let gone = named(backend.as_ref()).await.remove(1);
    let _ = backend.delete(&sst_key(&gone.name)).await.unwrap();
    let (a, b, c, d) = tokio::join!(
        database.commit(replace("a", "w", first), WAIT),
        database.commit(replace("b", "w", second), WAIT),
        database.commit(one("t", "c", "w"), WAIT),
        database.commit(insert("aa", "w"), WAIT),
    );
    assert_not_stored(b, ErrorKind::Corrupt);
    let versions = [a, c, d].map(Result::unwrap);
    assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
}

#[tokio::test(start_paused = true)]
async fn a_read_that_never_ends_holds_up_those_behind_until_its_caller_leaves() {
    let (_dir, backend, store, database) = through_store().await;
    let version = database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let (_release, held) = hold();
    store.next(Op::Range, &sst_key(&named(backend.as_ref()).await[0].name), held);
    let (stuck, next) = tokio::join!(
        database.commit(replace("k", "x", version), SHORT),
        database.commit(one("t", "next", "v"), WAIT),
    );
    assert_not_stored(stuck, ErrorKind::Unavailable);
    assert_eq!(next.unwrap().lsn(), 4);
    assert!(!store.has_faults());
}

/// Whatever request it dies at, what it was told is stored is there, and in one place.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_flushing_loses_nothing() {
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let (_dir, backend, _) = with_table().await;
            let store = Store::over(&backend);
            store.die_at(request, dying);
            let confirmed = Mutex::new(Vec::new());
            let life = async {
                let database = open(store.clone()).await?;
                let mut last = None;
                for round in 0..3_u32 {
                    let mut batch = one("t", &round.to_string(), "v");
                    batch.put("t", "last", round.to_string());
                    match last {
                        Some(version) => batch.require_version("t", "last", version),
                        None => batch.require_absent("t", "last"),
                    };
                    let version = database.commit(batch, SHORT).await?;
                    confirmed.lock().unwrap().push(version);
                    last = Some(version);
                    database.flush(SHORT).await?;
                    database.snapshot().get("t", "last").await?;
                }
                anyhow::Ok(())
            };
            let ended = life.await.map_err(|error| format!("{error:#}"));
            let confirmed = confirmed.into_inner().unwrap();

            let what = format!("{dying:?} {request}");
            let database = open(Arc::clone(&backend)).await.unwrap();
            let snapshot = database.snapshot();
            let mut stored = 0;
            for round in 0..3_usize {
                let row = snapshot.get("t", round.to_string()).await.unwrap();
                if let Some(version) = confirmed.get(round) {
                    assert_eq!(row.as_ref().map(|row| row.version), Some(*version), "{what}");
                }
                stored += usize::from(row.is_some());
            }
            assert!((confirmed.len()..=confirmed.len() + 1).contains(&stored), "{what}");
            let last = stored.checked_sub(1).map(|round| round.to_string());
            assert_eq!(read(&snapshot, "t", "last").await, last, "{what}");
            for sst in named(backend.as_ref()).await {
                assert!(backend.get(&sst_key(&sst.name)).await.unwrap().1.is_some(), "{what}");
            }
            // The next one goes on from there.
            let mut batch = Batch::new();
            batch.delete("t", "last");
            database.commit(batch, WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap(), "{what}");
            let reopened = open(backend).await.unwrap().snapshot();
            assert_eq!(read(&reopened, "t", "last").await, None, "{what}");
            if store.requests() < request {
                assert_eq!((ended, confirmed.len()), (Ok(()), 3), "{what}");
                break;
            }
        }
    }
}

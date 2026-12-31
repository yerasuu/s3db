//! A migration with writes in the old shape that `SpooledBackend::enqueue` accepted: delivered after it, nothing would
//! transform them.

use anyhow::Result;
use s3db::migrate::{MigrationReport, Rewrite, migrate_entries, schema_state};
use s3db::{Backend, Cas, Cipher, Collection, CompressionStrategy, ErrorKind, LocalBackend};
use serde::{Deserialize, Serialize};

mod queue_owner;

use queue_owner::{QUEUES, Queue, spooled, store};

static DOCS: Collection = Collection::new("docs");

const ENTRY: &str = "docs/m.json";

fn cipher() -> Cipher {
    Cipher::disabled()
}

/// The bytes of an entry `m` in the old shape.
fn queued(value: &str) -> Vec<u8> {
    let plain = rmp_serde::to_vec_named(&old(value)).unwrap();
    cipher().seal(ENTRY, &plain, CompressionStrategy::None).unwrap()
}

async fn is_there(store: &LocalBackend, key: &str) -> bool {
    store.get(key).await.unwrap().1.is_some()
}

fn assert_refused<T: std::fmt::Debug>(refused: Result<T>, about: &str) {
    let refused = refused.unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{about}: {refused:#}");
    assert!(
        format!("{refused:#}").contains("recover_pending"),
        "{about}: {refused:#}"
    );
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Old {
    name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct New {
    title: String,
}

fn old(name: &str) -> Old {
    Old { name: name.to_string() }
}

async fn put_old(backend: &dyn Backend, name: &str) {
    let stored = DOCS.put(backend, &cipher(), name, &old(name), None).await.unwrap();
    assert_eq!(stored, Cas::Ok);
}

async fn migrate(backend: &dyn Backend) -> Result<MigrationReport> {
    let rename = |old: Old| Ok(Rewrite::Write(New { title: old.name }));
    migrate_entries(backend, &cipher(), &DOCS, 1, "rename", rename).await
}

async fn title(backend: &dyn Backend, name: &str) -> Option<String> {
    let found = DOCS.get::<New>(backend, &cipher(), name).await.unwrap().0;
    found.map(|entry| entry.title)
}

#[tokio::test]
async fn a_migration_waits_for_what_is_queued() {
    let body = queued("m");
    for queue in QUEUES {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        put_old(store.as_ref(), "a").await;
        let [backend, other] = queue.with(&store, dir.path(), (ENTRY, body.clone(), None)).await;
        assert_refused(migrate(backend.as_ref()).await, &format!("{queue:?}"));
        let state = schema_state(backend.as_ref(), &cipher(), &DOCS).await.unwrap();
        assert_eq!((state.version, state.in_progress), (0, None), "{queue:?}");

        assert_eq!(other.recover_pending().await.unwrap().resolved, 1, "{queue:?}");
        assert_eq!(migrate(backend.as_ref()).await.unwrap().rewritten, 2, "{queue:?}");
        assert_eq!(title(store.as_ref(), "m").await.as_deref(), Some("m"), "{queue:?}");
    }
}

/// One of an entry that the transform leaves alone finds the version that it expects.
#[tokio::test]
async fn a_migration_waits_for_a_queued_update() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    put_old(store.as_ref(), "m").await;
    let etag = store.get(ENTRY).await.unwrap().1.unwrap();
    let body = queued("other");
    let [backend, _] = Queue::Running
        .with(&store, dir.path(), (ENTRY, body, Some(etag.as_str())))
        .await;
    assert_refused(migrate(backend.as_ref()).await, "an update");
}

/// Nothing goes back for one that sorts before the cursor, so it isn't said to be done.
#[tokio::test(flavor = "multi_thread")]
async fn a_migration_is_not_over_with_a_write_queued_meanwhile() {
    let body = queued("m");
    for others in [["a", "b"], ["y", "z"]] {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        for name in others {
            put_old(store.as_ref(), name).await;
        }
        let backend = spooled(&store, dir.path());
        let (queueing, body) = (backend.clone(), &body);
        let rename = |old: Old| {
            if old.name == others[0] {
                let queue = queueing.enqueue(ENTRY, body.clone(), None);
                tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(queue))?;
            }
            Ok(Rewrite::Write(New { title: old.name }))
        };
        let refused = migrate_entries(backend.as_ref(), &cipher(), &DOCS, 1, "rename", rename).await;
        assert_refused(refused, "queued meanwhile");
        // Nor is it said by a run that goes on from there.
        assert_refused(migrate(backend.as_ref()).await, "resumed");
        let state = schema_state(backend.as_ref(), &cipher(), &DOCS).await.unwrap();
        assert_eq!(state.version, 0);

        assert_eq!(backend.recover_pending().await.unwrap().resolved, 1);
        if others[0] > "m" {
            // As the error says.
            let etag = store.get(ENTRY).await.unwrap().1;
            let new = New { title: "m".to_string() };
            let stored = DOCS.put(backend.as_ref(), &cipher(), "m", &new, etag.as_deref()).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
        }
        assert!(migrate(backend.as_ref()).await.unwrap().is_clean());
        for name in others.into_iter().chain(["m"]) {
            assert_eq!(title(store.as_ref(), name).await.as_deref(), Some(name));
        }
        let state = schema_state(backend.as_ref(), &cipher(), &DOCS).await.unwrap();
        assert_eq!(state.version, 1);
    }
}

/// Of another collection, or that no sweep is going to send.
#[tokio::test]
async fn a_migration_does_not_wait_for_other_writes() {
    let body = queued("m");
    for queue in QUEUES {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        put_old(store.as_ref(), "a").await;
        let [backend, other] = queue.with(&store, dir.path(), (ENTRY, body.clone(), None)).await;
        other.enqueue("docs2/m.json", body.clone(), None).await.unwrap();
        DOCS.delete(backend.as_ref(), &cipher(), "m").await.unwrap();
        assert_eq!(migrate(backend.as_ref()).await.unwrap().rewritten, 1, "{queue:?}");
        let _ = other.recover_pending().await.unwrap();
        assert!(!is_there(&store, ENTRY).await, "{queue:?}");
    }
}

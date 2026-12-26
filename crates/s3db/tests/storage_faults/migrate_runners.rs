//! Two runs of one migration at once: whichever entry they meet at, it goes
//! through the transform a single time.

use crate::faulty::{Fault, Faulty, Op};
use anyhow::Result;
use s3db::ErrorKind;
use s3db::migrate::{InProgress, migrate_entries, schema_state};
use s3db::{Backend, Cas, Cipher, Collection, MigrationReport, RetryBackend, Rewrite, SchemaState, put_json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

const PEOPLE: Collection = Collection::new("people");
const A: &str = "people/a.json";

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Old {
    full_name: String,
}

/// An already-migrated value decodes as an [`Old`] with an empty name, so a
/// second transform empties it.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct New {
    display: String,
}

async fn rename(backend: Arc<dyn Backend>, cipher: Arc<Cipher>) -> Result<MigrationReport> {
    migrate_entries::<Old, New, _>(backend.as_ref(), &cipher, &PEOPLE, 1, "rename", |old| {
        Ok(Rewrite::Write(New { display: old.full_name }))
    })
    .await
}

async fn people(root: &std::path::Path) -> (Arc<Faulty>, Arc<Cipher>) {
    let (backend, cipher) = Faulty::new(root);
    for name in ["a", "b"] {
        let old = Old {
            full_name: name.to_uppercase(),
        };
        assert_eq!(
            PEOPLE.put(backend.as_ref(), &cipher, name, &old, None).await.unwrap(),
            Cas::Ok
        );
    }
    (backend, cipher)
}

async fn wait(semaphore: Arc<Semaphore>) {
    semaphore.acquire().await.unwrap().forget();
}

/// The first run stalls with its rewrite of `a` recorded and on its way, and
/// that write lands just before each of the requests the second makes on `a`.
#[tokio::test]
async fn a_run_that_takes_over_never_transforms_what_the_other_wrote() {
    for (op, earlier) in [(Op::Get, 0), (Op::Get, 1), (Op::Put, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (one, cipher) = people(dir.path()).await;
        let two = one.sibling();
        let [stalled, go, landed, finish] = [(); 4].map(|()| Arc::new(Semaphore::new(0)));

        let (reached, resume) = (stalled.clone(), go.clone());
        let stall = async move {
            reached.add_permits(1);
            wait(resume).await;
        };
        one.next(Op::Put, A, Fault::After(Box::pin(stall)));
        // The first run asks for `b` once its write of `a` is done.
        let (reached, resume) = (landed.clone(), finish.clone());
        let stall = async move {
            reached.add_permits(1);
            wait(resume).await;
        };
        one.next(Op::Get, "people/b.json", Fault::After(Box::pin(stall)));
        let first = tokio::spawn(rename(one.clone(), cipher.clone()));
        wait(stalled).await;

        for _ in 0..earlier {
            two.next(op, A, Fault::After(Box::pin(async {})));
        }
        let let_it_land = go.clone();
        let land = async move {
            let_it_land.add_permits(1);
            wait(landed).await;
        };
        two.next(op, A, Fault::After(Box::pin(land)));
        let second = rename(two, cipher.clone()).await.unwrap();
        go.add_permits(1);
        finish.add_permits(1);
        let first = first.await.unwrap().unwrap_err();

        assert!(second.is_clean(), "{op:?} {earlier}: {second:?}");
        assert_eq!(ErrorKind::of(&first), ErrorKind::Conflict, "{:#}", first);
        assert!(first.to_string().contains("another migration runner"), "{first}");
        for name in ["a", "b"] {
            let (value, _) = PEOPLE.get::<New>(one.as_ref(), &cipher, name).await.unwrap();
            assert_eq!(value.unwrap().display, name.to_uppercase(), "{op:?} {earlier}");
        }
        let state = schema_state(one.as_ref(), &cipher, &PEOPLE).await.unwrap();
        assert_eq!((state.version, state.applied[0].entries_rewritten), (1, 2));
    }
}

async fn assert_transformed_once(backend: &Faulty, cipher: &Cipher) {
    for name in ["a", "b"] {
        let (value, _) = PEOPLE.get::<New>(backend, cipher, name).await.unwrap();
        assert_eq!(value.unwrap().display, name.to_uppercase());
    }
}

/// The rewrite of `a` lands and is answered as if somebody else's had.
#[tokio::test]
async fn a_rewrite_taken_for_someone_elses_is_not_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = people(dir.path()).await;
    backend.next(Op::Put, A, Fault::LandThenConflict);

    let report = rename(backend.clone(), cipher.clone()).await.unwrap();

    assert!(!backend.has_faults());
    assert_eq!((report.is_clean(), report.rewritten), (true, 2));
    assert_transformed_once(&backend, &cipher).await;
}

/// The rewrite of `a` lands and its reply is lost. The retry conflicts with it,
/// and the reads that would tell whose write is there fail too.
#[tokio::test]
async fn a_rewrite_that_could_not_be_confirmed_is_not_repeated_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = people(dir.path()).await;
    faulty.next(Op::Put, A, Fault::LandThenFail);
    faulty.next(Op::Get, A, Fault::After(Box::pin(async {})));
    for _ in 0..2 {
        faulty.next(Op::Get, A, Fault::Fail);
    }
    let retrying: Arc<dyn Backend> = Arc::new(RetryBackend::new(faulty.clone(), 1, Duration::from_millis(1)));

    assert!(rename(retrying, cipher.clone()).await.is_err());
    assert!(!faulty.has_faults());
    assert!(rename(faulty.clone(), cipher.clone()).await.unwrap().is_clean());
    assert_transformed_once(&faulty, &cipher).await;
}

/// The other runner's etag has to stop being current, so the record is saved anew
/// before the first entry is read.
#[tokio::test]
async fn a_resume_changes_the_record_before_it_reads_an_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = people(dir.path()).await;
    // Ahead of this clock, so that reading it isn't enough to tell them apart.
    let started_at_ms = u64::MAX / 2;
    let state = {
        let mut outer = SchemaState::default();
        outer.in_progress = Some({
            let mut built = InProgress::default();
            built.version = 1;
            built.name = "rename".into();
            built.started_at_ms = started_at_ms;
            built
        });
        outer
    };
    assert_eq!(
        put_json(backend.as_ref(), "people/.schema.json", &state, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    backend.next(Op::Get, A, Fault::Fail);
    assert!(rename(backend.clone(), cipher.clone()).await.is_err());
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!(state.in_progress.unwrap().started_at_ms, started_at_ms + 1);
}

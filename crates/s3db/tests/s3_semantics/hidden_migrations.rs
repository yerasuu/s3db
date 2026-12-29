//! Migrating a collection by a listing that a store leaves entries out of. Once the version is on
//! record nothing goes over them again, and the application reads the old shape as the new one.

use super::hidden_copies::{Above, assert_no_witness, assert_refused, delete};
use super::*;
use s3db::MigrationReport;
use s3db::migrate::{Rewrite, migrate_entries, migrate_history, schema_state};

const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
const USERS: Collection = Collection::new("users");
/// An object of the check for a hidden directory would pass for one of its entries.
const PLAIN: Collection = Collection::new_with_suffix("users", "-v");
const STATE_KEY: &str = "users/.schema.json";
const HISTORY: &str = "users/.history";

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// Tells how often it was applied.
fn migrated(value: u32) -> anyhow::Result<Rewrite<u32>> {
    Ok(Rewrite::Write(value + 100))
}

async fn filled(users: &Collection) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    for name in NAMES {
        let stored = users.put(s3.as_ref(), &cipher(), name, &1u32, None).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }
    (fake, s3)
}

async fn entries(s3: &dyn Backend, users: &Collection, version: u32) -> anyhow::Result<MigrationReport> {
    migrate_entries(s3, &cipher(), users, version, "add", migrated).await
}

async fn history(s3: &dyn Backend, version: u32) -> anyhow::Result<MigrationReport> {
    migrate_history(s3, &cipher(), &USERS, version, "add", migrated).await
}

async fn assert_all_are(s3: &dyn Backend, users: &Collection, expected: u32) {
    for name in NAMES {
        let value = users.get::<u32>(s3, &cipher(), name).await.unwrap().0;
        assert_eq!(value, Some(expected), "{name}");
    }
}

/// The archived versions of all entries, one after another.
async fn archived(s3: &dyn Backend) -> Vec<u32> {
    let mut values = Vec::new();
    for name in NAMES {
        for version in USERS.list_versions(s3, name).await.unwrap() {
            let value = USERS.get_version::<u32>(s3, &cipher(), name, &version).await;
            values.push(value.unwrap().unwrap());
        }
    }
    values
}

#[tokio::test]
async fn a_hidden_collection_is_not_recorded_as_migrated() {
    for users in [&USERS, &PLAIN] {
        for above in Above::ALL {
            let case = format!("{above:?}, {users:?}");
            let (fake, s3) = filled(users).await;
            let s3 = s3.as_ref();
            above.put(&fake, s3, "users").await;
            assert_refused(entries(s3, users, 1).await, &case);
            let state = schema_state(s3, &cipher(), users).await.unwrap();
            assert_eq!((state.version, state.applied.len()), (0, 0), "{case}");
            assert_all_are(s3, users, 1).await;

            delete(s3, "users").await;
            let report = entries(s3, users, 1).await.unwrap();
            assert_eq!((report.is_clean(), report.rewritten), (true, 5), "{case}");
            assert_all_are(s3, users, 101).await;
            assert_eq!(schema_state(s3, &cipher(), users).await.unwrap().version, 1);
            assert_no_witness(&fake);
        }
    }
}

/// More entries than any run lists before it rewrites the first one.
#[tokio::test]
async fn a_migration_is_not_recorded_if_the_rest_became_hidden_while_it_ran() {
    for users in [&USERS, &PLAIN] {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        let names: Vec<String> = (0..205).map(|at| format!("n{at:03}")).collect();
        for name in &names {
            let stored = users.put(s3, &cipher(), name, &1u32, None).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
        }
        let first = fake
            .keys()
            .into_iter()
            .find(|key| key.starts_with("users/n000"))
            .unwrap();
        fake.next(&format!("PUT {first}"), Mishap::WriteAt("users".to_string()));
        assert_refused(entries(s3, users, 1).await, "hidden halfway");
        let state = schema_state(s3, &cipher(), users).await.unwrap();
        assert_eq!(state.version, 0);
        assert!(state.in_progress.is_some());

        delete(s3, "users").await;
        assert!(entries(s3, users, 1).await.unwrap().is_clean());
        for name in &names {
            let value = users.get::<u32>(s3, &cipher(), name).await.unwrap().0;
            assert_eq!(value, Some(101), "{name}");
        }
        assert_eq!(schema_state(s3, &cipher(), users).await.unwrap().version, 1);
        assert_no_witness(&fake);
    }
}

#[tokio::test]
async fn hidden_archives_are_not_recorded_as_migrated() {
    for above in Above::ALL {
        let case = format!("{above:?}");
        let (fake, s3) = filled(&USERS).await;
        let s3 = s3.as_ref();
        for name in NAMES {
            let (_, etag) = USERS.get::<u32>(s3, &cipher(), name).await.unwrap();
            let stored = USERS.put(s3, &cipher(), name, &2u32, etag.as_deref()).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
        }
        assert!(entries(s3, &USERS, 1).await.unwrap().is_clean());

        above.put(&fake, s3, HISTORY).await;
        assert_refused(history(s3, 1).await, &case);
        let state = schema_state(s3, &cipher(), &USERS).await.unwrap();
        assert!(state.history_applied.is_empty(), "{case}");

        delete(s3, HISTORY).await;
        assert_eq!(history(s3, 1).await.unwrap().rewritten, 5, "{case}");
        assert_eq!(archived(s3).await, [101; 5], "{case}");
        assert_no_witness(&fake);
    }
}

/// What tells that an archive is older than the shape the caller migrates from is a listing too, and what
/// hides it may be gone by the time the pass begins.
#[tokio::test]
async fn hidden_archives_from_before_a_skipped_pass_are_not_transformed() {
    let (fake, s3) = filled(&USERS).await;
    let s3 = s3.as_ref();
    let (_, etag) = USERS.get::<u32>(s3, &cipher(), "a").await.unwrap();
    let stored = USERS.put(s3, &cipher(), "a", &2u32, etag.as_deref()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    for version in [1, 2] {
        assert!(entries(s3, &USERS, version).await.unwrap().is_clean());
    }

    fake.store(HISTORY, b"mine");
    fake.next(&format!("PUT {STATE_KEY}"), Mishap::VanishAt(HISTORY.to_string()));
    assert_refused(history(s3, 2).await, "older archives");
    assert_eq!(archived(s3).await, [1]);
}

/// A cursor of 0.6.3 or older is only good if nothing is left after it, which a listing tells.
#[tokio::test]
async fn an_old_cursor_is_not_finished_over_hidden_entries() {
    #[derive(serde::Serialize)]
    struct Progress {
        version: u32,
        name: &'static str,
        started_at_ms: u64,
        last_name: &'static str,
        entries_rewritten: u64,
    }
    #[derive(serde::Serialize)]
    struct State {
        version: u32,
        applied: Vec<()>,
        in_progress: Progress,
    }
    let state = State {
        version: 0,
        applied: Vec::new(),
        in_progress: Progress {
            version: 1,
            name: "add",
            started_at_ms: 1,
            last_name: "a",
            entries_rewritten: 1,
        },
    };
    for users in [&USERS, &PLAIN] {
        let (fake, s3) = filled(users).await;
        let s3 = s3.as_ref();
        let stored = put_json(s3, STATE_KEY, &state, None, &cipher()).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        fake.store("users", b"mine");
        fake.next(&format!("PUT {STATE_KEY}"), Mishap::VanishAt("users".to_string()));
        assert_refused(entries(s3, users, 1).await, "old cursor");
        assert_all_are(s3, users, 1).await;
    }
}

/// Neither is anything hidden, nor does the check leave something that is taken for an entry.
#[tokio::test]
async fn a_collection_with_no_entries_is_migrated() {
    for users in [&USERS, &PLAIN] {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        assert_eq!(entries(s3, users, 1).await.unwrap().scanned, 0);
        assert_eq!(
            migrate_history(s3, &cipher(), users, 1, "add", migrated)
                .await
                .unwrap()
                .scanned,
            0
        );
        let state = schema_state(s3, &cipher(), users).await.unwrap();
        assert_eq!((state.version, state.history_applied.len()), (1, 1));
        assert_no_witness(&fake);
    }
}

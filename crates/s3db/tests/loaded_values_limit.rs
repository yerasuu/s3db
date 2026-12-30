//! The calls that load every entry of a listing limit what the values take, and not only their names.

use s3db::backend::is_permanent;
use s3db::{
    Backend, BackendConfig, Cas, Cipher, Collection, ErrorKind, LocalEngine, LocalParams, MemoryBudget, MultiIndex,
    Segment, build_backend,
};
use std::path::Path;
use std::sync::Arc;

/// The lowest one that can be configured.
const LIMIT: u64 = 32 * 1024 * 1024;
const VALUE: usize = 250 * 1024;
/// Some 34 MiB of values.
const ENTRIES: usize = 140;
const NOTES: Collection = Collection::new("notes");
const TAGS: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);

fn open(root: &Path, limit: u64) -> Arc<dyn Backend> {
    let mut params = LocalParams::new(root.to_str().unwrap(), LocalEngine::Redb);
    params.max_list_bytes = limit;
    build_backend(&BackendConfig::Local(params)).unwrap()
}

fn cipher() -> Arc<Cipher> {
    Arc::new(Cipher::derive("test passphrase", &[5u8; s3db::cipher::SALT_LEN]).unwrap())
}

/// Starts with its number, so that each can be told from the others.
fn value(at: usize) -> String {
    format!("{at:03}{}", "a".repeat(VALUE))
}

#[track_caller]
fn assert_refused<T>(result: anyhow::Result<T>) {
    // Without the values, which would be printed whole.
    let error = result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_list_bytes"), "{error:#}");
}

#[tokio::test]
async fn a_collection_whose_values_are_over_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = cipher();
    let store = open(dir.path(), LIMIT);
    for at in 0..ENTRIES {
        let (name, value) = (format!("{at:03}"), value(at));
        let put = NOTES.put(store.as_ref(), &cipher, &name, &value, None).await;
        assert!(matches!(put.unwrap(), Cas::Ok));
    }
    assert_refused(NOTES.list_all::<String>(&store, &cipher).await);
    assert_refused(NOTES.find_all(&store, &cipher, |_: &String| true).await);
    // What isn't returned isn't held either.
    let few = NOTES
        .find_all(&store, &cipher, |value: &String| value.starts_with("13"))
        .await;
    assert!(few.unwrap() == (130..140).map(value).collect::<Vec<_>>());
    // The way that the error tells.
    let (page, _) = NOTES.list_names_page(store.as_ref(), None, 100).await.unwrap();
    let read = NOTES
        .get_many::<String>(store.as_ref(), &cipher, &page, MemoryBudget::default())
        .await;
    assert!(read.into_iter().all(|read| read.unwrap().0.is_some()));

    drop(store);
    let store = open(dir.path(), 2 * LIMIT);
    let all = NOTES.list_all::<String>(&store, &cipher).await.unwrap();
    assert!(all == (0..ENTRIES).map(value).collect::<Vec<_>>());
}

#[tokio::test]
async fn members_whose_payloads_are_over_the_limit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = cipher();
    let store = open(dir.path(), LIMIT);
    for at in 0..ENTRIES {
        TAGS.add(store.as_ref(), &cipher, "x", &format!("{at:03}"), &value(at))
            .await
            .unwrap();
    }
    let budget = MemoryBudget::default();
    assert_refused(TAGS.members_with::<String>(&store, &cipher, "x", budget).await);
    assert_eq!(TAGS.members(store.as_ref(), &cipher, "x").await.unwrap().len(), ENTRIES);

    drop(store);
    let store = open(dir.path(), 2 * LIMIT);
    let all = TAGS.members_with::<String>(&store, &cipher, "x", budget).await.unwrap();
    let expected = (0..ENTRIES).map(|at| (format!("{at:03}"), value(at)));
    assert!(all == expected.collect::<Vec<_>>());
}

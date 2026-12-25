//! What a call, a handle or a backend can't do, told apart by `ErrorKind`.

use s3db::config::{LocalEngine, LocalParams, S3Params};
use s3db::lsm::TableLocation;
use s3db::{
    Backend, BackendRegistry, Cas, Cipher, CipherAlgorithm, Collection, ErrorKind, INDEX_HASH_KEY, IndexHasher,
    LocalBackend, PointerPut, RecordFormat, RedbBackend, RowPut, S3Backend, SecondaryIndex, Segment, ShardedIndex,
    Table, TableConfig, WriterAccess, WriterLease, put_json, put_with_index,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const NOTES: Collection = Collection::new("notes");
const BY_WORD: SecondaryIndex = SecondaryIndex::new("notes", "word", Segment::Raw);

#[allow(deprecated)] // the engine without transactions or ranges
fn files(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

#[tokio::test]
async fn what_a_backend_cannot_do_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let error = BY_WORD
        .resolve_range::<u32>(&backend, &cipher, "a", "b")
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);

    let row = RowPut {
        collection: &NOTES,
        name: "a",
        value: &1u32,
        expected_etag: None,
    };
    let pointer = PointerPut {
        index: &BY_WORD,
        raw: "a",
        pointer: &1u32,
        expected_etag: None,
    };
    let error = put_with_index(&backend, &cipher, row, pointer).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
}

#[tokio::test]
async fn hashing_an_index_the_wrong_way_is_classified() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let error = BY_WORD
        .copy_to_hashed(&backend, &cipher, Segment::Raw, "a")
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);

    let hasher = IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    let hashed = SecondaryIndex::new("notes", "word", Segment::Hashed(hasher.clone()));
    let error = hashed
        .copy_to_hashed(&backend, &cipher, Segment::Hashed(hasher), "a")
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);

    let plain = Cipher::disabled();
    let error = IndexHasher::get_or_create(&backend, &plain).await.unwrap_err();
    assert_kind(&error, ErrorKind::Config);
}

#[tokio::test]
async fn a_sharded_index_at_its_ceiling_cannot_grow() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let epoch = serde_json::json!({"epoch": 1, "prefix_bits": 20, "prev_prefix_bits": null});
    let written = put_json(&backend, "notes/word/.shard-epoch.json", &epoch, None, &cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let index = ShardedIndex::new("notes", "word", Segment::Raw);
    let error = index.begin_rebalance(&backend, &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
}

#[tokio::test]
async fn a_lease_of_another_table_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let lease = WriterLease::acquire(&backend, &cipher, "other", "me", Duration::from_secs(60))
        .await
        .unwrap();
    let config = TableConfig::new(Arc::new(backend), cipher, "events", dir.path().join("events.wal"));
    let Err(error) = Table::open(config, WriterAccess::Leased(lease)).await else {
        panic!("opened with another table's lease");
    };
    assert_kind(&error, ErrorKind::InvalidInput);
}

#[test]
fn names_that_stand_for_nothing_are_classified() {
    let error = "no-such-step".parse::<s3db::compat::Step>().unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
    let location = TableLocation::new("events").with_backend_id("elsewhere");
    let Err(error) = BackendRegistry::new().resolve(&location) else {
        panic!("resolved an unregistered backend");
    };
    assert_kind(&error, ErrorKind::Config);
}

#[tokio::test]
async fn a_range_that_overflows_is_invalid_input() {
    let mut params = S3Params::new("b", "AKIA", "secret".to_string().into());
    params.region = Some("us-east-1".to_string());
    params.endpoint_url = Some("http://127.0.0.1:9".to_string());
    params.allow_insecure_http = true;
    let error = S3Backend::new(&params)
        .unwrap()
        .get_range("a", u64::MAX, 2)
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
}

#[tokio::test]
async fn a_bulk_load_into_a_table_with_rows_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Redb);
    let backend = RedbBackend::new(&params);
    let rows = vec![("notes/a".to_string(), b"a".to_vec(), None)];
    backend.bulk_load_with_etags(rows.clone(), 1).await.unwrap();
    let error = backend.bulk_load_with_etags(rows, 1).await.unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);
}

#[tokio::test]
async fn an_index_hash_secret_that_is_missing_stale_or_broken_is_told_apart() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let error = IndexHasher::open(&backend, &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);
    let error = IndexHasher::begin_rehash(&backend, &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);

    let first = IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    let next = IndexHasher::begin_rehash(&backend, &cipher).await.unwrap();
    IndexHasher::complete_rehash(&backend, &cipher, &next).await.unwrap();
    let error = first.ensure_current(&backend, &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);

    for (length, generation) in [(3, 1), (32, 0)] {
        let secret = serde_json::json!({
            "format": RecordFormat::CURRENT, "generation": generation, "key": vec![1u8; length], "issued": 1,
        });
        let etag = backend.get(INDEX_HASH_KEY).await.unwrap().1;
        let written = put_json(&backend, INDEX_HASH_KEY, &secret, etag.as_deref(), &cipher).await;
        assert_eq!(written.unwrap(), Cas::Ok);
        let error = IndexHasher::open(&backend, &cipher).await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }
}

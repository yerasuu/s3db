use super::LocalBackend;
use s3db::Cas;
use s3db::ErrorKind;
use s3db::backend::Backend;
use s3db::cipher::Cipher;
use s3db::config::{LocalEngine, LocalParams};
use s3db::payload::{MAX_OBJECT_BYTES, get_json, list_all_keys, put_json};
use s3db::txn_update::*;

fn backend_and_cipher(root: &std::path::Path, engine: LocalEngine) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), engine));
    let cipher = Cipher::derive("test passphrase", &[23u8; s3db::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

async fn value_at(backend: &LocalBackend, cipher: &Cipher, key: &str) -> Option<i64> {
    let (value, etag) = get_json::<serde_json::Value>(backend, key, cipher).await.unwrap();
    etag.is_some().then(|| value.as_i64().unwrap_or_default())
}

async fn etag_of(backend: &LocalBackend, key: &str) -> Option<String> {
    backend.get(key).await.unwrap().1
}

async fn locks(backend: &LocalBackend) -> Vec<String> {
    list_all_keys(backend, ".conf/txn-update/.locks/").await.unwrap()
}

async fn records(backend: &LocalBackend) -> Vec<String> {
    list_all_keys(backend, ".conf/txn-update/")
        .await
        .unwrap()
        .into_iter()
        .filter(|key| !key.contains("/.locks/"))
        .collect()
}

/// The thing `txn::run` cannot express: two existing keys updated together.
#[tokio::test]
async fn updates_two_existing_keys_together() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = backend_and_cipher(dir.path(), engine);
        assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
        assert_eq!(put_json(&backend, "b", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
        let (a_etag, b_etag) = (etag_of(&backend, "a").await, etag_of(&backend, "b").await);

        let report = run_update(
            &backend,
            &cipher,
            vec![
                UpdateOp::update("a".into(), &2i64, a_etag.as_deref().unwrap()).unwrap(),
                UpdateOp::update("b".into(), &2i64, b_etag.as_deref().unwrap()).unwrap(),
            ],
        )
        .await
        .unwrap();

        assert!(report.is_committed(), "engine {engine:?}: {report:?}");
        assert!(report.overwrote_unlocked.is_empty(), "engine {engine:?}");
        assert_eq!(value_at(&backend, &cipher, "a").await, Some(2), "engine {engine:?}");
        assert_eq!(value_at(&backend, &cipher, "b").await, Some(2), "engine {engine:?}");
        assert!(
            locks(&backend).await.is_empty(),
            "engine {engine:?}: locks must be released"
        );
        assert!(
            records(&backend).await.is_empty(),
            "engine {engine:?}: record must be gone"
        );
    }
}

#[tokio::test]
async fn a_stale_expected_etag_applies_nothing() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = backend_and_cipher(dir.path(), engine);
        assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
        assert_eq!(put_json(&backend, "b", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
        let a_etag = etag_of(&backend, "a").await.unwrap();

        let report = run_update(
            &backend,
            &cipher,
            vec![
                UpdateOp::update("a".into(), &2i64, &a_etag).unwrap(),
                // A "current" etag that never existed.
                UpdateOp::update("b".into(), &2i64, "stale").unwrap(),
            ],
        )
        .await
        .unwrap();

        assert!(!report.is_committed(), "engine {engine:?}: {report:?}");
        assert_eq!(
            value_at(&backend, &cipher, "a").await,
            Some(1),
            "engine {engine:?}: the op whose etag was fine must not have applied either"
        );
        assert_eq!(value_at(&backend, &cipher, "b").await, Some(1), "engine {engine:?}");
        assert!(locks(&backend).await.is_empty(), "engine {engine:?}");
        assert!(records(&backend).await.is_empty(), "engine {engine:?}");
    }
}

#[tokio::test]
async fn creates_and_updates_mix_in_one_batch() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(
        put_json(&backend, "existing", &1i64, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    let etag = etag_of(&backend, "existing").await.unwrap();

    let report = run_update(
        &backend,
        &cipher,
        vec![
            UpdateOp::update("existing".into(), &2i64, &etag).unwrap(),
            UpdateOp::create("fresh".into(), &7i64).unwrap(),
        ],
    )
    .await
    .unwrap();

    assert!(report.is_committed(), "{report:?}");
    assert_eq!(value_at(&backend, &cipher, "existing").await, Some(2));
    assert_eq!(value_at(&backend, &cipher, "fresh").await, Some(7));
}

#[tokio::test]
async fn a_create_op_conflicts_when_the_key_already_exists() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(
        put_json(&backend, "taken", &1i64, None, &cipher).await.unwrap(),
        Cas::Ok
    );

    let report = run_update(
        &backend,
        &cipher,
        vec![
            UpdateOp::create("free".into(), &1i64).unwrap(),
            UpdateOp::create("taken".into(), &9i64).unwrap(),
        ],
    )
    .await
    .unwrap();

    assert!(!report.is_committed(), "{report:?}");
    assert_eq!(value_at(&backend, &cipher, "taken").await, Some(1));
    assert_eq!(
        value_at(&backend, &cipher, "free").await,
        None,
        "the create that could have succeeded must not have"
    );
}

#[tokio::test]
async fn a_duplicate_key_in_one_batch_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);

    let err = run_update(
        &backend,
        &cipher,
        vec![
            UpdateOp::create("a".into(), &1i64).unwrap(),
            UpdateOp::create("a".into(), &2i64).unwrap(),
        ],
    )
    .await
    .unwrap_err();

    assert!(err.to_string().contains("twice"), "{err}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::InvalidInput, "{:#}", err);
    assert_eq!(value_at(&backend, &cipher, "a").await, None);
}

#[tokio::test]
async fn an_empty_batch_succeeds_without_bookkeeping() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);

    let report = run_update(&backend, &cipher, Vec::new()).await.unwrap();

    assert!(report.is_committed());
    assert!(list_all_keys(&backend, ".conf/").await.unwrap().is_empty());
}

/// Concurrent overlapping transactions: exactly one may apply.
#[tokio::test(flavor = "multi_thread")]
async fn only_one_of_two_overlapping_transactions_applies() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    let backend = std::sync::Arc::new(backend);
    let cipher = std::sync::Arc::new(cipher);
    assert_eq!(
        put_json(backend.as_ref(), "a", &0i64, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(backend.as_ref(), "b", &0i64, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    let a_etag = etag_of(&backend, "a").await.unwrap();
    let b_etag = etag_of(&backend, "b").await.unwrap();

    let mut set = tokio::task::JoinSet::new();
    for n in 1..=2i64 {
        let backend = std::sync::Arc::clone(&backend);
        let cipher = std::sync::Arc::clone(&cipher);
        let (a_etag, b_etag) = (a_etag.clone(), b_etag.clone());
        set.spawn(async move {
            run_update(
                backend.as_ref(),
                &cipher,
                vec![
                    UpdateOp::update("a".into(), &n, &a_etag).unwrap(),
                    UpdateOp::update("b".into(), &n, &b_etag).unwrap(),
                ],
            )
            .await
        });
    }
    let mut applied = 0;
    while let Some(joined) = set.join_next().await {
        if joined.unwrap().unwrap().is_committed() {
            applied += 1;
        }
    }

    assert_eq!(
        applied, 1,
        "both transactions expected the same etags, so one must lose"
    );
    let a = value_at(&backend, &cipher, "a").await.unwrap();
    let b = value_at(&backend, &cipher, "b").await.unwrap();
    assert_eq!(a, b, "both keys must carry the same winner's value, never a mix");
    assert!(locks(&backend).await.is_empty(), "no lock may be left behind");
    assert!(records(&backend).await.is_empty());
}

/// `levels` arrays, one inside the other.
fn nested(levels: usize) -> serde_json::Value {
    (0..levels).fold(serde_json::Value::Null, |inner, _| {
        serde_json::Value::Array(vec![inner])
    })
}

/// Stored, the first couldn't be written again and the second couldn't be read.
#[tokio::test]
async fn a_value_put_json_refuses_is_refused_on_every_engine() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = backend_and_cipher(dir.path(), engine);
        assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
        let etag = etag_of(&backend, "a").await.unwrap();
        for refused in ["x".repeat(MAX_OBJECT_BYTES).into(), nested(256)] {
            let ops = vec![
                UpdateOp::create("b".into(), &1i64).unwrap(),
                UpdateOp::update("a".into(), &refused, &etag).unwrap(),
            ];
            assert!(run_update(&backend, &cipher, ops).await.is_err(), "{engine:?}");
        }
        assert_eq!(value_at(&backend, &cipher, "a").await, Some(1), "{engine:?}");
        assert_eq!(list_all_keys(&backend, "").await.unwrap(), ["a"], "{engine:?}");
    }
}

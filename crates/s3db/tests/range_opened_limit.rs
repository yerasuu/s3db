//! What `resolve_range` holds is limited by what its entries take once opened, and not only as they are stored.

use s3db::backend::is_permanent;
use s3db::{
    BackendConfig, Cas, Cipher, CompressionStrategy, ErrorKind, LocalEngine, LocalParams, SecondaryIndex, Segment,
    build_backend,
};

/// The lowest one that can be configured.
const LIMIT: u64 = 32 * 1024 * 1024;
const VALUE: usize = 1024 * 1024 - 1024;
const BY_NAME: SecondaryIndex = SecondaryIndex::new("idx", "name", Segment::Raw);

#[tokio::test]
async fn entries_that_open_to_more_than_the_limit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut params = LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Redb);
    params.max_get_bytes = LIMIT;
    let backend = build_backend(&BackendConfig::Local(params)).unwrap();
    let cipher = Cipher::derive("test passphrase", &[5u8; s3db::cipher::SALT_LEN]).unwrap();
    let plain = rmp_serde::to_vec_named(&"a".repeat(VALUE)).unwrap();
    let mut stored = 0;
    for at in 0..40 {
        let key = BY_NAME.key(&format!("{at:02}")).unwrap();
        let sealed = cipher.seal(&key, &plain, CompressionStrategy::auto(1024)).unwrap();
        stored += sealed.len() as u64;
        assert!(matches!(backend.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok));
    }
    assert!(stored < LIMIT / 100, "{stored} bytes stored");

    let range = async |end| {
        BY_NAME
            .resolve_range::<String>(backend.as_ref(), &cipher, "00", end)
            .await
    };
    // Without the values, which would be printed whole.
    let error = range("33").await.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_get_bytes"), "{error:#}");
    // One less leaves room for the keys.
    assert_eq!(range("32").await.unwrap().len(), 32);
}

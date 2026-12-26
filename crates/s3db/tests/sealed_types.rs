//! The config and result types are `#[non_exhaustive]`, so a caller can't write
//! them as struct literals. These are the ways left to build the ones a caller
//! has to build. So are the variants with named fields of the enums.

use s3db::compat::{HashedIndex, StepOutcome};
use s3db::{
    BackendConfig, BatchOp, CacheBacking, CipherAlgorithm, CircuitBreakerConfig, Collection, CompressionStrategy,
    DeleteOutcome, EncryptionMode, GcConfig, KeyEntropy, ListPage, LocalEngine, LocalParams, MultiIndex, R2Params,
    S3Params, SecondaryIndex, Segment,
};
use std::path::Path;

fn as_json(config: BackendConfig) -> serde_json::Value {
    serde_json::to_value(config).unwrap()
}

fn parsed(text: &str) -> serde_json::Value {
    as_json(toml::from_str(text).unwrap())
}

/// A constructor that set something else than a config file leaving the key out
/// would, plain HTTP for one, would do it without the caller having asked.
#[test]
fn the_constructors_build_what_a_minimal_config_file_does() {
    let s3 = S3Params::new("b", "AKIA", "s3cret".to_string().into());
    assert!(!s3.allow_insecure_http && !s3.path_style && !s3.allow_unconditional_delete);
    assert_eq!(
        as_json(BackendConfig::S3(s3)),
        parsed("driver = 's3'\nbucket = 'b'\naccess_key_id = 'AKIA'\nsecret_access_key = 's3cret'")
    );

    let r2 = R2Params::new("b", "account", "AKIA", "s3cret".to_string().into());
    assert_eq!(
        as_json(BackendConfig::R2(r2)),
        parsed(
            "driver = 'r2'\nbucket = 'b'\naccount_id = 'account'\naccess_key_id = 'AKIA'\nsecret_access_key = 's3cret'"
        )
    );

    let s3 = S3Params::new("b", "AKIA", "s3cret".to_string().into()).with_allow_unconditional_delete(true);
    assert_eq!(
        as_json(BackendConfig::S3(s3)),
        parsed(
            "driver = 's3'\nbucket = 'b'\naccess_key_id = 'AKIA'\nsecret_access_key = 's3cret'\n\
             allow_unconditional_delete = true"
        )
    );
    let r2 = R2Params::new("b", "account", "AKIA", "s3cret".to_string().into());
    assert!(!r2.allow_unconditional_delete);
    assert_eq!(
        as_json(BackendConfig::R2(r2.with_allow_unconditional_delete(true))),
        parsed(
            "driver = 'r2'\nbucket = 'b'\naccount_id = 'account'\naccess_key_id = 'AKIA'\n\
             secret_access_key = 's3cret'\nallow_unconditional_delete = true"
        )
    );

    let local = LocalParams::new("/data", LocalEngine::Redb);
    assert_eq!(
        as_json(BackendConfig::Local(local)),
        parsed("driver = 'local'\nbucket = '/data'\nengine = 'redb'")
    );
}

#[test]
fn a_backend_written_outside_the_crate_can_build_what_it_returns() {
    let page = ListPage::new(vec![("a".to_string(), 1)], Some("a".to_string()));
    assert_eq!(page.entries, [("a".to_string(), 1)]);
    assert_eq!(page.next_after.as_deref(), Some("a"));

    let outcome = DeleteOutcome::new(3, 2);
    assert_eq!((outcome.attempted, outcome.confirmed), (3, 2));
}

/// Each setter changes its field and leaves the rest at the default.
#[test]
fn a_config_is_built_from_its_default() {
    let age = std::time::Duration::from_secs(7);
    let gc = GcConfig::default().with_history_max_age(Some(age));
    assert_eq!(gc.history_max_age, Some(age));
    assert_eq!(gc.tombstone_retry_age, GcConfig::default().tombstone_retry_age);

    let breaker = CircuitBreakerConfig::default().with_failure_threshold(9);
    assert_eq!(breaker.failure_threshold, 9);
    assert_eq!(breaker.open_duration, CircuitBreakerConfig::default().open_duration);
}

#[test]
fn every_variant_with_named_fields_has_a_constructor() {
    let put = BatchOp::put("k".to_string(), b"v".to_vec(), Some("etag".to_string()));
    assert_eq!(put.key(), "k");
    assert!(
        matches!(&put, BatchOp::Put { key, body, expected_etag, .. }
            if key == "k" && body == b"v" && expected_etag.as_deref() == Some("etag")),
        "{put:?}"
    );
    let delete = BatchOp::delete("k".to_string());
    assert!(
        matches!(&delete, BatchOp::Delete { key, .. } if key == "k"),
        "{delete:?}"
    );

    let mode = EncryptionMode::enabled(CipherAlgorithm::Aes256Gcm);
    assert!(
        matches!(mode, EncryptionMode::Enabled { algorithm, .. } if algorithm == CipherAlgorithm::Aes256Gcm),
        "{mode:?}"
    );
    assert_eq!(
        EncryptionMode::enabled(CipherAlgorithm::default()),
        EncryptionMode::default()
    );

    let compression = CompressionStrategy::auto(7);
    assert!(
        matches!(compression, CompressionStrategy::Auto { threshold_bytes, .. } if threshold_bytes == 7),
        "{compression:?}"
    );

    let disk = CacheBacking::disk("/c");
    assert!(
        matches!(&disk, CacheBacking::Disk { dir, .. } if dir == Path::new("/c")),
        "{disk:?}"
    );
    let redb = CacheBacking::redb("/c");
    assert!(
        matches!(&redb, CacheBacking::Redb { dir, .. } if dir == Path::new("/c")),
        "{redb:?}"
    );

    let entropy = KeyEntropy::hash_prefix(16);
    assert!(
        matches!(entropy, KeyEntropy::HashPrefix { buckets, .. } if buckets == 16),
        "{entropy:?}"
    );
    assert_eq!(Collection::new("c").with_hash_prefix(16).entropy, entropy);
}

#[test]
fn the_variants_of_compat_have_constructors() {
    let secondary = SecondaryIndex::new("users", "email", Segment::Raw);
    let index = HashedIndex::secondary(&secondary, Segment::Base64, b"ana@x.org");
    assert!(
        matches!(&index, HashedIndex::Secondary { index, from: Segment::Base64, known, .. }
            if std::ptr::eq(*index, &secondary) && *known == b"ana@x.org"),
        "{index:?}"
    );
    let multi = MultiIndex::new("users", "age", Segment::Raw);
    let index = HashedIndex::multi(&multi, Segment::Base64, b"52");
    assert!(
        matches!(&index, HashedIndex::Multi { index, from: Segment::Base64, known, .. }
            if std::ptr::eq(*index, &multi) && *known == b"52"),
        "{index:?}"
    );

    let done = StepOutcome::done(3);
    assert!(
        matches!(done, StepOutcome::Done { changed, .. } if changed == 3),
        "{done:?}"
    );
    let refused = StepOutcome::refused("busy");
    assert!(
        matches!(&refused, StepOutcome::Refused { reason, .. } if reason == "busy"),
        "{refused:?}"
    );
    let failed = StepOutcome::failed("broken");
    assert!(
        matches!(&failed, StepOutcome::Failed { error, .. } if error == "broken"),
        "{failed:?}"
    );
}

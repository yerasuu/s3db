//! The config and result types are `#[non_exhaustive]`, so a caller can't write
//! them as struct literals. These are the ways left to build the ones a caller
//! has to build.

use s3db::{
    BackendConfig, CircuitBreakerConfig, DeleteOutcome, GcConfig, ListPage, LocalEngine, LocalParams, R2Params,
    S3Params,
};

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

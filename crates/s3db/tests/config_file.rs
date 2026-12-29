//! Loads this crate's whole configuration surface out of one TOML document, the
//! way an application's own config file does.
//!
//! `BackendConfig` has always been `Deserialize`; the tuning types
//! (`ResilienceConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`,
//! `LsmMaintenanceConfig`, `MemoryBudget`) and the crypto policy enums were not,
//! so a caller reading them from a file had to hand-map every field of types it
//! did not define — and silently drift when one changed. These tests are the
//! guarantee that a config file keeps working.

use s3db::{
    BackendConfig, CacheBacking, CacheConfig, CipherAlgorithm, CircuitBreakerConfig, CompressionStrategy,
    EncryptionMode, ExpiryConfig, GcConfig, LsmMaintenanceConfig, MemoryBudget, ResilienceConfig,
};
use serde::de::DeserializeOwned;
use std::time::Duration;

#[derive(Debug, serde::Deserialize)]
struct AppConfig {
    #[serde(flatten)]
    backend: BackendConfig,
    #[serde(default)]
    resilience: ResilienceConfig,
    #[serde(default)]
    gc: GcConfig,
    #[serde(default)]
    expiry: ExpiryConfig,
    #[serde(default)]
    lsm: LsmMaintenanceConfig,
    #[serde(default)]
    budget: MemoryBudget,
    encryption: EncryptionMode,
}

#[test]
fn a_full_config_document_round_trips_into_typed_values() {
    let text = r#"
driver = "s3"
bucket = "novels"
region = "eu-west-1"
endpoint_url = "https://example.invalid"
access_key_id = "AK"
secret_access_key = "SK"
path_style = true

[encryption]
mode = "enabled"
algorithm = "aes256_gcm"

[resilience]
max_queued_bytes = 1073741824
max_concurrent_get = 128
base_backoff_ms = 250

[resilience.cache]
max_entries = 500
ttl_ms = 5000

[gc]
tombstone_retry_age_ms = 30000
history_max_age_ms = 86400000

[expiry]
soft = true

[lsm]
flush_even_if_small = true

[budget]
max_buffer_bytes = 1048576
"#;

    let config: AppConfig = toml::from_str(text).expect("the whole surface must parse");

    match config.backend {
        BackendConfig::S3(params) => {
            assert_eq!(params.bucket, "novels");
            assert!(params.path_style);
        }
        other => panic!("expected the s3 driver, got {other:?}"),
    }
    assert_eq!(config.encryption, EncryptionMode::enabled(CipherAlgorithm::Aes256Gcm));
    assert_eq!(config.resilience.max_queued_bytes.get(), 1 << 30);
    assert_eq!(config.resilience.max_concurrent_get, 128);
    assert_eq!(
        config.resilience.base_backoff,
        std::time::Duration::from_millis(250),
        "durations are milliseconds, not serde's {{ secs, nanos }}"
    );
    assert_eq!(config.resilience.cache.max_entries, 500);
    assert_eq!(config.gc.tombstone_retry_age, std::time::Duration::from_secs(30));
    assert_eq!(config.gc.history_max_age, Some(std::time::Duration::from_secs(86_400)));
    assert!(config.expiry.soft);
    assert!(config.lsm.flush_even_if_small);
    assert_eq!(config.budget.max_buffer_bytes, 1_048_576);
}

/// Whatever a config omits comes from `Default`, so a real file only ever
/// spells out what it actually changes.
#[test]
fn omitted_sections_and_fields_fall_back_to_defaults() {
    let text = r#"
driver = "local"
bucket = "/srv/bucket"

[encryption]
mode = "enabled"

[resilience]
max_retries = 9
"#;

    let config: AppConfig = toml::from_str(text).unwrap();

    assert_eq!(config.resilience.max_retries, 9);
    assert_eq!(
        config.resilience.max_concurrent_get,
        ResilienceConfig::default().max_concurrent_get,
        "an omitted field keeps its default"
    );
    assert_eq!(config.resilience.max_queued_bytes.get(), 256 * 1024 * 1024);
    assert_eq!(config.resilience.cache.ttl, CacheConfig::default().ttl);
    assert_eq!(config.gc.tombstone_purge_age, GcConfig::default().tombstone_purge_age);
    assert!(config.expiry.soft, "deleting for good has to be asked for");
    assert_eq!(config.lsm, LsmMaintenanceConfig::default());
    assert_eq!(
        config.encryption,
        EncryptionMode::enabled(CipherAlgorithm::default()),
        "an omitted algorithm is the default one, not an error"
    );
}

/// Turning encryption off has to be spelled out, and has to survive a round
/// trip — a config that silently read as `Disabled` would be a catastrophe.
#[test]
fn encryption_disabled_is_explicit_in_both_directions() {
    let text = r#"
driver = "local"
bucket = "/srv/bucket"

[encryption]
mode = "disabled"
"#;
    let config: AppConfig = toml::from_str(text).unwrap();
    assert_eq!(config.encryption, EncryptionMode::Disabled);

    let rendered = toml::to_string(&EncryptionMode::enabled(CipherAlgorithm::XChaCha20Poly1305)).unwrap();
    assert!(rendered.contains("mode = \"enabled\""), "{rendered}");
    assert!(rendered.contains("algorithm = \"x_cha_cha20_poly1305\""), "{rendered}");
}

#[test]
fn an_unknown_driver_is_a_clear_error_not_a_silent_default() {
    let text = r#"
driver = "postgres"
bucket = "novels"

[encryption]
mode = "enabled"
"#;
    let err = toml::from_str::<AppConfig>(text).unwrap_err().to_string();
    assert!(err.contains("postgres") || err.contains("variant"), "{err}");
}

/// The error of reading `text` as a `T`, which has to fail: a key nobody reads
/// would leave its setting at the default without a word.
fn rejection<T: DeserializeOwned + std::fmt::Debug>(text: &str) -> String {
    toml::from_str::<T>(text).expect_err(text).to_string()
}

fn assert_unknown<T: DeserializeOwned + std::fmt::Debug>(text: &str, key: &str) {
    let err = rejection::<T>(text);
    assert!(err.contains(&format!("unknown field `{key}`")), "{text}: {err}");
}

#[test]
fn duration_keys_are_named_after_their_unit() {
    let ms = Duration::from_millis;
    let gc: GcConfig =
        toml::from_str("tombstone_retry_age_ms = 1\ntombstone_purge_age_ms = 2\nhistory_max_age_ms = 3").unwrap();
    assert_eq!(gc.tombstone_retry_age, ms(1));
    assert_eq!(gc.tombstone_purge_age, ms(2));
    assert_eq!(gc.history_max_age, Some(ms(3)));
    let resilience: ResilienceConfig =
        toml::from_str("base_backoff_ms = 4\n[circuit_breaker]\nopen_duration_ms = 5\n[cache]\nttl_ms = 6").unwrap();
    assert_eq!(resilience.base_backoff, ms(4));
    assert_eq!(resilience.circuit_breaker.open_duration, ms(5));
    assert_eq!(resilience.cache.ttl, ms(6));

    // What is written out reads back.
    let rendered = toml::to_string(&resilience).unwrap();
    let back: ResilienceConfig = toml::from_str(&rendered).unwrap();
    assert_eq!(back.circuit_breaker.open_duration, ms(5), "{rendered}");
    let rendered = toml::to_string(&gc).unwrap();
    let back: GcConfig = toml::from_str(&rendered).unwrap();
    assert_eq!(back.history_max_age, Some(ms(3)), "{rendered}");

    let gc: GcConfig = toml::from_str("unreadable_lease_max_age_ms = 7").unwrap();
    assert_eq!(gc.unreadable_lease_max_age, ms(7));
    let unset: GcConfig = toml::from_str("").unwrap();
    assert_eq!(unset.unreadable_lease_max_age, Duration::from_secs(24 * 3600));
}

/// Zero is neither "no queue" nor "no limit", so it can't be guessed which was meant.
#[test]
fn a_queue_limit_that_is_no_size_is_rejected() {
    for value in ["0", "-1", "1.5", "'256MiB'"] {
        let err = rejection::<ResilienceConfig>(&format!("max_queued_bytes = {value}"));
        assert!(err.contains("max_queued_bytes"), "{value}: {err}");
    }
}

#[test]
fn the_old_duration_keys_are_rejected() {
    for key in ["tombstone_retry_age", "tombstone_purge_age", "history_max_age"] {
        assert_unknown::<GcConfig>(&format!("{key} = 30"), key);
    }
    assert_unknown::<ResilienceConfig>("base_backoff = 30", "base_backoff");
    assert_unknown::<CircuitBreakerConfig>("open_duration = 30", "open_duration");
    assert_unknown::<CacheConfig>("ttl = 0", "ttl");
    assert_unknown::<ResilienceConfig>("[cache]\nttl = 0", "ttl");
    assert_unknown::<ResilienceConfig>("[circuit_breaker]\nopen_duration = 30", "open_duration");
}

#[test]
fn an_unknown_key_is_rejected_in_every_config_type() {
    assert_unknown::<GcConfig>("histroy_max_age_ms = 30", "histroy_max_age_ms");
    assert_unknown::<ResilienceConfig>("max_retry = 1", "max_retry");
    assert_unknown::<CircuitBreakerConfig>("threshold = 1", "threshold");
    assert_unknown::<CacheConfig>("max_entry = 1", "max_entry");
    assert_unknown::<ExpiryConfig>("sofft = true", "sofft");
    assert_unknown::<LsmMaintenanceConfig>("flsh = false", "flsh");
    assert_unknown::<MemoryBudget>("max_bytes = 1", "max_bytes");

    let s3 = "driver = 's3'\nbucket = 'b'\naccess_key_id = 'a'\nsecret_access_key = 's'\n";
    assert_unknown::<BackendConfig>(&format!("{s3}path_stile = true"), "path_stile");
    let r2 = "driver = 'r2'\nbucket = 'b'\naccount_id = 'i'\naccess_key_id = 'a'\nsecret_access_key = 's'\n";
    assert_unknown::<BackendConfig>(&format!("{r2}region = 'auto'"), "region");
    // `engine` misspelt used to open the directory with the `files` engine.
    assert_unknown::<BackendConfig>("driver = 'local'\nbucket = '/b'\nengin = 'redb'", "engin");

    assert_unknown::<EncryptionMode>("mode = 'enabled'\nalgoritm = 'aes256_gcm'", "algoritm");
    assert_unknown::<EncryptionMode>("mode = 'disabled'\nalgorithm = 'aes256_gcm'", "algorithm");
    assert_unknown::<CompressionStrategy>("compression = 'none'\nthreshold_bytes = 1", "threshold_bytes");
    assert_unknown::<CompressionStrategy>("compression = 'auto'\nthreshold_bytes = 1\nlevel = 3", "level");
    assert_unknown::<CacheBacking>("kind = 'memory'\ndir = '/c'", "dir");
    assert_unknown::<CacheBacking>("kind = 'disk'\ndir = '/c'\nmax = 1", "max");
    assert_unknown::<CacheBacking>("kind = 'redb'\ndir = '/c'\nmax = 1", "max");
}

/// The variants without settings are read through their own types, which have to
/// agree with what is written out.
#[test]
fn every_tagged_policy_reads_back_what_it_writes() {
    for backing in [CacheBacking::Memory, CacheBacking::disk("/c"), CacheBacking::redb("/c")] {
        let rendered = toml::to_string(&backing).unwrap();
        assert_eq!(
            toml::from_str::<CacheBacking>(&rendered).unwrap(),
            backing,
            "{rendered}"
        );
    }
    for compression in [CompressionStrategy::None, CompressionStrategy::auto(7)] {
        let rendered = toml::to_string(&compression).unwrap();
        assert_eq!(
            toml::from_str::<CompressionStrategy>(&rendered).unwrap(),
            compression,
            "{rendered}"
        );
    }
}

/// An application flattens the backend into its own struct: the keys that struct
/// names stay its own, and any other is refused rather than dropped.
#[test]
fn a_flattened_backend_refuses_keys_nobody_names() {
    let text = "driver = 'local'\nbucket = '/b'\nlisten = ':1'\n[encryption]\nmode = 'enabled'";
    assert_unknown::<AppConfig>(text, "listen");
}

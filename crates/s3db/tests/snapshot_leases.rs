//! Leases nobody closed must not pile up for ever, and one that can't be read must
//! not hold a sweep back for ever, nor be ignored while a snapshot may rely on it.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::snapshot::{forget_unreadable_leases, list_leases};
use s3db::{
    Backend, Cas, Cipher, Collection, ErrorKind, GcConfig, GcReport, LocalBackend, LocalEngine, LocalParams,
    ReadSnapshot, put_json,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

const WIDGETS: Collection = Collection::new("widgets");
const LEASES: &str = ".conf/snapshots/";
const FIRST_SEEN: &str = ".conf/snapshots-unreadable/";
/// Named as every release up to v0.7.1 did.
const OLD_LEASE: &str = ".conf/snapshots/0123456789abcdef0123456789abcdef.json";
const DAY: Duration = Duration::from_secs(24 * 3600);

fn setup(root: &Path) -> (LocalBackend, Cipher) {
    let params = LocalParams::new(root.to_string_lossy().into_owned(), LocalEngine::Files);
    let cipher = Cipher::derive("test passphrase", &[11u8; SALT_LEN]).unwrap();
    (LocalBackend::new(&params), cipher)
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

/// The key of a lease opened `ago` for `duration`.
fn lease_key(ago: Duration, duration: Duration) -> String {
    let opened_ms = now_ms() - ago.as_millis() as u64;
    format!(
        "{LEASES}{opened_ms:013}-{}-0123456789abcdef0123456789abcdef.json",
        duration.as_millis()
    )
}

async fn put(backend: &LocalBackend, cipher: &Cipher, value: u32) {
    let (_, etag) = WIDGETS.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = WIDGETS
        .put(backend, cipher, "a", &value, etag.as_deref())
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
    tick().await;
}

async fn damage(backend: &LocalBackend, key: &str) {
    let (_, etag) = backend.get(key).await.unwrap();
    let cas = backend
        .put_cas(key, b"damaged".to_vec(), etag.as_deref())
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn keys(backend: &LocalBackend, prefix: &str) -> Vec<String> {
    let listed = backend.list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// Sweeps with every archived version past its age.
async fn prune(backend: &LocalBackend, cipher: &Cipher, unreadable_lease_max_age: Duration) -> GcReport {
    tick().await;
    let config = GcConfig::default()
        .with_history_max_age(Some(Duration::ZERO))
        .with_unreadable_lease_max_age(unreadable_lease_max_age);
    sweep(backend, cipher, &WIDGETS, &config).await.unwrap()
}

/// Honoured, no longer honoured, versions pruned.
fn outcome(report: &GcReport) -> (usize, usize, usize) {
    (
        report.snapshot_leases_unreadable,
        report.snapshot_leases_unreadable_expired,
        report.history_versions_pruned,
    )
}

#[tokio::test]
async fn sweep_deletes_expired_leases_and_keeps_live_ones() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("test passphrase", &[11u8; SALT_LEN]).unwrap();
    ReadSnapshot::open(&backend, &cipher, Duration::ZERO).await.unwrap();
    let live = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    assert!(
        sweep(&backend, &cipher, &Collection::new("widgets"), &GcConfig::default())
            .await
            .unwrap()
            .is_complete()
    );

    let left: Vec<String> = backend
        .list_prefix(".conf/snapshots/")
        .await
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(left, [format!(".conf/snapshots/{}.json", live.snapshot_id())]);
}

#[tokio::test]
async fn an_unreadable_lease_does_not_fail_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    damage(&backend, OLD_LEASE).await;
    let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));

    let report = sweep(&backend, &cipher, &WIDGETS, &config).await.unwrap();

    assert_eq!(report.history_versions_pruned, 0, "the snapshot may need it");
    assert_eq!(WIDGETS.list_versions(&backend, "a").await.unwrap().len(), 1);
    assert_eq!(backend.get(OLD_LEASE).await.unwrap().0, b"damaged");
}

#[tokio::test]
async fn an_unreadable_lease_of_an_older_release_counts_from_the_first_sweep_that_sees_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    damage(&backend, OLD_LEASE).await;

    // Any sweep starts the count, also one that prunes no history.
    let first = sweep(&backend, &cipher, &WIDGETS, &GcConfig::default()).await.unwrap();
    assert_eq!(outcome(&first), (1, 0, 0));
    let seen = keys(&backend, FIRST_SEEN).await;
    assert_eq!(seen.len(), 1);

    // One without the key can't read the record either, and must not start again.
    let other = Cipher::derive("another passphrase", &[12u8; SALT_LEN]).unwrap();
    let elsewhere = Collection::new("elsewhere");
    // Incomplete: the lease it finds is unreadable.
    assert!(
        !sweep(&backend, &other, &elsewhere, &GcConfig::default())
            .await
            .unwrap()
            .is_complete()
    );
    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (1, 0, 0));
    assert_eq!(keys(&backend, FIRST_SEEN).await, seen);

    let late = prune(&backend, &cipher, Duration::from_millis(5)).await;
    assert_eq!(outcome(&late), (0, 1, 1));
    assert_eq!(
        backend.get(OLD_LEASE).await.unwrap().0,
        b"damaged",
        "it is never deleted"
    );

    backend.delete(OLD_LEASE).await.unwrap().ensure_complete().unwrap();
    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (0, 0, 0));
    assert!(keys(&backend, FIRST_SEEN).await.is_empty(), "nothing needs the record");
}

#[tokio::test]
async fn an_unreadable_lease_keeps_only_the_versions_its_snapshot_may_need() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    let snapshot = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    tick().await;
    put(&backend, &cipher, 3).await;
    damage(&backend, &format!("{LEASES}{}.json", snapshot.snapshot_id())).await;

    let report = prune(&backend, &cipher, DAY).await;

    assert_eq!(outcome(&report), (1, 0, 1), "the version replaced before it was opened");
    let seen: Option<u32> = snapshot.get(&backend, &cipher, &WIDGETS, "a").await.unwrap();
    assert_eq!(seen, Some(2));
    assert!(keys(&backend, FIRST_SEEN).await.is_empty(), "its key says enough");

    let late = prune(&backend, &cipher, Duration::from_millis(5)).await;
    assert_eq!(outcome(&late), (0, 1, 1));
}

#[tokio::test]
async fn an_unreadable_lease_is_not_honoured_past_its_own_duration() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    let lease = lease_key(Duration::from_secs(60), Duration::from_secs(1));
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    damage(&backend, &lease).await;

    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (0, 1, 1));
    assert_eq!(keys(&backend, LEASES).await, [lease]);
}

#[tokio::test]
async fn an_unreadable_lease_opened_for_ever_is_honoured_for_the_configured_age() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    damage(&backend, &lease_key(2 * DAY, Duration::from_millis(u64::MAX))).await;

    assert_eq!(outcome(&prune(&backend, &cipher, 3 * DAY).await), (1, 0, 0));
    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (0, 1, 1));
}

/// Expired by what this version makes of them, they would be deleted if they
/// counted as read.
#[tokio::test]
async fn a_lease_of_a_newer_format_counts_as_unreadable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    let named = lease_key(Duration::from_secs(60), DAY);
    for key in [OLD_LEASE, &named] {
        let lease =
            serde_json::json!({ "format": 2, "snapshot_id": "x", "timestamp_ms": 1, "max_duration_ms": 1, "new": 1 });
        assert_eq!(put_json(&backend, key, &lease, None, &cipher).await.unwrap(), Cas::Ok);
    }

    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (2, 0, 0));
    assert_eq!(outcome(&prune(&backend, &cipher, Duration::ZERO).await), (0, 2, 1));
    assert_eq!(keys(&backend, LEASES).await.len(), 2);
}

/// Taken as a time and a duration, any of these would end the wait at once.
#[tokio::test]
async fn a_lease_key_that_only_looks_like_a_window_says_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    let names = [
        "1-1-abc",
        "1-1-0123456789abcdef0123456789abcdeg",
        "1-1-0123456789abcdef0123456789abcdef-1",
        "1-99999999999999999999-0123456789abcdef0123456789abcdef",
        "-1-0123456789abcdef0123456789abcdef",
    ];
    for name in names {
        damage(&backend, &format!("{LEASES}{name}.json")).await;
    }

    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (names.len(), 0, 0));
}

/// The machine that stored it had its clock ahead.
#[tokio::test]
async fn a_first_seen_time_in_the_future_does_not_prolong_the_wait() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    damage(&backend, OLD_LEASE).await;
    let lease = OLD_LEASE.strip_prefix(LEASES).unwrap();
    let ahead = now_ms() + 365 * DAY.as_millis() as u64;
    damage(&backend, &format!("{FIRST_SEEN}{ahead}-{lease}")).await;

    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (1, 0, 0));
    let late = prune(&backend, &cipher, Duration::from_millis(5)).await;
    assert_eq!(outcome(&late), (0, 1, 1));
}

#[tokio::test]
async fn a_readable_lease_is_kept_to_its_own_duration_only() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    let snapshot = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    tick().await;
    put(&backend, &cipher, 2).await;

    assert_eq!(
        outcome(&prune(&backend, &cipher, Duration::ZERO).await),
        (0, 0, 0),
        "the age is only for those that can't be read"
    );
    snapshot.close(&backend).await.unwrap();
    assert!(keys(&backend, LEASES).await.is_empty());
    assert_eq!(outcome(&prune(&backend, &cipher, Duration::ZERO).await), (0, 0, 1));
}

/// The file that says which version of the object `key` is the stored one.
fn counter(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{key}.s3dbrev"))
}

crate::not_over_ballots! {
    "it damages the version counter of the files engine",
/// The store has the lease and can't give it: it's as unreadable as a damaged one.
#[tokio::test]
async fn a_lease_whose_version_counter_is_damaged_does_not_fail_the_sweep() {
    for damaged in [&b"garbage"[..], b"", b"\xff\xfe"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path());
        put(&backend, &cipher, 1).await;
        put(&backend, &cipher, 2).await;
        let snapshot = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
            .await
            .unwrap();
        tick().await;
        put(&backend, &cipher, 3).await;
        let lease = format!("{LEASES}{}.json", snapshot.snapshot_id());
        std::fs::write(counter(dir.path(), &lease), damaged).unwrap();

        assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (1, 0, 1), "{damaged:?}");
        let seen: Option<u32> = snapshot.get(&backend, &cipher, &WIDGETS, "a").await.unwrap();
        assert_eq!(seen, Some(2));

        let late = prune(&backend, &cipher, Duration::from_millis(5)).await;
        assert_eq!(outcome(&late), (0, 1, 1), "{damaged:?}");
        let error = backend.get(&lease).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_eq!(keys(&backend, LEASES).await, [lease]);
    }
}
}

crate::not_over_ballots! {
    "it damages the version counter of the files engine",
#[tokio::test]
async fn a_lease_without_its_version_counter_still_protects() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    put(&backend, &cipher, 1).await;
    let snapshot = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    let expired = ReadSnapshot::open(&backend, &cipher, Duration::ZERO).await.unwrap();
    tick().await;
    put(&backend, &cipher, 2).await;
    let lease = format!("{LEASES}{}.json", snapshot.snapshot_id());
    let expired = format!("{LEASES}{}.json", expired.snapshot_id());
    for key in [&lease, &expired] {
        std::fs::remove_file(counter(dir.path(), key)).unwrap();
    }

    assert_eq!(outcome(&prune(&backend, &cipher, DAY).await), (0, 0, 0));
    assert_eq!(keys(&backend, LEASES).await, [lease]);
    let listed = list_leases(&backend, &cipher).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].snapshot_id, snapshot.snapshot_id());
}
}

fn gc(unreadable_lease_max_age: Duration) -> GcConfig {
    GcConfig::default().with_unreadable_lease_max_age(unreadable_lease_max_age)
}

crate::not_over_ballots! {
    "it damages the version counter of the files engine",
#[tokio::test]
async fn only_unreadable_leases_that_nobody_honours_are_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    let live = ReadSnapshot::open(&backend, &cipher, DAY).await.unwrap();
    // Readable, and for a sweep to delete.
    ReadSnapshot::open(&backend, &cipher, Duration::ZERO).await.unwrap();
    let over = lease_key(Duration::from_secs(60), Duration::from_secs(1));
    let no_counter = lease_key(Duration::from_secs(61), Duration::from_secs(1));
    // Past the age below, which says nothing to a sweep that has the key.
    let open = lease_key(Duration::from_secs(60), DAY);
    for key in [&over, &no_counter, &open] {
        damage(&backend, key).await;
    }
    std::fs::write(counter(dir.path(), &no_counter), b"garbage").unwrap();
    let live = format!("{LEASES}{}.json", live.snapshot_id());
    let mut kept = keys(&backend, LEASES).await;
    kept.retain(|key| *key != over && *key != no_counter);
    assert!(kept.len() == 3 && kept.contains(&live) && kept.contains(&open));

    let config = gc(Duration::from_millis(1));
    tick().await;
    assert_eq!(forget_unreadable_leases(&backend, &cipher, &config).await.unwrap(), 2);
    assert_eq!(keys(&backend, LEASES).await, kept);
    assert_eq!(forget_unreadable_leases(&backend, &cipher, &config).await.unwrap(), 0);
}
}

/// Its key says nothing, so only the time since a sweep found it counts.
#[tokio::test]
async fn an_unreadable_lease_of_an_older_release_is_forgotten_after_the_configured_age() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    damage(&backend, OLD_LEASE).await;
    let forget = async |age| forget_unreadable_leases(&backend, &cipher, &gc(age)).await.unwrap();

    assert_eq!(forget(Duration::ZERO).await, 0, "no sweep has seen it");
    // Incomplete: the lease it finds is unreadable.
    assert!(
        !sweep(&backend, &cipher, &WIDGETS, &gc(DAY))
            .await
            .unwrap()
            .is_complete()
    );
    tick().await;
    assert_eq!(forget(DAY).await, 0);
    assert_eq!(forget(Duration::from_millis(1)).await, 1);
    let report = sweep(&backend, &cipher, &WIDGETS, &gc(DAY)).await.unwrap();
    assert_eq!(outcome(&report), (0, 0, 0));
    assert!(keys(&backend, ".conf/").await.is_empty());
}

#[tokio::test]
async fn a_lease_of_a_newer_format_is_forgotten_only_if_its_key_says_it_is_over() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path());
    let over = lease_key(Duration::from_secs(60), Duration::from_secs(1));
    for key in [OLD_LEASE, &over] {
        let lease = serde_json::json!({ "format": 2, "snapshot_id": "x", "timestamp_ms": 1, "max_duration_ms": 1 });
        assert_eq!(put_json(&backend, key, &lease, None, &cipher).await.unwrap(), Cas::Ok);
    }
    let config = gc(Duration::ZERO);
    // Incomplete: the lease it finds is unreadable.
    assert!(!sweep(&backend, &cipher, &WIDGETS, &config).await.unwrap().is_complete());
    tick().await;

    assert_eq!(forget_unreadable_leases(&backend, &cipher, &config).await.unwrap(), 1);
    assert_eq!(keys(&backend, LEASES).await, [OLD_LEASE]);
}

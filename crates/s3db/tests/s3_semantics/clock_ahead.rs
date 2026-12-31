//! A machine whose clock is ahead of the store's: no sweep deletes for good what isn't old enough yet. The clock of a
//! test can't be moved, so here it is the store that is behind.

use super::*;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use s3db::{Acknowledge, MaintenanceScanner, Table, TableConfig, WriterAccess, gc, snapshot};

const WIDGETS: Collection = Collection::new("widgets");
const PAGES: Blob = Blob::new("pages");
const HOUR: Duration = Duration::from_secs(3600);
/// The clock of this machine is as much ahead as a sweep takes, but for the time that the test takes.
const JUST_AHEAD: Duration = Duration::from_secs(4 * 60);
const TOO_FAR_AHEAD: Duration = Duration::from_secs(5 * 60 + 2);

impl Fake {
    fn set_time(&self, time: SystemTime) {
        let date = DateTime::from(time).fmt(DateTimeFormat::HttpDate).unwrap();
        *self.date.lock().unwrap() = Some(date);
    }

    fn set_behind(&self, behind: Duration) {
        self.set_time(SystemTime::now() - behind);
    }

    fn has(&self, key: &str) -> bool {
        self.objects.lock().unwrap().contains_key(key)
    }
}

#[track_caller]
fn assert_clock<T: std::fmt::Debug>(swept: anyhow::Result<T>) {
    let error = swept.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    assert!(format!("{error:#}").contains("ahead of the store's"), "{error:#}");
}

fn hard() -> ExpiryConfig {
    ExpiryConfig::default().with_soft(false)
}

/// Past every age that a test has given.
async fn a_moment() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn put(s3: &dyn Backend, name: &str, value: u32) {
    let (_, etag) = s3.get(&format!("widgets/{name}.json")).await.unwrap();
    let put = WIDGETS.put(s3, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn expiring(endpoint: Endpoint) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start(endpoint).await;
    put(&*s3, "a", 1).await;
    set_expiry(&*s3, &cipher(), &WIDGETS, "a", SystemTime::now())
        .await
        .unwrap();
    a_moment().await;
    (fake, s3)
}

#[tokio::test]
async fn nothing_expires_by_a_clock_that_is_ahead() {
    let (fake, s3) = expiring(Endpoint::Aws).await;
    let before = fake.keys();
    fake.set_behind(TOO_FAR_AHEAD);
    for config in [hard(), ExpiryConfig::default()] {
        assert_clock(expire_due(&*s3, &cipher(), &WIDGETS, SystemTime::now(), &config).await);
        let scanner = MaintenanceScanner::new(GcConfig::default()).with_expiry_config(config);
        assert_clock(scanner.run(&*s3, &cipher(), &[&WIDGETS]).await);
    }
    assert_eq!(fake.keys(), before);

    fake.set_behind(JUST_AHEAD);
    let swept = expire_due(&*s3, &cipher(), &WIDGETS, SystemTime::now(), &hard()).await;
    assert_eq!(swept.unwrap().expired, 1);
    assert!(!fake.has("widgets/a.json"));
}

/// Every wrapper of this crate has to let the time through.
#[tokio::test]
async fn the_clock_is_looked_at_through_the_whole_stack() {
    let (fake, s3) = expiring(Endpoint::Aws).await;
    fake.set_behind(HOUR);
    let dir = tempfile::tempdir().unwrap();
    let config = ResilienceConfig::default().with_local_dir(dir.path().to_path_buf());
    let stack = build_resilient_backend(s3, config, Arc::new(NoopMetrics)).backend;
    assert_clock(expire_due(&*stack, &cipher(), &WIDGETS, SystemTime::now(), &hard()).await);
    assert!(fake.has("widgets/a.json"));
}

/// S3 turns down a request signed by a wrong clock, and the SDK sends it again with the time of the answer. So it is
/// carried out, and nothing else would tell.
#[tokio::test]
async fn a_clock_that_the_sdk_makes_up_for_is_noticed() {
    let (fake, s3) = expiring(Endpoint::Aws).await;
    fake.set_behind(HOUR);
    fake.next("GET ", Mishap::Answer(403, "RequestTimeTooSkewed"));
    assert_clock(expire_due(&*s3, &cipher(), &WIDGETS, SystemTime::now(), &hard()).await);
    assert!(fake.has("widgets/a.json"));
}

/// What a caller says the time is may be anything, as that of a replay.
#[tokio::test]
async fn the_time_that_a_caller_gives_is_not_compared() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    put(&*s3, "a", 1).await;
    let in_an_hour = SystemTime::now() + HOUR;
    set_expiry(&*s3, &cipher(), &WIDGETS, "a", in_an_hour).await.unwrap();
    fake.set_behind(Duration::ZERO);
    let swept = expire_due(&*s3, &cipher(), &WIDGETS, in_an_hour + HOUR, &hard()).await;
    assert_eq!(swept.unwrap().expired, 1);
}

/// A clock that is behind deletes later, and a store that doesn't say its time is taken to agree.
#[tokio::test]
async fn only_a_clock_that_is_known_to_be_ahead_stops_a_sweep() {
    for date in [None, Some(""), Some("yesterday"), Some("Fri, 31 Dec 9999 23:59:59 GMT")] {
        let (fake, s3) = expiring(Endpoint::Aws).await;
        *fake.date.lock().unwrap() = date.map(str::to_string);
        let swept = expire_due(&*s3, &cipher(), &WIDGETS, SystemTime::now(), &hard()).await;
        assert_eq!(swept.unwrap().expired, 1, "{date:?}");
    }
}

#[tokio::test]
async fn no_history_nor_tombstone_is_pruned_by_a_clock_that_is_ahead() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    for value in 1..=3 {
        put(&*s3, "a", value).await;
    }
    put(&*s3, "gone", 1).await;
    let deleted = WIDGETS.delete(&*s3, &cipher(), "gone").await;
    assert_eq!(deleted.unwrap(), PurgeState::Purged);
    a_moment().await;
    let config = GcConfig::default()
        .with_tombstone_purge_age(Duration::from_millis(1))
        .with_history_max_age(Some(Duration::from_millis(1)));

    let before = fake.keys();
    fake.set_behind(HOUR);
    assert_clock(gc::sweep(&*s3, &cipher(), &WIDGETS, &config).await);
    assert_eq!(fake.keys(), before);
    WIDGETS.restore::<u32>(&*s3, &cipher(), "gone").await.unwrap();
    let deleted = WIDGETS.delete(&*s3, &cipher(), "gone").await;
    assert_eq!(deleted.unwrap(), PurgeState::Purged);
    a_moment().await;

    fake.set_behind(JUST_AHEAD);
    let report = gc::sweep(&*s3, &cipher(), &WIDGETS, &config).await.unwrap();
    assert_eq!(report.tombstones_forgotten, 1);
    assert!(report.history_versions_pruned >= 2, "{report:?}");
}

#[tokio::test]
async fn no_unreadable_lease_is_forgotten_by_a_clock_that_is_ahead() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let lease = format!(".conf/snapshots/0000000000001-1-{}.json", "ab".repeat(16));
    fake.store(&lease, b"damaged");
    fake.set_behind(HOUR);
    let config = GcConfig::default();
    assert_clock(snapshot::forget_unreadable_leases(&*s3, &cipher(), &config).await);
    assert!(fake.has(&lease));

    fake.set_behind(Duration::ZERO);
    let forgotten = snapshot::forget_unreadable_leases(&*s3, &cipher(), &config).await;
    assert_eq!(forgotten.unwrap(), 1);
}

#[tokio::test]
async fn no_part_of_a_blob_is_swept_by_a_clock_that_is_ahead() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let part = "pages/.parts/home/0000000000001-abcdef/0000";
    fake.store(part, b"part");
    fake.set_behind(HOUR);
    let age = s3db::MIN_ORPHAN_PART_AGE;
    assert_clock(PAGES.sweep_orphan_parts(&*s3, &cipher(), "home", age).await);
    assert_clock(PAGES.sweep_all_orphan_parts(&*s3, &cipher(), age).await);
    assert!(fake.has(part));

    fake.set_behind(Duration::ZERO);
    let swept = PAGES.sweep_all_orphan_parts(&*s3, &cipher(), age).await;
    assert_eq!(swept.unwrap().confirmed, 1);
    assert!(!fake.has(part));
}

/// What a compaction is for doesn't depend on any clock.
#[tokio::test]
async fn a_compaction_leaves_orphans_by_a_clock_that_is_ahead() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let dir = tempfile::tempdir().unwrap();
    let config = TableConfig::new(s3, cipher(), "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    let orphan = "t/sst/1-0123456789abcdef.sst";
    fake.store(orphan, b"orphan");
    for (behind, is_left) in [(HOUR, true), (Duration::ZERO, false)] {
        fake.set_behind(behind);
        for key in [b"a", b"b"] {
            table.put(key.to_vec(), b"v".to_vec()).await.unwrap();
            table.flush().await.unwrap().unwrap();
        }
        assert_eq!(table.compact().await.unwrap().sstables_after, 1);
        assert_eq!(fake.has(orphan), is_left);
    }
}

/// Without them a delete that is still owed may be in doubt for good.
#[tokio::test]
async fn no_record_of_a_rewrite_is_pruned_by_a_clock_that_is_ahead() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let ring = get_or_create_keyring(&*s3, "p1", &HashMap::new()).await.unwrap();
    let record = ".conf/reencrypted/0000000000001.json";
    fake.store(record, b"record");
    for (behind, is_left) in [(HOUR, true), (Duration::ZERO, false)] {
        fake.set_behind(behind);
        let _ = reencrypt(&*s3, &ring, u64::MAX).await.unwrap();
        assert_eq!(fake.has(record), is_left);
    }
}

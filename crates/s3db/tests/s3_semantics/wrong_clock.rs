//! A machine whose clock isn't the store's: what it writes and what it deletes goes by the store's. The clock of a test
//! can't be moved, so here it is the store that is ahead or behind.

use super::*;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use s3db::ttl::{expiry_of, set_ttl};
use s3db::{
    Acknowledge, DeleteOutcome, ListPage, MaintenanceScanner, ReadSnapshot, Table, TableConfig, WriterAccess,
    WriterLease, gc, snapshot,
};
use std::collections::VecDeque;
use std::time::UNIX_EPOCH;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

const WIDGETS: Collection = Collection::new("widgets");
const PAGES: Blob = Blob::new("pages");
const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const HALF_AN_HOUR: Duration = Duration::from_secs(30 * 60);
/// Between one reading of the clock and another, on a busy machine.
const SLACK_MS: u64 = 60 * 1000;

/// The clock of a [`Fake`].
#[derive(Default)]
pub(super) struct Clock {
    /// Seconds from that of this machine.
    offset: i64,
    /// As S3, R2 and MinIO, it turns down what is signed a quarter of an hour off.
    is_strict: bool,
    /// The `Date` of the next answers, one each. `None` is for one without.
    next: VecDeque<Option<String>>,
    /// The `Date` of all of them, whatever the time is.
    always: Option<Option<&'static str>>,
    /// Headers that every answer has.
    others: &'static str,
}

fn moved(time: SystemTime, seconds: i64) -> SystemTime {
    let by = Duration::from_secs(seconds.unsigned_abs());
    if seconds < 0 { time - by } else { time + by }
}

fn http_date(time: SystemTime) -> String {
    DateTime::from(time).fmt(DateTimeFormat::HttpDate).unwrap()
}

impl Clock {
    fn now(&self) -> SystemTime {
        moved(SystemTime::now(), self.offset)
    }

    pub(super) fn refuses(&self, request: &Request) -> bool {
        let written = |time: SystemTime| {
            let text = DateTime::from(time).fmt(DateTimeFormat::DateTime).unwrap();
            let digits = text.split('.').next().unwrap().trim_end_matches('Z');
            digits.replace(['-', ':'], "") + "Z"
        };
        let signed = &request.headers["x-amz-date"];
        let (from, to) = (moved(self.now(), -15 * MINUTE), moved(self.now(), 15 * MINUTE));
        self.is_strict && !(written(from)..=written(to)).contains(signed)
    }

    pub(super) fn headers(&mut self) -> String {
        let date = match (self.next.pop_front(), self.always) {
            (Some(date), _) => date,
            (None, Some(date)) => date.map(str::to_string),
            (None, None) => Some(http_date(self.now())),
        };
        let date = date.map(|date| format!("Date: {date}\r\n")).unwrap_or_default();
        date + self.others
    }
}

impl Fake {
    /// A store that is this many seconds later than this machine, and another machine for it.
    async fn start_at(offset: i64, is_strict: bool) -> (Arc<Fake>, Arc<dyn Backend>) {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        let mut clock = fake.clock.lock().unwrap();
        (clock.offset, clock.is_strict) = (offset, is_strict);
        drop(clock);
        (fake, s3)
    }

    fn set_offset(&self, offset: i64) {
        self.clock.lock().unwrap().offset = offset;
    }

    fn now_ms(&self) -> u64 {
        to_ms(self.clock.lock().unwrap().now())
    }

    fn has(&self, key: &str) -> bool {
        self.objects.lock().unwrap().contains_key(key)
    }
}

fn to_ms(time: SystemTime) -> u64 {
    u64::try_from(time.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

#[track_caller]
fn assert_near(at_ms: u64, expected_ms: u64) {
    let apart = at_ms.abs_diff(expected_ms);
    assert!(apart < SLACK_MS, "{at_ms} is {apart} ms from {expected_ms}");
}

fn hard() -> ExpiryConfig {
    ExpiryConfig::default().with_soft(false)
}

async fn put(s3: &dyn Backend, name: &str, value: u32) {
    let (_, etag) = s3.get(&format!("widgets/{name}.json")).await.unwrap();
    let put = WIDGETS.put(s3, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn expired(s3: &dyn Backend, now: SystemTime) -> u64 {
    let swept = expire_due(s3, &cipher(), &WIDGETS, now, &hard()).await.unwrap();
    assert!(swept.is_complete(), "{swept:?}");
    swept.expired
}

/// As it is stored: [`expiry_of`] gives it by the clock of this machine.
async fn deadline_ms(s3: &dyn Backend, name: &str) -> u64 {
    let key = format!("widgets/.expiry-at/{name}.json");
    let (record, _) = get_json::<BTreeMap<String, serde_json::Value>>(s3, &key, &cipher())
        .await
        .unwrap();
    record["expires_at_ms"].as_u64().unwrap()
}

#[tokio::test]
async fn what_is_written_has_the_time_of_the_store() {
    for offset in [-HOUR, HOUR, 400 * 24 * HOUR] {
        for is_strict in [false, true] {
            let (fake, s3) = Fake::start_at(offset, is_strict).await;
            let (s3, cipher) = (&*s3, &cipher());
            put(s3, "a", 1).await;
            put(s3, "a", 2).await;
            let created = WIDGETS.created_at(s3, cipher, "a").await.unwrap().unwrap();
            assert_near(created, fake.now_ms());
            let versions = WIDGETS.list_versions(s3, "a").await.unwrap();
            let replaced = WIDGETS.version_timestamp(s3, cipher, "a", &versions[0]).await.unwrap();
            assert_near(replaced.unwrap(), fake.now_ms());

            set_ttl(s3, cipher, &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
            assert_near(deadline_ms(s3, "a").await, fake.now_ms() + 30 * 60 * 1000);

            let snapshot = ReadSnapshot::open(s3, cipher, HALF_AN_HOUR).await.unwrap();
            let leases = snapshot::list_leases(s3, cipher).await.unwrap();
            assert_near(leases[0].timestamp_ms, fake.now_ms());
            assert_eq!(snapshot.get(s3, cipher, &WIDGETS, "a").await.unwrap(), Some(2u32));

            let deleted = WIDGETS.delete(s3, cipher, "a").await;
            assert_eq!(deleted.unwrap(), PurgeState::Purged);
            let tombstones = WIDGETS.list_tombstones(s3, cipher).await.unwrap();
            assert_near(tombstones[0].1.deleted_at_ms, fake.now_ms());

            let lease = WriterLease::acquire(s3, cipher, "t", "one", HALF_AN_HOUR)
                .await
                .unwrap();
            assert!(lease.looks_valid());
            let stored = WriterLease::current(s3, cipher, "t").await.unwrap().unwrap();
            assert_near(stored.renewed_at_ms, fake.now_ms());
        }
    }
}

/// The `Date` of an answer has whole seconds, so each says something else of the same clock.
#[tokio::test]
async fn the_time_never_goes_back() {
    let (_, s3) = Fake::start_at(-HOUR, true).await;
    let mut last = 0;
    for _ in 0..30 {
        let snapshot = ReadSnapshot::open(&*s3, &cipher(), HALF_AN_HOUR).await.unwrap();
        let opened = snapshot
            .snapshot_id()
            .split('-')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(opened >= last, "{opened} after {last}");
        last = opened;
        snapshot.close(&*s3).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_deadline_that_the_application_gives_is_of_the_clock_of_this_machine() {
    for offset in [-HOUR, 0, HOUR] {
        let (fake, s3) = Fake::start_at(offset, true).await;
        let (s3, at) = (&*s3, SystemTime::now() + HALF_AN_HOUR);
        set_expiry(s3, &cipher(), &WIDGETS, "a", at).await.unwrap();
        assert_near(deadline_ms(s3, "a").await, fake.now_ms() + 30 * 60 * 1000);

        // It comes back as it was given, so that it can be compared with `now`, or given to another entry.
        let read = expiry_of(s3, &cipher(), &WIDGETS, "a").await.unwrap().unwrap();
        assert_near(to_ms(read), to_ms(at));
        set_expiry(s3, &cipher(), &WIDGETS, "b", read).await.unwrap();
        assert_near(deadline_ms(s3, "b").await, fake.now_ms() + 30 * 60 * 1000);

        // Not even an hour before that is one before 1970.
        set_expiry(s3, &cipher(), &WIDGETS, "c", UNIX_EPOCH).await.unwrap();
        let too_early = set_expiry(s3, &cipher(), &WIDGETS, "c", UNIX_EPOCH - Duration::from_secs(1)).await;
        assert_eq!(ErrorKind::of(&too_early.unwrap_err()), ErrorKind::InvalidInput);

        set_ttl(s3, &cipher(), &WIDGETS, "d", Duration::MAX).await.unwrap();
        let never = expiry_of(s3, &cipher(), &WIDGETS, "d").await.unwrap();
        assert_eq!(never, UNIX_EPOCH.checked_add(Duration::from_millis(u64::MAX)));
    }
}

#[tokio::test]
async fn entries_expire_by_the_time_of_the_store() {
    for is_strict in [false, true] {
        for offset in [-HOUR, HOUR] {
            let (fake, s3) = Fake::start_at(offset, is_strict).await;
            put(&*s3, "a", 1).await;
            set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
            // Each time from a machine that knows nothing yet.
            let scanner = MaintenanceScanner::new(GcConfig::default()).with_expiry_config(hard());
            let machine = fake.connect();
            let reports = scanner.run(&*machine, &cipher(), &[&WIDGETS]).await.unwrap();
            assert_eq!(reports[0].expiry.expired, 0);
            assert_eq!(expired(&*fake.connect(), SystemTime::now()).await, 0);
            assert!(fake.has("widgets/a.json"));

            fake.set_offset(offset + 31 * MINUTE);
            let machine = fake.connect();
            let reports = scanner.run(&*machine, &cipher(), &[&WIDGETS]).await.unwrap();
            assert_eq!(reports[0].expiry.expired, 1);
            assert!(!fake.has("widgets/a.json"));
        }
    }
}

/// What a caller says the time is may be anything, as that of a replay. It is only ever taken back, so on a machine that
/// is behind an entry expires later.
#[tokio::test]
async fn the_time_that_a_caller_gives_is_only_taken_back() {
    let day = Duration::from_secs(24 * 3600);
    for (offset, late_by, expires) in [(0, 0, true), (HOUR, 0, false), (HOUR, 61, true), (-HOUR, 0, true)] {
        let (_, s3) = Fake::start_at(offset, true).await;
        put(&*s3, "a", 1).await;
        let deadline = SystemTime::now() + day;
        set_expiry(&*s3, &cipher(), &WIDGETS, "a", deadline).await.unwrap();
        assert_eq!(expired(&*s3, SystemTime::now()).await, 0);
        let given = moved(deadline, late_by * MINUTE + 1);
        assert_eq!(expired(&*s3, given).await, u64::from(expires), "{offset} {late_by}");
    }
}

/// Clocks that are kept in time are never the same.
#[tokio::test]
async fn a_few_minutes_are_left_alone() {
    for offset in [-4 * MINUTE, 4 * MINUTE] {
        let (_, s3) = Fake::start_at(offset, true).await;
        put(&*s3, "a", 1).await;
        set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
        assert_near(deadline_ms(&*s3, "a").await, to_ms(SystemTime::now() + HALF_AN_HOUR));
    }
}

#[tokio::test]
async fn history_and_tombstones_are_pruned_by_the_time_of_the_store() {
    let config = GcConfig::default()
        .with_tombstone_purge_age(HALF_AN_HOUR)
        .with_history_max_age(Some(HALF_AN_HOUR));
    for offset in [-HOUR, HOUR] {
        let (fake, s3) = Fake::start_at(offset, true).await;
        for value in 1..=3 {
            put(&*s3, "a", value).await;
        }
        put(&*s3, "gone", 1).await;
        let deleted = WIDGETS.delete(&*s3, &cipher(), "gone").await;
        assert_eq!(deleted.unwrap(), PurgeState::Purged);

        let report = gc::sweep(&*fake.connect(), &cipher(), &WIDGETS, &config).await.unwrap();
        assert_eq!((report.tombstones_forgotten, report.history_versions_pruned), (0, 0));

        fake.set_offset(offset + 31 * MINUTE);
        let report = gc::sweep(&*fake.connect(), &cipher(), &WIDGETS, &config).await.unwrap();
        assert_eq!(report.tombstones_forgotten, 1);
        assert!(report.history_versions_pruned >= 2, "{report:?}");
    }
}

#[tokio::test]
async fn leftovers_are_swept_by_the_time_of_the_store() {
    let (fake, _) = Fake::start_at(-HOUR, true).await;
    let now = fake.now_ms();
    let age = s3db::MIN_ORPHAN_PART_AGE;
    let age_ms = u64::try_from(age.as_millis()).unwrap();
    let (minute_ms, id) = (60 * 1000, "ab".repeat(16));
    let part = |at_ms: u64| format!("pages/.parts/home/{at_ms:013}-abcdef/0000");
    let lease = |at_ms: u64| format!(".conf/snapshots/{at_ms:013}-{}-{id}.json", 30 * minute_ms);
    let (new_part, old_part) = (part(now - age_ms + minute_ms), part(now - age_ms - minute_ms));
    let (new_lease, old_lease) = (lease(now - 29 * minute_ms), lease(now - 31 * minute_ms));
    for key in [&new_part, &old_part, &new_lease, &old_lease] {
        fake.store(key, b"damaged");
    }
    let swept = PAGES.sweep_all_orphan_parts(&*fake.connect(), &cipher(), age).await;
    assert_eq!(swept.unwrap().confirmed, 1);
    let config = GcConfig::default();
    let forgotten = snapshot::forget_unreadable_leases(&*fake.connect(), &cipher(), &config).await;
    assert_eq!(forgotten.unwrap(), 1);
    assert!(fake.has(&new_part) && fake.has(&new_lease));
    assert!(!fake.has(&old_part) && !fake.has(&old_lease));
}

#[tokio::test]
async fn a_compaction_and_reencrypt_go_by_the_time_of_the_store() {
    let (fake, s3) = Fake::start_at(-3 * HOUR, true).await;
    let (minute_ms, now) = (60 * 1000, fake.now_ms());
    let orphan = |at_ms: u64| format!("t/sst/{at_ms}-0123456789abcdef.sst");
    let (new, old) = (orphan(now - 58 * minute_ms), orphan(now - 62 * minute_ms));
    let day_ms = 24 * 60 * minute_ms;
    let record = |at_ms: u64| format!(".conf/reencrypted/{at_ms:020}.json");
    let (new_record, old_record) = (
        record(now - day_ms + 2 * minute_ms),
        record(now - day_ms - 2 * minute_ms),
    );
    let ring = get_or_create_keyring(&*s3, "p1", &HashMap::new()).await.unwrap();
    for key in [&new, &old, &new_record, &old_record] {
        fake.store(key, b"left");
    }

    let dir = tempfile::tempdir().unwrap();
    let config = TableConfig::new(fake.connect(), cipher(), "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    for key in [b"a", b"b"] {
        table.put(key.to_vec(), b"v".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
    }
    assert_eq!(table.compact().await.unwrap().sstables_after, 1);
    assert!(fake.has(&new) && !fake.has(&old));

    let _ = reencrypt(&*fake.connect(), &ring, u64::MAX).await.unwrap();
    assert!(fake.has(&new_record) && !fake.has(&old_record));
}

#[tokio::test]
async fn a_writer_lease_is_taken_over_by_the_time_of_the_store() {
    for offset in [-HOUR, HOUR] {
        let (fake, s3) = Fake::start_at(offset, true).await;
        let acquire = async |machine: Arc<dyn Backend>, holder: &str| {
            WriterLease::acquire(&*machine, &cipher(), "t", holder, HALF_AN_HOUR).await
        };
        let mut held = acquire(Arc::clone(&s3), "one").await.unwrap();
        held.renew(&*s3, &cipher()).await.unwrap();
        assert!(held.looks_valid());
        let refused = acquire(fake.connect(), "two").await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
        fake.set_offset(offset + 31 * MINUTE);
        acquire(fake.connect(), "two").await.unwrap();
    }
}

/// It may be of a transaction that is still running on a machine that is right.
#[tokio::test]
async fn a_transaction_is_given_up_by_the_time_of_the_store() {
    let (fake, s3) = Fake::start_at(-HOUR, true).await;
    // The driver doesn't sign a write again by itself: that is for `RetryBackend`.
    s3.get("widgets/a.json").await.unwrap();
    let mut record = BTreeMap::new();
    record.insert("txn_id", serde_json::json!("0123456789abcdef0123456789abcdef"));
    record.insert("status", serde_json::json!("Preparing"));
    record.insert("ops", serde_json::json!([]));
    record.insert("started_at_ms", serde_json::json!(fake.now_ms()));
    let key = ".conf/txn-update/0123456789abcdef0123456789abcdef.json";
    let stored = put_json(&*s3, key, &record, None, &cipher()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    let recover = async || {
        recover_stale_updates(&*fake.connect(), &cipher(), HALF_AN_HOUR)
            .await
            .unwrap()
    };
    assert_eq!(recover().await.recovered, 0);
    fake.set_offset(-HOUR + 31 * MINUTE);
    assert_eq!(recover().await.recovered, 1);
}

/// Every wrapper of this crate has to let the time through.
#[tokio::test]
async fn the_time_comes_through_the_whole_stack() {
    let (fake, s3) = Fake::start_at(HOUR, true).await;
    let dir = tempfile::tempdir().unwrap();
    let config = ResilienceConfig::default().with_local_dir(dir.path().to_path_buf());
    let stack = build_resilient_backend(s3, config, Arc::new(NoopMetrics)).backend;
    set_ttl(&*stack, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
    assert_near(deadline_ms(&*stack, "a").await, fake.now_ms() + 30 * 60 * 1000);
}

/// From outside this crate. Runs each call in a task of its own if it is told to, and only then forwards what isn't
/// required of it.
#[derive(Debug, Clone)]
struct Decorator {
    inner: Arc<dyn Backend>,
    in_a_task: bool,
}

impl Decorator {
    async fn run<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self,
        call: impl FnOnce(Arc<dyn Backend>) -> F,
    ) -> T {
        let call = call(Arc::clone(&self.inner));
        match self.in_a_task {
            true => tokio::spawn(call).await.unwrap(),
            false => call.await,
        }
    }
}

#[async_trait::async_trait]
impl Backend for Decorator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        let key = key.to_string();
        self.run(|inner| async move { inner.get(&key).await }).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, etag: Option<&str>) -> anyhow::Result<Cas> {
        let (key, etag) = (key.to_string(), etag.map(str::to_string));
        self.run(|inner| async move { inner.put_cas(&key, body, etag.as_deref()).await })
            .await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        let key = key.to_string();
        self.run(|inner| async move { inner.delete(&key).await }).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        let keys = keys.to_vec();
        self.run(|inner| async move { inner.delete_many(&keys).await }).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        let (key, etag) = (key.to_string(), etag.to_string());
        self.run(|inner| async move { inner.delete_cas(&key, &etag).await })
            .await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        let prefix = prefix.to_string();
        self.run(|inner| async move { inner.list_prefix(&prefix).await }).await
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> anyhow::Result<ListPage> {
        let (prefix, after) = (prefix.to_string(), after.map(str::to_string));
        self.run(|inner| async move { inner.list_page(&prefix, after.as_deref(), limit).await })
            .await
    }
    fn max_list_bytes(&self) -> u64 {
        match self.in_a_task {
            true => self.inner.max_list_bytes(),
            false => 1 << 30,
        }
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        let key = key.to_string();
        self.run(|inner| async move { inner.get_range(&key, offset, len).await })
            .await
    }
}

#[tokio::test]
async fn a_decorator_from_outside_does_not_lose_the_time() {
    for in_a_task in [true, false] {
        let (fake, inner) = Fake::start_at(-HOUR, true).await;
        put(&*inner, "a", 1).await;
        set_ttl(&*inner, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
        let inner = fake.connect();
        let decorator = Decorator { inner, in_a_task };
        assert_eq!(expired(&decorator, SystemTime::now()).await, 0);
        if in_a_task {
            set_ttl(&decorator, &cipher(), &WIDGETS, "b", HALF_AN_HOUR)
                .await
                .unwrap();
            assert_near(deadline_ms(&decorator, "b").await, fake.now_ms() + 30 * 60 * 1000);
        }
    }
}

/// Only where nothing has been asked of the store yet, and once: twice if it takes a signature of any time.
#[tokio::test]
async fn the_store_is_asked_for_its_time_once() {
    for (offset, is_strict, asked) in [(0, true, 1), (HOUR, true, 1), (HOUR, false, 2)] {
        let (fake, s3) = Fake::start_at(offset, is_strict).await;
        for _ in 0..2 {
            let snapshot = ReadSnapshot::open(&*s3, &cipher(), HALF_AN_HOUR).await.unwrap();
            snapshot.close(&*s3).await.unwrap();
        }
        // A strict one turns the first down, and the SDK sends it again.
        let turned_down = usize::from(is_strict && offset != 0);
        assert_eq!(
            fake.count("GET .conf/clock"),
            asked + turned_down,
            "{offset} {is_strict}"
        );

        let (fake, s3) = Fake::start_at(0, is_strict).await;
        put(&*s3, "a", 1).await;
        assert_eq!(fake.count("GET .conf/clock"), 0);
    }
}

/// It may be this machine that is wrong, so nothing goes for its age, and there is no other time to write.
#[tokio::test]
async fn nothing_is_old_to_a_store_that_does_not_say_its_time() {
    for date in [
        None,
        Some(""),
        Some("yesterday"),
        Some("Fri, 31 Dec 9999 23:59:59 GMT"),
        Some("Thu, 01 Jan 1970 00:00:00 GMT"),
    ] {
        let (fake, s3) = Fake::start_at(0, false).await;
        fake.clock.lock().unwrap().always = Some(date);
        put(&*s3, "a", 1).await;
        set_ttl(&*s3, &cipher(), &WIDGETS, "a", Duration::ZERO).await.unwrap();
        assert_near(deadline_ms(&*s3, "a").await, to_ms(SystemTime::now()));
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(expired(&*s3, SystemTime::now()).await, 0, "{date:?}");
        // An unreadable lease that doesn't say its age is noted by the first sweep, and not by each.
        fake.store(".conf/snapshots/old.json", b"damaged");
        for _ in 0..2 {
            let _ = gc::sweep(&*s3, &cipher(), &WIDGETS, &GcConfig::default())
                .await
                .unwrap();
        }
        let noted = |keys: Vec<String>| keys.iter().filter(|key| key.ends_with("-old.json")).count();
        assert!(noted(fake.keys()) <= 1, "{:?}", fake.keys());

        fake.clock.lock().unwrap().always = None;
        assert_eq!(expired(&*s3, SystemTime::now()).await, 1, "{date:?}");
    }
}

/// As of a proxy on the way, whose clock is another.
#[tokio::test]
async fn one_wrong_answer_changes_nothing() {
    let (fake, s3) = Fake::start_at(0, false).await;
    put(&*s3, "a", 1).await;
    for offset in [-HOUR, HOUR] {
        let wrong = http_date(moved(SystemTime::now(), offset));
        fake.clock.lock().unwrap().next.push_back(Some(wrong));
        s3.get("widgets/a.json").await.unwrap();
        set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
        assert_near(deadline_ms(&*s3, "a").await, to_ms(SystemTime::now() + HALF_AN_HOUR));
    }
}

#[tokio::test]
async fn an_answer_from_a_cache_does_not_say_the_time() {
    let (fake, s3) = Fake::start_at(0, false).await;
    put(&*s3, "a", 1).await;
    fake.set_offset(-HOUR);
    fake.clock.lock().unwrap().others = "Age: 3600\r\n";
    for _ in 0..3 {
        s3.get("widgets/a.json").await.unwrap();
    }
    set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
    assert_near(deadline_ms(&*s3, "a").await, to_ms(SystemTime::now() + HALF_AN_HOUR));
}

/// As several servers with a clock each. Nothing tells which is right.
#[tokio::test]
async fn of_two_times_it_deletes_by_the_earlier_and_writes_the_later() {
    for (first, then) in [(0, HOUR), (HOUR, 0)] {
        let (fake, s3) = Fake::start_at(first, false).await;
        put(&*s3, "a", 1).await;
        put(&*s3, "a", 2).await;
        fake.set_offset(then);
        for _ in 0..3 {
            s3.get("widgets/a.json").await.unwrap();
        }
        let machine = SystemTime::now();
        set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
        assert_near(deadline_ms(&*s3, "a").await, to_ms(moved(machine, HOUR) + HALF_AN_HOUR));

        set_expiry(&*s3, &cipher(), &WIDGETS, "a", machine + HALF_AN_HOUR)
            .await
            .unwrap();
        let scanner = MaintenanceScanner::new(GcConfig::default()).with_expiry_config(hard());
        let reports = scanner.run(&*s3, &cipher(), &[&WIDGETS]).await.unwrap();
        assert_eq!(reports[0].expiry.expired, 0, "{first} {then}");
    }
}

/// Counts what is logged about the clock.
#[derive(Clone, Default)]
struct OfTheClock(Arc<AtomicUsize>);

impl Subscriber for OfTheClock {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let is_of_it = event.metadata().target() == "s3db::clock";
        self.0.fetch_add(usize::from(is_of_it), Ordering::Relaxed);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test]
async fn it_is_logged_once() {
    for (offset, always) in [(HOUR, None), (-HOUR, None), (0, Some(None))] {
        let logged = OfTheClock::default();
        let _guard = log_capture::set_default(logged.clone());
        let (fake, s3) = Fake::start_at(offset, true).await;
        fake.clock.lock().unwrap().always = always;
        for value in 0..3 {
            put(&*s3, "a", value).await;
            let _ = gc::sweep(&*s3, &cipher(), &WIDGETS, &GcConfig::default())
                .await
                .unwrap();
        }
        assert_eq!(logged.0.load(Ordering::Relaxed), 1, "{offset}");
    }
}

//! The times that a clock that was wrong has left in a bucket: found by when the store says that it stored them, and
//! corrected only if that proves it.

use super::wrong_clock::*;
use super::*;
use s3db::clock_skew::{RepairOptions, RepairReport, TimeOf, WhyLeft, check, repair};
use s3db::ttl::{expiry_of, set_ttl};
use s3db::{ErrorKind, MaintenanceScanner, ReadSnapshot, gc};

pub(super) const HOUR_MS: u64 = 60 * 60 * 1000;
pub(super) const DAY: Duration = Duration::from_secs(24 * 60 * 60);
pub(super) const TTL_KEY: &str = "widgets/.expiry-at/ttl.json";

/// Two versions of `a`, `gone` deleted, `ttl` with one of `ttl`, and `dated` with a date.
pub(super) async fn fill(backend: &dyn Backend, cipher: &Cipher, ttl: Duration) {
    let (mut etag, puts) = (None, [("a", 1), ("a", 2), ("gone", 3), ("ttl", 4), ("dated", 5)]);
    for (name, value) in puts {
        if name != "a" {
            etag = None;
        }
        let put = WIDGETS.put(backend, cipher, name, &value, etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        etag = backend.get(&format!("widgets/{name}.json")).await.unwrap().1;
    }
    WIDGETS.delete(backend, cipher, "gone").await.unwrap();
    set_ttl(backend, cipher, &WIDGETS, "ttl", ttl).await.unwrap();
    let date = SystemTime::now() + DAY;
    set_expiry(backend, cipher, &WIDGETS, "dated", date).await.unwrap();
}

/// Copies what `written` has as if whoever wrote it had written it to `fake`. That one is this many seconds from this
/// machine, with a time server that says the same.
pub(super) async fn copied(written: &Fake, offset: i64) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start_at(offset, false).await;
    fake.says_stored_at.store(true, Ordering::Relaxed);
    for (key, (body, _)) in written.objects.lock().unwrap().iter() {
        fake.store(key, body);
    }
    (fake, s3)
}

/// A bucket that a machine has filled whose clock is this many seconds ahead.
pub(super) async fn written_ahead(seconds: i64, ttl: Duration) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    fill(&*writer, &cipher(), ttl).await;
    copied(&written, -seconds).await
}

pub(super) fn ages(age: Duration) -> GcConfig {
    GcConfig::default()
        .with_history_max_age(Some(age))
        .with_tombstone_purge_age(age)
}

pub(super) fn trusting(age: Duration) -> RepairOptions {
    RepairOptions::default().with_gc(ages(age)).with_store_always_right()
}

pub(super) fn kinds(report: &RepairReport) -> Vec<TimeOf> {
    let mut kinds: Vec<_> = report.skewed.iter().map(|skewed| skewed.of).collect();
    kinds.sort_by_key(|of| *of as u8);
    kinds
}

/// Each time that s3db gives, but that of the date: the archived version, the tombstone, the creation and the deadline.
pub(super) async fn times(s3: &dyn Backend) -> [u64; 4] {
    let version = WIDGETS.list_versions(s3, "a").await.unwrap().remove(0);
    let archived = WIDGETS.version_timestamp(s3, &cipher(), "a", &version).await.unwrap();
    let tombstones = WIDGETS.list_tombstones(s3, &cipher()).await.unwrap();
    let created = WIDGETS.created_at(s3, &cipher(), "a").await.unwrap();
    let deadline = deadline_ms(s3, "ttl").await;
    [
        archived.unwrap(),
        tombstones[0].1.deleted_at_ms,
        created.unwrap(),
        deadline,
    ]
}

pub(super) fn changes(fake: &Fake) -> usize {
    fake.count("PUT widgets/") + fake.count("DELETE widgets/")
}

#[tokio::test]
async fn what_a_clock_that_was_ahead_has_stored_is_put_right() {
    use TimeOf::*;
    let (fake, s3) = written_ahead(HOUR, DAY).await;
    let (s3, options) = (&*s3, trusting(90 * DAY));
    let right = fake.now_ms();
    for time in &times(s3).await[..3] {
        assert_near(*time, right + HOUR_MS);
    }

    let found = check(s3, &cipher(), &options).await.unwrap();
    // Two versions, as a delete archives as well.
    let expected = [
        ArchivedVersion,
        ArchivedVersion,
        Tombstone,
        Creation,
        Creation,
        Creation,
        Creation,
        Deadline,
    ];
    assert_eq!(kinds(&found), expected, "{found:?}");
    assert!(found.left.is_empty(), "{found:?}");
    assert_eq!(found.becoming_due, 0);
    assert_eq!(changes(&fake), 0, "it only looks");
    for skewed in &found.skewed {
        assert_near(skewed.stored_at_ms, right);
        assert_near(skewed.recorded_at_ms, right + HOUR_MS);
    }

    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(done, found);
    let [archived, deleted, created, deadline] = times(s3).await;
    for time in [archived, deleted, created, deadline - 24 * HOUR_MS] {
        assert_near(time, right);
    }
    // One given as a date could be right.
    let given: Vec<_> = done.unproven.iter().map(|left| (&*left.key, &left.why)).collect();
    assert_eq!(given, [("widgets/.expiry-at/dated.json", &WhyLeft::GivenDate)]);
    assert_near(deadline_ms(s3, "dated").await, right + 25 * HOUR_MS);

    let again = repair(s3, &cipher(), &options).await.unwrap();
    assert!(again.skewed.is_empty() && again.left.is_empty(), "{again:?}");

    let swept = gc::sweep(s3, &cipher(), &WIDGETS, &ages(90 * DAY)).await.unwrap();
    assert!(swept.is_complete());
    assert_eq!((swept.history_versions_pruned, swept.tombstones_forgotten), (0, 0));
    let expired = expire_due(s3, &cipher(), &WIDGETS, moved(SystemTime::now(), 22 * HOUR), &hard()).await;
    assert_eq!(expired.unwrap().expired, 0);
    // That machine is an hour ahead, and this deadline an hour earlier than the one it was.
    let now = moved(SystemTime::now(), 24 * HOUR + 30 * MINUTE);
    let expired = expire_due(s3, &cipher(), &WIDGETS, now, &hard()).await;
    assert_eq!(
        expired.unwrap().expired,
        1,
        "the new deadline has to have its own marker"
    );
    WIDGETS.restore::<u32>(s3, &cipher(), "gone").await.unwrap();
}

/// What was kept for too long is due once its time is right, and nobody is to find out by losing it.
#[tokio::test]
async fn nothing_becomes_due_without_being_asked_for() {
    let half_an_hour = Duration::from_secs(30 * 60);
    let (fake, s3) = written_ahead(HOUR, half_an_hour).await;
    let s3 = &*s3;
    // Forty minutes later.
    fake.set_offset(-20 * MINUTE);
    let options = trusting(half_an_hour);
    let is_due = |of: TimeOf| of != TimeOf::Creation;

    let found = check(s3, &cipher(), &options).await.unwrap();
    assert!(
        found.skewed.iter().all(|skewed| skewed.of == TimeOf::Creation),
        "{found:?}"
    );
    assert_eq!(found.left.total(), 4, "{found:?}");
    assert!(
        found
            .left
            .iter()
            .all(|left| is_due(left.of) && left.why == WhyLeft::BecomesDue)
    );

    // Without the ages of the application, any may be.
    let blind = RepairOptions::default().with_store_always_right();
    assert_eq!(check(s3, &cipher(), &blind).await.unwrap().left, found.left);

    let before = times(s3).await;
    let _ = repair(s3, &cipher(), &options).await.unwrap();
    let after = times(s3).await;
    assert_eq!((before[0], before[1], before[3]), (after[0], after[1], after[3]));
    let sweep = async || {
        let config = ages(half_an_hour);
        let scanner = MaintenanceScanner::new(config).with_expiry_config(hard());
        let reports = scanner.run(s3, &cipher(), &[&WIDGETS]).await.unwrap();
        let (gc, expiry) = (&reports[0].gc, &reports[0].expiry);
        (gc.history_versions_pruned, gc.tombstones_forgotten, expiry.expired)
    };
    assert_eq!(sweep().await, (0, 0, 0));

    let allowed = repair(s3, &cipher(), &options.allow_due()).await.unwrap();
    assert_eq!(allowed.becoming_due, 4, "{allowed:?}");
    assert!(
        allowed
            .skewed
            .iter()
            .all(|skewed| skewed.becomes_due == is_due(skewed.of))
    );
    assert_eq!(sweep().await, (2, 1, 1));
}

#[tokio::test]
async fn what_proves_nothing_is_left() {
    // A clock that was behind, or something written again later.
    let (fake, s3) = written_ahead(-HOUR, DAY).await;
    let done = repair(&*s3, &cipher(), &trusting(DAY).allow_due()).await.unwrap();
    assert!(done.skewed.is_empty() && done.left.is_empty(), "{done:?}");
    assert_eq!(
        done.unproven.iter().filter(|left| left.why == WhyLeft::Earlier).count(),
        8,
        "{done:?}"
    );
    assert_eq!(changes(&fake), 0);

    // Less than five minutes is what clocks differ by.
    let (_, s3) = written_ahead(4 * MINUTE, DAY).await;
    let found = check(&*s3, &cipher(), &trusting(DAY)).await.unwrap();
    assert!(found.skewed.is_empty() && found.left.is_empty(), "{found:?}");
    assert_eq!((found.records, found.unproven.total()), (9, 1));

    // A store that doesn't say when.
    let (fake, s3) = written_ahead(HOUR, DAY).await;
    fake.says_stored_at.store(false, Ordering::Relaxed);
    let done = repair(&*s3, &cipher(), &trusting(DAY)).await.unwrap();
    assert!(done.skewed.is_empty() && done.left.is_empty(), "{done:?}");
    assert_eq!(
        done.unproven.iter().filter(|left| left.why == WhyLeft::NotSaid).count(),
        8,
        "{done:?}"
    );
    assert_eq!(changes(&fake), 0);
}

/// If the store was behind when it stored something, a time that was right is later than that.
#[tokio::test]
async fn a_store_that_may_have_been_wrong_corrects_nothing() {
    let all_doubted = |found: &RepairReport| {
        let doubted = found.unproven.iter().filter(|left| left.why == WhyLeft::StoreClock);
        assert_eq!(doubted.count(), 8, "{found:?}");
        assert!(found.skewed.is_empty() && found.left.is_empty(), "{found:?}");
    };
    // It is right now, and nobody has said that it always was.
    let (fake, s3) = written_ahead(HOUR, DAY).await;
    let unsaid = RepairOptions::default().with_gc(ages(DAY)).allow_due();
    all_doubted(&repair(&*s3, &cipher(), &unsaid).await.unwrap());

    // It is the one that is wrong, or nothing tells.
    for server in [Some(0), None] {
        let mut servers = Vec::new();
        if let Some(offset) = server {
            servers.push(clock_verdict::time_server(move || moved(SystemTime::now(), offset)).await);
        }
        *fake.time_servers.lock().unwrap() = servers;
        let s3 = fake.connect();
        let options = trusting(DAY).allow_due();
        let error = repair(&*s3, &cipher(), &options).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        all_doubted(&check(&*s3, &cipher(), &options).await.unwrap());
    }
    assert_eq!(changes(&fake), 0);

    // It was ahead for a while, as it says that it stored something tomorrow.
    let (fake, s3) = written_ahead(HOUR, DAY).await;
    for at in fake.stored_at.lock().unwrap().values_mut() {
        *at = moved(*at, 24 * HOUR);
    }
    all_doubted(&repair(&*s3, &cipher(), &trusting(DAY)).await.unwrap());
}

#[tokio::test]
async fn a_local_bucket_has_nothing_to_go_by() {
    let dir = tempfile::tempdir().unwrap();
    let config: BackendConfig = toml::from_str(&format!(
        "driver = 'local'\nengine = 'files'\nbucket = {:?}",
        dir.path()
    ))
    .unwrap();
    let local = build_backend(&config).unwrap();
    fill(&*local, &cipher(), DAY).await;
    let found = check(&*local, &cipher(), &trusting(DAY)).await.unwrap();
    assert!(found.skewed.is_empty() && found.left.is_empty(), "{found:?}");
    assert_eq!(found.unproven.total(), 9);
    let error = repair(&*local, &cipher(), &trusting(DAY)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
}

#[tokio::test]
async fn what_somebody_else_is_at_is_left() {
    let (fake, s3) = written_ahead(HOUR, DAY).await;
    let (s3, options) = (&*s3, trusting(90 * DAY));
    let why = |report: &RepairReport, key: &str| {
        let left = report.left.iter().find(|left| left.key == key);
        left.unwrap_or_else(|| panic!("{key}: {report:?}")).why.clone()
    };

    // Another deadline lands first, and stays.
    let theirs = fake.objects.lock().unwrap()["widgets/.expiry-at/dated.json"].0.clone();
    fake.next(&format!("PUT {TTL_KEY}"), Mishap::Write(theirs.clone()));
    // A record that is damaged, and one of a backup.
    fake.store("widgets/.created/damaged.json", b"nothing");
    fake.store(".conf/backups/b/.created/a.json", b"nothing");
    let snapshot = ReadSnapshot::open(s3, &cipher(), 3 * HALF_AN_HOUR).await.unwrap();

    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(why(&done, TTL_KEY), WhyLeft::Changing);
    assert_eq!(fake.objects.lock().unwrap()[TTL_KEY].0, theirs);
    assert!(matches!(
        why(&done, "widgets/.created/damaged.json"),
        WhyLeft::Unreadable(_)
    ));
    let open = done.left.iter().filter(|left| left.why == WhyLeft::SnapshotOpen);
    assert_eq!(open.count(), 2, "{done:?}");
    assert_eq!(done.left.total(), 4, "{done:?}");

    snapshot.close(s3).await.unwrap();
    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(kinds(&done), [TimeOf::ArchivedVersion; 2], "{done:?}");
}

/// Where the name leaves no room for `.json`, only the record says it, and it has to go on doing so.
#[tokio::test]
async fn a_record_that_says_its_name_and_its_key_keeps_them() {
    const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let dir = tempfile::tempdir().unwrap();
    let config: BackendConfig = toml::from_str(&format!(
        "driver = 'local'\nengine = 'files'\nbucket = {:?}",
        dir.path()
    ))
    .unwrap();
    let local = build_backend(&config).unwrap();
    let name = "n".repeat(250);
    let put = REPOS.put(&*local, &cipher(), &name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    set_ttl(&*local, &cipher(), &REPOS, &name, DAY).await.unwrap();
    let (fake, s3) = Fake::start_at(-HOUR, false).await;
    fake.says_stored_at.store(true, Ordering::Relaxed);
    for (key, _) in local.list_prefix("").await.unwrap() {
        fake.store(&key, &local.get(&key).await.unwrap().0);
    }
    assert!(
        fake.keys()
            .iter()
            .any(|key| key.starts_with("repos/.created/.by-hash/"))
    );

    let done = repair(&*s3, &cipher(), &trusting(DAY)).await.unwrap();
    assert_eq!(kinds(&done), [TimeOf::Creation, TimeOf::Deadline], "{done:?}");
    let created = REPOS.created_at(&*s3, &cipher(), &name).await.unwrap().unwrap();
    assert_near(created, fake.now_ms());
    let deadline = expiry_of(&*s3, &cipher(), &REPOS, &name).await.unwrap().unwrap();
    // By the clock of this machine, which is ahead of the store.
    assert_near(to_ms(deadline), to_ms(SystemTime::now()) + 24 * HOUR_MS);
    // So does the key of the entry, by which this is refused.
    let key = REPOS.key(&name).unwrap();
    let etag = s3.get(&key).await.unwrap().1.unwrap();
    let raw = vec![UpdateOp::update(key, &2u32, &etag).unwrap()];
    let refused = run_update(&*s3, &cipher(), raw).await.unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput, "{refused:#}");
}

#[tokio::test]
async fn the_shell_corrects_only_when_told_to() {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    let cipher = s3db::bootstrap::get_or_create_cipher(&*writer, "compat fixture passphrase")
        .await
        .unwrap();
    fill(&*writer, &cipher, DAY).await;
    let (fake, _) = copied(&written, -HOUR).await;
    let run = async |flags: &[&str]| {
        let flags = [&["stored"], flags].concat();
        clock_verdict::clock_command(&fake, "America/Los_Angeles", &flags).await
    };
    let ages = ["--history-max-age-secs", "0", "--tombstone-purge-age-secs", "864000"];
    let with = |more: &[&'static str]| [&ages, more].concat();

    let (exit, said) = run(&with(&[])).await;
    assert_eq!(exit, Some(0), "{said}");
    assert!(
        said.contains("NOT PROVEN 4 creation time: the clock of the store"),
        "{said}"
    );

    let (exit, said) = run(&with(&["--store-always-right"])).await;
    assert_eq!(exit, Some(1), "{said}");
    assert!(said.contains("WRONG tombstone widgets/.deleted/"), "{said}");
    assert!(
        said.contains("9 records with a time: 8 wrong, 0 of them due for a sweep; 0 left; 1 not proven"),
        "{said}"
    );
    let at = said.split("is later than when it was stored, ").nth(1).unwrap();
    assert_eq!(&at[19..20], "Z", "{said}");

    let (exit, said) = run(&["--store-always-right", "--apply"]).await;
    assert_eq!(exit, Some(1), "{said}");
    assert!(said.contains("LEFT archived version"), "{said}");
    assert!(said.contains("a sweep would delete what it is of at once"), "{said}");
    let (exit, said) = run(&with(&["--store-always-right", "--apply"])).await;
    assert_eq!(exit, Some(0), "{said}");
    assert!(said.contains("CORRECTED tombstone"), "{said}");

    for wrong in [
        &["--history-max-age-secs", "1"][..],
        &["--yes"],
        &["--history-max-age-secs"],
    ] {
        assert_eq!(run(wrong).await.0, Some(1), "{wrong:?}");
    }
}

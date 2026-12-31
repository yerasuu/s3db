//! A clock that somebody says was wrong, where nothing that is stored proves it: what it wrote is corrected, once, and what
//! may not be of it stays.

use super::stored_times::*;
use super::wrong_clock::*;
use super::*;
use s3db::clock_skew::{ClockOffset, RepairOptions, RepairReport, TimeOf, WhyLeft, WrongClock, check, repair};
use s3db::migrate::{Rewrite, migrate_entries, migrate_history};
use s3db::ttl::set_ttl;
use s3db::{ErrorKind, MaintenanceScanner, ReadSnapshot};
use std::time::UNIX_EPOCH;

/// Between what was written and its repair.
const LATER: i64 = 10 * MINUTE;
const DATED_KEY: &str = "widgets/.expiry-at/dated.json";

const fn secs(seconds: i64) -> Duration {
    Duration::from_secs(seconds.unsigned_abs())
}

/// Off by this many seconds, for what was stored in the last hour and until this many seconds ago.
fn stated(fake: &Fake, offset: i64, until: i64) -> WrongClock {
    let now = UNIX_EPOCH + Duration::from_millis(fake.now_ms());
    let offset = match offset < 0 {
        true => ClockOffset::Behind(secs(offset)),
        false => ClockOffset::Ahead(secs(offset)),
    };
    WrongClock::new(offset, moved(now, -HOUR), moved(now, -until)).unwrap()
}

fn with(clock: WrongClock) -> RepairOptions {
    trusting(90 * DAY).with_wrong_clock(clock)
}

/// A bucket that a machine filled this many seconds behind (or ahead), [`LATER`] ago, and when that was.
async fn written_off(offset: i64) -> (Arc<Fake>, Arc<dyn Backend>, u64) {
    let (fake, _) = written_ahead(offset, DAY).await;
    let written_at = fake.now_ms();
    fake.set_offset(LATER - offset);
    let s3 = fake.connect();
    (fake, s3, written_at)
}

fn count(report: &RepairReport, why: &WhyLeft) -> usize {
    let all = report.left.iter().chain(&report.unproven);
    all.filter(|left| left.why == *why).count()
}

/// Puts when these were stored this many seconds later.
fn store_later(fake: &Fake, seconds: i64, is_it: impl Fn(&str) -> bool) {
    for (key, at) in fake.stored_at.lock().unwrap().iter_mut() {
        if is_it(key) {
            *at = moved(*at, seconds);
        }
    }
}

async fn assert_right(s3: &dyn Backend, written_at: u64) {
    let [archived, deleted, created, deadline] = times(s3).await;
    for time in [archived, deleted, created, deadline - 24 * HOUR_MS] {
        assert_near(time, written_at);
    }
}

#[tokio::test]
async fn what_a_clock_that_was_behind_has_stored_is_put_right_once() {
    use TimeOf::*;
    let (fake, s3, written_at) = written_off(-HOUR).await;
    let s3 = &*s3;
    let options = with(stated(&fake, -HOUR, 5 * MINUTE));
    assert_eq!(
        count(&check(s3, &cipher(), &trusting(DAY)).await.unwrap(), &WhyLeft::Earlier),
        8
    );

    let found = check(s3, &cipher(), &options).await.unwrap();
    let mut expected = vec![ArchivedVersion, ArchivedVersion, Tombstone];
    expected.extend([Creation; 4]);
    expected.push(Deadline);
    assert_eq!(kinds(&found), expected, "{found:?}");
    assert!(found.left.is_empty(), "{found:?}");
    for skewed in &found.skewed {
        assert!(!skewed.is_proven && !skewed.becomes_due, "{skewed:?}");
        assert_near(skewed.recorded_at_ms, written_at - HOUR_MS);
        assert_near(skewed.corrected_at_ms, written_at);
        assert_near(skewed.stored_at_ms, written_at);
    }
    assert_eq!(changes(&fake), 0, "it only looks");

    assert_eq!(repair(s3, &cipher(), &options).await.unwrap(), found);
    assert_right(s3, written_at).await;
    let dated = deadline_ms(s3, "dated").await;
    assert_near(dated, written_at + 23 * HOUR_MS);

    // Again, and with a statement that what is corrected now fits: stored in the period, and as much earlier.
    let written = changes(&fake);
    fake.set_offset(HOUR + 2 * LATER);
    let s3 = &*fake.connect();
    for clock in [stated(&fake, -HOUR, 15 * MINUTE), stated(&fake, -LATER, 5 * MINUTE)] {
        let again = repair(s3, &cipher(), &with(clock)).await.unwrap();
        assert!(again.skewed.is_empty() && again.left.is_empty(), "{again:?}");
        assert_eq!(count(&again, &WhyLeft::Corrected), 8, "{again:?}");
    }
    assert_eq!(changes(&fake), written);
    assert_right(s3, written_at).await;

    // The new deadline has its own marker, and is when it should be.
    let now = |hours: i64| moved(SystemTime::now(), hours * HOUR + 5 * MINUTE);
    assert_eq!(expired(s3, now(24)).await, 1, "that of the date, which stays");
    assert_eq!(expired(s3, now(25)).await, 1);
    WIDGETS.restore::<u32>(s3, &cipher(), "gone").await.unwrap();
}

/// A new time isn't the corrected one, so another clock that was wrong can be stated for it.
#[tokio::test]
async fn a_time_written_since_is_not_taken_for_a_corrected_one() {
    let (fake, s3, _) = written_off(-HOUR).await;
    let _ = repair(&*s3, &cipher(), &with(stated(&fake, -HOUR, 5 * MINUTE)))
        .await
        .unwrap();
    // By a machine that doesn't know better, two hours behind by now, on the records as they are.
    let (theirs, writer) = Fake::start(Endpoint::Aws).await;
    *theirs.objects.lock().unwrap() = fake.objects.lock().unwrap().clone();
    // Later than the last time of `gone`, or it wouldn't count.
    theirs.set_offset(2 * HOUR);
    let writer = {
        drop(writer);
        *theirs.time_servers.lock().unwrap() =
            vec![clock_verdict::time_server(|| moved(SystemTime::now(), 2 * HOUR)).await];
        theirs.connect()
    };
    put(&*writer, "gone", 6).await;
    set_ttl(&*writer, &cipher(), &WIDGETS, "ttl", DAY).await.unwrap();
    let (fake, _) = copied(&theirs, 4 * HOUR).await;
    let written_at = fake.now_ms();
    fake.set_offset(4 * HOUR + LATER);
    let s3 = &*fake.connect();
    let done = repair(s3, &cipher(), &with(stated(&fake, -2 * HOUR, 5 * MINUTE)))
        .await
        .unwrap();
    let mut keys: Vec<_> = done.skewed.iter().map(|skewed| &*skewed.key).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["widgets/.created/gone.json", TTL_KEY], "{done:?}");
    assert_near(deadline_ms(s3, "ttl").await, written_at + 24 * HOUR_MS);
}

#[tokio::test]
async fn one_cut_short_goes_on_without_moving_anything_twice() {
    let (fake, s3, written_at) = written_off(-HOUR).await;
    let options = with(stated(&fake, -HOUR, 5 * MINUTE));
    fake.next(&format!("PUT {TTL_KEY}"), Mishap::Answer(403, "AccessDenied"));
    repair(&*s3, &cipher(), &options).await.unwrap_err();
    fake.next(&format!("PUT {TTL_KEY}"), Mishap::LoseReply);
    let _ = repair(&*s3, &cipher(), &options).await;
    let done = repair(&*s3, &cipher(), &options).await.unwrap();
    assert!(done.left.is_empty(), "{done:?}");
    assert_eq!(
        count(&done, &WhyLeft::Corrected) as u64 + done.skewed.total(),
        8,
        "{done:?}"
    );
    assert_right(&*s3, written_at).await;
}

#[tokio::test]
async fn what_may_not_be_of_that_clock_is_left() {
    let (fake, s3, _) = written_off(-HOUR).await;
    let s3 = &*s3;
    let all = async |clock: WrongClock, why: WhyLeft| {
        let done = repair(s3, &cipher(), &with(clock)).await.unwrap();
        assert!(done.skewed.is_empty(), "{done:?}");
        assert_eq!(count(&done, &why), 8, "{done:?}");
        done
    };
    // Off by something else, or the other way.
    let done = all(stated(&fake, -2 * HOUR, 5 * MINUTE), WhyLeft::OtherOffset).await;
    assert_eq!(done.left.total(), 8);
    // Not in the period.
    let _ = all(stated(&fake, -HOUR, 30 * MINUTE), WhyLeft::Earlier).await;

    // Stored again after the period, by which nothing says when it was the first time.
    store_later(&fake, 7 * MINUTE, |key| key == TTL_KEY);
    // Of a machine whose clock was right.
    store_later(&fake, -HOUR, |key| key == "widgets/.created/a.json");
    let now = UNIX_EPOCH + Duration::from_millis(fake.now_ms());
    let period = (moved(now, -3 * HOUR), moved(now, -5 * MINUTE));
    let clock = WrongClock::new(ClockOffset::Behind(secs(HOUR)), period.0, period.1).unwrap();
    let done = repair(s3, &cipher(), &with(clock)).await.unwrap();
    assert_eq!(done.skewed.total(), 6, "{done:?}");
    let left: Vec<_> = done.left.iter().map(|left| (&*left.key, &left.why)).collect();
    assert_eq!(left, [(TTL_KEY, &WhyLeft::StoredSince)]);
}

#[tokio::test]
async fn a_deadline_that_says_nothing_moves_only_if_told_to() {
    let (fake, s3, written_at) = written_off(-HOUR).await;
    let clock = stated(&fake, -HOUR, 5 * MINUTE);
    let done = repair(&*s3, &cipher(), &with(clock.with_unsaid_deadlines()))
        .await
        .unwrap();
    let dated = done.skewed.iter().find(|skewed| skewed.key == DATED_KEY).unwrap();
    assert_near(dated.recorded_at_ms, written_at + 23 * HOUR_MS);
    assert_near(dated.corrected_at_ms, written_at + 24 * HOUR_MS);
    let moved_to = deadline_ms(&*s3, "dated").await;
    assert_eq!(moved_to, dated.corrected_at_ms);

    // It is all that says so, as any statement whose period has it would move it.
    fake.set_offset(HOUR + 2 * LATER);
    let clock = stated(&fake, -HOUR, 5 * MINUTE).with_unsaid_deadlines();
    let again = repair(&*fake.connect(), &cipher(), &with(clock)).await.unwrap();
    assert!(again.skewed.is_empty(), "{again:?}");
    assert_eq!(count(&again, &WhyLeft::Corrected), 9, "{again:?}");
    assert_eq!(deadline_ms(&*s3, "dated").await, moved_to);
}

#[tokio::test]
async fn an_earlier_deadline_that_has_passed_takes_a_second_yes() {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    put(&*writer, "soon", 1).await;
    let date = moved(SystemTime::now(), 30 * MINUTE);
    set_expiry(&*writer, &cipher(), &WIDGETS, "soon", date).await.unwrap();
    let (fake, _) = copied(&written, -HOUR).await;
    // Forty minutes later: half an hour was what it was given.
    fake.set_offset(-20 * MINUTE);
    let s3 = &*fake.connect();
    let options = with(stated(&fake, HOUR, 5 * MINUTE).with_unsaid_deadlines());
    let sweep = async || {
        let scanner = MaintenanceScanner::new(ages(90 * DAY)).with_expiry_config(hard());
        scanner.run(s3, &cipher(), &[&WIDGETS]).await.unwrap()[0].expiry.expired
    };

    let before = deadline_ms(s3, "soon").await;
    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(count(&done, &WhyLeft::BecomesDue), 1, "{done:?}");
    assert_eq!(deadline_ms(s3, "soon").await, before);
    assert_eq!(sweep().await, 0);

    let done = repair(s3, &cipher(), &options.allow_due()).await.unwrap();
    assert_eq!(done.becoming_due, 1, "{done:?}");
    assert_eq!(deadline_ms(s3, "soon").await, before - HOUR_MS);
    assert_eq!(sweep().await, 1);
}

/// It was opened by that same clock, and by the later times it would show another moment.
#[tokio::test]
async fn an_open_snapshot_keeps_the_times_it_goes_by() {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    fill(&*writer, &cipher(), DAY).await;
    let snapshot = ReadSnapshot::open(&*writer, &cipher(), 3 * HALF_AN_HOUR).await.unwrap();
    let (fake, _) = copied(&written, HOUR).await;
    fake.set_offset(HOUR + LATER);
    let s3 = &*fake.connect();
    let options = with(stated(&fake, -HOUR, 5 * MINUTE));
    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(count(&done, &WhyLeft::SnapshotOpen), 6, "{done:?}");
    assert_eq!(snapshot.get(s3, &cipher(), &WIDGETS, "a").await.unwrap(), Some(2u32));
    snapshot.close(s3).await.unwrap();
    assert_eq!(repair(s3, &cipher(), &options).await.unwrap().skewed.total(), 6);
}

/// Dated after the migration, an archive of before it would be taken for one in the new shape.
#[tokio::test]
async fn an_archive_from_before_a_migration_stays_so() {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    fill(&*writer, &cipher(), DAY).await;
    let keep = |_: u32| Ok(Rewrite::<u32>::Keep);
    let _ = migrate_entries(&*writer, &cipher(), &WIDGETS, 1, "one", keep)
        .await
        .unwrap();
    let (fake, _) = copied(&written, HOUR).await;
    fake.set_offset(HOUR + LATER);
    let s3 = &*fake.connect();
    let options = with(stated(&fake, -HOUR, 5 * MINUTE));
    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(count(&done, &WhyLeft::HistoryNotMigrated), 2, "{done:?}");
    migrate_history(s3, &cipher(), &WIDGETS, 2, "two", keep)
        .await
        .unwrap_err();
    let _ = migrate_history(s3, &cipher(), &WIDGETS, 1, "one", keep).await.unwrap();
    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(kinds(&done), [TimeOf::ArchivedVersion; 2], "{done:?}");
}

/// Records of rewrites are kept for a day, and are looked for by when a delete last saw its version.
#[tokio::test]
async fn a_delete_goes_on_finding_the_rewrites_of_its_clock() {
    for (behind, is_moved) in [(HOUR, true), (48 * HOUR, false)] {
        let (fake, s3, written_at) = written_off(-behind).await;
        let done = repair(&*s3, &cipher(), &with(stated(&fake, -behind, 5 * MINUTE)))
            .await
            .unwrap();
        assert_eq!(done.skewed.total(), 8, "{done:?}");
        let key = fake
            .keys()
            .into_iter()
            .find(|key| key.starts_with("widgets/.deleted/"))
            .unwrap();
        let (record, _) = get_json::<BTreeMap<String, serde_json::Value>>(&*s3, &key, &cipher())
            .await
            .unwrap();
        let ms = |field: &str| record[field].as_u64().unwrap();
        assert_near(ms("deleted_at_ms"), written_at);
        let behind_ms = secs(behind).as_millis() as u64;
        assert_near(ms("read_at_ms"), written_at - if is_moved { 0 } else { behind_ms });
    }
}

#[tokio::test]
async fn a_statement_that_makes_no_sense_is_refused() {
    let now = SystemTime::now();
    let year = secs(366 * 24 * HOUR);
    for (off, from, to) in [
        (Duration::ZERO, -HOUR, 0),
        (secs(5 * MINUTE), -HOUR, 0),
        (year + secs(1), -HOUR, 0),
        (Duration::MAX, -HOUR, 0),
        (secs(HOUR), 0, 0),
        (secs(HOUR), 0, -HOUR),
    ] {
        for offset in [ClockOffset::Ahead(off), ClockOffset::Behind(off)] {
            let error = WrongClock::new(offset, moved(now, from), moved(now, to)).unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
        }
    }
    // What is written from now on is in the period too.
    let (fake, s3, _) = written_off(-HOUR).await;
    let options = with(stated(&fake, -HOUR, -10 * MINUTE));
    for refused in [
        check(&*s3, &cipher(), &options).await,
        repair(&*s3, &cipher(), &options).await,
    ] {
        let error = refused.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    }
    assert_eq!(changes(&fake), 0);
}

/// As the shell takes it, in the zone that is this many minutes from UTC.
fn written_in(at_ms: u64, minutes: i64) -> String {
    let local = i64::try_from(at_ms / 1000).unwrap() + minutes * 60;
    let time = aws_sdk_s3::primitives::DateTime::from_secs(local);
    let text = time.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime).unwrap();
    let (sign, away) = (if minutes < 0 { '-' } else { '+' }, minutes.abs());
    match minutes {
        0 => text,
        _ => format!("{}{sign}{:02}:{:02}", &text[..19], away / 60, away % 60),
    }
}

#[tokio::test]
async fn the_shell_takes_a_period_with_its_zone_and_no_other() {
    let (written, writer) = Fake::start(Endpoint::Aws).await;
    let cipher = s3db::bootstrap::get_or_create_cipher(&*writer, "compat fixture passphrase")
        .await
        .unwrap();
    fill(&*writer, &cipher, DAY).await;
    let (fake, _) = copied(&written, HOUR).await;
    fake.set_offset(HOUR + LATER);
    let run = async |zone: &str, flags: &[&str]| {
        let given = ["stored", "--store-always-right", "--clock-behind-secs", "3600"];
        clock_verdict::clock_command(&fake, zone, &[&given, flags].concat()).await
    };
    let (from_ms, to_ms) = (fake.now_ms() - HOUR_MS, fake.now_ms() - 5 * 60 * 1000);
    let to = written_in(to_ms, 0);

    // The same moment in each, whatever the zone of the machine is.
    for minutes in [0, 330, -480] {
        let from = written_in(from_ms, minutes);
        let (exit, said) = run("America/Los_Angeles", &["--from", &from, "--to", &to]).await;
        assert_eq!(exit, Some(1), "{said}");
        let period = format!(
            "3600 s behind, for what was stored from {} to {to}",
            written_in(from_ms, 0)
        );
        assert!(said.contains(&period), "{said}");
        assert!(
            said.contains("8 wrong, 0 of them due for a sweep; 0 left; 1 not proven"),
            "{said}"
        );
        assert!(said.contains("by that clock was"), "{said}");
    }

    let from = written_in(from_ms, 0);
    for wrong in [
        &from[..19],
        "2026-12-30",
        "2026-12-30T10:00:00-00:00",
        "2026-12-30T10:00:00 UTC",
        "2026-12-30T10:00:00+0100",
        "2026-12-30T10:00:00+24:00",
        "2026-12-30T10:00:00.5Z",
        "2026-12-30 10:00:00Z",
        "2026-02-29T10:00:00Z",
        "2026-13-01T10:00:00Z",
        "2026-12-00T10:00:00Z",
        "2026-12-30T24:00:00Z",
        "2026-12-30T10:60:00Z",
        "2026-12-30T10:00:60Z",
        "+026-12-30T10:00:00Z",
        "1970-01-01T00:00:00+01:00",
        "2026-12-30T10:00:0\u{e9}Z",
        "",
    ] {
        let (exit, said) = run("UTC", &["--from", wrong, "--to", &to, "--apply"]).await;
        assert_eq!(exit, Some(1), "{said}");
        assert!(said.contains("isn't a time with its zone"), "{wrong}: {said}");
    }
    let period = ["--from", &*from, "--to", &*to];
    for wrong in [
        &period[..2],
        &[],
        &["--unsaid-deadlines"],
        &[&period[..], &["--clock-ahead-secs", "3600"]].concat(),
        &["--from", &to, "--to", &from],
    ] {
        let (exit, said) = run("UTC", &[wrong, &["--apply"]].concat()).await;
        assert_eq!(exit, Some(1), "{wrong:?}: {said}");
        assert!(!said.contains("records with a time"), "{said}");
    }
    assert_eq!(changes(&fake), 0);

    let apply = [&period[..], &["--unsaid-deadlines", "--apply"]].concat();
    let (exit, said) = run("Asia/Kolkata", &apply).await;
    assert_eq!(exit, Some(0), "{said}");
    assert!(said.contains("9 corrected"), "{said}");
    let written = changes(&fake);
    let (exit, said) = run("Asia/Kolkata", &apply).await;
    assert_eq!(exit, Some(0), "{said}");
    assert!(
        said.contains(" 0 corrected") && said.contains("it was corrected before"),
        "{said}"
    );
    assert_eq!(changes(&fake), written);
}

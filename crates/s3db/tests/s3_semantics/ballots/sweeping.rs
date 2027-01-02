//! [`sweep`]: what dead processes leave goes, and nothing of anybody else.

use super::deaths::{KEY, cut, each, every_request, is_sound, nth, prepared};
use super::*;
use s3db::arbitration::{BallotSweep, sweep};
use s3db::{NoopMetrics, ResilienceConfig, build_resilient_backend};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const VALUE: &[u8] = b"value";

fn upload_named(random: u128) -> String {
    format!("{UPLOADS}{random:032x}")
}

fn claim(fake: &Fake, key: &str, counter: u64, firm: Option<u64>) {
    let firm = firm.map_or("-".to_string(), |firm| ballot(firm, 1));
    fake.store(&name(key, &ballot(counter, 1), &format!(".p{firm}")), b"");
}

fn value(fake: &Fake, key: &str, counter: u64, body: &[u8]) {
    fake.store(&name(key, &ballot(counter, 1), &value_of(counter.into(), body)), body);
}

fn deletion(fake: &Fake, key: &str, counter: u64) {
    fake.store(&name(key, &ballot(counter, 1), &deletion_of(counter.into())), b"");
}

/// A bucket of ballots with nothing in it, whose listings say when each object was stored.
async fn empty() -> Served {
    let fake = start().await;
    fake.says_stored_at.store(true, Ordering::Relaxed);
    fake.store(MARK, MARKED);
    fake
}

/// Everything that can be left of a key, and what its value is. None of it is enough for a page of 10.
fn leave_everything(fake: &Fake) -> Vec<(&'static str, Option<&'static [u8]>)> {
    // As it should be.
    claim(fake, "a-whole", 1, None);
    value(fake, "a-whole", 1, VALUE);
    // Replaced, and nobody removed the old one.
    for counter in 1..=3 {
        claim(fake, "b-replaced", counter, None);
        value(fake, "b-replaced", counter, if counter == 3 { VALUE } else { b"old" });
    }
    // The same, and somebody died with a claim.
    claim(fake, "c-claimed", 1, None);
    value(fake, "c-claimed", 1, b"old");
    claim(fake, "c-claimed", 2, Some(1));
    value(fake, "c-claimed", 2, VALUE);
    claim(fake, "c-claimed", 3, Some(2));
    // A value above which somebody had already taken a turn.
    claim(fake, "d-halfway", 1, None);
    value(fake, "d-halfway", 1, VALUE);
    claim(fake, "d-halfway", 2, None);
    // A deletion that nobody took away, and one that isn't firm.
    claim(fake, "e-deleted", 1, None);
    value(fake, "e-deleted", 1, b"old");
    claim(fake, "e-deleted", 2, Some(1));
    deletion(fake, "e-deleted", 2);
    claim(fake, "f-deleting", 1, None);
    deletion(fake, "f-deleting", 1);
    claim(fake, "f-deleting", 2, None);
    // A claim of a key that never was.
    claim(fake, "g-claimed", 1, None);
    // Values that came after their claims were gone, above and below the last one or alone.
    value(fake, "h-stray", 7, b"stray");
    claim(fake, "i-strays", 2, None);
    value(fake, "i-strays", 2, VALUE);
    value(fake, "i-strays", 1, b"stray");
    value(fake, "i-strays", 5, b"stray");
    // More claims than a page has, over a value and over nothing.
    for (key, first) in [("j-buried", 2), ("k-claims", 1)] {
        for counter in first..30 {
            claim(fake, key, counter, None);
        }
    }
    claim(fake, "j-buried", 1, None);
    value(fake, "j-buried", 1, VALUE);
    // More values than a page has.
    for counter in 1..30 {
        claim(fake, "l-old", counter, None);
        value(fake, "l-old", counter, if counter == 29 { VALUE } else { b"old" });
    }
    vec![
        ("a-whole", Some(VALUE)),
        ("b-replaced", Some(VALUE)),
        ("c-claimed", Some(VALUE)),
        ("d-halfway", Some(VALUE)),
        ("e-deleted", None),
        ("f-deleting", None),
        ("g-claimed", None),
        ("h-stray", None),
        ("i-strays", Some(VALUE)),
        ("j-buried", Some(VALUE)),
        ("k-claims", None),
        ("l-old", Some(VALUE)),
    ]
}

/// That only the last values are left, and a claim of each, besides one that somebody left above it.
async fn assert_swept(fake: &Fake, keys: &[(&str, Option<&[u8]>)], case: &str) {
    let left = ballots(fake);
    for (key, expected) in keys {
        let of_key: Vec<_> = left
            .iter()
            .filter(|name| name.starts_with(&format!("{ROOT}{key}!")))
            .collect();
        let values = of_key.iter().filter(|name| !name.contains(".p")).count();
        assert_eq!(values, usize::from(expected.is_some()), "{case}: {of_key:?}");
        assert!(expected.is_some() || of_key.is_empty(), "{case}: {of_key:?}");
        assert!(of_key.len() <= 3, "{case}: {of_key:?}");
    }
    let s3 = connect(fake);
    for (key, expected) in keys {
        assert_eq!(read(&*s3, key).await.as_deref(), *expected, "{case}: {key}");
    }
}

#[tokio::test]
async fn whatever_was_left_goes_and_every_value_stays() {
    for page in [3, 4, 5, 7, 10, 23, 1000] {
        let fake = empty().await;
        // What it finds out of the store before it writes takes pages of a few more.
        let s3 = ready(&fake).await;
        fake.page.store(page, Ordering::Relaxed);
        let keys = leave_everything(&fake);
        for random in 1..=5 {
            fake.store(&upload_named(random), b"file");
        }
        age(&fake, 2 * DAY);
        let swept = sweep(&*s3).await.unwrap();
        assert!(swept.is_complete(), "{page}: {swept:?}");
        assert_eq!((swept.uploads_removed, swept.too_recent), (5, 0), "{page}: {swept:?}");
        assert!(swept.removed > 0 && swept.settled >= 5, "{page}: {swept:?}");
        assert_eq!(uploads(&fake), Vec::<String>::new());
        let before = fake.snapshot();
        assert_swept(&fake, &keys, &format!("{page}")).await;

        // There is nothing left to do.
        age(&fake, 2 * DAY);
        let again = sweep(&*s3).await.unwrap();
        assert_eq!(again, BallotSweep::default(), "{page}");
        assert!(fake.snapshot() == before, "{page}");
    }
}

/// The last name of a page is a value, and its claim the first of the next one.
#[tokio::test]
async fn a_value_split_from_its_claim_is_not_a_stray() {
    for (page, is_alone) in [(3, true), (10, true), (4, false), (10, false)] {
        let fake = empty().await;
        let s3 = ready(&fake).await;
        fake.page.store(page, Ordering::Relaxed);
        if !is_alone {
            claim(&fake, "a", 1, None);
            value(&fake, "a", 1, VALUE);
        }
        claim(&fake, KEY, 1, None);
        value(&fake, KEY, 1, VALUE);
        let strays = page - 1 - if is_alone { 0 } else { 2 };
        for counter in 2..2 + strays as u64 {
            value(&fake, KEY, counter, b"stray");
        }
        age(&fake, 2 * DAY);
        assert!(sweep(&*s3).await.unwrap().is_complete());
        assert_swept(&fake, &[(KEY, Some(VALUE))], &format!("{page} {is_alone}")).await;
    }
}

/// Somebody may be about to write these. What nobody can need goes all the same, as with any write.
#[tokio::test]
async fn what_somebody_may_be_at_stays_for_a_day() {
    let fake = empty().await;
    let keys = leave_everything(&fake);
    fake.store(&upload_named(1), b"file");
    age(&fake, DAY - Duration::from_secs(600));
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert_eq!((swept.settled, swept.uploads_removed), (0, 0), "{swept:?}");
    assert!(swept.is_complete(), "{swept:?}");
    let left = ballots(&fake);
    for key in ["d-halfway", "e-deleted", "f-deleting", "g-claimed", "k-claims"] {
        assert!(
            left.iter().any(|name| name.starts_with(&format!("{ROOT}{key}!"))),
            "{key}"
        );
    }
    assert_eq!(uploads(&fake).len(), 1);
    assert_eq!(swept.too_recent, 7, "{swept:?}");

    age(&fake, Duration::from_secs(700));
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert_eq!((swept.uploads_removed, swept.too_recent), (1, 0), "{swept:?}");
    assert_swept(&fake, &keys, "a day later").await;
}

/// A claim that somebody has just sent, over others of long ago.
#[tokio::test]
async fn one_recent_claim_is_enough_to_leave_a_key_alone() {
    let fake = empty().await;
    claim(&fake, KEY, 1, None);
    age(&fake, 30 * DAY);
    claim(&fake, KEY, 2, None);
    let before = fake.snapshot();
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert_eq!((swept.too_recent, swept.settled), (1, 0), "{swept:?}");
    assert!(fake.snapshot() == before);
}

/// The store may say when an upload began, and a large one may take days.
#[tokio::test]
async fn a_large_upload_is_given_the_time_that_it_may_take() {
    let fake = empty().await;
    // At the slowest speed that isn't given up it takes an hour and 8 minutes.
    fake.store(&upload_named(1), &vec![0; 64 << 20]);
    fake.store(&upload_named(2), b"small");
    age(&fake, DAY + Duration::from_secs(60 * 60));
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert_eq!((swept.uploads_removed, swept.too_recent), (1, 1), "{swept:?}");
    assert_eq!(uploads(&fake), [upload_named(1)]);
    age(&fake, Duration::from_secs(15 * 60));
    assert_eq!(sweep(&*connect(&fake)).await.unwrap().uploads_removed, 1);
}

/// Without a time that can be trusted nothing is old, whichever clock is wrong.
#[tokio::test]
async fn nothing_goes_by_a_clock_that_may_be_wrong() {
    const AHEAD: i64 = 3 * 24 * 60 * 60;
    let leave = |fake: &Fake| {
        fake.says_stored_at.store(true, Ordering::Relaxed);
        fake.store(MARK, MARKED);
        fake.store(&upload_named(1), b"file");
        claim(fake, KEY, 1, None);
    };
    let kept = |swept: &BallotSweep| (swept.uploads_removed, swept.settled, swept.too_recent) == (0, 0, 2);

    // The store doesn't say the time, or not when it stored them.
    let fake = empty().await;
    leave(&fake);
    age(&fake, 30 * DAY);
    fake.clock.lock().unwrap().always_silent();
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "{swept:?}");

    let fake = empty().await;
    leave(&fake);
    fake.says_stored_at.store(false, Ordering::Relaxed);
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "{swept:?}");

    // The store has gone ahead since, by more than anything needs to be old.
    let fake = empty().await;
    leave(&fake);
    fake.set_offset(AHEAD);
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "{swept:?}");

    // It was behind when it stored them, and has been put right.
    let fake = empty().await;
    fake.set_offset(AHEAD);
    leave(&fake);
    fake.set_offset(0);
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "stored in the future: {swept:?}");

    // The store is behind and all else says so, but when it stored them is by its own clock too.
    let fake = empty().await;
    let server = clock_verdict::time_server(SystemTime::now).await;
    fake.time_servers.lock().unwrap().push(server);
    fake.set_offset(-AHEAD);
    leave(&fake);
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "{swept:?}");

    // This machine is ahead, and the store is the one that is right.
    let (fake, _) = Fake::start_at(-AHEAD, false).await;
    leave(&fake);
    let swept = sweep(&*connect(&fake)).await.unwrap();
    assert!(kept(&swept), "{swept:?}");
}

#[tokio::test]
async fn a_damaged_key_keeps_nothing_else_from_being_swept() {
    for page in [3, 10, 1000] {
        let fake = empty().await;
        // What it finds out of the store before it writes takes pages of a few more.
        let s3 = ready(&fake).await;
        fake.page.store(page, Ordering::Relaxed);
        let keys = leave_everything(&fake);
        let damaged = [
            format!("{ROOT}!"),
            format!("{ROOT}b-not-one!x"),
            format!("{ROOT}b-not-one!y"),
            format!("{ROOT}b-not-one!z"),
            format!("{ROOT}b-not-one!~"),
            format!("{ROOT}b-not-one!~~"),
            format!("{ROOT}c\"z!{}.p-", ballot(1, 1)),
            format!("{ROOT}d-no-ballot"),
            format!("{ROOT}m-full!{}.p-", ballot(1, 1)),
            format!("{UPLOADS}not-one"),
            format!("{UPLOADS}{}", "A".repeat(32)),
        ];
        for name in &damaged {
            fake.store(name, b"x");
        }
        // Next to one that is well, which can't be told from it either.
        claim(&fake, "b-not-one", 1, None);
        age(&fake, 30 * DAY);
        let swept = sweep(&*s3).await.unwrap();
        assert!(!swept.is_complete());
        let told: HashSet<&str> = swept.damaged.iter().map(String::as_str).collect();
        for name in &damaged {
            assert!(fake.keys().contains(name), "{page}: {name}");
            assert!(
                told.iter().any(|told| name.starts_with(told)),
                "{page}: {name}: {told:?}"
            );
        }
        assert!(swept.failed.is_empty(), "{page}: {swept:?}");
        for name in &damaged {
            fake.objects.lock().unwrap().remove(name);
        }
        assert_swept(&fake, &keys, &format!("{page}")).await;
    }
}

/// Each of its requests is the last of its process, or gets no answer.
#[tokio::test]
async fn a_sweep_can_be_cut_anywhere() {
    let prepare = || async {
        let fake = empty().await;
        fake.page.store(10, Ordering::Relaxed);
        let keys = leave_everything(&fake);
        fake.store(&upload_named(1), b"file");
        age(&fake, 2 * DAY);
        let s3 = ready(&fake).await;
        (fake, s3, keys)
    };
    let (fake, s3, _) = prepare().await;
    let swept = sweep(&*s3).await.unwrap();
    assert!(swept.is_complete(), "{swept:?}");
    let requests = fake.count("");
    // Those of several keys at once come in any order, so the last ones may not come at all.
    let cases = (0..requests - 5).flat_map(|at| [(at, false), (at, true)]);
    each(cases.collect(), |(at, lands)| async move {
        let case = format!("request {at}, lands: {lands}");
        let (fake, s3, keys) = prepare().await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let dying = tokio::spawn(async move { sweep(&*s3).await.map(|_| ()) });
        held.arrived().await;
        dying.abort();
        assert!(dying.await.unwrap_err().is_cancelled());
        let reader = connect(&fake);
        for (key, expected) in &keys {
            assert_eq!(read(&*reader, key).await.as_deref(), *expected, "{case}: {key}");
        }
        if lands {
            held.release().await;
        }
        age(&fake, 2 * DAY);
        let swept = sweep(&*connect(&fake)).await.unwrap();
        assert!(swept.is_complete(), "{case}: {swept:?}");
        assert_swept(&fake, &keys, &case).await;
        assert_eq!(uploads(&fake), Vec::<String>::new(), "{case}");

        // And one that only lacks an answer does the rest.
        let (fake, s3, keys) = prepare().await;
        nth(&fake, at, cut(lands));
        let swept = sweep(&retrying(s3)).await.unwrap();
        age(&fake, 2 * DAY);
        let again = sweep(&*connect(&fake)).await.unwrap();
        assert!(again.is_complete(), "{case}: {swept:?}, {again:?}");
        assert_swept(&fake, &keys, &case).await;
    })
    .await;
}

/// Whatever a change leaves if its process dies, once the day has gone by.
#[tokio::test]
async fn what_any_dead_change_leaves_is_swept() {
    each(every_request(&[false, true]).await, |(change, at, lands)| async move {
        let case = format!("{change:?}, request {at}, lands: {lands}");
        let (fake, s3) = prepared(change).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let call = tokio::spawn(async move { change.run(&*s3).await });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        let land = async {
            if lands {
                held.release().await;
            }
        };
        // It may land before the sweep or after it.
        if at % 2 == 0 {
            land.await;
            age(&fake, 2 * DAY);
            let swept = sweep(&*connect(&fake)).await.unwrap();
            assert!(swept.is_complete() && swept.too_recent == 0, "{case}: {swept:?}");
            let left = ballots(&fake);
            let values = left.iter().filter(|name| !name.contains(".p")).count();
            assert!(
                values <= 1 && left.iter().all(|name| !name.contains(".d")),
                "{case}: {left:?}"
            );
            assert!(values == 1 || left.is_empty(), "{case}: {left:?}");
            assert_eq!(uploads(&fake), Vec::<String>::new(), "{case}");
            is_sound(&fake, &case, &[change.before(), change.after()], async {}).await;
        } else {
            age(&fake, 2 * DAY);
            let swept = sweep(&*connect(&fake)).await.unwrap();
            assert!(swept.is_complete(), "{case}: {swept:?}");
            is_sound(&fake, &case, &[change.before(), change.after()], land).await;
        }
    })
    .await;
}

/// A process that was stopped for longer than a day, with the file uploaded and not copied yet.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_taken_from_under_its_writer_changes_nothing() {
    for request in [format!("HEAD {UPLOADS}*"), format!("PUT {ROOT}*")] {
        let fake = empty().await;
        let s3 = ready(&fake).await;
        create(&*s3, KEY, b"old").await;
        let (hold, mut held) = unruly_store::hold();
        let is_copy = request.starts_with("PUT");
        if is_copy {
            // The claim goes first.
            fake.next(&request, Mishap::Nothing);
        }
        fake.next(&request, Mishap::Hold(hold));
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), b"new").unwrap();
        let writer = {
            let (s3, path) = (Arc::clone(&s3), source.path().to_path_buf());
            tokio::spawn(async move { s3.put_stream(KEY, &path).await })
        };
        held.arrived().await;

        // While it is alive, nothing of it goes.
        age(&fake, DAY / 2);
        let swept = sweep(&*connect(&fake)).await.unwrap();
        assert_eq!((swept.uploads_removed, swept.too_recent), (0, 1), "{swept:?}");

        age(&fake, 2 * DAY);
        assert_eq!(sweep(&*connect(&fake)).await.unwrap().uploads_removed, 1);
        held.release().await;
        let said = writer.await.unwrap();
        // It may upload it again if it finds out before it copies it.
        match &said {
            Ok(()) => assert!(!is_copy),
            Err(error) => assert!(!deaths::said_by(error), "{error:#}"),
        }
        let expected: &[u8] = if said.is_ok() { b"new" } else { b"old" };
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(expected));
        assert_eq!(uploads(&fake), Vec::<String>::new());
    }
}

/// With everything that an application puts over the driver, and where there is nothing to sweep.
#[tokio::test]
async fn it_goes_through_the_layers_and_leaves_other_buckets_alone() {
    let fake = empty().await;
    let keys = leave_everything(&fake);
    fake.store(&upload_named(1), b"file");
    age(&fake, 2 * DAY);
    let spool = tempfile::tempdir().unwrap();
    let config = ResilienceConfig::default().with_local_dir(spool.path().to_path_buf());
    let layered = build_resilient_backend(connect(&fake), config, Arc::new(NoopMetrics));
    let swept = sweep(&*layered.backend).await.unwrap();
    assert!(swept.is_complete() && swept.uploads_removed == 1, "{swept:?}");
    assert_swept(&fake, &keys, "through the layers").await;

    let (plain, s3) = Fake::start(Endpoint::Aws).await;
    plain.store("a", b"v");
    age(&plain, 30 * DAY);
    assert_eq!(sweep(&*s3).await.unwrap(), BallotSweep::default());
    assert_eq!(plain.keys(), ["a"]);
    let dir = tempfile::tempdir().unwrap();
    let local = format!("driver = 'local'\nbucket = {:?}", dir.path());
    let local = build_backend(&toml::from_str(&local).unwrap()).unwrap();
    assert_eq!(sweep(&*local).await.unwrap(), BallotSweep::default());

    // Nobody wrote it with ballots.
    plain.store(&upload_named(1), b"mine");
    let error = sweep(&*connect(&plain)).await.unwrap_err();
    assert!(format!("{error:#}").contains("weren't written with"), "{error:#}");
    assert!(plain.has(&upload_named(1)));
}

/// The store stops answering, or the credentials can't delete.
#[tokio::test]
async fn what_it_could_not_do_is_told() {
    let fake = empty().await;
    leave_everything(&fake);
    fake.store(&upload_named(1), b"file");
    age(&fake, 2 * DAY);
    let before = fake.snapshot();
    let s3 = ready(&fake).await;
    for _ in 0..200 {
        fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
        fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
    }
    let swept = sweep(&*s3).await.unwrap();
    assert!(!swept.is_complete());
    assert_eq!(
        (swept.removed, swept.settled, swept.uploads_removed),
        (0, 0, 0),
        "{swept:?}"
    );
    for name in [upload_named(1), "b-replaced".to_string(), "g-claimed".to_string()] {
        assert!(swept.failed.iter().any(|failed| *failed == name), "{name}: {swept:?}");
    }
    let mut after = fake.snapshot();
    after.retain(|key, _| !key.starts_with(PROBE));
    assert!(after == before);
}

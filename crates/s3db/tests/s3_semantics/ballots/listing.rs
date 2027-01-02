//! Listings, which show the keys that have a value for sure, wherever their pages are cut.

use super::*;
use s3db::ListPage;
use s3db::db::{Batch, Database, NewDatabase, Options};

/// What the keys of a store have, as a listing of them has to say it.
type Values = BTreeMap<String, u64>;

fn under(values: &Values, prefix: &str) -> Vec<(String, u64)> {
    let values = values.iter().filter(|(key, _)| key.starts_with(prefix));
    values.map(|(key, size)| (key.clone(), *size)).collect()
}

/// All the pages of up to `limit` keys, each of which has to be as promised.
async fn by_pages(backend: &dyn Backend, prefix: &str, after: Option<&str>, limit: usize) -> Vec<(String, u64)> {
    let mut all = Vec::new();
    let mut after = after.map(str::to_string);
    loop {
        let ListPage {
            entries, next_after, ..
        } = backend.list_page(prefix, after.as_deref(), limit).await.unwrap();
        assert!(entries.len() <= limit, "{} of {limit}", entries.len());
        assert!(
            !entries.is_empty() || next_after.is_none(),
            "a page without entries is taken for the end"
        );
        all.extend(entries);
        match next_after {
            Some(next) => {
                assert!(after.is_none_or(|after| after < next), "{next} again");
                after = Some(next);
            }
            None => return all,
        }
    }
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

/// Keys in each state that a process that died, or one halfway, can leave, all of it firm.
fn store_every_state(fake: &Fake) -> Values {
    fake.store(MARK, MARKED);
    let mut values = Values::new();
    for n in 0..4 {
        let key = |state: &str| format!("{state}/{n}");
        // Its value, and what it replaced.
        let plain = key("plain");
        claim(fake, &plain, 2, Some(1));
        value(fake, &plain, 2, b"12");
        let uncleaned = key("uncleaned");
        for counter in 1..=3 {
            claim(fake, &uncleaned, counter, Some(counter - 1).filter(|firm| *firm > 0));
            value(fake, &uncleaned, counter, &b"12345"[..counter as usize]);
        }
        // Others are about to replace it, or gave it up.
        let claimed = key("claimed");
        claim(fake, &claimed, 1, None);
        value(fake, &claimed, 1, b"1");
        claim(fake, &claimed, 2, Some(1));
        claim(fake, &claimed, 3, None);
        // A value that landed late, which counts for nothing however high it is.
        let late = key("late");
        value(fake, &late, 9, b"123456789");
        claim(fake, &late, 2, None);
        value(fake, &late, 2, b"");
        value(fake, &late, 1, b"1234");
        values.extend([(plain, 2), (uncleaned, 3), (claimed, 1), (late, 0)]);
        // None of these has any.
        deletion(fake, &key("deleted"), 2);
        claim(fake, &key("deleted"), 2, Some(1));
        value(fake, &key("deleted"), 1, b"1");
        claim(fake, &key("deleted"), 1, None);
        claim(fake, &key("only-claimed"), 1, None);
        claim(fake, &key("only-claimed"), 2, None);
        value(fake, &key("only-late"), 1, b"1");
        deletion(fake, &key("only-deleted-late"), 1);
    }
    values
}

#[tokio::test]
async fn only_keys_with_a_value_are_listed_wherever_the_pages_are_cut() {
    // At least as many as a key has here.
    deaths::each((6..20).chain([1000]).collect(), |objects| async move {
        let fake = start().await;
        let values = store_every_state(&fake);
        fake.page.store(objects, Ordering::Relaxed);
        let s3 = connect(&fake);
        let before = fake.snapshot();
        for prefix in ["", "plain/", "late/2", "only", "deleted/", "c", "none"] {
            let expected = under(&values, prefix);
            assert_eq!(s3.list_prefix(prefix).await.unwrap(), expected, "{prefix}, {objects}");
            for limit in [1, 2, 3, 7, 1000, usize::MAX] {
                let listed = by_pages(&*s3, prefix, None, limit).await;
                assert_eq!(listed, expected, "{prefix}, {objects}, {limit}");
            }
        }
        // From any key on, whether it has a value, or is there at all, or not.
        for after in [
            "",
            "claimed/1",
            "deleted/1",
            "late",
            "late/2",
            "only-claimed/0",
            "plain/9",
            "z",
        ] {
            let expected: Vec<_> = under(&values, "")
                .into_iter()
                .filter(|(key, _)| key.as_str() > after)
                .collect();
            assert_eq!(by_pages(&*s3, "", Some(after), 2).await, expected, "{after}, {objects}");
        }
        assert!(fake.snapshot() == before, "nothing had to be written");
        assert_eq!(fake.count("PUT ") + fake.count("POST "), 0);
    })
    .await;
}

/// The name of a value comes before that of its claim: where a page ends between them it looks like one that landed late,
/// and what is below it like the last one.
#[tokio::test]
async fn a_key_cut_by_a_page_is_not_read_from_it() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    claim(&fake, "a", 1, None);
    value(&fake, "a", 1, b"a");
    for (key, body) in [("b", &b"new"[..]), ("c", b"newer")] {
        claim(&fake, key, 1, None);
        value(&fake, key, 1, b"old value");
        claim(&fake, key, 2, Some(1));
        value(&fake, key, 2, body);
    }
    let s3 = connect(&fake);
    let expected = [("a", 1), ("b", 3), ("c", 5)].map(|(key, size)| (key.to_string(), size));
    for objects in 4..=10 {
        fake.page.store(objects, Ordering::Relaxed);
        assert_eq!(s3.list_prefix("").await.unwrap(), expected, "{objects}");
        for limit in 1..=3 {
            assert_eq!(by_pages(&*s3, "", None, limit).await, expected, "{objects}, {limit}");
        }
    }
}

/// The names have other characters in their place, and the order has to be that of the keys.
#[tokio::test]
async fn keys_of_any_characters_are_listed_in_order() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let mut values = Values::new();
    let ends = "\t\n\r !\"#$/0~\u{7f}ñ€\u{1f600}".chars();
    let ends: Vec<String> = ends.map(String::from).chain([String::new()]).collect();
    for first in &ends {
        for second in &ends {
            let key = format!("k{first}{second}");
            if !values.contains_key(&key) {
                create(&*s3, &key, key.as_bytes()).await;
                values.insert(key.clone(), key.len() as u64);
            }
        }
    }
    for objects in [3, 1000] {
        fake.page.store(objects, Ordering::Relaxed);
        for end in &ends {
            let prefix = format!("k{end}");
            let expected = under(&values, &prefix);
            assert_eq!(s3.list_prefix(&prefix).await.unwrap(), expected, "{prefix:?}");
            assert_eq!(by_pages(&*s3, &prefix, None, 5).await, expected, "{prefix:?}");
            let after: Vec<_> = under(&values, "")
                .into_iter()
                .filter(|(key, _)| *key > prefix)
                .collect();
            assert_eq!(by_pages(&*s3, "", Some(&prefix), 50).await, after, "{prefix:?}");
        }
    }
    let keys: Vec<String> = values.into_keys().collect();
    let outcome = s3.delete_many(&keys).await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (keys.len(), keys.len()));
    assert_eq!(fake.keys(), [MARK]);
}

#[tokio::test]
async fn a_listing_takes_as_many_requests_as_it_says() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    for n in 0..1000 {
        let key = format!("k{n:04}");
        claim(&fake, &key, 1, None);
        value(&fake, &key, 1, b"v");
    }
    let s3 = ready(&fake).await;
    assert_eq!(s3.list_prefix("").await.unwrap().len(), 1000);
    // 499 keys fit in a page with the first object of the next one, which begins the next page.
    assert_eq!(requests(&fake), sent(3, 0, 0, 0));
    let page = s3.list_page("", None, 10).await.unwrap();
    assert_eq!((page.entries.len(), page.next_after.as_deref()), (10, Some("k0009")));
    assert_eq!(requests(&fake), sent(1, 0, 0, 0));
    let page = s3.list_page("", Some("k0989"), 10).await.unwrap();
    assert_eq!((page.entries.len(), page.next_after), (10, None));
    assert_eq!(requests(&fake), sent(1, 0, 0, 0));
}

#[tokio::test]
async fn an_empty_bucket_is_listed_as_empty_and_stays_so() {
    let fake = start().await;
    let s3 = connect(&fake);
    assert_eq!(s3.list_prefix("").await.unwrap(), []);
    assert_eq!(s3.list_page("", None, 5).await.unwrap(), ListPage::default());
    assert_eq!(fake.keys(), [""; 0]);
    fake.store("data/1", b"v");
    let error = connect(&fake).list_prefix("").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
}

/// Whatever somebody left halfway is told once it is firm, so that no later read or listing says otherwise.
#[tokio::test]
async fn a_listing_finishes_what_was_left_halfway() {
    let prepared = || async {
        let fake = start().await;
        fake.store(MARK, MARKED);
        claim(&fake, "a", 1, None);
        value(&fake, "a", 1, b"a");
        // A value and a deletion that nobody knows to count yet, with a higher claim.
        for key in ["created", "deleted", "replaced"] {
            claim(&fake, key, 1, None);
            claim(&fake, key, 2, Some(1));
            claim(&fake, key, 3, Some(1));
        }
        value(&fake, "created", 2, b"new");
        value(&fake, "deleted", 1, b"old");
        deletion(&fake, "deleted", 2);
        value(&fake, "replaced", 1, b"old");
        value(&fake, "replaced", 2, b"newer");
        let s3 = ready(&fake).await;
        (fake, s3)
    };
    let expected = [("a", 1), ("created", 3), ("replaced", 5)].map(|(key, size)| (key.to_string(), size));
    for limit in [None, Some(1), Some(2), Some(9)] {
        let (fake, s3) = prepared().await;
        let listed = match limit {
            None => s3.list_prefix("").await.unwrap(),
            Some(limit) => by_pages(&*s3, "", None, limit).await,
        };
        assert_eq!(listed, expected, "{limit:?}");
        // Firm by now: nothing more has to be written.
        let writes = fake.count("PUT ");
        assert_eq!(writes, 2 * 3);
        assert_eq!(connect(&fake).list_prefix("").await.unwrap(), expected);
        assert_eq!(read(&*connect(&fake), "created").await.as_deref(), Some(&b"new"[..]));
        assert_eq!(read(&*connect(&fake), "deleted").await, None);
        assert_eq!(fake.count("PUT "), writes);
    }

    // Who can only read can't tell, and says so instead of leaving them out.
    let (fake, s3) = prepared().await;
    for _ in 0..6 {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
    }
    let error = s3.list_prefix("").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
}

/// A listing without its key would say that there is none.
#[tokio::test]
async fn an_object_that_is_of_no_key_makes_the_listing_corrupt() {
    let good = format!("{}{}", ballot(1, 1), value_of(1, b""));
    let long = "k".repeat(1024 - ROOT.len() - 1 - ballot(1, 1).len() - value_of(1, b"").len());
    let hostile_names = [
        // No key at all, or nothing after it.
        "k".to_string(),
        "k/1".to_string(),
        "k!".to_string(),
        "k!/".to_string(),
        format!("k!{}", &good[1..]),
        format!("k!{good}!{good}"),
        format!("k!~{good}"),
        // Ways of writing a key that there is another one for.
        format!("k \u{20}!{good}"),
        format!("k\t!{good}"),
        format!("k\"!{good}"),
        format!("k\"\"!{good}"),
        format!("k\"S!{good}"),
        format!("k\"s!{good}"),
        format!("k\"/!{good}"),
        format!("k\"ñ!{good}"),
        format!("k\"\u{130}!{good}"),
        // One that can't have been written.
        format!("{long}!{good}"),
    ];
    deaths::each(hostile_names.to_vec(), |hostile| async move {
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, "a", b"v").await;
        create(&*s3, "z", b"v").await;
        let stored = format!("{ROOT}{hostile}");
        fake.store(&stored, b"");
        let before = fake.snapshot();
        for backend in [&*s3, &retrying(Arc::clone(&s3))] {
            fake.seen.lock().unwrap().clear();
            let errors = [
                backend.list_prefix("").await.unwrap_err(),
                backend.list_prefix("k").await.unwrap_err(),
                backend.list_page("", None, 1000).await.unwrap_err(),
                backend.list_page("", Some("a"), 1000).await.unwrap_err(),
            ];
            for error in errors {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{hostile}: {error:#}");
                assert!(!format!("{error:#} {error:?}").contains(&*stored), "{error:#}");
            }
            assert_eq!(requests(&fake), sent(4, 0, 0, 0), "{hostile}");
            // It says nothing of the keys elsewhere.
            assert_eq!(names(&backend.list_prefix("z").await.unwrap()), ["z"]);
            assert!(s3db::delete_prefix(backend, "k").await.is_err());
        }
        assert!(fake.snapshot() == before, "{hostile}");
    })
    .await;
}

/// The sweeps delete what is listed.
#[tokio::test]
async fn an_endpoint_that_goes_wrong_ends_the_listing() {
    for endpoint in [
        Endpoint::TruncatedWithoutToken,
        Endpoint::IgnoresStartAfter,
        Endpoint::ListsUnordered,
    ] {
        let fake = start_as(endpoint).await;
        fake.page.store(4, Ordering::Relaxed);
        fake.store(MARK, MARKED);
        for key in ["k", "k!", "l", "m"] {
            let key = key.replace('!', "\"Q");
            claim(&fake, &key, 1, None);
            value(&fake, &key, 1, b"v");
        }
        let s3 = connect(&fake);
        let listing = tokio::time::timeout(Duration::from_secs(20), s3.list_prefix(""));
        assert!(listing.await.expect("still listing").is_err());
    }
    // Some send pages without keys first, and say that there are more.
    let fake = start_as(Endpoint::EmptyFirstPage).await;
    fake.store(MARK, MARKED);
    claim(&fake, "k", 1, None);
    value(&fake, "k", 1, b"v");
    assert_eq!(names(&connect(&fake).list_prefix("").await.unwrap()), ["k"]);
    assert_eq!(by_pages(&*connect(&fake), "", None, 1).await.len(), 1);
}

/// A claim of somebody who has yet to store the value would bring its key back after the prefix was said to be empty.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_lands_under_a_prefix_once_it_was_removed() {
    let fake = start().await;
    let (s3, slow) = (ready(&fake).await, ready(&fake).await);
    create(&*s3, "work/a", b"v").await;
    create(&*s3, "other/a", b"v").await;
    for key in ["work/b", "work/a"] {
        let (hold, mut held) = unruly_store::hold();
        let etag = read(&*s3, key).await.map(|body| md5_of(&body));
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
        let slow = Arc::clone(&slow);
        let call = tokio::spawn(async move { slow.put_cas(key, b"late".to_vec(), etag.as_deref()).await });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());

        let report = s3db::delete_prefix(&*s3, "work/").await.unwrap();
        assert_eq!(report.remaining, 0, "{report:?}");
        assert_eq!(held.release().await, 200);
        for reader in [&*s3, &*connect(&fake)] {
            assert_eq!(read(reader, key).await, None, "{key}");
            assert_eq!(names(&reader.list_prefix("").await.unwrap()), ["other/a"], "{key}");
        }
        create(&*s3, "work/a", b"v").await;
    }
}

/// Each listing is of one moment or another, in all of which the keys have some value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_that_is_being_replaced_is_in_every_listing() {
    const KEYS: [&str; 5] = ["a", "b", "b!", "c", "d"];
    let fake = start().await;
    fake.page.store(7, Ordering::Relaxed);
    let s3 = ready(&fake).await;
    for key in KEYS {
        create(&*s3, key, b"0").await;
    }
    let is_over = Arc::new(AtomicBool::new(false));
    let writers = (0..3).map(|writer| {
        let (fake, is_over) = (Arc::clone(&fake), Arc::clone(&is_over));
        tokio::spawn(async move {
            let s3 = ready(&fake).await;
            let mut round = 0usize;
            while !is_over.load(Ordering::Relaxed) {
                round += 1;
                let (body, etag) = s3.get(KEYS[(round + writer) % KEYS.len()]).await.unwrap();
                let body = vec![b'1'; 1 + (body.len() + writer + 1) % 90];
                // Whether it is written or others were first doesn't matter.
                let _ = s3
                    .put_cas(KEYS[(round + writer) % KEYS.len()], body, etag.as_deref())
                    .await;
            }
        })
    });
    let writers: Vec<_> = writers.collect();
    for round in 0..60 {
        assert_eq!(names(&s3.list_prefix("").await.unwrap()), KEYS, "{round}");
        assert_eq!(names(&by_pages(&*s3, "", None, 2).await), KEYS, "{round}");
    }
    is_over.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.unwrap();
    }
}

/// What needs to list: the list of data keys, which is only made in an empty bucket, collections and their sweeps, and a
/// database.
#[tokio::test(flavor = "multi_thread")]
async fn keyrings_collections_and_databases_work() {
    const NOTES: Collection = Collection::new("notes");
    const WAIT: Duration = Duration::from_secs(60);
    let fake = start().await;
    let s3 = connect(&fake);
    let mut ring = get_or_create_keyring(&*s3, "p1", &HashMap::new()).await.unwrap();
    let again = get_or_create_keyring(&*connect(&fake), "p1", &HashMap::new())
        .await
        .unwrap();
    assert_eq!(ring.active_key_id(), again.active_key_id());

    let old = ring.cipher().unwrap();
    for n in 0..5 {
        assert_eq!(
            NOTES.put(&*s3, &old, &format!("n{n}"), &n, None).await.unwrap(),
            Cas::Ok
        );
    }
    rotate(&*s3, &mut ring, "p2").await.unwrap();
    let cipher = Arc::new(ring.cipher().unwrap());
    let report = reencrypt(&*s3, &ring, u64::MAX).await.unwrap();
    assert!(report.rewritten >= 5, "{report:?}");
    assert_eq!(NOTES.list_all::<i32>(&connect(&fake), &cipher).await.unwrap().len(), 5);
    assert_eq!(NOTES.delete(&*s3, &cipher, "n0").await.unwrap(), PurgeState::Purged);
    assert_eq!(NOTES.list_all::<i32>(&s3, &cipher).await.unwrap().len(), 4);
    let _ = s3db::gc::sweep(&*s3, &cipher, &NOTES, &GcConfig::default())
        .await
        .unwrap();

    let cipher = Arc::new(self::cipher());
    let new = NewDatabase::new(10).with_retention(10);
    let opened = Database::open_or_create(connect(&fake), Arc::clone(&cipher), "app/main", new, Options::default());
    let db = opened.await.unwrap();
    db.create_table("t", WAIT).await.unwrap();
    for n in 0..3u8 {
        let mut batch = Batch::new();
        batch.put("t", [n], [n; 100]);
        db.commit(batch, WAIT).await.unwrap();
    }
    assert!(db.flush(WAIT).await.unwrap());
    db.checkpoint().await.unwrap();
    let other = Database::open(connect(&fake), cipher, "app/main", Options::default());
    let snapshot = other.await.unwrap().snapshot();
    for n in 0..3u8 {
        assert!(snapshot.get("t", [n]).await.unwrap().is_some(), "{n}");
    }
}

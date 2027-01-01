//! Which buckets and endpoints it is for, and what isn't there yet.

use super::*;
use s3db::S3Backend;
use s3db::db::{Database, NewDatabase, Options};
use s3db::key_rotation::forget_key_unchecked;

const NAME: &str = "experimental_arbitration";

/// The message of every warning of the driver.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

struct Message(String);

impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "s3db::s3" && *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn refused(error: &anyhow::Error, says: &str) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains(says), "{error:#}");
}

#[test]
fn it_is_only_turned_on_by_its_name_and_only_for_s3() {
    let s3 = "driver = 's3'\nbucket = 'b'\naccess_key_id = 'a'\nsecret_access_key = 's'\n";
    let config: BackendConfig = toml::from_str(&format!("{s3}{MODE}")).unwrap();
    assert!(
        toml::to_string(&config)
            .unwrap()
            .contains("experimental_arbitration = \"ballots\"")
    );
    let config: BackendConfig = toml::from_str(s3).unwrap();
    assert!(!toml::to_string(&config).unwrap().contains("experimental_arbitration"));
    for wrong in ["'Ballots'", "'uploads'", "''", "true"] {
        let text = format!("{s3}experimental_arbitration = {wrong}");
        assert!(toml::from_str::<BackendConfig>(&text).is_err(), "{wrong}");
    }
    let r2 = "driver = 'r2'\nbucket = 'b'\naccount_id = 'a'\naccess_key_id = 'a'\nsecret_access_key = 's'\n";
    toml::from_str::<BackendConfig>(r2).unwrap();
    assert!(toml::from_str::<BackendConfig>(&format!("{r2}{MODE}")).is_err());
}

/// Done as without ballots, each would be on other objects than the values: a listing would be empty, and a batch delete
/// would confirm what it didn't delete.
#[tokio::test]
async fn what_is_not_there_yet_is_refused_and_sends_nothing() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"v").await;
    let before = fake.snapshot();
    requests(&fake);

    let mut errors = vec![
        s3.list_prefix("").await.unwrap_err(),
        s3.list_prefix("k").await.unwrap_err(),
        s3.list_page("", None, 10).await.unwrap_err(),
        s3.list_page("", Some("a"), 1).await.unwrap_err(),
        s3.delete_many(&["k".to_string()]).await.unwrap_err(),
        s3.delete_many(&[".s3db-ballots/k".to_string(), "k".to_string()])
            .await
            .unwrap_err(),
    ];
    #[cfg(feature = "streaming")]
    {
        let dir = tempfile::tempdir().unwrap();
        let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
        std::fs::write(&source, b"new").unwrap();
        errors.push(s3.put_stream("k", &source).await.unwrap_err());
        errors.push(s3.put_stream("new", &source).await.unwrap_err());
        errors.push(s3.get_stream("k", &dest).await.unwrap_err());
        errors.push(s3.get_stream_to("k", &mut Vec::new()).await.unwrap_err());
        assert!(!dest.exists());
    }
    const NOTES: Collection = Collection::new("notes");
    errors.push(
        s3db::gc::sweep(&*s3, &cipher(), &NOTES, &GcConfig::default())
            .await
            .unwrap_err(),
    );
    for error in &errors {
        refused(error, "experimental_arbitration");
    }
    assert!(!s3.hides_nested_keys().await.unwrap());
    assert_eq!(requests(&fake), sent(0, 0, 0, 0));
    assert!(fake.snapshot() == before);
}

/// A delivery sends again what may have been stored already.
#[tokio::test]
async fn nothing_is_queued_nor_delivered_from_a_queue() {
    let fake = start().await;
    let dir = tempfile::tempdir().unwrap();
    // One queued for the same bucket without ballots stays where it is.
    let plain = spooling(fake.connect(), dir.path());
    plain
        .spool
        .unwrap()
        .enqueue("queued", b"v".to_vec(), None)
        .await
        .unwrap();
    fake.seen.lock().unwrap().clear();

    let stack = spooling(connect(&fake), dir.path());
    let bare = Arc::new(s3db::SpooledBackend::new(connect(&fake), dir.path().join("spool")));
    for spool in [stack.spool.unwrap(), bare] {
        refused(&spool.enqueue("k", b"v".to_vec(), None).await.unwrap_err(), NAME);
        refused(&spool.recover_pending().await.unwrap_err(), NAME);
    }
    assert_eq!(fake.count(""), 0);

    // What isn't queued goes through.
    create(&*stack.backend, "k", b"v").await;
    assert_eq!(read(&*stack.backend, "k").await.as_deref(), Some(&b"v"[..]));
    assert_eq!(stack.backend.delete("k").await.unwrap().confirmed, 1);
    assert_eq!(read(&*stack.backend, "k").await, None);
}

/// Somebody halfway could still store something sealed with the key that is to be forgotten.
#[tokio::test]
async fn a_data_key_is_not_forgotten() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    // It is only created after a listing, so this one comes from another store.
    let error = get_or_create_keyring(&*s3, "p1", &HashMap::new()).await.unwrap_err();
    refused(&error, NAME);
    let (other, plain) = Fake::start(Endpoint::Aws).await;
    let mut ring = get_or_create_keyring(&*plain, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(&*plain, &mut ring, "p2").await.unwrap();
    for (key, (body, _)) in other.snapshot() {
        create(&*s3, &key, &body).await;
    }
    let before = fake.snapshot();
    refused(&forget_key(&*s3, &ring, &old).await.unwrap_err(), NAME);
    assert!(fake.snapshot() == before);
}

#[tokio::test]
async fn a_bucket_with_anything_else_in_it_is_refused_and_left_alone() {
    let fake = start().await;
    fake.store("data/1", b"v");
    let before = fake.snapshot();
    let s3 = connect(&fake);
    for _ in 0..2 {
        refused(&s3.get("data/1").await.unwrap_err(), "empty to begin with");
        refused(&s3.get_range("k", 0, 1).await.unwrap_err(), "empty to begin with");
        refused(
            &s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err(),
            "empty to begin with",
        );
        refused(&s3.delete_cas("k", "\"v\"").await.unwrap_err(), "empty to begin with");
        refused(&s3.delete("k").await.unwrap_err(), "empty to begin with");
    }
    assert!(fake.snapshot() == before);
    assert_eq!(fake.count("PUT ") + fake.count("POST "), 0);

    // Ballots whose mark is gone: whatever took it may have taken more.
    fake.objects.lock().unwrap().clear();
    create(&*connect(&fake), "k", b"v").await;
    fake.objects.lock().unwrap().remove(MARK);
    refused(&connect(&fake).get("k").await.unwrap_err(), "empty to begin with");
}

/// What a probe that died leaves isn't data.
#[tokio::test]
async fn a_bucket_with_only_probes_in_it_is_an_empty_one() {
    let fake = start().await;
    for n in 0..3 {
        fake.store(&format!("{PROBE}put-1/{n}"), b"v");
    }
    let s3 = connect(&fake);
    assert_eq!(read(&*s3, "k").await, None);
    create(&*s3, "k", b"v").await;
    assert_eq!(fake.keys().len(), 3 + 1 + 2);
}

#[tokio::test]
async fn a_mark_that_is_damaged_or_of_something_else_stops_reads_too() {
    let corrupt: [&[u8]; 6] = [
        b"",
        b"{",
        b"[]",
        b"{\"protocol\":\"ballots\"}",
        b"{\"protocol\":\"ballots\",\"version\":1,\"more\":2}",
        &[b' '; 5000],
    ];
    let other: [&[u8]; 2] = [
        b"{\"protocol\":\"ballots\",\"version\":2}\n",
        b"{\"protocol\":\"uploads\",\"version\":1}\n",
    ];
    let corrupt = corrupt.map(|body| (body, ErrorKind::Corrupt));
    for (body, kind) in corrupt.into_iter().chain(other.map(|body| (body, ErrorKind::Refused))) {
        let fake = start().await;
        fake.store(MARK, body);
        let before = fake.snapshot();
        let s3 = connect(&fake);
        let errors = [
            s3.get("k").await.unwrap_err(),
            s3.get_range("k", 0, 1).await.unwrap_err(),
            s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err(),
            s3.delete_cas("k", "\"v\"").await.unwrap_err(),
            s3.delete("k").await.unwrap_err(),
        ];
        for error in errors {
            assert_eq!(
                ErrorKind::of(&error),
                kind,
                "{:?}: {error:#}",
                String::from_utf8_lossy(body)
            );
        }
        assert!(fake.snapshot() == before);
    }
}

/// To somebody without ballots the bucket looks empty, and nobody with them would see what it writes.
#[tokio::test]
async fn without_the_mode_a_bucket_that_has_it_is_not_written_nor_opened() {
    let fake = start().await;
    let config = |more: &str| fake.config(more);
    create(&*connect(&fake), "k", b"v").await;
    let before = fake.snapshot();
    let plain = || build_backend(&config("")).unwrap();
    let is_config = |error: anyhow::Error| {
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        assert!(format!("{error:#}").contains(NAME), "{error:#}");
    };
    for backend in [plain(), Arc::new(retrying(plain()))] {
        is_config(backend.put_cas("k", b"w".to_vec(), None).await.unwrap_err());
        is_config(backend.put_cas("k", b"w".to_vec(), Some("\"v\"")).await.unwrap_err());
        is_config(backend.delete_cas("k", "\"v\"").await.unwrap_err());
    }
    #[cfg(feature = "streaming")]
    {
        let source = tempfile::NamedTempFile::new().unwrap();
        is_config(plain().put_stream("k", source.path()).await.unwrap_err());
    }
    let dir = tempfile::tempdir().unwrap();
    for backend in [plain(), spooling(plain(), dir.path()).backend] {
        let open = Database::open(Arc::clone(&backend), cipher().into(), "app/main", Options::default());
        is_config(open.await.map(|_| ()).unwrap_err());
        let new = NewDatabase::new(10).with_retention(10);
        let open = Database::open_or_create(backend, cipher().into(), "app/main", new, Options::default());
        is_config(open.await.map(|_| ()).unwrap_err());
    }
    assert!(fake.snapshot() == before);
    // Reads aren't checked, and say what there is.
    assert_eq!(plain().get("k").await.unwrap(), (Vec::new(), None));
}

/// Each would say that it is gone, and leave it where nobody without ballots looks.
#[tokio::test]
async fn without_the_mode_nothing_of_such_a_bucket_is_said_to_be_deleted() {
    const NOTES: Collection = Collection::new("notes");
    let fake = start().await;
    let s3 = connect(&fake);
    create(&*s3, "notes/k.json", b"v").await;
    let (_other, aws) = Fake::start(Endpoint::Aws).await;
    let mut ring = get_or_create_keyring(&*aws, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(&*aws, &mut ring, "p2").await.unwrap();
    let before = fake.snapshot();

    let plain = || fake.connect();
    let dir = tempfile::tempdir().unwrap();
    let stacks: [Arc<dyn Backend>; 3] = [
        plain(),
        Arc::new(retrying(plain())),
        spooling(plain(), dir.path()).backend,
    ];
    for backend in &stacks {
        let keys = ["notes/k.json".to_string(), "notes/other".to_string()];
        let errors = [
            backend.delete(&keys[0]).await.map(|_| ()),
            backend.delete_many(&keys).await.map(|_| ()),
            backend.delete_many(&keys[..1]).await.map(|_| ()),
            s3db::delete_object(&**backend, &keys[0]).await.map(|_| ()),
            s3db::delete_prefix(&**backend, "notes/").await.map(|_| ()),
            NOTES.delete(&**backend, &cipher(), "k").await.map(|_| ()),
            forget_key(&**backend, &ring, &old).await,
            forget_key_unchecked(&**backend, &ring, &old).await,
        ];
        for (call, said) in errors.into_iter().enumerate() {
            let Err(error) = said else {
                panic!("call {call} said that it was done")
            };
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "call {call}: {error:#}");
            assert!(format!("{error:#}").contains(NAME), "call {call}: {error:#}");
        }
    }
    assert!(fake.snapshot() == before);
}

/// Nothing was deleted, and another attempt may do it.
#[tokio::test]
async fn without_the_mode_a_bucket_that_does_not_say_has_nothing_deleted() {
    let asks = format!("GET {MARK}");
    for is_batch in [false, true] {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        fake.store("k", b"v");
        // All the attempts of the driver.
        for _ in 0..4 {
            fake.next(&asks, Mishap::Fail);
        }
        let keys = ["k".to_string()];
        if is_batch {
            let error = s3.delete_many(&keys).await.unwrap_err();
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
        } else {
            assert_eq!(s3.delete("k").await.unwrap().confirmed, 0);
        }
        assert_eq!(fake.keys(), ["k"]);

        fake.next(&asks, Mishap::Fail);
        let s3 = retrying(s3);
        let outcome = match is_batch {
            true => s3.delete_many(&keys).await,
            false => s3.delete("k").await,
        };
        assert_eq!(outcome.unwrap().confirmed, 1);
        assert_eq!(fake.keys(), [""; 0]);
        assert_eq!(fake.count(&asks), 4 + 2, "once it is known, it isn't asked again");
    }
}

/// Whether it is one of those can't be told, so nothing is written, and the next write asks again.
#[tokio::test]
async fn without_the_mode_a_bucket_that_does_not_say_is_not_written() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    // All the attempts of the driver.
    for _ in 0..4 {
        fake.next(&format!("GET {MARK}"), Mishap::Fail);
    }
    assert!(s3.put_cas("k", b"v".to_vec(), None).await.is_err());
    assert!(fake.keys().is_empty());
    create_plain(&*s3, "k").await;
    create_plain(&*s3, "l").await;
    assert_eq!(
        fake.count(&format!("GET {MARK}")),
        4 + 1,
        "once it is known, it isn't asked again"
    );

    // Credentials for some prefixes only were enough before.
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next(&format!("GET {MARK}"), Mishap::Answer(403, "AccessDenied"));
    create_plain(&*s3, "k").await;
    create_plain(&*s3, "l").await;
    assert_eq!(fake.count(&format!("GET {MARK}")), 1);
}

async fn create_plain(backend: &dyn Backend, key: &str) {
    assert_eq!(backend.put_cas(key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn every_opening_warns() {
    let fake = start().await;
    let warnings = Warnings::default();
    let guard = log_capture::set_default(warnings.clone());
    let _backends = [connect(&fake), connect(&fake), fake.connect()];
    drop(guard);
    let warnings = warnings.0.lock().unwrap();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(warnings.iter().all(|said| said.contains(NAME)), "{warnings:?}");
}

/// What makes every write safe is that a listing shows what was stored before, and a probe that is over doesn't
/// prove it: see `a_listing_that_is_late_once_loses_a_write`.
#[tokio::test(flavor = "multi_thread")]
async fn an_endpoint_that_does_not_do_what_ballots_rest_on_is_refused() {
    for (endpoint, says) in [
        (Endpoint::ListsNothing, "don't always show what was stored"),
        (Endpoint::ListsLate, "show"),
        (Endpoint::ListsDeleted, "after an object was deleted"),
        (Endpoint::IgnoresStartAfter, "begin where they are asked"),
        (Endpoint::ListsUnordered, "in the order of its bytes"),
    ] {
        let fake = start_as(endpoint).await;
        let s3 = connect(&fake);
        for _ in 0..2 {
            refused(&s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err(), says);
            refused(&s3.delete_cas("k", "\"v\"").await.unwrap_err(), says);
            refused(&s3.delete("k").await.unwrap_err(), says);
        }
        assert_eq!(
            fake.keys(),
            Vec::<String>::new(),
            "no mark, and nothing left of the probe"
        );
        assert_eq!(fake.count(&format!("PUT {PROBE}")) % 4, 0, "{}", fake.count("PUT "));
        let probed = fake.count("PUT ");
        assert!(s3.put_cas("k", b"v".to_vec(), None).await.is_err());
        assert_eq!(fake.count("PUT "), probed, "it is only found out once");
    }

    let fake = start().await;
    fake.gives_md5.store(false, Ordering::Relaxed);
    let error = connect(&fake).put_cas("k", b"v".to_vec(), None).await.unwrap_err();
    refused(&error, "isn't the MD5");
}

/// It says nothing of the endpoint, so the next write tries again.
#[tokio::test]
async fn a_probe_without_an_answer_writes_nothing_and_decides_nothing() {
    for request in ["PUT", "GET ", "POST", "HEAD"] {
        for mishap in [
            Mishap::Answer(403, "AccessDenied"),
            Mishap::CutRequest,
            Mishap::CutReply,
        ] {
            let fake = start().await;
            let s3 = connect(&fake);
            assert_eq!(read(&*s3, "k").await, None);
            let (pattern, nothing) = match request {
                "GET " => ("GET ".to_string(), 0),
                _ => (format!("{request} *"), 1),
            };
            for _ in 0..nothing {
                fake.next(&pattern, Mishap::Nothing);
            }
            fake.next(&pattern, mishap);
            match s3.put_cas("k", b"v".to_vec(), None).await {
                Ok(written) => assert_eq!(written, Cas::Ok),
                Err(error) => {
                    assert!(!deaths::said_by(&error), "{request}: {error:#}");
                    assert_eq!(ballots(&fake), Vec::<String>::new());
                    create(&*s3, "k", b"v").await;
                }
            }
            assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"v"[..]));
        }
    }
}

/// All the first writes of a backend wait for one probe.
#[tokio::test(flavor = "multi_thread")]
async fn a_backend_probes_once() {
    let fake = start().await;
    let s3 = connect(&fake);
    let writes = (0..8).map(|n| {
        let s3 = Arc::clone(&s3);
        async move { s3.put_cas(&format!("k{n}"), b"v".to_vec(), None).await.unwrap() }
    });
    let written = futures::future::join_all(writes).await;
    assert!(written.iter().all(|cas| *cas == Cas::Ok));
    assert_eq!(fake.count(&format!("PUT {PROBE}")), 16);
    assert_eq!(fake.count(&format!("PUT {MARK}")), 1);
}

/// Two that begin at the same time have to end up with the same mark.
#[tokio::test(flavor = "multi_thread")]
async fn several_can_be_the_first_of_a_bucket() {
    let fake = start().await;
    let writes = (0..4).map(|n| {
        let s3 = connect(&fake);
        async move { s3.put_cas(&format!("k{n}"), b"v".to_vec(), None).await.unwrap() }
    });
    let written = futures::future::join_all(writes).await;
    assert!(written.iter().all(|cas| *cas == Cas::Ok));
    assert_eq!(fake.keys().len(), 1 + 4 * 2);
}

/// Without the mode nothing tells it from any other endpoint that takes every overlapping write.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_mode_such_an_endpoint_is_still_refused() {
    let fake = start().await;
    let plain: S3Backend = match fake.config("") {
        BackendConfig::S3(params) => S3Backend::new(&params).unwrap(),
        other => panic!("{other:?}"),
    };
    let error = plain.put_cas("k", b"v".to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert_eq!(fake.keys(), Vec::<String>::new());
}

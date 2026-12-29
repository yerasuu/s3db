//! `Collection::find_hidden`: what can be told of the entries that a store leaves out of its
//! listings, and that what can't be told is never taken for good news.

use super::*;
use s3db::HiddenEntriesReport;

const NOTES: Collection = Collection::new("notes");
const PLAIN: Collection = Collection::new("notes").without_history();

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn put(s3: &dyn Backend, collection: &Collection, name: &str) {
    let put = collection.put(s3, &cipher(), name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// Stores the entry alone, as a version that didn't refuse such names did.
async fn store(s3: &dyn Backend, collection: &Collection, name: &str) {
    let key = collection.key(name).unwrap();
    assert_eq!(put_json(s3, &key, &1u32, None, &cipher()).await.unwrap(), Cas::Ok);
}

/// Each with the keys that would hide it.
fn at_risk(report: &HiddenEntriesReport) -> Vec<(&str, Vec<&str>)> {
    report
        .at_risk
        .iter()
        .map(|entry| {
            (
                entry.name.as_str(),
                entry.hidden_by.iter().map(String::as_str).collect(),
            )
        })
        .collect()
}

/// Requests that aren't reads.
fn writes(fake: &Fake) -> usize {
    fake.count("") - fake.count("GET ") - fake.count("HEAD ")
}

#[tokio::test]
async fn an_entry_that_a_new_one_would_hide_is_reported_before_and_after() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    store(s3, &NOTES, "par.json/kid").await;
    store(s3, &NOTES, "dir/other").await;

    let report = NOTES.find_hidden(s3, &[], Some(true)).await.unwrap();
    assert!(report.hidden.is_empty(), "{report:?}");
    assert_eq!(at_risk(&report), [("par.json/kid", vec!["notes/par.json"])]);
    assert!(!report.is_clean());

    put(s3, &NOTES, "par").await;
    assert_eq!(NOTES.list_names(s3).await.unwrap(), ["dir/other", "par"]);
    let before = writes(&fake);
    let report = NOTES
        .find_hidden(s3, &["par.json/kid", "par", "none.json/x"], None)
        .await;
    let report = report.unwrap();
    assert_eq!(report.hidden, ["par.json/kid"]);
    assert!(report.at_risk.is_empty(), "{report:?}");
    assert_eq!(report.store_hides, Some(true), "what it found shows it");
    assert_eq!(writes(&fake), before, "it only reads");
}

/// The store tells of a hidden entry to nobody who doesn't know its name.
#[tokio::test]
async fn finding_nothing_is_not_taken_for_there_being_nothing() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    store(s3, &NOTES, "par.json/kid").await;
    put(s3, &NOTES, "par").await;
    for (told, known) in [(Some(true), Some(true)), (None, None)] {
        let report = NOTES.find_hidden(s3, &[], told).await.unwrap();
        assert!(report.hidden.is_empty() && report.at_risk.is_empty(), "{report:?}");
        assert_eq!(report.store_hides, known);
        assert!(!report.is_clean());
    }
}

#[tokio::test]
async fn records_that_are_still_listed_tell_the_names() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    // Overwritten, so it has an archived version.
    store(s3, &NOTES, "par.json/kid").await;
    let (_, etag) = NOTES.get::<u32>(s3, &cipher(), "par.json/kid").await.unwrap();
    let again = NOTES.put(s3, &cipher(), "par.json/kid", &2u32, etag.as_deref()).await;
    assert_eq!(again.unwrap(), Cas::Ok);
    // With only the time it was created, or its deadline, under a parent without any.
    for (name, record) in [("two.json/kid", ".created"), ("three.json/a/b", ".expiry-at")] {
        store(s3, &NOTES, name).await;
        fake.store(&format!("notes/{record}/{name}.json"), b"sealed");
    }
    // The parts of a blob.
    store(s3, &NOTES, "four.json/file").await;
    fake.store("notes/.parts/four.json/file/00ab/0000", b"sealed");
    // Records of what isn't there, or that nobody here wrote.
    fake.store("notes/.created/gone.json/kid.json", b"sealed");
    fake.store("notes/.created/a//b.json", b"sealed");
    for parent in ["par", "two", "three", "four", "gone"] {
        put(s3, &PLAIN, parent).await;
    }

    let report = NOTES.find_hidden(s3, &[], Some(true)).await.unwrap();
    let hidden = ["four.json/file", "par.json/kid", "three.json/a/b", "two.json/kid"];
    assert_eq!(report.hidden, hidden);
}

/// On such a store a delete leaves a marker, which no listing nor read shows as an object
/// and which hides what is below just the same.
#[tokio::test]
async fn an_entry_below_a_deleted_one_is_found() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    store(s3, &NOTES, "par.json/kid").await;
    put(s3, &NOTES, "par").await;
    assert_eq!(NOTES.delete(s3, &cipher(), "par").await.unwrap(), PurgeState::Purged);
    assert!(NOTES.list_names(s3).await.unwrap().is_empty());
    let report = NOTES.find_hidden(s3, &["par.json/kid"], Some(true)).await.unwrap();
    assert_eq!(report.hidden, ["par.json/kid"]);
}

/// Hidden from those who list `notes/`, as a backup of the bucket does, or from all.
#[tokio::test]
async fn a_collection_below_the_key_of_an_entry_is_hidden_whole() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let right_below = Collection::new("notes/par.json");
    let deeper = Collection::new("notes/par.json/deep");
    for name in ["a", "b"] {
        store(s3, &right_below, name).await;
        store(s3, &deeper, name).await;
    }
    let (_, etag) = right_below.get::<u32>(s3, &cipher(), "a").await.unwrap();
    let again = right_below.put(s3, &cipher(), "a", &2u32, etag.as_deref()).await;
    assert_eq!(again.unwrap(), Cas::Ok);
    let report = deeper.find_hidden(s3, &[], Some(true)).await.unwrap();
    let above = vec!["notes/par.json"];
    assert_eq!(at_risk(&report), [("a", above.clone()), ("b", above)]);

    put(s3, &NOTES, "par").await;
    assert_eq!(deeper.list_names(s3).await.unwrap(), ["a", "b"]);
    let report = deeper.find_hidden(s3, &[], Some(true)).await.unwrap();
    assert_eq!(report.hidden, ["a", "b"]);
    // Its listing is empty, but not that of its archived versions.
    let report = right_below.find_hidden(s3, &["b"], Some(true)).await.unwrap();
    assert_eq!(report.hidden, ["a", "b"]);
}

#[tokio::test]
async fn what_would_hide_an_entry_depends_on_the_keys_of_the_collection() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let cfg = Collection::new_with_suffix("cfg", ".cfg");
    store(s3, &cfg, "a.cfg/b.json/c").await;
    store(s3, &cfg, "a.txt/b").await;
    let report = cfg.find_hidden(s3, &[], None).await.unwrap();
    let above = vec!["cfg/a.cfg", "cfg/a.cfg/b.json"];
    assert_eq!(at_risk(&report), [("a.cfg/b.json/c", above)]);

    let bare = Collection::new_with_suffix("bare", "");
    store(s3, &bare, "a/b").await;
    let report = bare.find_hidden(s3, &[], None).await.unwrap();
    assert_eq!(at_risk(&report), [("a/b", vec!["bare/a"])]);

    // With a hash prefix, `par` is above `par.json/kid` only if they share it.
    for buckets in [1, 65536] {
        let spread = Collection::new_owned(format!("spread{buckets}")).with_hash_prefix(buckets);
        store(s3, &spread, "par.json/kid").await;
        let report = spread.find_hidden(s3, &[], None).await.unwrap();
        let shares = spread
            .key("par.json/kid")
            .unwrap()
            .starts_with(&spread.key("par").unwrap());
        assert_eq!(report.at_risk.len(), usize::from(shares), "{report:?}");
        assert_eq!(shares, buckets == 1);
    }
}

#[tokio::test]
async fn there_is_nothing_to_check_where_nothing_is_hidden() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let s3 = s3.as_ref();
    store(s3, &NOTES, "par.json/kid").await;
    store(s3, &NOTES, "par").await;
    let before = fake.count("");
    let report = NOTES.find_hidden(s3, &["par.json/kid"], Some(false)).await.unwrap();
    assert!(report.is_clean() && report.hidden.is_empty() && report.at_risk.is_empty());
    assert_eq!(fake.count(""), before, "no request was needed");
    // Nor is anything called hidden for want of the answer.
    let report = NOTES.find_hidden(s3, &["par.json/kid"], None).await.unwrap();
    assert!(report.hidden.is_empty() && !report.is_clean(), "{report:?}");
}

#[tokio::test]
async fn names_that_no_entry_can_have_and_failures_are_errors() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    for name in ["", "../x", "a//b", ".history/a", "a\nb"] {
        for hides in [None, Some(false)] {
            let error = NOTES.find_hidden(s3, &[name], hides).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{name:?}");
        }
    }
    for prefix in ["", "a/", "../a", "a/./b"] {
        let collection = Collection::new_owned(prefix.to_string());
        let error = collection.find_hidden(s3, &[], None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{prefix:?}");
    }
    assert_eq!(fake.count(""), 0);

    let below_conf = Collection::new(".conf/accounts");
    assert!(below_conf.find_hidden(s3, &[], None).await.is_ok());
    // Every attempt of the SDK's.
    for _ in 0..4 {
        fake.next("GET ", Mishap::Fail);
    }
    assert!(NOTES.find_hidden(s3, &[], Some(true)).await.is_err());
}

/// Its output and exit code.
async fn inspect(fake: &Fake, args: &[&str]) -> (String, Option<i32>) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("s3.json");
    let settings = serde_json::json!({
        "driver": "s3", "bucket": "b", "access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret",
        "endpoint_url": format!("http://{}", fake.addr), "path_style": true, "allow_insecure_http": true,
    });
    std::fs::write(&config, settings.to_string()).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    command.arg("--config").arg(&config).arg("hidden").args(args);
    // Elsewhere, as the fake answers from this thread.
    let output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let output = output.await.unwrap();
    let text = [output.stdout, output.stderr].concat();
    (String::from_utf8(text).unwrap(), output.status.code())
}

#[tokio::test]
async fn the_shell_says_what_it_found_and_that_there_may_be_more() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    store(s3, &NOTES, "par.json/kid").await;
    let before = writes(&fake);
    let (text, code) = inspect(&fake, &["notes"]).await;
    assert!(
        text.contains("AT RISK par.json/kid: hidden by an object at notes/par.json"),
        "{text}"
    );
    assert!(text.contains("NOT CONCLUSIVE"), "{text}");
    assert_eq!(code, Some(1));

    store(s3, &NOTES, "par").await;
    let (text, code) = inspect(&fake, &["notes"]).await;
    assert!(
        text.contains("0 hidden, 0 at risk") && text.contains("--probe"),
        "{text}"
    );
    assert_eq!(code, Some(2), "nothing found isn't nothing there");
    assert_eq!(writes(&fake), before + 1, "only the entry stored here");

    let (text, code) = inspect(&fake, &["notes,suffix=.json", "--probe", "--name", "par.json/kid"]).await;
    assert!(
        text.contains("HIDDEN par.json/kid") && text.contains("NOT CONCLUSIVE"),
        "{text}"
    );
    assert_eq!(code, Some(1));
    assert!(
        !fake.keys().iter().any(|key| key.contains("probe")),
        "{:?}",
        fake.keys()
    );

    for wrong in [
        &["notes", "--nme", "a"][..],
        &["notes", "--name"],
        &["notes", "--name", "../a"],
        &[""],
    ] {
        let (text, code) = inspect(&fake, wrong).await;
        assert_eq!(code, Some(1), "{text}");
        assert!(!text.contains("CONCLUSIVE"), "{text}");
    }

    let (fake, _s3) = Fake::start(Endpoint::Aws).await;
    let (text, code) = inspect(&fake, &["notes", "--probe"]).await;
    assert!(text.contains("nothing to check"), "{text}");
    assert_eq!(code, Some(0));
}

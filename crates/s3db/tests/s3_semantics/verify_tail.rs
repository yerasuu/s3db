//! `s3db-inspect verify` of a database whose log it can't read to the end, and of one that others work on meanwhile.

use super::verify_reads::{PASSPHRASE, verify};
use super::*;
use s3db::CompressionStrategy;
use s3db::db::{Batch, Database, NewDatabase, Options};
use sha2::{Digest, Sha256};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(60);
const LOG: &str = "app/main/log/0000000000000000";

struct Seeded {
    fake: Arc<Fake>,
    cipher: s3db::Cipher,
    database: Database,
}

/// A database with a table.
async fn seeded() -> Seeded {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let cipher = s3db::bootstrap::get_or_create_cipher(s3.as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let own = s3db::bootstrap::get_or_create_cipher(s3.as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let new = NewDatabase::new(10).with_retention(10);
    let database = Database::open_or_create(s3, own.into(), "app/main", new, Options::default())
        .await
        .unwrap();
    database.create_table("t", WAIT).await.unwrap();
    Seeded { fake, cipher, database }
}

impl Seeded {
    /// Stores `value` at `key` as a record, a checkpoint or a `FORMAT` is stored there.
    fn forge(&self, key: &str, value: &serde_json::Value) {
        let plain = rmp_serde::to_vec_named(value).unwrap();
        let mut object = self.cipher.seal(key, &plain, CompressionStrategy::None).unwrap();
        let digest = Sha256::digest(&object);
        object.extend_from_slice(&digest);
        self.fake.store(key, &object);
    }

    async fn row(&self, value: Vec<u8>) {
        let mut batch = Batch::new();
        batch.put("t", "k", value);
        self.database.commit(batch, WAIT).await.unwrap();
    }

    /// Flushes and takes the SST away, returning its key.
    async fn lose_the_sst(&self) -> String {
        self.row(b"v".to_vec()).await;
        assert!(self.database.flush(WAIT).await.unwrap());
        let sst = of(&self.fake, "app/main/sst/").pop().unwrap();
        self.fake.objects.lock().unwrap().remove(&sst);
        sst
    }

    /// The key that the next record would take.
    fn next_record(&self) -> String {
        format!("{LOG}/{:04}", of(&self.fake, LOG).len() + 1)
    }
}

fn of(fake: &Fake, prefix: &str) -> Vec<String> {
    let keys = fake.keys().into_iter();
    keys.filter(|key| key.starts_with(prefix)).collect()
}

fn stored(fake: &Fake, key: &str) -> Vec<u8> {
    fake.objects.lock().unwrap()[key].0.clone()
}

#[track_caller]
fn assert_not_called_lost(text: &str, sst: &str) {
    assert!(text.contains(&format!("SKIP {sst}: not there")), "{text}");
    assert!(!text.contains(&format!("FAIL {sst}")), "{text}");
    assert!(!text.contains("restore it"), "{text}");
}

/// Nothing failed, and not everything was verified, which isn't a success either.
#[track_caller]
fn assert_incomplete(text: &str, is_ok: bool) {
    assert!(!is_ok && text.contains("INCOMPLETE: "), "{text}");
    assert!(!text.contains("FAIL "), "{text}");
}

/// A commit of a newer version may have dropped what isn't there.
#[tokio::test]
async fn nothing_is_called_lost_behind_a_record_of_a_newer_format() {
    let seeded = seeded().await;
    let sst = seeded.lose_the_sst().await;
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(!is_ok && text.contains(&format!("FAIL {sst}: missing")), "{text}");

    let newer = seeded.next_record();
    seeded.forge(&newer, &serde_json::json!({ "requires": 99, "new": true }));
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert_incomplete(&text, is_ok);
    assert!(text.contains(&format!("SKIP {newer}: of a newer format")), "{text}");
    assert_not_called_lost(&text, &sst);
}

#[tokio::test]
async fn nothing_is_called_lost_behind_a_record_that_cannot_be_read() {
    let seeded = seeded().await;
    let sst = seeded.lose_the_sst().await;
    let damaged = seeded.next_record();
    seeded.fake.store(&damaged, b"not what was stored");
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(!is_ok && text.contains(&format!("FAIL {damaged}: ")), "{text}");
    assert!(text.contains(&format!("SKIP {damaged}: it can't be read")), "{text}");
    assert_not_called_lost(&text, &sst);
}

#[tokio::test]
async fn a_database_of_a_newer_format_is_not_judged() {
    let seeded = seeded().await;
    let sst = seeded.lose_the_sst().await;
    let format = "app/main/FORMAT";
    seeded.forge(format, &serde_json::json!({ "format": 9 }));
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert_incomplete(&text, is_ok);
    assert!(
        text.contains(&format!("SKIP {format}: a database of format 9")),
        "{text}"
    );
    assert!(text.contains("SKIP app/main: the database has format 9"), "{text}");
    assert!(!text.contains(&sst) && !text.contains("restore"), "{text}");
}

/// As a trim deletes the checkpoints that two later ones make needless.
#[tokio::test]
async fn a_checkpoint_deleted_since_it_was_listed_is_no_failure() {
    let seeded = seeded().await;
    seeded.database.checkpoint().await.unwrap();
    seeded.row(b"v".to_vec()).await;
    seeded.database.checkpoint().await.unwrap();
    let older = of(&seeded.fake, "app/main/ckpt/").remove(0);
    seeded.fake.next(&format!("GET {older}"), Mishap::Vanish);
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(is_ok, "{text}");
    assert!(
        text.contains(&format!("SKIP {older}: deleted since it was listed")),
        "{text}"
    );
}

/// A record is never deleted, unlike the rest.
#[tokio::test]
async fn a_record_deleted_since_it_was_listed_is_a_failure() {
    let seeded = seeded().await;
    seeded.database.checkpoint().await.unwrap();
    assert!(seeded.database.flush(WAIT).await.unwrap() || of(&seeded.fake, LOG).len() == 1);
    let first = format!("{LOG}/0001");
    // After it was asked whether the log is trimmed.
    seeded.fake.next(&format!("GET {first}"), Mishap::Nothing);
    seeded.fake.next(&format!("GET {first}"), Mishap::Vanish);
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(!is_ok && text.contains(&format!("FAIL {first}")), "{text}");
}

/// A large batch has its rows in an object of its own until they are flushed, after which it may be deleted: here
/// both happen once `verify` has read the log, as it asks for the object.
#[tokio::test]
async fn an_object_dropped_and_deleted_while_verify_runs_is_not_called_lost() {
    let seeded = seeded().await;
    seeded.row(vec![7; 200 * 1024]).await;
    let data = of(&seeded.fake, "app/main/sst/").pop().unwrap();
    let flush = seeded.next_record();
    assert!(seeded.database.flush(WAIT).await.unwrap());
    let record = stored(&seeded.fake, &flush);
    {
        let mut objects = seeded.fake.objects.lock().unwrap();
        objects.remove(&flush);
        objects.remove(&data);
    }
    seeded.fake.next(&format!("GET {data}"), Mishap::StoreAt(flush, record));
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(is_ok, "{text}");
    assert!(!text.contains(&format!("FAIL {data}")), "{text}");
}

/// A log that is never flushed names no end of objects: what there is no room for is said.
#[tokio::test]
async fn the_names_that_there_is_no_room_for_are_told() {
    let seeded = seeded().await;
    let txns: Vec<_> = (0..(1 << 17) + 5)
        .map(|n| serde_json::json!({ "data": { "name": format!("x{n}") } }))
        .collect();
    let record = seeded.next_record();
    seeded.forge(
        &record,
        &serde_json::json!({ "requires": 1, "txns": txns, "edits": [] }),
    );
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(!is_ok);
    assert!(
        text.contains("SKIP app/main: more than 131072 objects with rows are named, and 5 of the names"),
        "{}",
        &text[text.len().saturating_sub(2000)..]
    );
    assert!(text.contains("131072 object(s) with rows of a database missing"));
}

/// Only the oldest two of all of them can be opened from, far more of them after.
#[tokio::test]
async fn a_checkpoint_behind_very_many_damaged_ones_is_found() {
    let seeded = seeded().await;
    for value in [b"a", b"b"] {
        seeded.row(value.to_vec()).await;
        assert!(seeded.database.flush(WAIT).await.unwrap());
        seeded.database.checkpoint().await.unwrap();
    }
    assert!(seeded.database.trim().await.unwrap() > 0);
    for n in 0..1001 {
        seeded
            .fake
            .store(&format!("app/main/ckpt/{:020}", 1000 + n), b"damaged");
    }
    let (text, is_ok) = verify(&seeded.fake, "").await;
    assert!(!is_ok, "the damaged ones are reported");
    assert!(
        !text.contains("no checkpoint"),
        "{}",
        &text[text.len().saturating_sub(2000)..]
    );
    assert!(
        !text.contains("instead of two"),
        "{}",
        &text[text.len().saturating_sub(2000)..]
    );
}

/// Its objects are copied before its records, so one that was left there looks like a database that lost its log.
#[tokio::test]
async fn what_a_database_that_is_being_adopted_lacks_is_not_called_lost() {
    let seeded = seeded().await;
    seeded.row(b"v".to_vec()).await;
    assert!(seeded.database.flush(WAIT).await.unwrap());
    for key in of(&seeded.fake, "app/main/") {
        let copy = key.replacen("app/main/", "app/copy/", 1);
        seeded.fake.store(&copy, &stored(&seeded.fake, &key));
    }
    let s3 = seeded.fake.connect();
    seeded
        .fake
        .next("PUT app/new/log/*", Mishap::Answer(403, "AccessDenied"));
    let adopted = Database::adopt(s3, Arc::new(seeded.cipher.clone()), "app/new", "app/copy", "app/main");
    adopted.await.unwrap_err();
    assert!(!of(&seeded.fake, "app/new/sst/").is_empty());

    // With its `FORMAT` among what is verified, and without.
    for prefix in ["app/new/", "app/new/sst/"] {
        let (text, is_ok) = verify(&seeded.fake, prefix).await;
        assert!(!is_ok, "{text}");
        assert_eq!(text.matches("FAIL ").count(), 1, "{text}");
        assert!(text.contains("FAIL app/new/FORMAT: "), "{text}");
        assert!(!text.contains("restore it"), "{text}");
    }
}

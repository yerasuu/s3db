//! What seals a whole bucket again in place leaves alone one that holds a database.

use super::store::{Fault, Op, Store, objects, put, redb};
use s3db::compat::{ApplyOptions, CheckOptions, Issue, Severity, Step, StepOutcome, apply, check};
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::{Backend, Cas, Cipher, Collection, CompressionStrategy, ErrorKind};
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

/// Listed before anything else here, so it would be the first one rewritten.
const NOTES: Collection = Collection::new("a-notes");
/// Its entries can have any name, `FORMAT` too.
const BARE: Collection = Collection::new_with_suffix("some/bare", "");
const REMNANT: &[u8] = b"s3db remnant 1\n\0";
const UNIQUE: &str = "00000000000000000007-0123456789abcdef0123456789abcdef";

/// A bucket with an entry, and with the key it is under about to be retired.
struct Bucket {
    db: Arc<dyn Backend>,
    ring: KeyRing,
    first_key: String,
    _dir: TempDir,
}

impl Bucket {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        let ring = get_or_create_keyring(db.as_ref(), "p1", &HashMap::new()).await.unwrap();
        let bucket = Bucket {
            first_key: ring.active_key_id().to_string(),
            db,
            ring,
            _dir: dir,
        };
        let created = NOTES
            .put(bucket.db.as_ref(), &bucket.cipher(), "one", &1u32, None)
            .await;
        assert_eq!(created.unwrap(), Cas::Ok);
        bucket
    }

    fn cipher(&self) -> Cipher {
        self.ring.cipher().unwrap()
    }

    async fn put_sealed(&self, key: &str, plain: &[u8]) {
        let sealed = self.cipher().seal(key, plain, CompressionStrategy::None).unwrap();
        put(self.db.as_ref(), key, &sealed).await;
    }

    async fn create_database(&self, root: &str) {
        let (db, cipher) = (Arc::clone(&self.db), Arc::new(self.cipher()));
        Database::open_or_create(
            db,
            cipher,
            root,
            NewDatabase::new(10).with_retention(10),
            Options::default(),
        )
        .await
        .unwrap();
    }

    async fn rotate(&mut self) {
        rotate(self.db.as_ref(), &mut self.ring, "p2").await.unwrap();
    }

    /// Neither of the two that seal again changes anything, and both say where the database is.
    async fn assert_left_alone(&mut self, root: &str) {
        self.rotate().await;
        let before = objects(self.db.as_ref()).await;
        let named = format!("{root:?}");

        let error = reencrypt(self.db.as_ref(), &self.ring, u64::MAX).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(format!("{error:#}").contains(&named), "{error:#}");

        let options = ApplyOptions::default().with_steps([Step::ResealOlderFormats]);
        let report = apply(self.db.as_ref(), &self.cipher(), &options).await.unwrap();
        let outcome = report.outcome(Step::ResealOlderFormats);
        assert!(matches!(outcome, Some(StepOutcome::Refused { .. })), "{outcome:?}");
        let checked = check(self.db.as_ref(), Some(&self.cipher()), &CheckOptions::default())
            .await
            .unwrap();
        for found in [report.blocked_by, checked.blockers().cloned().collect()] {
            let [blocker] = &found[..] else {
                panic!("{named}: {found:?}");
            };
            assert_eq!((blocker.issue, blocker.count), (Issue::NewEngineDatabase, 1));
            assert!(blocker.examples[0].starts_with(&format!("{root}/")), "{blocker:?}");
        }
        assert_eq!(objects(self.db.as_ref()).await, before, "{named}");
    }
}

#[tokio::test]
async fn a_bucket_with_a_database_is_not_sealed_again() {
    for root in ["app/main", "a", "log", "FORMAT", "1/2/3/4/5/6/7/8"] {
        let mut bucket = Bucket::new().await;
        bucket.create_database(root).await;
        bucket.assert_left_alone(root).await;
        let (db, cipher) = (Arc::clone(&bucket.db), Arc::new(bucket.cipher()));
        Database::open(db, cipher, root, Options::default()).await.unwrap();
    }
}

#[tokio::test]
async fn neither_is_one_with_what_is_left_of_a_database() {
    for key in [
        "log/0000000000000000/0001",
        "log/0000000000000012/3456",
        "ckpt/00000000000000000007",
        &format!("sst/{UNIQUE}.sst"),
        &format!("blob/{UNIQUE}"),
    ] {
        for root in ["app/main", "log"] {
            let mut bucket = Bucket::new().await;
            bucket.put_sealed(&format!("{root}/{key}"), b"whatever it holds").await;
            bucket.assert_left_alone(root).await;
        }
    }
    let mut bucket = Bucket::new().await;
    put(bucket.db.as_ref(), "app/main/log/0000000000000000/0001", REMNANT).await;
    bucket.assert_left_alone("app/main").await;
}

#[tokio::test]
async fn a_format_that_may_be_of_a_database_is_taken_for_one() {
    #[derive(serde::Serialize)]
    struct Newer {
        format: u32,
        unheard_of: bool,
    }
    let newer = rmp_serde::to_vec_named(&Newer {
        format: 9,
        unheard_of: true,
    });
    let mut bucket = Bucket::new().await;
    bucket.put_sealed("app/main/FORMAT", &newer.unwrap()).await;
    bucket.assert_left_alone("app/main").await;

    let mut bucket = Bucket::new().await;
    put(bucket.db.as_ref(), "app/main/FORMAT", b"sealed under a key nobody has").await;
    bucket.assert_left_alone("app/main").await;
}

#[tokio::test]
async fn nothing_changes_if_a_format_cannot_be_read() {
    let mut bucket = Bucket::new().await;
    bucket.create_database("app/main").await;
    bucket.rotate().await;
    let before = objects(bucket.db.as_ref()).await;
    let store = Store::over(&bucket.db);
    store.next(Op::Get, "app/main/FORMAT", Fault::Fail);

    reencrypt(store.as_ref(), &bucket.ring, u64::MAX).await.unwrap_err();
    assert!(!store.has_faults());
    assert_eq!(objects(bucket.db.as_ref()).await, before);
}

not_over_ballots! {
    "forget_key can't be done yet over ballots (docs/s3db-slot-arbitration.md, step 9)",
#[tokio::test]
async fn keys_that_only_look_like_those_of_a_database_are_sealed_again() {
    let mut bucket = Bucket::new().await;
    let (db, cipher) = (Arc::clone(&bucket.db), bucket.cipher());
    for name in ["FORMAT", "log/FORMAT"] {
        let created = BARE.put(db.as_ref(), &cipher, name, &"an entry", None).await;
        assert_eq!(created.unwrap(), Cas::Ok);
    }
    let not_of_one = [
        // No database can be at these roots, or there is none.
        "FORMAT".to_string(),
        "a.b/FORMAT".to_string(),
        "a.b/log/0000000000000000/0001".to_string(),
        "log/0000000000000000/0001".to_string(),
        format!("sst/{UNIQUE}.sst"),
        // Of a table, a log or an index of the application.
        "table/sst/1760000000000-0123456789abcdef.sst".to_string(),
        "app/log/2026/0001".to_string(),
        "app/log/0000000000000000/0001.json".to_string(),
        "app/ckpt/7".to_string(),
        format!("app/blob/{UNIQUE}.json"),
        format!("app/other/{UNIQUE}"),
    ];
    for key in &not_of_one {
        bucket.put_sealed(key, b"something else").await;
    }
    bucket.rotate().await;
    // All but `.conf/encryption.json`.
    let sealed = objects(db.as_ref()).await.len() - 1;

    let checked = check(db.as_ref(), Some(&bucket.cipher()), &CheckOptions::default()).await;
    assert_eq!(checked.unwrap().of(Issue::NewEngineDatabase).count(), 0);
    let report = reencrypt(db.as_ref(), &bucket.ring, u64::MAX).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.rewritten, sealed as u64);
    forget_key(db.as_ref(), &bucket.ring, &bucket.first_key).await.unwrap();
}
}

not_over_ballots! {
    "forget_key can't be done yet over ballots (docs/s3db-slot-arbitration.md, step 9)",
#[tokio::test]
async fn a_key_that_a_database_needs_is_not_forgotten() {
    let record = "app/main/log/0000000000000000/0001";
    for remnant in [false, true] {
        let mut bucket = Bucket::new().await;
        match remnant {
            false => bucket.put_sealed(record, b"a record").await,
            true => put(bucket.db.as_ref(), record, REMNANT).await,
        }
        bucket.rotate().await;
        // So that only the record is left to refuse for.
        let db = bucket.db.as_ref();
        delete_under(db, "a-notes/").await;

        let error = forget_key(db, &bucket.ring, &bucket.first_key).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
        let message = format!("{error:#}");
        for part in ["\"app/main\"", "keep the retired passphrase"] {
            assert!(message.contains(part), "{message}");
        }
        // It refuses this bucket.
        assert!(!message.contains("run reencrypt"), "{message}");
        delete_under(db, record).await;
        forget_key(db, &bucket.ring, &bucket.first_key).await.unwrap();
    }
}
}

not_over_ballots! {
    "forget_key can't be done yet over ballots (docs/s3db-slot-arbitration.md, step 9)",
/// The object of a large transaction is made of parts, and any of them may need the key.
#[tokio::test]
async fn nor_is_one_that_only_a_large_transaction_needs() {
    let timeout = std::time::Duration::from_secs(60);
    let mut bucket = Bucket::new().await;
    bucket.create_database("app/main").await;
    let cipher = Arc::new(bucket.cipher());
    let opened = Database::open(Arc::clone(&bucket.db), cipher, "app/main", Options::default()).await;
    let database = opened.unwrap();
    database.create_table("t", timeout).await.unwrap();
    let mut batch = Batch::new();
    for key in ["a", "b", "c"] {
        batch.put("t", key, vec![7; 64 * 1024]);
    }
    database.commit(batch, timeout).await.unwrap();
    bucket.assert_left_alone("app/main").await;

    let db = bucket.db.as_ref();
    for prefix in ["a-notes/", "app/main/FORMAT", "app/main/log/"] {
        delete_under(db, prefix).await;
    }
    assert_eq!(db.list_prefix("app/").await.unwrap().len(), 1);
    let error = forget_key(db, &bucket.ring, &bucket.first_key).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(format!("{error:#}").contains("\"app/main\""), "{error:#}");
    delete_under(db, "app/main/sst/").await;
    forget_key(db, &bucket.ring, &bucket.first_key).await.unwrap();
}
}

/// Each counts once, however many objects it has.
#[tokio::test]
async fn a_check_counts_databases_and_writes_nothing() {
    let bucket = Bucket::new().await;
    for root in ["app/main", "other"] {
        bucket.create_database(root).await;
        for record in 1..4 {
            bucket
                .put_sealed(&format!("{root}/log/{:016}/{record:04}", 0), b"a record")
                .await;
        }
    }
    bucket.create_database("empty").await;
    let before = objects(bucket.db.as_ref()).await;

    // Without a cipher a `FORMAT` can't be told from an entry with that name.
    for (cipher, count) in [(Some(bucket.cipher()), 3), (None, 2)] {
        let checked = check(bucket.db.as_ref(), cipher.as_ref(), &CheckOptions::default())
            .await
            .unwrap();
        let found: Vec<_> = checked.of(Issue::NewEngineDatabase).collect();
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!((found[0].count, found[0].severity), (count, Severity::Blocker));
        assert_eq!((found[0].scope.as_str(), found[0].fixed_by), ("", None));
        assert!(!checked.is_clean());
    }
    assert_eq!(objects(bucket.db.as_ref()).await, before);
}

not_over_ballots! {
    "forget_key can't be done yet over ballots (docs/s3db-slot-arbitration.md, step 9)",
/// What is left of its records is under a key like anything else.
#[tokio::test]
async fn a_key_that_a_trimmed_database_never_used_can_be_forgotten() {
    const WAIT: std::time::Duration = std::time::Duration::from_secs(60);
    for is_used in [false, true] {
        let mut bucket = Bucket::new().await;
        if !is_used {
            bucket.rotate().await;
        }
        let (db, cipher) = (Arc::clone(&bucket.db), Arc::new(bucket.cipher()));
        let database = Database::open_or_create(
            db,
            cipher,
            "app/main",
            NewDatabase::new(10).with_retention(10),
            Options::default(),
        );
        let database = database.await.unwrap();
        database.create_table("t", WAIT).await.unwrap();
        let mut batch = s3db::db::Batch::new();
        batch.put("t", "k", "v");
        database.commit(batch, WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        database.checkpoint().await.unwrap();
        super::checkpoint::another_checkpoint(&database).await;
        assert_eq!(database.trim().await.unwrap(), 2);
        delete_under(bucket.db.as_ref(), "a-notes/").await;
        if is_used {
            bucket.assert_left_alone("app/main").await;
        }

        let usage = scan_key_usage(bucket.db.as_ref(), &bucket.ring, &bucket.first_key, "app/main/log/");
        let usage = usage.await.unwrap();
        assert_eq!(usage.unreadable, Vec::<String>::new());
        assert_eq!(
            (usage.checked, usage.still_encrypted_under_this_key),
            (4, if is_used { 4 } else { 0 })
        );
        let checkpoints = scan_key_usage(bucket.db.as_ref(), &bucket.ring, &bucket.first_key, "app/main/ckpt/");
        let checkpoints = checkpoints.await.unwrap();
        assert_eq!((checkpoints.unreadable.total(), checkpoints.checked), (0, 2));
        let forgotten = forget_key(bucket.db.as_ref(), &bucket.ring, &bucket.first_key).await;
        match is_used {
            true => assert_eq!(ErrorKind::of(&forgotten.unwrap_err()), ErrorKind::Conflict),
            false => forgotten.unwrap(),
        }
    }
}
}

async fn delete_under(db: &dyn Backend, prefix: &str) {
    let listed = db.list_prefix(prefix).await.unwrap();
    let keys: Vec<String> = listed.into_iter().map(|(key, _)| key).collect();
    db.delete_many(&keys).await.unwrap().ensure_complete().unwrap();
}

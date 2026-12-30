//! Drives the `s3db-inspect` binary the way an operator would: as a process,
//! against a real encrypted bucket on disk. A library-level test of the same
//! functions would miss what actually matters about a CLI — that the argument
//! parsing, the passphrase-from-environment rule, and the exit codes behave.
//!
//! Most tests use `LocalEngine::Files` (deprecated) because they damage or add
//! single objects behind the driver's back, which takes one file per key.
#![allow(deprecated)]

use s3db::{Backend, Cas, Collection, LocalBackend, LocalEngine, LocalParams};
use std::process::Command;

const PASSPHRASE: &str = "cli test passphrase";
const WIDGETS: Collection = Collection::new("widgets");

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct Widget {
    count: u32,
}

fn backend(root: &std::path::Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Files,
    ))
}

/// A bucket with three widgets and a schema baseline.
async fn seeded(root: &std::path::Path) {
    let backend = backend(root);
    let cipher = s3db::bootstrap::get_or_create_cipher(&backend, PASSPHRASE)
        .await
        .unwrap();
    for n in 0..3u32 {
        assert_eq!(
            WIDGETS
                .put(&backend, &cipher, &format!("w{n}"), &Widget { count: n }, None)
                .await
                .unwrap(),
            Cas::Ok
        );
    }
    s3db::migrate::baseline(&backend, &cipher, &WIDGETS, 2, "cli test")
        .await
        .unwrap();
}

struct Output {
    stdout: String,
    stderr: String,
    success: bool,
    code: Option<i32>,
}

fn run(root: &std::path::Path, passphrase: Option<&str>, args: &[&str]) -> Output {
    run_with(root, passphrase, None, args)
}

/// `retired` is what `S3DB_RETIRED_PASSPHRASES` holds.
fn run_with(root: &std::path::Path, passphrase: Option<&str>, retired: Option<&str>, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    match retired {
        Some(value) => command.env("S3DB_RETIRED_PASSPHRASES", value),
        None => command.env_remove("S3DB_RETIRED_PASSPHRASES"),
    };
    command.arg("--local").arg(root).args(args);
    match passphrase {
        Some(value) => command.env("S3DB_PASSPHRASE", value),
        None => command.env_remove("S3DB_PASSPHRASE"),
    };
    let out = command.output().expect("running s3db-inspect");
    Output {
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        success: out.status.success(),
        code: out.status.code(),
    }
}

#[tokio::test]
async fn lists_counts_and_decrypts() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;

    let ls = run(dir.path(), Some(PASSPHRASE), &["ls", ""]);
    assert!(ls.success, "{}", ls.stderr);
    assert!(ls.stdout.contains("widgets/w1.json"), "{}", ls.stdout);
    assert!(ls.stdout.contains("8 object(s)"), "{}", ls.stdout);

    // Three widgets, when each was created, and the schema.
    let count = run(dir.path(), Some(PASSPHRASE), &["count", "widgets/"]);
    assert!(count.stdout.starts_with("7 object(s)"), "{}", count.stdout);

    let names = run(dir.path(), Some(PASSPHRASE), &["names", "widgets"]);
    assert_eq!(
        names.stdout, "w0\nw1\nw2\n3 entry name(s)\n",
        "the collection's own bookkeeping must not appear as an entry"
    );

    let get = run(dir.path(), Some(PASSPHRASE), &["get", "widgets/w1.json"]);
    assert!(get.stdout.contains("\"count\": 1"), "{}", get.stdout);

    let schema = run(dir.path(), Some(PASSPHRASE), &["schema", "widgets"]);
    assert!(schema.stdout.contains("version: 2"), "{}", schema.stdout);
}

/// A `local` bucket is known to list everything, so nothing is asked of it by writing.
#[tokio::test]
async fn hidden_has_nothing_to_check_in_a_local_bucket() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let hidden = run(dir.path(), None, &["hidden", "widgets"]);
    assert!(hidden.success, "{}", hidden.stderr);
    assert!(hidden.stdout.contains("nothing to check"), "{}", hidden.stdout);
}

/// The engine is a property of the directory, and an operator mid-incident may
/// not know which one it has.
#[tokio::test]
async fn local_reads_a_redb_directory() {
    let dir = tempfile::tempdir().unwrap();
    let redb = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Redb,
    ));
    let cipher = s3db::bootstrap::get_or_create_cipher(&redb, PASSPHRASE).await.unwrap();
    assert_eq!(
        WIDGETS
            .put(&redb, &cipher, "w1", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let while_open = run(dir.path(), None, &["names", "widgets"]);
    assert_eq!(while_open.stdout, "w1\n1 entry name(s)\n", "{}", while_open.stderr);

    drop(redb);
    let get = run(dir.path(), Some(PASSPHRASE), &["get", "widgets/w1.json"]);
    assert!(get.stdout.contains("\"count\": 1"), "{}{}", get.stdout, get.stderr);
}

/// The name of a hashed index entry doesn't say its value, so it is told apart from
/// what was stored.
#[tokio::test]
async fn an_entry_of_a_hashed_index_shows_what_was_stored_and_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::get_or_create_cipher(&backend, PASSPHRASE)
        .await
        .unwrap();
    let hasher = s3db::IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    let emails = s3db::SecondaryIndex::new("widgets.index", "email", s3db::Segment::Hashed(hasher));
    let widget = Widget { count: 7 };
    assert!(
        emails
            .claim_once(&backend, &cipher, "ana@example.org\u{1b}[2J", &widget)
            .await
            .unwrap()
    );
    let key = emails.key("ana@example.org\u{1b}[2J").unwrap();

    let get = run(dir.path(), Some(PASSPHRASE), &["get", &key]);
    assert!(get.success, "{}", get.stderr);
    assert!(get.stdout.contains("\"count\": 7"), "{}", get.stdout);
    assert!(get.stderr.contains("ana@example.org"), "{}", get.stderr);
    assert!(!get.stderr.contains('\u{1b}'), "{}", get.stderr);
}

/// The encryption config is unencrypted plain JSON on purpose — the one object
/// meant to be read by hand during an incident, which is what this tool is for.
#[tokio::test]
async fn reads_the_plain_encryption_config() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;

    let out = run(dir.path(), Some(PASSPHRASE), &["get", ".conf/encryption.json"]);

    assert!(out.success, "{}", out.stderr);
    assert!(out.stdout.contains("\"salt\""), "{}", out.stdout);
}

#[tokio::test]
async fn verify_passes_clean_and_fails_on_a_corrupted_object() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;

    let clean = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(clean.success, "{}", clean.stderr);
    assert!(clean.stdout.contains("0 failed"), "{}", clean.stdout);

    std::fs::write(dir.path().join("widgets/w2.json"), b"garbage").unwrap();
    let corrupted = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);

    assert!(!corrupted.success, "a failed verify must exit nonzero, for cron and CI");
    assert!(
        corrupted.stdout.contains("FAIL widgets/w2.json"),
        "{}",
        corrupted.stdout
    );
    assert!(corrupted.stdout.contains("1 failed"), "{}", corrupted.stdout);
}

/// A mistyped path must fail, never become a freshly initialized bucket whose
/// encryption config this command wrote.
#[tokio::test]
async fn refuses_an_unbootstrapped_bucket_and_leaves_it_untouched() {
    let dir = tempfile::tempdir().unwrap();

    let out = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);

    assert!(!out.success);
    assert!(out.stderr.contains("never bootstrapped"), "{}", out.stderr);
    // The read this refusal takes along the way now locks the key it looked
    // for (`get` takes a shared lock too, see `local::files::lock_key`'s own
    // doc for why) -- an empty `.s3dblock` sidecar and the directory that
    // holds it are the harmless cost of that, not a bucket config. The
    // actual invariant this test guards is narrower: the encryption config
    // a real bootstrap would have written must not exist.
    assert!(
        !dir.path().join(s3db::bootstrap::ENCRYPTION_META_KEY).exists(),
        "must never write a bucket's encryption config just from being asked to read it"
    );
}

#[tokio::test]
async fn the_passphrase_comes_only_from_the_environment() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;

    let missing = run(dir.path(), None, &["get", "widgets/w1.json"]);
    assert!(!missing.success);
    assert!(missing.stderr.contains("S3DB_PASSPHRASE"), "{}", missing.stderr);

    let wrong = run(dir.path(), Some("not it"), &["get", "widgets/w1.json"]);
    assert!(!wrong.success);

    // A listing needs no passphrase at all: a scan shouldn't fail for want of
    // a secret it never uses.
    let ls = run(dir.path(), None, &["ls", "widgets/"]);
    assert!(ls.success, "{}", ls.stderr);
}

#[tokio::test]
async fn rm_needs_explicit_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;

    let refused = run(dir.path(), Some(PASSPHRASE), &["rm", "widgets/w1.json"]);
    assert!(!refused.success);
    assert!(refused.stderr.contains("--yes"), "{}", refused.stderr);
    assert!(
        backend(dir.path()).get("widgets/w1.json").await.unwrap().1.is_some(),
        "the object must still be there"
    );

    let confirmed = run(dir.path(), Some(PASSPHRASE), &["rm", "widgets/w1.json", "--yes"]);
    assert!(confirmed.success, "{}", confirmed.stderr);
    assert!(backend(dir.path()).get("widgets/w1.json").await.unwrap().1.is_none());
}

/// Without one of its objects a database is lost, or worse, opens without part of what it had.
#[tokio::test]
async fn rm_leaves_the_objects_of_a_database_alone() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    let objects = [
        "app/main/FORMAT",
        "app/main/log/0000000000000000/0001",
        "app/main/ckpt/00000000000000000007",
        "app/main/blob/00000000000000000007-0123456789abcdef0123456789abcdef",
    ];
    // What every `FORMAT` begins with: a map with the number of its format.
    let format = b"\x81\xa6format\x01";
    for key in objects {
        let sealed = sealed_whole(&cipher, key, format);
        assert_eq!(bucket.put_cas(key, sealed, None).await.unwrap(), Cas::Ok);
    }
    for key in objects {
        let refused = run(dir.path(), Some(PASSPHRASE), &["rm", key, "--yes"]);
        assert!(!refused.success, "{key}");
        assert!(refused.stderr.contains("\"app/main\""), "{}", refused.stderr);
        assert!(bucket.get(key).await.unwrap().1.is_some(), "{key}");
    }
}

/// A collection that adds nothing to its names can have an entry called so.
#[tokio::test]
async fn rm_deletes_an_entry_called_format_with_the_key_that_tells_what_it_is() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    let bare = Collection::new_with_suffix("app", "");
    let created = bare.put(&bucket, &cipher, "FORMAT", &Widget { count: 1 }, None).await;
    assert_eq!(created.unwrap(), Cas::Ok);

    let refused = run(dir.path(), None, &["rm", "app/FORMAT", "--yes"]);
    assert!(!refused.success);
    assert!(refused.stderr.contains("S3DB_PASSPHRASE"), "{}", refused.stderr);
    assert!(bucket.get("app/FORMAT").await.unwrap().1.is_some());

    let deleted = run(dir.path(), Some(PASSPHRASE), &["rm", "app/FORMAT", "--yes"]);
    assert!(deleted.success, "{}", deleted.stderr);
    assert!(bucket.get("app/FORMAT").await.unwrap().1.is_none());
}

/// A bare 0 reads as leftovers that are safe to delete.
#[tokio::test]
async fn names_says_that_a_prefix_holds_a_database() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let keys = [
        "app/main/FORMAT",
        "app/main/log/0000000000000000/0001",
        "created/FORMAT",
    ];
    for key in keys {
        assert_eq!(bucket.put_cas(key, vec![0], None).await.unwrap(), Cas::Ok);
    }

    for prefix in ["app", "app/main", "app/main/log/"] {
        let out = run(dir.path(), None, &["names", prefix]);
        assert!(out.success, "{}", out.stderr);
        assert!(out.stdout.starts_with("0 entry name(s)\n"), "{}", out.stdout);
        assert!(
            out.stdout.contains("database of s3db::db at \"app/main\""),
            "{prefix}: {}",
            out.stdout
        );
    }
    // Without anything else, a `FORMAT` can't be told by its name from an entry.
    let out = run(dir.path(), None, &["names", "created"]);
    assert!(out.stdout.contains("\"created/FORMAT\""), "{}", out.stdout);
    let none = run(dir.path(), None, &["names", "nothing"]);
    assert_eq!(none.stdout, "0 entry name(s)\n");
}

/// A trimmed record keeps a header in the clear, and is sealed under a name of its own.
#[tokio::test]
async fn verify_opens_what_a_trimmed_record_leaves() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    // Of a database that was destroyed, or it would need a checkpoint.
    let format = sealed_whole(&cipher, "app/main/FORMAT", b"\x81\xa6format\x02");
    let stored = bucket.put_cas("app/main/FORMAT", format, None).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    let key = "app/main/log/0000000000000000/0001";
    let mut remnant = b"s3db remnant 1\n\0".to_vec();
    let sealed = cipher.seal(&format!("{key}#remnant"), b"\x80", s3db::CompressionStrategy::None);
    remnant.extend(sealed.unwrap());
    let remnant = digested(remnant);
    assert_eq!(bucket.put_cas(key, remnant.clone(), None).await.unwrap(), Cas::Ok);

    let healthy = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(healthy.success, "{}", healthy.stdout);

    // The header proves nothing: at another position it doesn't open.
    let moved = "app/main/log/0000000000000000/0002";
    assert_eq!(bucket.put_cas(moved, remnant, None).await.unwrap(), Cas::Ok);
    let damaged = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(!damaged.success);
    assert!(damaged.stdout.contains(&format!("FAIL {moved}")), "{}", damaged.stdout);
    assert!(damaged.stdout.contains("1 failed to decrypt"), "{}", damaged.stdout);
}

/// The same with one that was trimmed by the library.
#[tokio::test]
async fn verify_passes_a_database_that_was_trimmed() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    flushed_database(dir.path(), cipher.clone()).await;
    let database = Database::open(redb(dir.path()), cipher.into(), "app/main", Options::default());
    let database = database.await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    // It keeps two of them, and goes by the older one.
    database
        .create_table("u", std::time::Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 4);
    assert_eq!(database.trim().await.unwrap(), 2);
    drop(database);

    let out = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(out.success, "{}{}", out.stdout, out.stderr);
    // `FORMAT`, two remnants, two records, two checkpoints and the SST.
    assert!(out.stdout.contains("0 failed"), "{}", out.stdout);
    assert!(!out.stdout.contains("SKIP"), "{}", out.stdout);
}

#[tokio::test]
async fn an_unknown_command_explains_itself() {
    let dir = tempfile::tempdir().unwrap();
    let out = run(dir.path(), None, &["frobnicate"]);
    assert!(!out.success);
    assert!(out.stderr.contains("usage:"), "{}", out.stderr);
    assert!(out.stderr.contains("\ncommands:\n"), "as written: {}", out.stderr);
}

/// Objects that are not one sealed blob are healthy too: an SSTable seals each
/// block on its own, a large object is sealed in chunks, and a `files`
/// directory holds leftovers and possibly a `redb` database next to its keys.
#[tokio::test]
async fn verify_passes_a_bucket_with_tables_large_objects_and_leftovers() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = dir.path().join("bucket");
    seeded(&bucket).await;
    let sstable = flushed_table(&bucket, &dir.path().join("t.wal")).await;

    let files = backend(&bucket);
    let cipher = s3db::bootstrap::open_cipher(&files, PASSPHRASE).await.unwrap();
    let plain = dir.path().join("plain");
    let sealed = dir.path().join("sealed");
    std::fs::write(&plain, vec![7u8; 4096]).unwrap();
    cipher.seal_stream("packs/one", &plain, &sealed).await.unwrap();
    assert_eq!(
        files
            .put_cas("packs/one", std::fs::read(&sealed).unwrap(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    std::fs::write(bucket.join("widgets/.s3db-tmp-Ab12Cd"), b"half a write").unwrap();
    std::fs::write(bucket.join("s3db.redb"), b"not a sealed object").unwrap();

    let clean = run(&bucket, Some(PASSPHRASE), &["verify", ""]);
    // The large object wasn't looked at, which a script must not take for verified.
    assert_eq!(clean.code, Some(2), "{}{}", clean.stdout, clean.stderr);
    assert!(clean.stdout.contains("0 failed"), "{}", clean.stdout);
    assert!(clean.stdout.contains("SKIP packs/one"), "{}", clean.stdout);
    assert!(
        clean.stdout.contains("INCOMPLETE: 1 of the skipped were not verified"),
        "{}",
        clean.stdout
    );

    // Still a check, not a pass for anything named like a table: one flipped
    // byte in any block, or a lost tail, has to be reported.
    let healthy = std::fs::read(bucket.join(&sstable)).unwrap();
    let mut flipped = healthy.clone();
    flipped[healthy.len() / 2] ^= 1;
    let truncated = healthy[..healthy.len() - 9].to_vec();
    for damaged in [flipped, truncated] {
        std::fs::write(bucket.join(&sstable), damaged).unwrap();
        let out = run(&bucket, Some(PASSPHRASE), &["verify", ""]);
        assert!(!out.success, "{}", out.stdout);
        assert!(out.stdout.contains(&format!("FAIL {sstable}")), "{}", out.stdout);
        assert!(out.stdout.contains("1 failed"), "{}", out.stdout);
    }
}

/// What a check of the store couldn't delete is no damage, but only if it is that.
#[tokio::test]
async fn verify_passes_over_what_a_check_of_the_store_left_behind() {
    let dir = tempfile::tempdir().unwrap();
    s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let id = "0123456789abcdef0123456789abcdef";
    let witness = format!("app/main/log/\u{10fffd}s3db-listing-witness-{id}");
    let probes = [
        (witness.clone(), "s3db listing witness"),
        (format!(".conf/s3-delete-probe/{id}/below"), "s3db listing probe"),
        (
            format!(".conf/s3-delete-probe/{id}"),
            "s3db conditional delete probe, writer 1 of round 0",
        ),
        (
            format!(".conf/s3-delete-probe/put-{id}"),
            "s3db conditional write probe",
        ),
    ];
    for (key, body) in &probes {
        store_new(dir.path(), key, body.as_bytes().to_vec()).await;
    }
    let out = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(out.success, "{}{}", out.stdout, out.stderr);
    assert!(out.stdout.contains("4 skipped"), "{}", out.stdout);

    for (key, _) in &probes {
        store(dir.path(), key, b"something else".to_vec()).await;
    }
    store_new(dir.path(), "widgets/a", b"s3db listing witness".to_vec()).await;
    let out = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(!out.success, "{}", out.stdout);
    assert!(out.stdout.contains("5 failed"), "{}", out.stdout);
}

/// A length in a validly sealed index that reaches far past the object. On 32 bits, adding it to the block's offset
/// overflows; on 64 bits it is only out of bounds.
#[tokio::test]
async fn verify_reports_a_forged_block_length_as_damage() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = dir.path().join("bucket");
    seeded(&bucket).await;
    let sstable = flushed_table(&bucket, &dir.path().join("t.wal")).await;
    let cipher = s3db::bootstrap::open_cipher(&backend(&bucket), PASSPHRASE)
        .await
        .unwrap();

    // The footer is sealed with the bucket's own key, so that only what it says is wrong.
    let mut object = std::fs::read(bucket.join(&sstable)).unwrap();
    let end = object.len() - 8;
    let start = end - u64::from_le_bytes(object[end..].try_into().unwrap()) as usize;
    let aad = format!("{sstable}#footer");
    let mut footer = cipher.open(&aad, &object[start..end]).unwrap();
    let index_start = 4 + u32::from_le_bytes(footer[..4].try_into().unwrap()) as usize;
    let mut index: Vec<s3db::lsm::sstable::BlockIndexEntry> = rmp_serde::from_slice(&footer[index_start..]).unwrap();
    index[0].len = u32::MAX;
    footer.truncate(index_start);
    footer.extend(rmp_serde::to_vec_named(&index).unwrap());
    let forged = cipher.seal(&aad, &footer, s3db::CompressionStrategy::None).unwrap();
    object.truncate(start);
    object.extend_from_slice(&forged);
    object.extend_from_slice(&(forged.len() as u64).to_le_bytes());
    std::fs::write(bucket.join(&sstable), object).unwrap();

    let out = run(&bucket, Some(PASSPHRASE), &["verify", ""]);
    assert!(!out.success, "{}", out.stdout);
    assert!(
        out.stdout.contains(&format!("FAIL {sstable}: block 0 is cut short")),
        "{}{}",
        out.stdout,
        out.stderr
    );
}

/// Writes one SSTable of several blocks into the bucket and returns its key.
async fn flushed_table(bucket: &std::path::Path, wal: &std::path::Path) -> String {
    let store: std::sync::Arc<dyn Backend> = std::sync::Arc::new(backend(bucket));
    let cipher = s3db::bootstrap::open_cipher(store.as_ref(), PASSPHRASE).await.unwrap();
    let config = s3db::TableConfig::new(store, cipher, "events", wal.to_path_buf()).with_rows_per_block(2);
    let table = s3db::Table::open(config, s3db::WriterAccess::SingleProcess, s3db::Acknowledge::InLocalLog)
        .await
        .unwrap();
    for n in 0..7u8 {
        table.put(vec![n], vec![n; 32]).await.unwrap();
    }
    table.flush().await.unwrap().unwrap().key
}

/// Only the config itself is stored in the clear: an entry whose name merely
/// ends the same way is sealed like any other.
#[tokio::test]
async fn an_entry_named_like_the_config_is_decrypted_and_verified() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let files = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&files, PASSPHRASE).await.unwrap();
    assert_eq!(
        WIDGETS
            .put(&files, &cipher, "my-encryption", &Widget { count: 9 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let get = run(dir.path(), Some(PASSPHRASE), &["get", "widgets/my-encryption.json"]);
    assert!(get.stdout.contains("\"count\": 9"), "{}", get.stdout);

    std::fs::write(dir.path().join("widgets/my-encryption.json"), b"garbage").unwrap();
    let verify = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(!verify.success, "{}", verify.stdout);
    assert!(
        verify.stdout.contains("FAIL widgets/my-encryption.json"),
        "{}",
        verify.stdout
    );
}

/// Whoever can write to the bucket chooses the keys, and a terminal would obey
/// what they spell.
#[tokio::test]
async fn stored_text_reaches_the_terminal_escaped() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let files = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&files, PASSPHRASE).await.unwrap();
    let hostile = "x\u{1b}[2J\u{9b}31m\u{202e}";
    let garbage = [
        format!("widgets/{hostile}.json"),
        format!("widgets/line\nINJECTED{hostile}.json"),
    ];
    for key in &garbage {
        assert_eq!(files.put_cas(key, b"garbage".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    std::fs::write(dir.path().join(format!("widgets/.s3db-tmp-{hostile}")), b"half").unwrap();
    assert_eq!(
        WIDGETS
            .put(&files, &cipher, "text", &hostile.to_string(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    let meta = s3db::bootstrap::ENCRYPTION_META_KEY;
    let (config, etag) = files.get(meta).await.unwrap();

    let mut outputs = Vec::new();
    for args in [
        ["ls", "widgets/"],
        ["names", "widgets"],
        ["verify", "widgets/"],
        ["get", "widgets/text.json"],
    ] {
        outputs.push((args[0], run(dir.path(), Some(PASSPHRASE), &args)));
    }
    // The error that ends the process names the object too.
    for key in &garbage {
        let out = run(dir.path(), Some(PASSPHRASE), &["get", key]);
        assert!(!out.success, "{}", out.stdout);
        outputs.push(("get garbage", out));
    }
    let forged = [&config[..], hostile.as_bytes()].concat();
    assert_eq!(files.put_cas(meta, forged, etag.as_deref()).await.unwrap(), Cas::Ok);
    outputs.push(("get config", run(dir.path(), None, &["get", meta])));

    for (command, out) in outputs {
        let text = out.stdout + &out.stderr;
        let raw = |c: char| (c.is_control() && c != '\n') || c == '\u{202e}';
        assert!(!text.contains(raw), "{command}: {text:?}");
        assert!(text.contains("\\u{202e}"), "{command} still shows it: {text:?}");
        assert!(
            !text.lines().any(|line| line.starts_with("INJECTED")),
            "{command}: {text:?}"
        );
    }
}

/// The way the docs give to read what a sweep set aside of a transaction.
#[tokio::test]
async fn shows_a_value_set_aside_and_deletes_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::get_or_create_cipher(&backend, PASSPHRASE)
        .await
        .unwrap();
    let key = "widgets//w1";
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": { "count": 9 }, "expected_etag": null }],
    });
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let encoded = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key);
    for (key, value) in [
        (".conf/txn-update/00.json", record),
        (&format!(".conf/txn-update/.locks/{encoded}.json"), lock),
    ] {
        assert_eq!(
            s3db::put_json(&backend, key, &value, None, &cipher).await.unwrap(),
            Cas::Ok
        );
    }
    s3db::recover_stale_updates(&backend, &cipher, std::time::Duration::ZERO)
        .await
        .unwrap();

    let aside = ".conf/txn-update-aborted/00-0.json";
    let ls = run(dir.path(), None, &["ls", ".conf/txn-update-aborted/"]);
    assert!(ls.stdout.contains(aside), "{}{}", ls.stdout, ls.stderr);
    let get = run(dir.path(), Some(PASSPHRASE), &["get", aside]);
    assert!(get.stdout.contains(key), "{}{}", get.stdout, get.stderr);
    assert!(get.stdout.contains("\"count\": 9"), "{}", get.stdout);
    let rm = run(dir.path(), None, &["rm", aside, "--yes"]);
    assert!(rm.success, "{}", rm.stderr);
    assert_eq!(backend.get(aside).await.unwrap().1, None);
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A bucket that v0.7.1 wrote and left work halfway in, see `tests/compat.rs`.
#[test]
fn compat_checks_and_upgrades_a_bucket_of_v0_7_1() {
    const FIXTURE_PASSPHRASE: &str = "compat fixture passphrase";
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.7.1/files-xchacha");
    copy_dir(&fixture, dir.path());
    let before = std::fs::read(dir.path().join("users/ana.json")).unwrap();

    let checked = run(dir.path(), Some(FIXTURE_PASSPHRASE), &["compat", "check"]);
    let text = &checked.stdout;
    assert!(checked.success, "{text}");
    for expected in [
        "Blocker: UnfinishedTransactions",
        "Blocker: UnfinishedMigration in items",
        "Optional: WriteAheadRecords",
        "[compat apply --steps recover-updates]",
        "a release at or before v0.7.1 wrote here",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
    }
    assert_eq!(std::fs::read(dir.path().join("users/ana.json")).unwrap(), before);

    // Without the key it still lists what needs none.
    let keyless = run(dir.path(), None, &["compat", "check", "--quick"]);
    let text = &keyless.stdout;
    assert!(keyless.success && text.contains("records weren't opened"), "{text}");
    assert!(text.contains("WriteAheadRecords"), "{text}");

    // The migration still blocks: the command says so and fails.
    let blocked = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &["compat", "apply", "--max-age-secs", "0", "--collections", "users"],
    );
    let text = &blocked.stdout;
    assert!(!blocked.success, "{text}");
    assert!(text.contains("recover-updates        done, 1 changed"), "{text}");
    assert!(text.contains("settle-deletes         REFUSED"), "{text}");

    let steps = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &["compat", "apply", "--steps", "remove-wal", "--delete"],
    );
    assert!(!steps.success, "the migration blocks this step too");
    let unknown = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &["compat", "apply", "--steps", "everything"],
    );
    assert!(unknown.stderr.contains("unknown step"));
}

/// v0.6.3 left no record of a migration that died early, see `tests/compat.rs`.
#[tokio::test]
async fn compat_check_compares_the_entries_of_the_collections_given() {
    const FIXTURE_PASSPHRASE: &str = "compat fixture passphrase";
    #[derive(serde::Serialize)]
    struct Renamed {
        total: u32,
    }
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.6.3/redb-aes");
    copy_dir(&fixture, dir.path());
    {
        let backend = LocalBackend::new(&LocalParams::new(
            dir.path().to_string_lossy().to_string(),
            LocalEngine::Redb,
        ));
        let cipher = s3db::bootstrap::open_cipher(&backend, FIXTURE_PASSPHRASE)
            .await
            .unwrap();
        assert_eq!(
            s3db::put_json(&backend, "widgets/w0.json", &Renamed { total: 0 }, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        assert_eq!(
            s3db::put_json(&backend, "widgets/w1.json", &Widget { count: 1 }, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
    }

    let checked = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &["compat", "check", "--quick", "--collections", "users,widgets"],
    );
    let text = &checked.stdout;
    assert!(checked.success, "{text}{}", checked.stderr);
    assert!(text.contains("Action: MixedEntryFields in widgets, 1"), "{text}");
    assert!(text.contains("- widgets/w0.json"), "{text}");
    assert!(!text.contains("MixedEntryFields in users"), "{text}");
}

#[test]
fn compat_config_prints_the_file_with_its_keys_renamed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.json");
    std::fs::write(&path, r#"{"gc": {"history_max_age": 5000}, "session": {"ttl": 3}}"#).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_s3db-inspect"))
        .args(["compat", "config", path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success());
    let printed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(printed["gc"]["history_max_age_ms"], 5000);
    assert_eq!(printed["session"]["ttl"], 3);
    let notes = String::from_utf8_lossy(&out.stderr);
    assert!(
        notes.contains("renamed history_max_age to history_max_age_ms"),
        "{notes}"
    );
    assert!(notes.contains("left session.ttl"), "{notes}");
}

const FIXTURE_PASSPHRASE: &str = "compat fixture passphrase";

/// A copy of a compat fixture whose unfinished migration was given up, so that
/// nothing but unfinished transactions blocks `apply`.
async fn unblocked_fixture(root: &std::path::Path, fixture: &str, engine: LocalEngine) {
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/compat")
        .join(fixture);
    copy_dir(&source, root);
    let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), engine));
    let cipher = s3db::bootstrap::open_cipher(&backend, FIXTURE_PASSPHRASE)
        .await
        .unwrap();
    s3db::migrate::abandon_migration(&backend, &cipher, &Collection::new("items"), 2)
        .await
        .unwrap();
}

/// A collection that doesn't keep its entries at `<prefix>/<name>.json` is
/// looked at when its layout is given.
#[tokio::test]
async fn compat_takes_the_layout_of_a_collection() {
    #[derive(serde::Serialize)]
    struct Renamed {
        total: u32,
    }
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.6.3/redb-aes");
    copy_dir(&fixture, dir.path());
    {
        let backend = LocalBackend::new(&LocalParams::new(
            dir.path().to_string_lossy().to_string(),
            LocalEngine::Redb,
        ));
        let cipher = s3db::bootstrap::open_cipher(&backend, FIXTURE_PASSPHRASE)
            .await
            .unwrap();
        for collection in [
            Collection::new_with_suffix("repos", "/.conf/config.json"),
            Collection::new("sharded").with_hash_prefix(4),
        ] {
            let renamed = collection.key("a").unwrap();
            assert_eq!(
                s3db::put_json(&backend, &renamed, &Renamed { total: 0 }, None, &cipher)
                    .await
                    .unwrap(),
                Cas::Ok
            );
            let current = collection.key("b").unwrap();
            assert_eq!(
                s3db::put_json(&backend, &current, &Widget { count: 1 }, None, &cipher)
                    .await
                    .unwrap(),
                Cas::Ok
            );
        }
    }

    let checked = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[
            "compat",
            "check",
            "--quick",
            "--collection",
            "repos,suffix=/.conf/config.json",
            "--collection",
            "sharded/,hash-buckets=4",
        ],
    );
    let text = &checked.stdout;
    assert!(checked.success, "{text}{}", checked.stderr);
    assert!(text.contains("MixedEntryFields in repos, 1"), "{text}");
    assert!(text.contains("MixedEntryFields in sharded, 1"), "{text}");
}

#[tokio::test]
async fn compat_apply_hashes_the_indexes_described() {
    let dir = tempfile::tempdir().unwrap();
    unblocked_fixture(dir.path(), "v0.7.1/files-xchacha", LocalEngine::Files).await;
    let indexes = [
        "--index",
        "secondary:idx/email,from=base64,known=carl@x.org",
        "--index",
        "multi:idx/age,from=base64,known=52",
    ];

    // Ignoring them would report success with nothing copied.
    let unasked = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[&["compat", "apply"], &indexes[..]].concat(),
    );
    assert!(!unasked.success, "{}", unasked.stdout);
    assert!(unasked.stderr.contains("hash-indexes"), "{}", unasked.stderr);

    let steps = [
        "compat",
        "apply",
        "--max-age-secs",
        "0",
        "--steps",
        "recover-transactions,recover-updates,hash-indexes",
    ];
    let applied = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[&steps[..], &indexes[..]].concat(),
    );
    let text = &applied.stdout;
    assert!(applied.success, "{text}{}", applied.stderr);
    assert!(text.contains("hash-indexes           done, 8 changed"), "{text}");

    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&backend, FIXTURE_PASSPHRASE)
        .await
        .unwrap();
    let hasher = s3db::IndexHasher::open(&backend, &cipher).await.unwrap();
    let by_email = s3db::SecondaryIndex::new("idx", "email", s3db::Segment::Hashed(hasher));
    let (name, _) = by_email
        .resolve::<String>(&backend, &cipher, "carl@x.org")
        .await
        .unwrap();
    assert_eq!(name.as_deref(), Some("carl"));
}

/// What `apply` writes is sealed with the algorithm given, and objects over the
/// size given are left.
#[tokio::test]
async fn compat_apply_takes_the_algorithm_and_the_size_limit() {
    let dir = tempfile::tempdir().unwrap();
    unblocked_fixture(dir.path(), "v0.7.1/redb-aes", LocalEngine::Redb).await;
    let reseal = [
        "compat",
        "apply",
        "--max-age-secs",
        "0",
        "--steps",
        "recover-transactions,recover-updates,reseal",
        "--algorithm",
        "aes256_gcm",
    ];

    let left = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[&reseal[..], &["--max-object-bytes", "1"]].concat(),
    );
    assert!(left.stdout.contains("larger than"), "{}{}", left.stdout, left.stderr);

    let resealed = run(dir.path(), Some(FIXTURE_PASSPHRASE), &reseal);
    assert!(resealed.stdout.contains("reseal"), "{}", resealed.stderr);
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Redb,
    ));
    let (ana, _) = backend.get("users/ana.json").await.unwrap();
    assert_eq!(
        s3db::Cipher::sealed_format(&ana).unwrap().sealed_with,
        s3db::cipher::SealedWith::Aes256Gcm
    );
}

/// What the application's spool holds is in no bucket, so it has to be named.
#[tokio::test]
async fn compat_looks_into_the_spool_given() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bucket");
    unblocked_fixture(&root, "v0.7.1/redb-aes", LocalEngine::Redb).await;
    let open = || LocalBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), LocalEngine::Redb));
    let (older, _) = open().get("users/ana.json").await.unwrap();
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &older);
    let write = serde_json::json!({ "key": "users/ana.json", "expected_etag": null, "body": body });
    let spool = dir.path().join("spool");
    std::fs::create_dir_all(spool.join("rejected")).unwrap();
    let set_aside = spool.join("rejected/0a.json");
    std::fs::write(&set_aside, write.to_string()).unwrap();
    // It can't be told what is queued in it, so it is reported as if in an older format.
    let queue = spool.join("0b.redb");
    std::fs::write(&queue, "not a database").unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(120);
    let handle = std::fs::File::options().write(true).open(&queue).unwrap();
    handle.set_modified(old).unwrap();
    drop(handle);

    let count = |extra: &[&str]| {
        let checked = run(&root, Some(FIXTURE_PASSPHRASE), &[&["compat", "check"], extra].concat());
        assert!(checked.success, "{}", checked.stderr);
        let line = checked.stdout.lines().find(|line| line.contains("OlderSealedFormats"));
        let count = line.unwrap().split(", ").nth(1).unwrap();
        count.split(' ').next().unwrap().parse::<u64>().unwrap()
    };
    let spool_arg = ["--spool", spool.to_str().unwrap()];
    assert_eq!(count(&spool_arg), count(&[]) + 2);

    let steps = "recover-transactions,recover-updates,reseal";
    let apply = ["compat", "apply", "--max-age-secs", "0", "--steps", steps];
    let applied = run(&root, Some(FIXTURE_PASSPHRASE), &[&apply[..], &spool_arg].concat());
    let text = &applied.stdout;
    assert!(!applied.success, "{text}");
    assert!(text.contains(&format!("left by reseal: {}", queue.display())), "{text}");
    let resealed: serde_json::Value = serde_json::from_slice(&std::fs::read(&set_aside).unwrap()).unwrap();
    assert_ne!(resealed["body"], write["body"]);
    let left: Vec<_> = std::fs::read_dir(&spool).unwrap().collect();
    assert_eq!(left.len(), 2, "its own file is gone: {left:?}");

    // A mistyped one must not pass for a spool with nothing in it.
    let missing = dir.path().join("spol");
    for command in ["check", "apply"] {
        let out = run(
            &root,
            Some(FIXTURE_PASSPHRASE),
            &["compat", command, "--spool", missing.to_str().unwrap()],
        );
        assert!(
            !out.success && out.stderr.contains("isn't a directory"),
            "{}",
            out.stderr
        );
        assert!(!missing.exists());
    }
}

/// The application may still be running, or have just stopped, with writes in its spool
/// that would land in an older format once this said that none was left.
#[tokio::test]
async fn compat_names_the_spool_files_it_could_not_look_into() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bucket");
    unblocked_fixture(&root, "v0.7.1/redb-aes", LocalEngine::Redb).await;
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let recent = spool.join("0a.redb");
    std::fs::write(&recent, "just created").unwrap();
    let spool_arg = ["--spool", spool.to_str().unwrap()];

    let checked = run(
        &root,
        Some(FIXTURE_PASSPHRASE),
        &[&["compat", "check"], &spool_arg[..]].concat(),
    );
    assert!(checked.success, "{}", checked.stderr);
    assert!(checked.stdout.contains("UnseenSpoolFiles, 1"), "{}", checked.stdout);
    assert!(
        checked.stdout.contains(&recent.display().to_string()),
        "{}",
        checked.stdout
    );

    let steps = "recover-transactions,recover-updates,reseal";
    let apply = ["compat", "apply", "--max-age-secs", "0", "--steps", steps];
    let applied = run(&root, Some(FIXTURE_PASSPHRASE), &[&apply[..], &spool_arg].concat());
    assert!(!applied.success, "{}", applied.stdout);
    let left = format!("left by reseal: {}", recent.display());
    assert!(applied.stdout.contains(&left), "{}", applied.stdout);
    assert_eq!(std::fs::read(&recent).unwrap(), b"just created");
}

/// A flag that is ignored would leave `apply` writing with a default.
#[tokio::test]
async fn compat_rejects_what_it_does_not_take() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    for (args, said) in [
        (&["apply", "--colection", "widgets"][..], "unrecognized argument"),
        (&["check", "--delete"], "unrecognized argument"),
        (&["check", "--collection"], "needs a value"),
        (&["check", "--collections", "/"], "needs a prefix"),
        (&["check", "--collection", "widgets,sufix=.bin"], "neither"),
        (&["check", "--collection", "widgets,hash-buckets=0"], "above 0"),
        (&["apply", "--index", "secondary:idx/email"], "isn't"),
        (
            &["apply", "--index", "secondary:idx/../email,from=raw,known=ana"],
            "isn't",
        ),
        // Without a known value nothing would tell a wrong segment.
        (&["apply", "--index", "secondary:idx/email,from=raw"], "known=<value>"),
        (&["apply", "--index", "secondary:idx/email,from=hex,known=ana"], "isn't"),
        (
            &["apply", "--index", "secondary:idx/email,from=raw,known="],
            "needs a value",
        ),
        (
            &["apply", "--index", "secondary:idx/email,from=raw,known-hex="],
            "needs a value",
        ),
        (
            &["apply", "--index", "secondary:idx/email,from=raw,known-hex=0"],
            "pairs",
        ),
        (
            &["apply", "--index", "secondary:idx/email,from=raw,known-hex=+1"],
            "pairs",
        ),
        (
            &["apply", "--index", "secondary:idx/email,from=raw,known-hex=\u{e9}"],
            "pairs",
        ),
        (&["apply", "--algorithm", "aes"], "unknown algorithm"),
    ] {
        let out = run(dir.path(), Some(PASSPHRASE), &[&["compat"], args].concat());
        assert!(!out.success, "{args:?}: {}", out.stdout);
        assert!(out.stderr.contains(said), "{args:?}: {}", out.stderr);
    }
}

/// The hash secret is only created by a run that gets to use it.
#[tokio::test]
async fn compat_apply_that_is_refused_creates_no_hash_secret() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.7.1/files-xchacha");
    copy_dir(&fixture, dir.path());

    let refused = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[
            "compat",
            "apply",
            "--steps",
            "hash-indexes",
            "--index",
            "secondary:idx/email,from=base64,known=carl@x.org",
        ],
    );
    let text = &refused.stdout;
    assert!(!refused.success, "{text}");
    assert!(
        text.contains("hash-indexes           REFUSED: the bucket has unfinished work"),
        "{text}"
    );
    let (_, etag) = backend(dir.path()).get(".conf/index-hash.json").await.unwrap();
    assert_eq!(etag, None);
}

/// What is missing is named as the flag that gives it.
#[tokio::test]
async fn compat_apply_names_its_flags_and_not_the_options_of_the_library() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    for (step, flag) in [
        ("hash-indexes", "--index"),
        ("settle-deletes", "--collection"),
        ("remove-wal", "--delete"),
    ] {
        let out = run(dir.path(), Some(PASSPHRASE), &["compat", "apply", "--steps", step]);
        let text = format!("{}{}", out.stdout, out.stderr);
        assert!(!out.success, "{text}");
        assert!(text.contains(flag) && !text.contains("ApplyOptions"), "{step}: {text}");
    }
}

/// The names are the values only as far as the caller says.
#[tokio::test]
async fn compat_apply_does_not_hash_base64_names_as_raw_values() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&backend, PASSPHRASE).await.unwrap();
    let old = s3db::SecondaryIndex::new("idx", "email", s3db::Segment::Base64);
    assert!(old.claim_once(&backend, &cipher, "ana@x.org", &"ana").await.unwrap());

    let args = ["compat", "apply", "--steps", "hash-indexes", "--index"];
    let wrong = run(
        dir.path(),
        Some(PASSPHRASE),
        &[&args[..], &["secondary:idx/email,from=raw,known=ana@x.org"]].concat(),
    );
    assert!(!wrong.success, "{}", wrong.stdout);
    assert!(wrong.stdout.contains("FAILED"), "{}{}", wrong.stdout, wrong.stderr);
    assert!(wrong.stdout.contains("from=base64"), "{}", wrong.stdout);
    let hashed = backend.list_prefix("idx/email/.h1/").await.unwrap();
    assert!(hashed.is_empty(), "{hashed:?}");

    let right = run(
        dir.path(),
        Some(PASSPHRASE),
        &[&args[..], &["secondary:idx/email,from=base64,known=ana@x.org"]].concat(),
    );
    assert!(right.success, "{}{}", right.stdout, right.stderr);
}

/// A mistyped path has nothing to copy, and saying `done` would hide that.
#[tokio::test]
async fn compat_apply_fails_on_an_index_that_is_not_as_described() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&backend, PASSPHRASE).await.unwrap();
    let old = s3db::SecondaryIndex::new("idx", "uid", s3db::Segment::Raw);
    assert!(old.claim_once_typed(&backend, &cipher, &42u64, &"ana").await.unwrap());

    let args = ["compat", "apply", "--steps", "hash-indexes", "--index"];
    for wrong in [
        "secondary:idx/uidd,from=base64,known-hex=000000000000002a",
        "multi:idx/uid,from=base64,known-hex=000000000000002a",
        "secondary:idx/uid,from=base64,known=42",
        "secondary:idx/uid,from=raw,known-hex=000000000000002a",
    ] {
        let out = run(dir.path(), Some(PASSPHRASE), &[&args[..], &[wrong]].concat());
        assert!(!out.success && out.stdout.contains("FAILED"), "{wrong}: {}", out.stdout);
    }
    assert_eq!(backend.list_prefix("idx/").await.unwrap().len(), 1);

    let right = "secondary:idx/uid,from=base64,known-hex=000000000000002A";
    let out = run(dir.path(), Some(PASSPHRASE), &[&args[..], &[right]].concat());
    assert!(out.success, "{}{}", out.stdout, out.stderr);
    assert!(out.stdout.contains("done, 1 changed"), "{}", out.stdout);
}

/// An object keeps the algorithm it was sealed with, which in a bucket that has
/// to use AES can't be the default.
#[tokio::test]
async fn rebind_keeps_the_algorithm_of_the_object() {
    use s3db::cipher::SealedWith;
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    for (algorithm, sealed_with) in [
        (s3db::CipherAlgorithm::Aes256Gcm, SealedWith::Aes256Gcm),
        (s3db::CipherAlgorithm::XChaCha20Poly1305, SealedWith::XChaCha20Poly1305),
    ] {
        let mode = s3db::EncryptionMode::enabled(algorithm);
        let cipher = s3db::bootstrap::get_or_create_cipher_for(&backend, mode, PASSPHRASE)
            .await
            .unwrap();
        assert_eq!(
            s3db::put_json(&backend, "old.json", &Widget { count: 7 }, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        let (sealed, _) = backend.get("old.json").await.unwrap();
        assert_eq!(backend.put_cas("new.json", sealed, None).await.unwrap(), Cas::Ok);

        let args = ["rebind", "new.json", "--from", "old.json", "--apply"];
        let out = run(dir.path(), Some(PASSPHRASE), &args);
        assert!(out.success, "{}", out.stderr);
        let (resealed, _) = backend.get("new.json").await.unwrap();
        assert!(cipher.open("new.json", &resealed).is_ok());
        assert_eq!(s3db::Cipher::sealed_format(&resealed).unwrap().sealed_with, sealed_with);
        for key in ["old.json", "new.json"] {
            backend.delete(key).await.unwrap().ensure_complete().unwrap();
        }
    }
}

/// Sealed again they would open, and the log of the database never would: each record has the
/// digest of the one before, as it was stored.
#[tokio::test]
async fn rebind_leaves_the_objects_of_a_moved_database_alone() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    // What every `FORMAT` begins with: a map with the number of its format.
    let format = b"\x81\xa6format\x01";
    for (from, key) in [
        ("app/main/log/0000000000000000/0001", "moved/log/0000000000000000/0001"),
        ("app/main/FORMAT", "moved/FORMAT"),
        // Only one of the two tells what it is.
        ("app/main/ckpt/00000000000000000007", "aside/checkpoint"),
        ("aside/record", "app/main/log/0000000000000000/0002"),
        ("app/other/FORMAT", "aside/format"),
        ("aside/another", "app/another/FORMAT"),
    ] {
        let sealed = sealed_whole(&cipher, from, format);
        assert_eq!(bucket.put_cas(key, sealed.clone(), None).await.unwrap(), Cas::Ok);
        let rebind = ["rebind", key, "--from", from, "--apply"];
        // Without `--apply` it would say to run it with it.
        for args in [&rebind[..], &rebind[..4]] {
            let refused = run(dir.path(), Some(PASSPHRASE), args);
            assert!(!refused.success, "{key}: {}", refused.stdout);
            assert!(
                refused.stderr.contains("back to the keys they had"),
                "{}",
                refused.stderr
            );
        }
        assert_eq!(bucket.get(key).await.unwrap().0, sealed, "{key}");
    }
}

#[tokio::test]
async fn rebind_takes_an_entry_called_format() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    let old = Collection::new_with_suffix("old", "");
    let created = old.put(&bucket, &cipher, "FORMAT", &Widget { count: 1 }, None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    let (sealed, _) = bucket.get("old/FORMAT").await.unwrap();
    assert_eq!(bucket.put_cas("new/FORMAT", sealed, None).await.unwrap(), Cas::Ok);

    let args = ["rebind", "new/FORMAT", "--from", "old/FORMAT", "--apply"];
    let out = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(out.success, "{}", out.stderr);
    let (resealed, _) = bucket.get("new/FORMAT").await.unwrap();
    assert!(cipher.open("new/FORMAT", &resealed).is_ok());
}

#[tokio::test]
async fn compat_takes_names_that_hold_a_comma() {
    #[derive(serde::Serialize)]
    struct Renamed {
        total: u32,
    }
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.6.3/redb-aes");
    copy_dir(&fixture, dir.path());
    {
        let backend = LocalBackend::new(&LocalParams::new(
            dir.path().to_string_lossy().to_string(),
            LocalEngine::Redb,
        ));
        let cipher = s3db::bootstrap::open_cipher(&backend, FIXTURE_PASSPHRASE)
            .await
            .unwrap();
        for collection in [Collection::new("a,b"), Collection::new_with_suffix("c,d", ",v1.bin")] {
            let renamed = collection.key("a").unwrap();
            assert_eq!(
                s3db::put_json(&backend, &renamed, &Renamed { total: 0 }, None, &cipher)
                    .await
                    .unwrap(),
                Cas::Ok
            );
            let current = collection.key("b").unwrap();
            assert_eq!(
                s3db::put_json(&backend, &current, &Widget { count: 1 }, None, &cipher)
                    .await
                    .unwrap(),
                Cas::Ok
            );
        }
    }

    let checked = run(
        dir.path(),
        Some(FIXTURE_PASSPHRASE),
        &[
            "compat",
            "check",
            "--collections",
            r"widgets,a\,b",
            "--collection",
            r"c\,d,suffix=\,v1.bin",
        ],
    );
    let text = &checked.stdout;
    assert!(checked.success, "{text}{}", checked.stderr);
    for prefix in ["a,b", "c,d"] {
        assert!(
            text.contains(&format!("MixedEntryFields in {prefix}")),
            "{prefix}: {text}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let backend = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&backend, PASSPHRASE).await.unwrap();
    let old = s3db::SecondaryIndex::new("idx,from=x", "e,mail", s3db::Segment::Base64);
    assert!(
        old.claim_once(&backend, &cipher, "ana,from=raw,known=@x.org", &"ana")
            .await
            .unwrap()
    );
    let hashed = run(
        dir.path(),
        Some(PASSPHRASE),
        &[
            "compat",
            "apply",
            "--steps",
            "hash-indexes",
            "--index",
            "secondary:idx,from=x/e,mail,from=base64,known=ana,from=raw,known=@x.org",
        ],
    );
    assert!(
        hashed.stdout.contains("hash-indexes           done, 1 changed"),
        "{}{}",
        hashed.stdout,
        hashed.stderr
    );
}

const NEXT_PASSPHRASE: &str = "the passphrase after rotating";

#[tokio::test]
async fn a_bucket_with_key_rotation_is_opened_with_its_retired_keys() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let mut ring = s3db::key_rotation::get_or_create_keyring(&backend, PASSPHRASE, &Default::default())
        .await
        .unwrap();
    let retired_id = ring.active_key_id().to_string();
    let before = ring.cipher().unwrap();
    for name in ["w0", "gone"] {
        assert_eq!(
            WIDGETS
                .put(&backend, &before, name, &Widget { count: 5 }, None)
                .await
                .unwrap(),
            Cas::Ok
        );
    }
    let (sealed, _) = backend.get("widgets/w0.json").await.unwrap();
    assert_eq!(backend.put_cas("moved.json", sealed, None).await.unwrap(), Cas::Ok);
    s3db::key_rotation::rotate(&backend, &mut ring, NEXT_PASSPHRASE)
        .await
        .unwrap();
    let after = ring.cipher().unwrap();
    assert_eq!(
        WIDGETS
            .put(&backend, &after, "w1", &Widget { count: 6 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );
    let config = backend.get(".conf/encryption.json").await.unwrap().0;

    let retired = serde_json::json!({ &retired_id: PASSPHRASE }).to_string();
    let inspect = |args: &[&str]| run_with(dir.path(), Some(NEXT_PASSPHRASE), Some(&retired), args);

    let missing = run(dir.path(), Some(NEXT_PASSPHRASE), &["get", "widgets/w1.json"]);
    assert!(!missing.success);
    assert!(missing.stderr.contains(&retired_id), "{}", missing.stderr);
    assert!(
        missing.stderr.contains("S3DB_RETIRED_PASSPHRASES"),
        "{}",
        missing.stderr
    );
    // The value holds passphrases, so an error can't quote it.
    let malformed = run_with(
        dir.path(),
        Some(NEXT_PASSPHRASE),
        Some("\"a secret\""),
        &["get", "widgets/w1.json"],
    );
    assert!(
        !malformed.success && !malformed.stderr.contains("a secret"),
        "{}",
        malformed.stderr
    );

    for (key, count) in [("widgets/w0.json", 5), ("widgets/w1.json", 6)] {
        let get = inspect(&["get", key]);
        assert!(get.stdout.contains(&format!("\"count\": {count}")), "{}", get.stderr);
    }
    let rebound = inspect(&["rebind", "moved.json", "--from", "widgets/w0.json", "--apply"]);
    assert!(rebound.success, "{}", rebound.stderr);
    let (moved, _) = backend.get("moved.json").await.unwrap();
    assert!(ring.active_only().open("moved.json", &moved).is_ok());
    let verify = inspect(&["verify", ""]);
    assert!(verify.success, "{}{}", verify.stdout, verify.stderr);

    let checked = inspect(&["compat", "check"]);
    assert!(checked.success, "{}{}", checked.stdout, checked.stderr);
    let applied = inspect(&["compat", "apply", "--collections", "widgets"]);
    assert!(applied.success, "{}{}", applied.stdout, applied.stderr);
    let aes = inspect(&["compat", "apply", "--algorithm", "aes256_gcm"]);
    assert!(!aes.success && aes.stderr.contains("--algorithm"), "{}", aes.stderr);
    assert_eq!(backend.get(".conf/encryption.json").await.unwrap().0, config);
}

#[tokio::test]
async fn an_unencrypted_bucket_is_only_opened_when_said_to_be_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let plain = s3db::Cipher::disabled();
    assert_eq!(
        WIDGETS
            .put(&backend, &plain, "w0", &Widget { count: 5 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let unsaid = run(dir.path(), Some(PASSPHRASE), &["get", "widgets/w0.json"]);
    assert!(!unsaid.success);
    assert!(unsaid.stderr.contains("--unencrypted"), "{}", unsaid.stderr);

    let get = run(dir.path(), None, &["--unencrypted", "get", "widgets/w0.json"]);
    assert!(get.stdout.contains("\"count\": 5"), "{}{}", get.stdout, get.stderr);
    let verify = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(verify.success, "{}{}", verify.stdout, verify.stderr);
    let checked = run(dir.path(), None, &["--unencrypted", "compat", "check"]);
    assert!(checked.success, "{}{}", checked.stdout, checked.stderr);
    assert!(!checked.stdout.contains("records weren't opened"), "{}", checked.stdout);
    let applied = run(
        dir.path(),
        None,
        &["--unencrypted", "compat", "apply", "--collections", "widgets"],
    );
    assert!(applied.success, "{}{}", applied.stdout, applied.stderr);
    // The secret would be stored in the clear.
    let hashed = run(
        dir.path(),
        None,
        &[
            "--unencrypted",
            "compat",
            "apply",
            "--steps",
            "hash-indexes",
            "--index",
            "secondary:idx/email,from=raw,known=ana",
        ],
    );
    assert!(
        !hashed.success && hashed.stderr.contains("encrypted bucket"),
        "{}",
        hashed.stderr
    );
    assert_eq!(backend.get(".conf/index-hash.json").await.unwrap().1, None);
    assert_eq!(backend.get(".conf/encryption.json").await.unwrap().1, None);
}

async fn contents(backend: &LocalBackend) -> Vec<(String, Vec<u8>)> {
    let mut contents = Vec::new();
    for (key, _) in backend.list_prefix("").await.unwrap() {
        let (object, _) = backend.get(&key).await.unwrap();
        contents.push((key, object));
    }
    contents.sort();
    contents
}

/// Taken for an unencrypted one, it would be written to in the clear.
#[tokio::test]
async fn an_encrypted_bucket_is_not_opened_as_unencrypted() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    for command in [
        &["get", "widgets/w0.json"][..],
        &["compat", "apply"],
        &["compat", "check"],
    ] {
        let out = run(dir.path(), None, &[&["--unencrypted"], command].concat());
        assert!(!out.success, "{command:?}: {}", out.stdout);
        assert!(out.stderr.contains("encryption enabled"), "{}", out.stderr);
    }

    // Nor does one that lost its config get anything written in the clear.
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.7.1/files-xchacha");
    copy_dir(&fixture, dir.path());
    let backend = backend(dir.path());
    backend
        .delete(".conf/encryption.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let before = contents(&backend).await;
    let args = [
        "--unencrypted",
        "compat",
        "apply",
        "--max-age-secs",
        "0",
        "--collections",
    ];
    let out = run(dir.path(), None, &[&args[..], &["users,items"]].concat());
    assert!(!out.success && out.stderr.contains("is encrypted"), "{}", out.stderr);
    assert_eq!(contents(&backend).await, before, "{}{}", out.stdout, out.stderr);
}

/// The files engine can't have the usual keys of both, and the step says which stay.
#[tokio::test]
async fn compat_moves_the_times_that_have_a_place() {
    const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let dir = tempfile::tempdir().unwrap();
    let db = backend(dir.path());
    let cipher = s3db::bootstrap::get_or_create_cipher(&db, PASSPHRASE).await.unwrap();
    let far = std::time::Duration::from_secs(1 << 32);
    for name in ["a", "a.json/b"] {
        let put = REPOS.put(&db, &cipher, name, &Widget { count: 1 }, None).await;
        assert_eq!(put.unwrap(), s3db::Cas::Ok);
        s3db::ttl::set_ttl(&db, &cipher, &REPOS, name, far).await.unwrap();
    }
    s3db::ttl::clear_expiry(&db, &cipher, &REPOS, "a").await.unwrap();

    let checked = run(dir.path(), Some(PASSPHRASE), &["compat", "check"]);
    let text = &checked.stdout;
    assert!(
        text.contains("TimesAtHashedKeys in repos, 2 [compat apply --steps move-times]"),
        "{text}"
    );
    let untouched = run(dir.path(), Some(PASSPHRASE), &["compat", "apply"]);
    assert!(!untouched.stdout.contains("move-times"), "{}", untouched.stdout);

    let moved = run(
        dir.path(),
        Some(PASSPHRASE),
        &["compat", "apply", "--steps", "move-times"],
    );
    let text = &moved.stdout;
    assert!(text.contains("move-times             done, 1 changed"), "{text}");
    assert!(text.contains("left by move-times: repos/.created/.by-hash/"), "{text}");
    assert!(!moved.success, "one is left");
    let deadline = s3db::ttl::expiry_of(&db, &cipher, &REPOS, "a.json/b").await.unwrap();
    assert!(deadline.is_some());
}

/// Not through the `files` engine of the rest: a database of `s3db::db` doesn't work on it.
fn redb(root: &std::path::Path) -> std::sync::Arc<dyn Backend> {
    std::sync::Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Redb,
    )))
}

/// A database with rows enough for several blocks, flushed to one SST whose key is returned. It also
/// has the object that they were in before, as those of any commit over 64 KiB. The backend is closed on return, so that the binary can open the directory.
async fn flushed_database(root: &std::path::Path, cipher: s3db::Cipher) -> String {
    use s3db::db::{Batch, Database, NewDatabase, Options};
    let backend = redb(root);
    let wait = std::time::Duration::from_secs(60);
    let new = NewDatabase::new(100).with_retention(100);
    let database = Database::open_or_create(backend.clone(), cipher.into(), "app/main", new, Options::default())
        .await
        .unwrap();
    database.create_table("users", wait).await.unwrap();
    let mut batch = Batch::new();
    for n in 0..200u32 {
        batch.put("users", format!("user{n:03}"), vec![7u8; 1024]);
    }
    batch.delete("users", "nobody").put("users", "empty", "");
    database.commit(batch, wait).await.unwrap();
    assert!(database.flush(wait).await.unwrap());
    let page = backend.list_page("app/main/sst/", None, 10).await.unwrap();
    // By the position that each was stored after.
    assert_eq!(page.entries.len(), 2);
    page.entries[1].0.clone()
}

async fn stored(root: &std::path::Path, key: &str) -> Vec<u8> {
    redb(root).get(key).await.unwrap().0
}

async fn store(root: &std::path::Path, key: &str, object: Vec<u8>) {
    let backend = redb(root);
    let (_, etag) = backend.get(key).await.unwrap();
    assert_eq!(backend.put_cas(key, object, etag.as_deref()).await.unwrap(), Cas::Ok);
}

/// Damage in each part of an SST: a block, the footer, the length of it, the digest at the end, and the size.
fn damaged_copies(healthy: &[u8]) -> Vec<Vec<u8>> {
    let flipped = |at: usize| {
        let mut object = healthy.to_vec();
        object[at] ^= 1;
        object
    };
    let tail = healthy.len() - 8 - 32;
    let footer = tail - u64::from_le_bytes(healthy[tail..][..8].try_into().unwrap()) as usize;
    let block = 4 + u32::from_le_bytes(healthy[..4].try_into().unwrap()) as usize;
    assert!(block + 4 < footer, "there have to be several blocks");
    vec![
        flipped(0),
        flipped(block / 2),
        flipped(footer - 1),
        flipped(tail),
        flipped(healthy.len() - 1),
        healthy[..healthy.len() - 9].to_vec(),
        [healthy, b"more"].concat(),
        // Without its first block.
        healthy[block..].to_vec(),
    ]
}

/// Its blocks and footer are sealed one by one, as those of an SSTable, but the footer is another.
#[tokio::test]
async fn verify_checks_the_objects_of_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let sst = flushed_database(dir.path(), cipher).await;

    let clean = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);
    // FORMAT, the records of the table, the rows and the flush, the object of the rows, and the SST.
    assert!(
        clean
            .stdout
            .contains("checked 6 object(s), 0 failed to decrypt, 0 skipped"),
        "{}",
        clean.stdout
    );

    let healthy = stored(dir.path(), &sst).await;
    for (case, damaged) in damaged_copies(&healthy).into_iter().enumerate() {
        store(dir.path(), &sst, damaged).await;
        let out = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
        assert!(!out.success, "{case}: {}", out.stdout);
        assert!(out.stdout.contains(&format!("FAIL {sst}: ")), "{case}: {}", out.stdout);
        assert!(out.stdout.contains("1 failed"), "{case}: {}", out.stdout);
    }

    // Sealed under its own name: at another one nothing of it opens.
    let moved = "app/main/sst/00000000000000000001-0123456789abcdef0123456789abcdef.sst";
    store(dir.path(), &sst, healthy.clone()).await;
    store(dir.path(), moved, healthy).await;
    let out = run(dir.path(), Some(PASSPHRASE), &["verify", ""]);
    assert!(out.stdout.contains(&format!("FAIL {moved}: ")), "{}", out.stdout);
    assert!(out.stdout.contains("1 failed"), "{}", out.stdout);
}

/// Without encryption opening proves nothing, and only the digests of the footer tell of damage
/// in a block, and the one at the end of damage in the footer.
#[tokio::test]
async fn verify_checks_the_blocks_of_an_unencrypted_database_by_their_digests() {
    let dir = tempfile::tempdir().unwrap();
    let sst = flushed_database(dir.path(), s3db::Cipher::disabled()).await;

    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);

    let healthy = stored(dir.path(), &sst).await;
    // The filter would say that a row that is there isn't.
    let filter = healthy.windows(8).position(|part| part == b"s3dbblm1").unwrap();
    // In the first block, after its length and its header, and in the bits of the filter.
    for at in [100, filter + 24] {
        let mut object = healthy.clone();
        object[at] ^= 1;
        store(dir.path(), &sst, object).await;
        let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
        assert!(!out.success, "{at}: {}", out.stdout);
        assert!(out.stdout.contains(&format!("FAIL {sst}: ")), "{at}: {}", out.stdout);
    }
}

/// Each of these is still a whole value, so nothing but the digest at its end tells that it isn't what was stored.
#[tokio::test]
async fn verify_tells_that_an_unencrypted_object_of_a_database_was_altered() {
    use s3db::db::{Database, Options};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    let last = {
        let cipher = s3db::Cipher::disabled().into();
        let opened = Database::open(redb(dir.path()), cipher, "app/main", Options::default()).await;
        let database = opened.unwrap();
        database.checkpoint().await.unwrap();
        let wait = Duration::from_secs(60);
        database.create_table("another", wait).await.unwrap();
        database.checkpoint().await.unwrap();
        assert!(database.trim().await.unwrap() > 0);
        database.create_table("last", wait).await.unwrap();
        database.snapshot().lsn()
    };
    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);

    let last = format!("app/main/log/0000000000000000/{last:04}");
    for (key, field) in [
        ("app/main/FORMAT", "key_window"),
        (last.as_str(), "last"),
        ("app/main/log/0000000000000000/0001", "digest"),
    ] {
        let healthy = stored(dir.path(), key).await;
        let at = healthy.windows(field.len()).position(|part| part == field.as_bytes());
        let mut altered = healthy.clone();
        // What the field says, or the name of the table.
        let after = if field == "last" { 0 } else { field.len() + 2 };
        altered[at.unwrap() + after] ^= 1;
        store(dir.path(), key, altered).await;
        let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
        assert!(!out.success, "{key}: {}", out.stdout);
        assert!(out.stdout.contains(&format!("FAIL {key}: ")), "{key}: {}", out.stdout);
        assert!(out.stdout.contains("1 failed"), "{key}: {}", out.stdout);
        let shown = run(dir.path(), None, &["--unencrypted", "get", key]);
        assert!(!shown.success, "{key}: {}", shown.stdout);
        store(dir.path(), key, healthy).await;
    }
}

/// Every object of the copy is whole, and none can be used there.
#[tokio::test]
async fn verify_tells_that_an_unencrypted_database_was_copied_to_another_root() {
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    let format = stored(dir.path(), "app/main/FORMAT").await;
    store(dir.path(), "app/copy/FORMAT", format).await;
    let sound = run(dir.path(), None, &["--unencrypted", "verify", "app/main/"]);
    assert!(sound.success, "{}{}", sound.stdout, sound.stderr);
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(!out.success, "{}", out.stdout);
    let expected = "FAIL app/copy/FORMAT: it is of the database at \"app/main\"";
    assert!(out.stdout.contains(expected), "{}", out.stdout);
    assert!(out.stdout.contains("1 failed"), "{}", out.stdout);
}

/// `object` as those of a database are stored: with its SHA-256 behind it.
fn digested(mut object: Vec<u8>) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(&object);
    object.extend_from_slice(&digest);
    object
}

/// `plain` as a record, a checkpoint or a `FORMAT` is stored at `key`.
fn sealed_whole(cipher: &s3db::Cipher, key: &str, plain: &[u8]) -> Vec<u8> {
    digested(cipher.seal(key, plain, s3db::CompressionStrategy::None).unwrap())
}

/// What a database with records can't be without.
async fn put_format(bucket: &LocalBackend, cipher: &s3db::Cipher, root: &str) {
    let key = format!("{root}/FORMAT");
    let sealed = sealed_whole(cipher, &key, b"\x81\xa6format\x01");
    assert_eq!(bucket.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);
}

/// A database at `root` with records, sealed as records are, at these positions.
async fn put_records(bucket: &LocalBackend, cipher: &s3db::Cipher, root: &str, positions: &[u64]) {
    put_format(bucket, cipher, root).await;
    // Of a commit with nothing in it, so that `verify` can follow the log.
    let record = serde_json::json!({ "requires": 1, "txns": [], "edits": [] });
    let record = rmp_serde::to_vec_named(&record).unwrap();
    for lsn in positions {
        let key = format!("{root}/log/{:016}/{:04}", lsn / 10_000, lsn % 10_000);
        let sealed = sealed_whole(cipher, &key, &record);
        assert_eq!(bucket.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);
    }
}

/// The log is never deleted from, and trimming leaves an object in place of the record, so a
/// hole is always a loss.
#[tokio::test]
async fn verify_reports_a_hole_in_the_log_of_a_database() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    put_records(&bucket, &cipher, "app/main", &[1, 2, 4]).await;
    // Another database, whole: its log starts over.
    put_records(&bucket, &cipher, "other", &[1, 2]).await;

    for prefix in ["", "app/", "app/main/log/"] {
        let out = run(dir.path(), Some(PASSPHRASE), &["verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        assert!(
            out.stdout.contains("FAIL app/main/log/0000000000000000/0003: missing"),
            "{prefix}: {}",
            out.stdout
        );
        assert!(out.stdout.contains("0 failed to decrypt"), "{}", out.stdout);
        assert!(out.stdout.contains("1 hole(s)"), "{}", out.stdout);
        assert!(!out.stdout.contains("FAIL other"), "{}", out.stdout);
    }
    let whole = run(dir.path(), Some(PASSPHRASE), &["verify", "other/"]);
    assert!(whole.success, "{}", whole.stdout);
}

#[tokio::test]
async fn verify_reports_a_log_without_its_first_records() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    put_records(&bucket, &cipher, "app", &[3, 4]).await;

    let out = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(!out.success, "{}", out.stdout);
    assert!(
        out.stdout.contains("FAIL app/log/0000000000000000/0001: missing"),
        "{}",
        out.stdout
    );
    assert!(out.stdout.contains("1 hole(s)"), "{}", out.stdout);
}

/// A prefix that takes only part of a log says nothing of what comes before it.
#[tokio::test]
async fn verify_of_part_of_a_log_looks_for_holes_only_within_it() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    // Across the two directories of the log.
    put_records(&bucket, &cipher, "app", &[9998, 9999, 10_000, 10_002]).await;

    let part = run(dir.path(), Some(PASSPHRASE), &["verify", "app/log/000000000000000"]);
    assert!(!part.success, "{}", part.stdout);
    assert!(
        part.stdout.contains("FAIL app/log/0000000000000001/0001: missing"),
        "{}",
        part.stdout
    );
    assert!(part.stdout.contains("1 hole(s)"), "{}", part.stdout);
    let first = run(dir.path(), Some(PASSPHRASE), &["verify", "app/log/0000000000000000/"]);
    assert!(first.success, "{}", first.stdout);
}

/// Neither is one sealed object, and a failure to decrypt one reads as damage.
#[tokio::test]
async fn get_says_what_an_sst_and_a_blob_are() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let sst = flushed_database(dir.path(), cipher).await;
    let blob = "app/main/blob/00000000000000000007-0123456789abcdef0123456789abcdef";
    store_new(dir.path(), blob, b"part".to_vec()).await;

    for (key, what) in [(sst.as_str(), "an SST"), (blob, "a part of a large value")] {
        // By its key alone: no passphrase is asked for.
        let out = run(dir.path(), None, &["get", key]);
        assert!(!out.success, "{}", out.stdout);
        assert!(out.stderr.contains(what), "{}", out.stderr);
        assert!(out.stderr.contains(&format!("verify {key}")), "{}", out.stderr);
        assert!(out.stderr.contains("\"app/main\""), "{}", out.stderr);
    }
}

#[tokio::test]
async fn get_says_that_an_sstable_is_not_one_sealed_object() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = dir.path().join("bucket");
    seeded(&bucket).await;
    let sstable = flushed_table(&bucket, &dir.path().join("t.wal")).await;

    let out = run(&bucket, Some(PASSPHRASE), &["get", &sstable]);
    assert!(!out.success, "{}", out.stdout);
    assert!(out.stderr.contains("SSTable"), "{}", out.stderr);
    assert!(out.stderr.contains(&format!("verify {sstable}")), "{}", out.stderr);
}

async fn store_new(root: &std::path::Path, key: &str, object: Vec<u8>) {
    assert_eq!(redb(root).put_cas(key, object, None).await.unwrap(), Cas::Ok);
}

/// Without encryption a record or a `FORMAT` that was cut short opens like any other.
#[tokio::test]
async fn verify_tells_that_an_unencrypted_record_or_format_is_not_whole() {
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;

    for key in ["app/main/FORMAT", "app/main/log/0000000000000000/0002"] {
        let healthy = stored(dir.path(), key).await;
        let damaged = [healthy[..healthy.len() - 1].to_vec(), [&healthy[..], b"\x00"].concat()];
        for object in damaged {
            store(dir.path(), key, object).await;
            let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
            assert!(!out.success, "{key}: {}", out.stdout);
            assert!(out.stdout.contains(&format!("FAIL {key}: ")), "{key}: {}", out.stdout);
            assert!(out.stdout.contains("1 failed"), "{key}: {}", out.stdout);
        }
        store(dir.path(), key, healthy).await;
    }
}

#[tokio::test]
async fn verify_looks_into_what_a_trimmed_record_leaves() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path()).await;
    let bucket = backend(dir.path());
    let key = "app/log/0000000000000000/0001";
    let mut remnant = b"s3db remnant 1\n\0".to_vec();
    let cipher = s3db::bootstrap::open_cipher(&bucket, PASSPHRASE).await.unwrap();
    put_format(&bucket, &cipher, "app").await;
    // A map that says it has a field, and ends there.
    let sealed = cipher.seal(&format!("{key}#remnant"), b"\x81", s3db::CompressionStrategy::None);
    remnant.extend(sealed.unwrap());
    let stored = bucket.put_cas(key, digested(remnant), None).await;
    assert_eq!(stored.unwrap(), Cas::Ok);

    let out = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(!out.success, "{}", out.stdout);
    assert!(out.stdout.contains(&format!("FAIL {key}: ")), "{}", out.stdout);
}

/// Every process refuses to open such a database, so a clean `verify` would hide that it is lost.
#[tokio::test]
async fn verify_reports_a_database_without_its_format() {
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    let prefixes = [
        "",
        "app/",
        "app/main/",
        "app/main/log/",
        "app/main/log/0000000000000000/0002",
    ];

    // With its `FORMAT`, a prefix that leaves it out says nothing against it.
    for prefix in prefixes {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(out.success, "{prefix}: {}{}", out.stdout, out.stderr);
    }

    let deleted = redb(dir.path()).delete("app/main/FORMAT").await.unwrap();
    assert_eq!(deleted.confirmed, 1);
    for prefix in prefixes {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        assert!(
            out.stdout.contains("FAIL app/main/FORMAT: missing"),
            "{prefix}: {}",
            out.stdout
        );
        assert!(out.stdout.contains("0 failed to decrypt"), "{}", out.stdout);
        assert!(out.stdout.contains("1 database(s) without FORMAT"), "{}", out.stdout);
    }
}

#[tokio::test]
async fn verify_tells_that_an_unencrypted_checkpoint_is_not_whole() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    let lsn = {
        let cipher = s3db::Cipher::disabled().into();
        let database = Database::open(redb(dir.path()), cipher, "app/main", Options::default())
            .await
            .unwrap();
        database.checkpoint().await.unwrap()
    };
    let key = format!("app/main/ckpt/{lsn:020}");
    let healthy = stored(dir.path(), &key).await;

    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);

    let shown = run(dir.path(), None, &["--unencrypted", "get", &key]);
    assert!(shown.success && shown.stdout.contains("users"), "{}", shown.stderr);

    // Still a whole value, with a table of another name.
    let name = healthy.windows(5).position(|part| part == b"users").unwrap();
    let mut renamed = healthy.clone();
    renamed[name] ^= 1;
    let damaged = [
        healthy[..healthy.len() - 1].to_vec(),
        [&healthy[..], b"\x00"].concat(),
        renamed,
    ];
    for object in damaged {
        store(dir.path(), &key, object).await;
        let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
        assert!(!out.success, "{}", out.stdout);
        assert!(out.stdout.contains(&format!("FAIL {key}: ")), "{}", out.stdout);
        assert!(out.stdout.contains("1 failed"), "{}", out.stdout);
        let shown = run(dir.path(), None, &["--unencrypted", "get", &key]);
        assert!(!shown.success && shown.stderr.contains("damaged"), "{}", shown.stderr);
    }
}

/// Section 4.1 of the commit log spec: a checkpoint or an SST without `FORMAT` is a lost database, also with its whole
/// log gone.
#[tokio::test]
async fn verify_reports_what_is_left_without_format_and_log() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    {
        let cipher = s3db::Cipher::disabled().into();
        let database = Database::open(redb(dir.path()), cipher, "app/main", Options::default())
            .await
            .unwrap();
        database.checkpoint().await.unwrap();
    }
    // Not the form of a checkpoint, so it says nothing of a database.
    let entry = s3db::Cipher::disabled().seal("app/notes/ckpt/1", b"\xa5entry", s3db::CompressionStrategy::None);
    store(dir.path(), "app/notes/ckpt/1", entry.unwrap()).await;
    // Listed between the checkpoints and the log of `app/main`: it has to be reported once all the same.
    let format = stored(dir.path(), "app/main/FORMAT").await;
    store(dir.path(), "app/main/d/FORMAT", format).await;

    assert_eq!(delete_all(dir.path(), "app/main/FORMAT").await, 1);
    let with_log = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(!with_log.success, "{}", with_log.stdout);
    assert!(
        with_log.stdout.contains("1 database(s) without FORMAT"),
        "{}",
        with_log.stdout
    );

    assert!(delete_all(dir.path(), "app/main/log/").await > 0);
    for prefix in ["", "app/main/", "app/main/ckpt/"] {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        assert!(
            out.stdout.contains("FAIL app/main/FORMAT: missing"),
            "{prefix}: {}",
            out.stdout
        );
        assert!(
            out.stdout.contains("1 database(s) without FORMAT"),
            "{prefix}: {}",
            out.stdout
        );
    }

    assert!(delete_all(dir.path(), "app/main/ckpt/").await > 0);
    let uploads = redb(dir.path()).list_page("app/main/sst/", None, 1).await.unwrap();
    assert!(!uploads.entries.is_empty());
    for prefix in ["", "app/main/sst/"] {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        assert!(
            out.stdout.contains("FAIL app/main/FORMAT: missing"),
            "{prefix}: {}",
            out.stdout
        );
        assert!(
            out.stdout.contains("1 database(s) without FORMAT") && out.stdout.contains("1 hole(s)"),
            "{prefix}: {}",
            out.stdout
        );
    }
}

/// Section 7.1 of the commit log spec: an SST is only stored for a table, which is in the log.
#[tokio::test]
async fn verify_reports_a_database_whose_whole_log_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    assert_eq!(delete_all(dir.path(), "app/main/log/0000000000000000/0001").await, 1);
    let first = "FAIL app/main/log/0000000000000000/0001: missing";
    // With others behind it, it is a hole like any other.
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(!out.success, "{}", out.stdout);
    assert_eq!(out.stdout.matches(first).count(), 1, "{}", out.stdout);
    assert!(out.stdout.contains("1 hole(s)"), "{}", out.stdout);

    assert!(delete_all(dir.path(), "app/main/log/").await > 0);
    // Whatever is under `sst/` without the name of an SST of a database says nothing of one.
    let entry = s3db::Cipher::disabled().seal("app/notes/sst/1", b"\xa5entry", s3db::CompressionStrategy::None);
    store(dir.path(), "app/notes/sst/1", entry.unwrap()).await;
    for prefix in ["", "app/main/sst/"] {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        assert_eq!(out.stdout.matches(first).count(), 1, "{prefix}: {}", out.stdout);
        assert!(out.stdout.contains("0 failed"), "{prefix}: {}", out.stdout);
        assert!(out.stdout.contains("1 hole(s)"), "{prefix}: {}", out.stdout);
    }
}

/// What is under `log/` without the name of a record is none, so it can't keep a lost log from being told.
#[tokio::test]
async fn verify_reports_a_whole_log_gone_beside_objects_that_are_no_records() {
    use s3db::db::{Database, Options};
    for stray in ["app/main/log/junk", "app/main/log/"] {
        let dir = tempfile::tempdir().unwrap();
        flushed_database(dir.path(), s3db::Cipher::disabled()).await;
        assert!(delete_all(dir.path(), "app/main/log/").await > 0);
        let object = s3db::Cipher::disabled().seal(stray, b"\x80", s3db::CompressionStrategy::None);
        store(dir.path(), stray, object.unwrap()).await;
        let cipher = s3db::Cipher::disabled().into();
        let refused = Database::open(redb(dir.path()), cipher, "app/main", Options::default()).await;
        let refused = refused.err().map(|error| s3db::ErrorKind::of(&error));
        assert_eq!(refused, Some(s3db::ErrorKind::Corrupt), "{stray}");

        let first = "FAIL app/main/log/0000000000000000/0001: missing";
        for prefix in ["", "app/main/", "app/main/sst/"] {
            let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
            assert!(!out.success, "{stray} {prefix}: {}", out.stdout);
            assert_eq!(out.stdout.matches(first).count(), 1, "{stray} {prefix}: {}", out.stdout);
            assert!(out.stdout.contains("1 hole(s)"), "{stray} {prefix}: {}", out.stdout);
        }
    }
}

/// A prefix that leaves the log out has no listing of it to show that the first record is gone.
#[tokio::test]
async fn verify_of_checkpoints_or_ssts_reports_a_lost_first_record() {
    use s3db::db::{Database, Options};
    for checkpoint in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        flushed_database(dir.path(), s3db::Cipher::disabled()).await;
        if checkpoint {
            let cipher = s3db::Cipher::disabled().into();
            let database = Database::open(redb(dir.path()), cipher, "app/main", Options::default())
                .await
                .unwrap();
            database.checkpoint().await.unwrap();
        }
        assert_eq!(delete_all(dir.path(), "app/main/log/0000000000000000/0001").await, 1);

        let first = "FAIL app/main/log/0000000000000000/0001: missing";
        let taken = if checkpoint { "app/main/ckpt/" } else { "app/main/sst/" };
        for prefix in ["", "app/main/", "app/main/log/", "app/main/sst/", taken] {
            let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
            assert!(!out.success, "{checkpoint} {prefix}: {}", out.stdout);
            assert_eq!(
                out.stdout.matches(first).count(),
                1,
                "{checkpoint} {prefix}: {}",
                out.stdout
            );
            assert!(
                out.stdout.contains("1 hole(s)"),
                "{checkpoint} {prefix}: {}",
                out.stdout
            );
        }
    }
}

/// Section 7.1 of the commit log spec: a checkpoint is made from the log, also where no row was ever flushed to an SST.
#[tokio::test]
async fn verify_reports_a_checkpoint_without_its_log() {
    use s3db::db::{Database, NewDatabase, Options};
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let cipher = s3db::Cipher::disabled().into();
        Database::open(redb(dir.path()), cipher, "app/main", Options::default())
    };
    {
        let cipher = s3db::Cipher::disabled().into();
        let new = NewDatabase::new(100).with_retention(100);
        let database = Database::open_or_create(redb(dir.path()), cipher, "app/main", new, Options::default())
            .await
            .unwrap();
        let wait = std::time::Duration::from_secs(60);
        database.create_table("users", wait).await.unwrap();
        database.checkpoint().await.unwrap();
    }
    // Part of a database, with all of it there, says nothing against it.
    let clean = run(dir.path(), None, &["--unencrypted", "verify", "app/main/ckpt/"]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);

    assert!(delete_all(dir.path(), "app/main/log/").await > 0);
    let refused = open().await.err().map(|error| s3db::ErrorKind::of(&error));
    assert_eq!(refused, Some(s3db::ErrorKind::Corrupt));
    for prefix in ["", "app/main/", "app/main/ckpt/"] {
        let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(!out.success, "{prefix}: {}", out.stdout);
        let first = "FAIL app/main/log/0000000000000000/0001: missing";
        assert_eq!(out.stdout.matches(first).count(), 1, "{prefix}: {}", out.stdout);
        assert!(out.stdout.contains("0 failed"), "{prefix}: {}", out.stdout);
        assert!(out.stdout.contains("1 hole(s)"), "{prefix}: {}", out.stdout);
    }
}

/// Section 7.1 of the commit log spec: opening reads the records up to the position of the newest checkpoint, so the
/// last ones of a log can be missed where there is one, with nothing listed after them.
#[tokio::test]
async fn verify_reports_a_log_that_ends_before_its_checkpoint() {
    use s3db::db::{Database, NewDatabase, Options};
    let dir = tempfile::tempdir().unwrap();
    let wait = std::time::Duration::from_secs(60);
    {
        let cipher = s3db::Cipher::disabled().into();
        let new = NewDatabase::new(100).with_retention(100);
        let database = Database::open_or_create(redb(dir.path()), cipher, "app/main", new, Options::default())
            .await
            .unwrap();
        for table in ["a", "b", "c"] {
            database.create_table(table, wait).await.unwrap();
        }
        assert_eq!(database.checkpoint().await.unwrap(), 3);
        database.create_table("d", wait).await.unwrap();
    }
    let prefixes = ["", "app/main/", "app/main/ckpt/"];
    let report = |lost: &str| {
        for prefix in prefixes {
            let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
            assert!(!out.success, "{prefix}: {}", out.stdout);
            assert_eq!(out.stdout.matches(lost).count(), 1, "{prefix}: {}", out.stdout);
            assert!(out.stdout.contains("0 failed"), "{prefix}: {}", out.stdout);
            assert!(out.stdout.contains("1 hole(s)"), "{prefix}: {}", out.stdout);
        }
    };
    for prefix in prefixes {
        let clean = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(clean.success, "{prefix}: {}{}", clean.stdout, clean.stderr);
    }

    // With a record after it, the listing of the log shows the same hole: it has to be told once.
    let lost = "FAIL app/main/log/0000000000000000/0003: missing";
    assert_eq!(delete_all(dir.path(), "app/main/log/0000000000000000/0003").await, 1);
    report(lost);

    assert_eq!(delete_all(dir.path(), "app/main/log/0000000000000000/0004").await, 1);
    let cipher = s3db::Cipher::disabled().into();
    let refused = Database::open(redb(dir.path()), cipher, "app/main", Options::default()).await;
    let refused = refused.err().map(|error| s3db::ErrorKind::of(&error));
    assert_eq!(refused, Some(s3db::ErrorKind::Corrupt));
    report(lost);
}

/// A trimmed database with rows in an SST, and one more in the object of a large batch that wasn't flushed. The keys of
/// both.
async fn trimmed_database(root: &std::path::Path) -> [String; 2] {
    use s3db::db::{Batch, Database, Options};
    let sst = flushed_database(root, s3db::Cipher::disabled()).await;
    let wait = std::time::Duration::from_secs(60);
    let backend = redb(root);
    let cipher = s3db::Cipher::disabled().into();
    let database = Database::open(backend.clone(), cipher, "app/main", Options::default());
    let database = database.await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    database.create_table("u", wait).await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 4);
    assert_eq!(database.trim().await.unwrap(), 2);
    let mut large = Batch::new();
    large.put("u", "k", vec![7u8; 100 * 1024]);
    database.commit(large, wait).await.unwrap();
    let page = backend.list_page("app/main/sst/", None, 10).await.unwrap();
    // The first one had the rows of the SST, and nothing needs it any more.
    let last = page.entries.last().unwrap().0.clone();
    assert_eq!(page.entries.len(), 3);
    assert!(last != sst);
    [sst, last]
}

/// Nothing listed shows that one is gone, and reading the rows that it had is what fails.
#[tokio::test]
async fn verify_reports_an_object_with_rows_that_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let named = trimmed_database(dir.path()).await;
    let prefixes = ["", "app/main/ckpt/", "app/main/log/", "app/main/sst/"];
    for prefix in prefixes {
        let clean = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
        assert!(clean.success, "{prefix}: {}{}", clean.stdout, clean.stderr);
    }
    // Retired by the flush, so nobody misses it.
    let all = keys(dir.path(), "app/main/sst/").await;
    let retired = all.iter().find(|key| !named.contains(key)).unwrap();
    assert_eq!(delete_all(dir.path(), retired).await, 1);
    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);

    for key in &named {
        let object = stored(dir.path(), key).await;
        assert_eq!(delete_all(dir.path(), key).await, 1);
        for prefix in prefixes {
            let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
            assert!(!out.success, "{prefix}: {}", out.stdout);
            let lost = format!("FAIL {key}: missing");
            assert_eq!(out.stdout.matches(&lost).count(), 1, "{prefix}: {}", out.stdout);
            assert!(out.stdout.contains("0 failed"), "{prefix}: {}", out.stdout);
            assert!(
                out.stdout.contains("1 object(s) with rows of a database missing"),
                "{prefix}: {}",
                out.stdout
            );
        }
        store_new(dir.path(), key, object).await;
    }

    // Without a checkpoint the records say it, here all of them.
    let dir = tempfile::tempdir().unwrap();
    let sst = flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    assert_eq!(delete_all(dir.path(), &sst).await, 1);
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(
        !out.success && out.stdout.contains(&format!("FAIL {sst}: missing")),
        "{}",
        out.stdout
    );
}

/// It opens all the same, and with the other one gone nothing would have what was trimmed.
#[tokio::test]
async fn verify_reports_a_trimmed_database_with_a_single_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    trimmed_database(dir.path()).await;
    let checkpoints = keys(dir.path(), "app/main/ckpt/").await;
    assert_eq!(checkpoints.len(), 2);
    let what = "1 database(s) without two checkpoints to open from";
    for (gone, left) in [(0, 1), (1, 0)] {
        let object = stored(dir.path(), &checkpoints[gone]).await;
        for is_damaged in [true, false] {
            match is_damaged {
                true => store(dir.path(), &checkpoints[gone], b"junk".to_vec()).await,
                false => assert_eq!(delete_all(dir.path(), &checkpoints[gone]).await, 1),
            }
            for prefix in ["", "app/main/ckpt/", "app/main/log/", "app/main/sst/"] {
                let out = run(dir.path(), None, &["--unencrypted", "verify", prefix]);
                assert!(!out.success, "{prefix}: {}", out.stdout);
                assert_eq!(
                    out.stdout.matches("FAIL app/main: ").count(),
                    1,
                    "{prefix}: {}",
                    out.stdout
                );
                assert!(out.stdout.contains(&checkpoints[left]), "{prefix}: {}", out.stdout);
                assert!(out.stdout.contains(what), "{prefix}: {}", out.stdout);
            }
        }
        store_new(dir.path(), &checkpoints[gone], object).await;
    }
    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);
    assert_eq!(delete_all(dir.path(), "app/main/ckpt/").await, 2);
    let none = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(!none.success, "{}", none.stdout);
    assert!(
        none.stdout
            .contains("no checkpoint that the database can be opened from"),
        "{}",
        none.stdout
    );

    // One is what a database that was never trimmed has at first.
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    {
        use s3db::db::{Database, Options};
        let cipher = s3db::Cipher::disabled().into();
        let database = Database::open(redb(dir.path()), cipher, "app/main", Options::default());
        database.await.unwrap().checkpoint().await.unwrap();
    }
    let clean = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(clean.success, "{}{}", clean.stdout, clean.stderr);
}

/// It has remnants and no checkpoint, for good.
#[tokio::test]
async fn verify_passes_what_is_left_of_a_destroyed_database() {
    use s3db::db::Database;
    let dir = tempfile::tempdir().unwrap();
    trimmed_database(dir.path()).await;
    {
        let (backend, cipher) = (redb(dir.path()), std::sync::Arc::new(s3db::Cipher::disabled()));
        let id = Database::id_at(backend.as_ref(), &cipher, "app/main").await.unwrap();
        Database::destroy(backend, cipher, "app/main", id).await.unwrap();
    }
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(out.success, "{}{}", out.stdout, out.stderr);
}

/// Nothing of a trim that runs takes a record after the last flush, so what one left there is damage. It was looked
/// at again and again until `verify` gave up, with the rest of the bucket not verified.
#[tokio::test]
async fn verify_reports_what_a_trimmed_record_leaves_after_the_last_flush() {
    let dir = tempfile::tempdir().unwrap();
    trimmed_database(dir.path()).await;
    let records = keys(dir.path(), "app/main/log/").await;
    let remnant = stored(dir.path(), &records[0]).await;
    let last = records.last().unwrap();
    store(dir.path(), last, remnant).await;
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert_eq!(out.code, Some(1), "{}{}", out.stdout, out.stderr);
    assert_eq!(
        out.stdout.matches(&format!("FAIL {last}: trimmed")).count(),
        1,
        "{}",
        out.stdout
    );
    assert!(out.stdout.contains("checked "), "{}", out.stdout);
}

/// A record or a checkpoint from before the last flush is only opened as an object, and passed for checked.
#[tokio::test]
async fn verify_skips_records_and_checkpoints_of_a_newer_version_from_before_the_last_flush() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    flushed_database(dir.path(), s3db::Cipher::disabled()).await;
    {
        let cipher = s3db::Cipher::disabled().into();
        let database = Database::open(redb(dir.path()), cipher, "app/main", Options::default());
        database.await.unwrap().checkpoint().await.unwrap();
    }
    let first = keys(dir.path(), "app/main/log/").await.remove(0);
    let newer = rmp_serde::to_vec_named(&serde_json::json!({ "requires": 3 })).unwrap();
    let cipher = s3db::Cipher::disabled();
    store(dir.path(), &first, sealed_whole(&cipher, &first, &newer)).await;
    let out = run(dir.path(), None, &["--unencrypted", "verify", ""]);
    assert!(out.stdout.contains(&format!("SKIP {first}: ")), "{}", out.stdout);
    assert_eq!(out.code, Some(2), "{}{}", out.stdout, out.stderr);
}

/// How many objects there were under `prefix`, none of which is left.
async fn delete_all(root: &std::path::Path, prefix: &str) -> usize {
    let backend = redb(root);
    let page = backend.list_page(prefix, None, 1000).await.unwrap();
    for (key, _) in &page.entries {
        assert_eq!(backend.delete(key).await.unwrap().confirmed, 1);
    }
    page.entries.len()
}

/// Every object of the bucket under `prefix`. The binary can only open the directory once this has closed it.
async fn keys(root: &std::path::Path, prefix: &str) -> Vec<String> {
    let listed = redb(root).list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

#[tokio::test]
async fn destroy_database_needs_the_id() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    flushed_database(dir.path(), cipher.clone()).await;
    let id = Database::id_at(redb(dir.path()).as_ref(), &cipher, "app/main")
        .await
        .unwrap()
        .to_string();
    let before = keys(dir.path(), "").await;

    // By the record, the way to go is told.
    let rm = run(dir.path(), None, &["rm", "app/main/log/0000000000000000/0001", "--yes"]);
    assert!(rm.stderr.contains("destroy-database app/main"), "{}", rm.stderr);

    let shown = run(dir.path(), Some(PASSPHRASE), &["destroy-database", "app/main"]);
    assert!(shown.success, "{}", shown.stderr);
    assert!(shown.stdout.contains(&id), "{}", shown.stdout);
    assert!(shown.stdout.contains("nothing was changed"), "{}", shown.stdout);

    let other = "00112233445566778899aabbccddeeff";
    let wrong: [(Option<&str>, &[&str], &str); 9] = [
        (None, &["app/main", "--id", &id], "S3DB_PASSPHRASE"),
        (Some("another"), &["app/main", "--id", &id], "passphrase"),
        (
            Some(PASSPHRASE),
            &["app/main", "--id", other],
            "isn't the one with the id",
        ),
        (Some(PASSPHRASE), &["app/main", "--id", "yes"], "32 hexadecimal digits"),
        (Some(PASSPHRASE), &["app/main", "--id"], "--id needs a value"),
        (Some(PASSPHRASE), &["app/main", "--yes"], "doesn't take \"--yes\""),
        (
            Some(PASSPHRASE),
            &["app/main", "--id", &id, "--force"],
            "doesn't take \"--force\"",
        ),
        (Some(PASSPHRASE), &["app", "--id", &id], "there is no database at"),
        (Some(PASSPHRASE), &[], "missing <root>"),
    ];
    for (passphrase, args, said) in wrong {
        let out = run(dir.path(), passphrase, &[&["destroy-database"], args].concat());
        assert!(!out.success, "{args:?}");
        assert!(out.stderr.contains(said), "{args:?}: {}", out.stderr);
        assert!(!out.stderr.contains(&id), "{args:?}: {}", out.stderr);
    }
    assert_eq!(keys(dir.path(), "").await, before);

    let out = run(
        dir.path(),
        Some(PASSPHRASE),
        &["destroy-database", "app/main", "--id", &id],
    );
    assert!(out.success, "{}", out.stderr);
    // `FORMAT`, what is left of three records, and the fence.
    assert_eq!(keys(dir.path(), "app/").await.len(), 5);
    let opened = Database::open(redb(dir.path()), cipher.into(), "app/main", Options::default()).await;
    assert!(format!("{:#}", opened.unwrap_err()).contains("destroyed"));
    let verify = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(verify.success, "{}", verify.stdout);

    let args = ["destroy-database", "app/main", "--id", &id, "--leave-nothing"];
    let out = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(out.success, "{}", out.stderr);
    assert!(out.stdout.contains("nothing of it is left"), "{}", out.stdout);
    let left = keys(dir.path(), "").await;
    assert_eq!(left, [s3db::bootstrap::ENCRYPTION_META_KEY]);
}

#[tokio::test]
async fn adopt_database_makes_another_one_out_of_a_copy() {
    use s3db::db::{Database, Options};
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let sst = flushed_database(dir.path(), cipher.clone()).await;
    for key in keys(dir.path(), "app/main/").await {
        let copy = key.replacen("app/main/", "app/copy/", 1);
        store(dir.path(), &copy, stored(dir.path(), &key).await).await;
    }
    let before = keys(dir.path(), "").await;

    let from = "--copied-from";
    let wrong: [(Option<&str>, &[&str], &str); 7] = [
        (
            None,
            &["app/copy", from, "app/main", "--into", "app/new"],
            "S3DB_PASSPHRASE",
        ),
        (Some(PASSPHRASE), &[], "missing <copy>"),
        (
            Some(PASSPHRASE),
            &["app/copy", "--into", "app/new"],
            "needs --copied-from",
        ),
        (Some(PASSPHRASE), &["app/copy", from, "app/main"], "needs --into"),
        (Some(PASSPHRASE), &["app/copy", from], "--copied-from needs a value"),
        (Some(PASSPHRASE), &["app/copy", "--yes"], "doesn't take \"--yes\""),
        (
            Some(PASSPHRASE),
            &["app/copy", from, "app/main", "--into", "app/main"],
            "a root of its own",
        ),
    ];
    for (passphrase, args, said) in wrong {
        let out = run(dir.path(), passphrase, &[&["adopt-database"], args].concat());
        assert!(!out.success, "{args:?}");
        assert!(out.stderr.contains(said), "{args:?}: {}", out.stderr);
    }
    assert_eq!(keys(dir.path(), "").await, before);

    // Damage in a block shows once the new one was begun, and `verify` says what that is.
    let args = ["adopt-database", "app/copy", from, "app/main", "--into", "app/new"];
    let copied_sst = sst.replacen("app/main/", "app/copy/", 1);
    let sound = stored(dir.path(), &copied_sst).await;
    let mut damaged = sound.clone();
    damaged[1000] ^= 1;
    store(dir.path(), &copied_sst, damaged).await;
    let out = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(!out.success);
    assert!(out.stderr.contains("the copy isn't whole"), "{}", out.stderr);
    store(dir.path(), &copied_sst, sound).await;
    let half = run(dir.path(), Some(PASSPHRASE), &["verify", "app/new/"]);
    assert!(!half.success, "{}", half.stdout);
    assert!(
        half.stdout.starts_with("FAIL app/new/FORMAT") && half.stdout.contains("`adopt-database` again"),
        "{}",
        half.stdout
    );

    let out = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(out.success, "{}", out.stderr);
    let new = Database::open(redb(dir.path()), cipher.into(), "app/new", Options::default());
    let new = new.await.unwrap();
    assert!(out.stdout.contains(&new.id().to_string()), "{}", out.stdout);
    let row = new.snapshot().get("users", "user007").await.unwrap().unwrap();
    assert_eq!(row.value, vec![7; 1024]);
    let verify = run(dir.path(), Some(PASSPHRASE), &["verify", "app/new/"]);
    assert!(verify.success, "{}", verify.stdout);
}

#[tokio::test]
async fn destroy_database_goes_by_the_log_without_format() {
    use s3db::db::Database;
    let dir = tempfile::tempdir().unwrap();
    let cipher = s3db::bootstrap::get_or_create_cipher(redb(dir.path()).as_ref(), PASSPHRASE)
        .await
        .unwrap();
    flushed_database(dir.path(), cipher.clone()).await;
    let id = Database::id_at(redb(dir.path()).as_ref(), &cipher, "app/main")
        .await
        .unwrap()
        .to_string();
    assert_eq!(delete_all(dir.path(), "app/main/FORMAT").await, 1);
    let before = keys(dir.path(), "").await;

    let shown = run(dir.path(), Some(PASSPHRASE), &["destroy-database", "app/main"]);
    assert!(shown.success, "{}", shown.stderr);
    assert!(shown.stdout.contains(&id), "{}", shown.stdout);
    let other = "00112233445566778899aabbccddeeff";
    let args = ["destroy-database", "app/main", "--id", other, "--leave-nothing"];
    let wrong = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(!wrong.success);
    assert!(wrong.stderr.contains("isn't the one with the id"), "{}", wrong.stderr);
    assert_eq!(keys(dir.path(), "").await, before);

    let args = ["destroy-database", "app/main", "--id", &id, "--leave-nothing"];
    let out = run(dir.path(), Some(PASSPHRASE), &args);
    assert!(out.success, "{}", out.stderr);
    assert_eq!(keys(dir.path(), "app/").await, [""; 0]);
}

/// Whoever writes to the bucket decides how many losses a `verify` comes to, so it remembers no more than 1000 of
/// those it has told. One past them is told again when another object shows it, and none is left out.
#[tokio::test]
async fn verify_remembers_a_bounded_number_of_the_losses_that_it_has_told() {
    const LOST: u64 = 1010;
    let dir = tempfile::tempdir().unwrap();
    let bucket = backend(dir.path());
    let cipher = s3db::bootstrap::get_or_create_cipher(&bucket, PASSPHRASE)
        .await
        .unwrap();
    put_records(&bucket, &cipher, "app", &[]).await;
    // Straight to the disk, which is far quicker: every other record, and a checkpoint of each one that is missing.
    let write = |key: String, object: Vec<u8>| {
        let path = dir.path().join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, object).unwrap();
    };
    for lost in (0..LOST).map(|at| 2 * at + 1) {
        for key in [
            format!("app/log/{:016}/{:04}", 0, lost + 1),
            format!("app/ckpt/{lost:020}"),
        ] {
            let object = sealed_whole(&cipher, &key, b"\x80");
            write(key, object);
        }
    }
    let out = run(dir.path(), Some(PASSPHRASE), &["verify", "app/"]);
    assert!(!out.success);
    let told: Vec<&str> = out
        .stdout
        .lines()
        .filter_map(|line| line.strip_prefix("FAIL app/log/")?.split_once(": missing"))
        .map(|(record, _)| record)
        .collect();
    let distinct: std::collections::HashSet<_> = told.iter().collect();
    assert_eq!(distinct.len() as u64, LOST, "{}", out.stderr);
    assert_eq!(told.len() as u64, LOST + (LOST - 1000));
}

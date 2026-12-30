//! The explicit repair of the version counters (`.s3dbrev`) of the `files` engine.
#![allow(deprecated)]

use s3db::bootstrap::{ENCRYPTION_META_KEY, get_or_create_cipher};
use s3db::{
    Backend, Cas, Cipher, Collection, CounterReport, ErrorKind, FilesBackend, LocalBackend, LocalEngine, LocalParams,
};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static NOTES: Collection = Collection::new("notes");
const FLOOR: &str = ".s3db-etag-floor";
const PASSPHRASE: &str = "test passphrase";

fn open(dir: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(dir.to_string_lossy().into_owned(), engine))
}

fn files(dir: &Path) -> LocalBackend {
    open(dir, LocalEngine::Files)
}

fn counter(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{key}.s3dbrev"))
}

fn damage(dir: &Path, key: &str) {
    std::fs::write(counter(dir, key), b"garbage").unwrap();
}

fn lose(dir: &Path, key: &str) {
    std::fs::remove_file(counter(dir, key)).unwrap();
}

fn version(etag: &str) -> u64 {
    etag.parse().unwrap()
}

async fn etag(backend: &dyn Backend, key: &str) -> String {
    backend.get(key).await.unwrap().1.unwrap()
}

async fn create(backend: &dyn Backend, key: &str) -> String {
    let created = backend.put_cas(key, key.as_bytes().to_vec(), None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    etag(backend, key).await
}

async fn put(backend: &dyn Backend, cipher: &Cipher, value: u32) {
    let (_, etag) = NOTES.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = NOTES.put(backend, cipher, "a", &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// Every file that isn't a lock, with its contents.
fn contents(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if !path.to_string_lossy().ends_with(".s3dblock") {
                let body = std::fs::read(&path).unwrap();
                found.insert(path, body);
            }
        }
    }
    found
}

#[tokio::test]
async fn it_numbers_the_damaged_and_the_missing_and_says_which() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let mut stale = HashMap::new();
    for key in ["d/damaged", "d/lost", "empty", "well"] {
        stale.insert(key, create(&backend, key).await);
    }
    create(&backend, "deleted").await;
    assert_eq!(backend.delete("deleted").await.unwrap().confirmed, 1);
    assert!(backend.check_counters().await.unwrap().is_clean());
    let well = contents(dir.path());
    assert!(backend.repair_counters().await.unwrap().is_clean());
    assert_eq!(contents(dir.path()), well, "there was nothing to repair");

    damage(dir.path(), "d/damaged");
    lose(dir.path(), "d/lost");
    std::fs::write(counter(dir.path(), "empty"), "").unwrap();
    damage(dir.path(), FLOOR);
    let before = contents(dir.path());
    let found = backend.check_counters().await.unwrap();
    assert_eq!(contents(dir.path()), before, "a check changed something");
    assert_eq!(found.damaged, ["d/damaged", "empty"]);
    assert_eq!(found.missing, ["d/lost"]);
    assert!(found.floor && found.failures.is_empty() && !found.is_clean());

    assert_eq!(backend.repair_counters().await.unwrap(), found);
    assert_eq!(backend.repair_counters().await.unwrap(), CounterReport::default());
    for (key, stale) in stale {
        let (body, etag) = backend.get(key).await.unwrap();
        let etag = etag.unwrap();
        assert_eq!(body, key.as_bytes());
        if key == "well" {
            assert_eq!(etag, stale);
            continue;
        }
        assert!(version(&etag) > version(&stale), "{key}");
        let late = backend.put_cas(key, b"late".to_vec(), Some(&stale)).await;
        assert_eq!(late.unwrap(), Cas::Conflict, "{key}");
        let put = backend.put_cas(key, b"new".to_vec(), Some(&etag)).await;
        assert_eq!(put.unwrap(), Cas::Ok, "{key}");
    }
}

/// As releases before the floor recorded them left it: written while the clock was ahead,
/// and the only trace of that is the number of the version archived before.
#[tokio::test]
async fn no_version_is_given_twice_after_the_clock_was_set_back() {
    let ahead = SystemTime::now() + Duration::from_secs(3600);
    let ahead = ahead.duration_since(UNIX_EPOCH).unwrap().as_micros();
    for is_damaged in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        let cipher = get_or_create_cipher(&backend, PASSPHRASE).await.unwrap();
        put(&backend, &cipher, 1).await;
        std::fs::write(counter(dir.path(), "notes/a.json"), ahead.to_string()).unwrap();
        for value in 2..5 {
            put(&backend, &cipher, value).await;
        }
        let last = etag(&backend, "notes/a.json").await;
        lose(dir.path(), FLOOR);
        assert!(backend.check_counters().await.unwrap().floor);
        for archived in backend.list_prefix("notes/").await.unwrap() {
            // The record of a version or of a date has a number of its own, from then.
            if archived.0 != "notes/a.json" {
                lose(dir.path(), &archived.0);
            }
        }
        if is_damaged {
            damage(dir.path(), "notes/a.json");
        } else {
            lose(dir.path(), "notes/a.json");
        }

        backend.repair_counters().await.unwrap();
        let new = etag(&backend, "notes/a.json").await;
        assert!(version(&new) > version(&last), "{new} after {last}");
        // Nor by losing it once more.
        lose(dir.path(), "notes/a.json");
        backend.repair_counters().await.unwrap();
        let newer = etag(&backend, "notes/a.json").await;
        assert!(version(&newer) > version(&new), "{newer} after {new}");
        assert!(backend.check_counters().await.unwrap().is_clean());
        put(&backend, &cipher, 5).await;
        assert_eq!(NOTES.list_versions(&backend, "a").await.unwrap().len(), 4);
    }
}

/// A delete that was cut off leaves the counter alone, and damaged it kept the key from
/// being created.
#[tokio::test]
async fn a_key_with_only_a_damaged_counter_can_be_created_again() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let stale = create(&backend, "k").await;
    std::fs::remove_file(dir.path().join("k")).unwrap();
    damage(dir.path(), "k");
    let error = backend.put_cas("k", b"k".to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt);

    assert_eq!(backend.repair_counters().await.unwrap().damaged, ["k"]);
    assert_eq!(backend.get("k").await.unwrap(), (Vec::new(), None));
    assert!(version(&create(&backend, "k").await) > version(&stale));
}

/// The engine's own files get no number, and neither is an object that an old release
/// stored under the name of one overwritten with a number.
#[tokio::test]
async fn what_is_no_counter_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "k").await;
    for (name, body) in [
        ("d.s3dbrev", "an object"),
        ("d.s3dbrev.s3dbrev", "7"),
        (".s3db-tmp-abcdef", "cut off"),
        ("s3db.redb", ""),
        ("orphan.s3dblock", ""),
    ] {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    std::fs::create_dir(dir.path().join("directory")).unwrap();
    let before = contents(dir.path());
    assert!(backend.repair_counters().await.unwrap().is_clean());
    assert_eq!(contents(dir.path()), before);
}

#[tokio::test]
async fn a_key_that_fails_is_reported_and_the_rest_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    for key in ["a", "b", "c"] {
        create(&backend, key).await;
        damage(dir.path(), key);
    }
    let lock = dir.path().join("b.s3dblock");
    std::fs::remove_file(&lock).unwrap();
    std::fs::create_dir(&lock).unwrap();

    let report = backend.repair_counters().await.unwrap();
    assert_eq!(report.damaged, ["a", "c"]);
    assert_eq!(report.failures.total(), 1, "{report:?}");
    assert_eq!(report.failures.kept()[0].key, "b");
    assert!(!report.is_clean() && !report.failures.kept()[0].error.is_empty());
    std::fs::remove_dir(&lock).unwrap();
    assert_eq!(backend.repair_counters().await.unwrap().damaged, ["b"]);
}

#[tokio::test]
async fn the_other_engine_has_nothing_to_repair() {
    let dir = tempfile::tempdir().unwrap();
    let redb = open(dir.path(), LocalEngine::Redb);
    create(&redb, "k").await;
    for result in [redb.check_counters().await, redb.repair_counters().await] {
        assert_eq!(ErrorKind::of(&result.unwrap_err()), ErrorKind::InvalidInput);
    }
    // What a migration left of the files is no bucket any more.
    std::fs::write(dir.path().join("k"), "stale").unwrap();
    let before = contents(dir.path());
    let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Files);
    FilesBackend::new(&params).repair_counters().await.unwrap_err();
    assert_eq!(contents(dir.path()), before);
}

/// Adds one to the number in `k`, `times` over, whatever happens to its counter, and
/// returns the value that each etag it saw was of.
async fn count_up(backend: Arc<LocalBackend>, times: u32) -> Vec<(String, Vec<u8>)> {
    let mut seen = Vec::new();
    let mut done = 0;
    while done < times {
        let (body, etag) = match backend.get("k").await {
            Ok(found) => found,
            Err(error) => {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
                tokio::task::yield_now().await;
                continue;
            }
        };
        let etag = etag.unwrap();
        let value: u32 = std::str::from_utf8(&body).unwrap().parse().unwrap();
        seen.push((etag.clone(), body));
        let next = (value + 1).to_string().into_bytes();
        match backend.put_cas("k", next, Some(&etag)).await {
            Ok(Cas::Ok) => done += 1,
            Ok(Cas::Conflict) => {}
            Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}"),
        }
    }
    seen
}

/// No update is lost and no etag names two values while the counter is damaged and
/// repaired under those who write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_can_run_while_others_write() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(files(dir.path()));
    assert_eq!(backend.put_cas("k", b"0".to_vec(), None).await.unwrap(), Cas::Ok);
    let is_done = Arc::new(AtomicBool::new(false));
    // Before anybody writes, so that one damaged counter is there to be found: a writer may replace each of the
    // later ones before a repair gets to it.
    let (repaired_once, first_repair) = tokio::sync::oneshot::channel();
    let repairs = tokio::spawn({
        let (root, is_done) = (dir.path().to_path_buf(), Arc::clone(&is_done));
        async move {
            // As another process would have it.
            let backend = files(&root);
            let mut repaired = 0;
            let mut repaired_once = Some(repaired_once);
            while repaired_once.is_some() || !is_done.load(Ordering::Relaxed) {
                // Replaced whole, as no reader sees half a counter.
                std::fs::write(root.join(".s3db-tmp-damage"), "garbage").unwrap();
                std::fs::rename(root.join(".s3db-tmp-damage"), counter(&root, "k")).unwrap();
                let report = backend.repair_counters().await.unwrap();
                assert!(report.failures.is_empty(), "{report:?}");
                repaired += report.damaged.kept().len();
                if let Some(first) = repaired_once.take() {
                    first.send(()).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            repaired
        }
    });
    first_repair.await.unwrap();
    let writers: Vec<_> = (0..4)
        .map(|_| tokio::spawn(count_up(Arc::clone(&backend), 20)))
        .collect();
    let mut values: HashMap<String, Vec<u8>> = HashMap::new();
    for writer in writers {
        for (etag, body) in writer.await.unwrap() {
            let known = values.entry(etag.clone()).or_insert_with(|| body.clone());
            assert_eq!(*known, body, "{etag} names two values");
        }
    }
    is_done.store(true, Ordering::Relaxed);
    assert!(repairs.await.unwrap() > 0);
    assert_eq!(backend.get("k").await.unwrap().0, b"80");
}

fn inspect(dir: &Path, args: &[&str]) -> (Output, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    let output = command.env_remove("S3DB_PASSPHRASE").arg("--local").arg(dir).args(args);
    let output = output.output().unwrap();
    let said = String::from_utf8_lossy(&output.stdout).into_owned();
    (output, said)
}

/// Without the passphrase, which a bucket whose config has a damaged counter can't use.
#[tokio::test]
async fn the_command_only_repairs_when_told_to() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = get_or_create_cipher(&backend, PASSPHRASE).await.unwrap();
    put(&backend, &cipher, 1).await;
    lose(dir.path(), "notes/a.json");
    damage(dir.path(), ENCRYPTION_META_KEY);
    // What a migration that never committed leaves.
    std::fs::write(dir.path().join("s3db.redb"), "").unwrap();
    get_or_create_cipher(&backend, PASSPHRASE).await.unwrap_err();

    let before = contents(dir.path());
    let (output, said) = inspect(dir.path(), &["repair-counters"]);
    assert!(output.status.success(), "{output:?}");
    assert!(said.contains(&format!("DAMAGED {ENCRYPTION_META_KEY}")), "{said}");
    assert!(said.contains("MISSING notes/a.json"), "{said}");
    assert!(
        said.contains("2 counter(s) to repair") && said.contains("--apply"),
        "{said}"
    );
    assert_eq!(contents(dir.path()), before);
    let (output, _) = inspect(dir.path(), &["repair-counters", "--aply"]);
    assert!(!output.status.success());
    assert_eq!(contents(dir.path()), before);

    let (output, said) = inspect(dir.path(), &["repair-counters", "--apply"]);
    assert!(output.status.success(), "{output:?}");
    assert!(said.contains("2 counter(s) repaired, 0 failed"), "{said}");
    let cipher = get_or_create_cipher(&backend, PASSPHRASE).await.unwrap();
    assert_eq!(NOTES.get::<u32>(&backend, &cipher, "a").await.unwrap().0, Some(1));

    damage(dir.path(), "notes/a.json");
    let lock = dir.path().join("notes/a.json.s3dblock");
    std::fs::remove_file(&lock).unwrap();
    std::fs::create_dir(&lock).unwrap();
    let (output, said) = inspect(dir.path(), &["repair-counters", "--apply"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(said.contains("FAIL notes/a.json"), "{said}");
}

#[tokio::test]
async fn the_command_refuses_the_other_engine() {
    let dir = tempfile::tempdir().unwrap();
    create(&open(dir.path(), LocalEngine::Redb), "k").await;
    let (output, _) = inspect(dir.path(), &["repair-counters", "--apply"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("redb"), "{output:?}");
}

//! Creating and opening a database: what is stored, what is refused, and who else may be
//! doing it at the same time.

use super::LocalBackend;
use super::checkpoint::another_checkpoint;
use super::commit::{WAIT, one, read, with_table};
use super::log;
use super::store::{Fault, Op, Store, cipher, objects, peer_of, put, redb};
use s3db::cipher::SALT_LEN;
use s3db::db::{Database, NewDatabase, Options};
use s3db::metrics::NoopMetrics;
use s3db::{
    Backend, CacheConfig, CachedBackend, Cipher, ErrorKind, FilesBackend, LocalEngine, LocalParams, MeteredBackend,
    RequestCache, ResilienceConfig, RetryBackend, SpooledBackend, ThrottledBackend, build_resilient_backend,
};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

const ROOT_VAR: &str = "S3DB_TEST_DB_PEER_ROOT";
const FORMAT: &str = "app/main/FORMAT";
const UPLOAD: &str = "app/main/sst/00000000000000000001-0123456789abcdef0123456789abcdef.sst";
const FIRST_RECORD: &str = "app/main/log/0000000000000000/0001";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Format {
    format: u32,
    database: ByteBuf,
    root: String,
    key_window: u64,
    retention: u64,
}

fn valid() -> Format {
    Format {
        format: 1,
        database: ByteBuf::from([3; 16]),
        root: "app/main".to_string(),
        key_window: 1,
        retention: 1,
    }
}

fn sealed(value: &impl Serialize) -> Vec<u8> {
    log::sealed(FORMAT, value)
}

async fn stored(backend: &dyn Backend) -> Format {
    let (sealed, _) = backend.get(FORMAT).await.unwrap();
    rmp_serde::from_slice(&log::opened(FORMAT, &sealed)).unwrap()
}

/// The identifier that `database` goes by, in hex.
pub fn id(database: &Database) -> String {
    let shown = format!("{database:?}");
    let (_, id) = shown.split_once("id: ").unwrap();
    id[..32].to_string()
}

pub async fn stored_id(backend: &dyn Backend) -> String {
    let database = stored(backend).await.database;
    database.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub async fn create(backend: Arc<dyn Backend>) -> anyhow::Result<Database> {
    create_at(backend, "app/main").await
}

async fn create_at(backend: Arc<dyn Backend>, root: &str) -> anyhow::Result<Database> {
    let new = NewDatabase::new(1000).with_retention(100);
    Database::open_or_create(backend, cipher(), root, new, Options::default()).await
}

pub async fn open(backend: Arc<dyn Backend>) -> anyhow::Result<Database> {
    open_with(backend, Options::default()).await
}

pub async fn open_with(backend: Arc<dyn Backend>, options: Options) -> anyhow::Result<Database> {
    Database::open(backend, cipher(), "app/main", options).await
}

fn kind(opened: anyhow::Result<Database>) -> ErrorKind {
    ErrorKind::of(&opened.unwrap_err())
}

#[tokio::test]
async fn a_database_is_created_once_and_opened_after() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let created = create(Arc::clone(&backend)).await.unwrap();

    let (body, _) = backend.get(FORMAT).await.unwrap();
    let plain = log::opened(FORMAT, &body);
    let format = stored(backend.as_ref()).await;
    assert_eq!((format.format, format.key_window, format.retention), (1, 1000, 100));
    assert_eq!((format.database.len(), format.root.as_str()), (16, "app/main"));
    assert_eq!(
        plain,
        rmp_serde::to_vec_named(&format).unwrap(),
        "the documented encoding"
    );

    let before = objects(backend.as_ref()).await;
    assert_eq!(before.len(), 1);
    let other = NewDatabase::new(5).with_retention(6);
    let again = Database::open_or_create(Arc::clone(&backend), cipher(), "app/main", other, Options::default());
    let again = again.await.unwrap();
    let opened = open(Arc::clone(&backend)).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, before, "neither writes anything");

    assert_eq!(id(&created), stored_id(backend.as_ref()).await);
    assert_eq!(id(&again), id(&created));
    assert_eq!(id(&opened), id(&created));
    assert_eq!(id(&opened.clone()), id(&created));
}

#[tokio::test]
async fn databases_at_two_roots_are_two() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let outer = create_at(Arc::clone(&backend), "app").await.unwrap();
    let inner = create_at(Arc::clone(&backend), "app/main").await.unwrap();
    assert_ne!(id(&outer), id(&inner));
}

#[tokio::test]
async fn opening_what_is_not_there_creates_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    put(backend.as_ref(), "app/other.json", b"an entry").await;
    let before = objects(backend.as_ref()).await;
    assert_eq!(kind(open(Arc::clone(&backend)).await), ErrorKind::NotFound);
    assert_eq!(objects(backend.as_ref()).await, before);
}

#[tokio::test]
async fn an_invalid_root_is_refused_before_any_request() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::over(&redb(dir.path()));
    let long = "a".repeat(65);
    for root in [
        "",
        "/",
        "/a",
        "a/",
        "a//b",
        ".",
        "a/..",
        "a.json",
        ".conf",
        "a b",
        "a\\b",
        "a\0",
        "ñ",
        "a\n",
        &long,
        "1/2/3/4/5/6/7/8/9",
        "a/log",
        "a/log/0000000000000000",
        "a/ckpt",
        "a/sst",
        "a/b/blob",
        "a/FORMAT",
    ] {
        let opened = Database::open(store.clone(), cipher(), root, Options::default()).await;
        assert_eq!(kind(opened), ErrorKind::InvalidInput, "{root:?}");
        assert_eq!(
            kind(create_at(store.clone(), root).await),
            ErrorKind::InvalidInput,
            "{root:?}"
        );
    }
    assert_eq!(store.requests(), 0);

    for root in ["log", "a/LOG", &long[1..], "1/2/3/4/5/6/7/8", "-/_"] {
        create_at(store.clone(), root).await.unwrap();
    }
}

#[tokio::test]
async fn a_window_of_nothing_is_refused_before_any_request() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::over(&redb(dir.path()));
    for new in [
        NewDatabase::new(0).with_retention(1),
        NewDatabase::new(1).with_retention(0),
    ] {
        let opened = Database::open_or_create(store.clone(), cipher(), "app", new, Options::default()).await;
        assert_eq!(kind(opened), ErrorKind::InvalidInput);
    }
    assert_eq!(store.requests(), 0);
}

#[tokio::test]
async fn a_database_is_not_created_below_an_object() {
    for above in ["app", "app/main", "app/main/deep"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        put(backend.as_ref(), above, b"").await;
        let before = objects(backend.as_ref()).await;
        let created = create_at(Arc::clone(&backend), "app/main/deep").await;
        assert_eq!(kind(created), ErrorKind::Refused, "{above}");
        assert_eq!(objects(backend.as_ref()).await, before);
    }
}

#[tokio::test]
async fn a_database_that_lost_its_format_is_not_created_again() {
    // The second one: whatever deletes by age takes the first record along with `FORMAT`.
    let later = "app/main/log/0000000000000000/0002";
    for left in [FIRST_RECORD, later, "app/main/ckpt/00000000000000000007", UPLOAD] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        put(backend.as_ref(), left, b"anything").await;
        let before = objects(backend.as_ref()).await;
        assert_eq!(kind(create(Arc::clone(&backend)).await), ErrorKind::Corrupt, "{left}");
        assert_eq!(kind(open(Arc::clone(&backend)).await), ErrorKind::Corrupt, "{left}");
        assert_eq!(objects(backend.as_ref()).await, before);
    }
}

/// Its objects are only stored for a table, which was in the log by then.
#[tokio::test(start_paused = true)]
async fn a_database_that_lost_its_whole_log_is_not_an_empty_one() {
    for has_checkpoint in [false, true] {
        let (_dir, backend, database) = with_table().await;
        database.commit(one("t", "k", "v"), WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        if has_checkpoint {
            database.checkpoint().await.unwrap();
        }
        for prefix in ["app/main/log/", "app/main/ckpt/"] {
            for (key, _) in backend.list_prefix(prefix).await.unwrap() {
                let _ = backend.delete(&key).await.unwrap();
            }
        }
        let before = objects(backend.as_ref()).await;
        for opened in [open(Arc::clone(&backend)).await, create(Arc::clone(&backend)).await] {
            let error = opened.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
            assert!(format!("{error:#}").contains(FIRST_RECORD), "{error:#}");
        }
        assert_eq!(objects(backend.as_ref()).await, before);
    }
}

/// The SSTables of `s3db::lsm` can be under the same root.
#[tokio::test]
async fn what_is_not_of_a_database_under_sst_tells_of_none() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    for name in ["1760000000000-0123456789abcdef.sst", "0"] {
        put(backend.as_ref(), &format!("app/main/sst/{name}"), b"anything").await;
    }
    assert_eq!(kind(open(Arc::clone(&backend)).await), ErrorKind::NotFound);
    let created = create(Arc::clone(&backend)).await.unwrap();
    assert_eq!(id(&open(backend).await.unwrap()), id(&created));
}

/// The log was still empty when it was read, and not when the objects are listed.
#[tokio::test]
async fn a_database_written_to_while_it_is_opened_did_not_lose_its_log() {
    for is_trimmed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let database = create(Arc::clone(&backend)).await.unwrap();
        let store = Store::over(&backend);
        let other = async move {
            database.create_table("t", WAIT).await.unwrap();
            database.commit(one("t", "k", "v"), WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap());
            if is_trimmed {
                database.checkpoint().await.unwrap();
                another_checkpoint(&database).await;
                assert_eq!(database.trim().await.unwrap(), 2);
            }
        };
        store.next(Op::List, "app/main/sst/", Fault::After(Box::pin(other)));
        let opened = open(store.clone()).await.unwrap();
        assert!(!store.has_faults());
        assert_eq!(opened.snapshot().lsn(), 3 + u64::from(is_trimmed));
        assert_eq!(read(&opened.snapshot(), "t", "k").await.unwrap(), "v");
    }
}

#[tokio::test]
async fn another_key_does_not_open_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    create(Arc::clone(&backend)).await.unwrap();
    let before = objects(backend.as_ref()).await;
    let other = Cipher::derive("another passphrase", &[7; SALT_LEN]).unwrap();
    for cipher in [other, Cipher::disabled()] {
        let cipher = Arc::new(cipher);
        let new = NewDatabase::new(1).with_retention(1);
        let opened = Database::open_or_create(
            Arc::clone(&backend),
            Arc::clone(&cipher),
            "app/main",
            new,
            Options::default(),
        );
        assert_eq!(kind(opened.await), ErrorKind::Corrupt);
        let opened = Database::open(Arc::clone(&backend), cipher, "app/main", Options::default());
        assert_eq!(kind(opened.await), ErrorKind::Corrupt);
    }
    assert_eq!(objects(backend.as_ref()).await, before);
}

/// `format` with a field that this version doesn't know.
#[derive(Serialize)]
struct Extended {
    #[serde(flatten)]
    known: Format,
    compacted_by: Vec<Option<u8>>,
}

#[tokio::test]
async fn a_newer_format_is_told_from_a_damaged_one() {
    #[derive(Serialize)]
    struct Newer {
        shards: Vec<u8>,
        format: u32,
        database: ByteBuf,
    }
    #[derive(Serialize)]
    struct IdAsList {
        format: u32,
        database: [u8; 16],
        root: String,
        key_window: u64,
        retention: u64,
    }
    let newer = Format { format: 4, ..valid() };
    let of_no_copy = Format { format: 3, ..valid() };
    // The one that only a destroyed database has, which says something else.
    let not_destroyed = Format { format: 2, ..valid() };
    let known = Extended {
        known: newer.clone(),
        compacted_by: vec![None],
    };
    // Without what version 1 has besides `format` and `database`.
    let fewer = Newer {
        shards: vec![1],
        format: u32::MAX,
        database: ByteBuf::from([3; 16]),
    };
    let same_version = Extended {
        known: valid(),
        compacted_by: Vec::new(),
    };
    let listed = IdAsList {
        format: 1,
        database: [3; 16],
        root: "app/main".to_string(),
        key_window: 1,
        retention: 1,
    };
    let short_id = Format {
        database: ByteBuf::from([3; 15]),
        ..valid()
    };
    // Sealed here again, as whoever moves a database by hand would.
    let of_another_root = Format {
        root: "app/other".to_string(),
        ..valid()
    };
    let no_window = Format {
        key_window: 0,
        ..valid()
    };
    let no_retention = Format {
        retention: 0,
        ..valid()
    };
    let mut trailing = rmp_serde::to_vec_named(&valid()).unwrap();
    trailing.push(0);
    let trailing = log::sealed_bytes(FORMAT, &trailing);
    let elsewhere = log::sealed("app/other/FORMAT", &valid());
    let without_digest = log::undigested(&sealed(&valid())).to_vec();
    let mut cut = sealed(&valid());
    cut.pop();

    for (what, body, expected) in [
        ("newer", sealed(&newer), ErrorKind::Config),
        ("newer, one field more", sealed(&known), ErrorKind::Config),
        ("newer, other fields", sealed(&fewer), ErrorKind::Config),
        ("not what destroys one", sealed(&not_destroyed), ErrorKind::Corrupt),
        ("made of no copy", sealed(&of_no_copy), ErrorKind::Corrupt),
        ("unknown field", sealed(&same_version), ErrorKind::Corrupt),
        (
            "version 0",
            sealed(&Format { format: 0, ..valid() }),
            ErrorKind::Corrupt,
        ),
        ("id as a list", sealed(&listed), ErrorKind::Corrupt),
        ("short id", sealed(&short_id), ErrorKind::Corrupt),
        ("no key window", sealed(&no_window), ErrorKind::Corrupt),
        ("no retention", sealed(&no_retention), ErrorKind::Corrupt),
        ("not a map", sealed(&"FORMAT"), ErrorKind::Corrupt),
        ("bytes left over", trailing, ErrorKind::Corrupt),
        ("copied from another root", elsewhere, ErrorKind::Corrupt),
        ("of another root", sealed(&of_another_root), ErrorKind::Corrupt),
        ("cut", cut, ErrorKind::Corrupt),
        ("without its digest", without_digest, ErrorKind::Corrupt),
        ("empty", Vec::new(), ErrorKind::Corrupt),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        put(backend.as_ref(), FORMAT, &body).await;
        assert_eq!(kind(open(Arc::clone(&backend)).await), expected, "{what}");
        assert_eq!(kind(create(Arc::clone(&backend)).await), expected, "{what}");
        assert_eq!(backend.get(FORMAT).await.unwrap().0, body, "{what}: left as it was");
    }

    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    put(backend.as_ref(), FORMAT, &sealed(&valid())).await;
    assert_eq!(id(&open(backend).await.unwrap()), "03".repeat(16));
}

not_over_ballots! {
    "about the files engine",
#[tokio::test]
#[allow(deprecated)]
async fn the_files_engine_is_refused_under_every_decorator() {
    type Decorate = fn(Arc<dyn Backend>, &Path) -> Arc<dyn Backend>;
    let decorators: [(&str, Decorate); 8] = [
        ("bare", |files, _| files),
        ("metered", |files, _| {
            Arc::new(MeteredBackend::new(files, Arc::new(NoopMetrics)))
        }),
        ("retry", |files, _| {
            Arc::new(RetryBackend::new(files, 3, Duration::from_secs(60)))
        }),
        ("throttled", |files, _| {
            Arc::new(ThrottledBackend::new(files, &ResilienceConfig::default()))
        }),
        ("cached", |files, _| {
            Arc::new(CachedBackend::new(files, CacheConfig::default()))
        }),
        ("request cache", |files, _| Arc::new(RequestCache::new(files))),
        ("spooled", |files, dir| Arc::new(SpooledBackend::new(files, dir))),
        ("resilient", |files, dir| {
            let mut config = ResilienceConfig::default();
            config.local_dir = dir.to_path_buf();
            build_resilient_backend(files, config, Arc::new(NoopMetrics)).backend
        }),
    ];
    for (name, decorate) in decorators {
        let dir = tempfile::tempdir().unwrap();
        let spool = tempfile::tempdir().unwrap();
        let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Files);
        let drivers: [Arc<dyn Backend>; 2] = [
            Arc::new(FilesBackend::new(&params)),
            Arc::new(LocalBackend::new(&params)),
        ];
        for files in drivers {
            let backend = decorate(files, spool.path());
            for opened in [create(Arc::clone(&backend)).await, open(Arc::clone(&backend)).await] {
                let error = opened.unwrap_err();
                assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{name}: {error:#}");
                assert!(format!("{error:#}").contains("s3db-local-migrate"), "{name}: {error:#}");
            }
            // The mark is of that read alone.
            backend.get(FORMAT).await.unwrap();
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "{name}");
    }
}
}

#[tokio::test]
async fn a_cache_that_remembers_no_database_is_not_believed() {
    let dir = tempfile::tempdir().unwrap();
    let driver = redb(dir.path());
    let cached: Arc<dyn Backend> = Arc::new(CachedBackend::new(Arc::clone(&driver), CacheConfig::default()));
    assert!(cached.get(FORMAT).await.unwrap().1.is_none());
    let created = create(driver).await.unwrap();
    assert_eq!(id(&open(cached).await.unwrap()), id(&created));
}

#[tokio::test]
async fn whoever_loses_the_creation_uses_the_database_of_the_winner() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let store = Store::over(&backend);
    let winner = Arc::clone(&backend);
    let other = async move { drop(create(winner).await.unwrap()) };
    store.next(Op::Put, FORMAT, Fault::After(Box::pin(other)));
    let lost = create(store.clone()).await.unwrap();
    assert!(!store.has_faults());
    assert_eq!(id(&lost), stored_id(backend.as_ref()).await);
}

/// The one that looks has already seen that there is no `FORMAT` when the other creates the
/// database and writes to it.
#[tokio::test]
async fn a_database_created_and_used_meanwhile_is_not_a_damaged_one() {
    for create_it in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let store = Store::over(&backend);
        let winner = Arc::clone(&backend);
        let other = async move {
            let database = create(winner).await.unwrap();
            database.create_table("users", WAIT).await.unwrap();
        };
        store.next(Op::Get, FIRST_RECORD, Fault::After(Box::pin(other)));
        let opened = match create_it {
            true => create(store.clone()).await,
            false => open(store.clone()).await,
        };
        assert!(!store.has_faults());
        assert_eq!(id(&opened.unwrap()), stored_id(backend.as_ref()).await);
    }
}

#[tokio::test]
#[ignore = "the other process of the test below, not a test"]
async fn peer_process() {
    let Ok(root) = std::env::var(ROOT_VAR) else { return };
    let database = create(redb(Path::new(&root))).await.unwrap();
    println!("\nid={}", id(&database));
}

#[tokio::test]
async fn processes_creating_at_once_end_up_with_the_same_database() {
    for _ in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        // Before the others: over ballots this starts the server that they are to share.
        drop(redb(dir.path()));
        let peers: Vec<_> = (0..4)
            .map(|_| {
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", &peer_of(module_path!()), "--ignored", "--nocapture"])
                    .env(ROOT_VAR, dir.path())
                    .stdout(Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        let outputs: Vec<_> = peers.into_iter().map(|peer| peer.wait_with_output().unwrap()).collect();
        let expected = format!("id={}", stored_id(redb(dir.path()).as_ref()).await);
        for output in outputs {
            let shown = String::from_utf8(output.stdout).unwrap();
            assert!(output.status.success(), "{shown}");
            assert!(shown.lines().any(|line| line == expected), "{expected} not in {shown}");
        }
    }
}

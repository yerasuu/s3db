//! How much memory the commits of `s3db::db` take: their rows once they are stored, and what they were left at once
//! nobody waits for them, in a runtime that nobody drives any more.
//!
//! Each case runs in a process of its own, as what is measured is the memory of the whole process.

use anyhow::Result;
use s3db::cipher::SALT_LEN;
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::{Backend, Cas, Cipher, DeleteOutcome, ErrorKind, ListPage, LocalBackend, LocalEngine, LocalParams};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const CASE_VAR: &str = "S3DB_TEST_COMMIT_MEMORY";
const MIB: usize = 1 << 20;
const COMMITS: usize = 4;
/// Of 1 MiB, in each commit.
const ROWS: usize = 12;
/// Of 1 KiB each, in each commit that has them.
const CONDITIONS: usize = 9_000;
const UNFLUSHED: usize = 32 * MIB;
const WAIT: Duration = Duration::from_secs(60);

/// It keeps nothing of the rows, whose memory would count too.
#[derive(Debug)]
struct Store {
    inner: LocalBackend,
    /// The part of the keys whose writes never end.
    held: &'static str,
    /// The writes that it held.
    writes: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if !self.held.is_empty() && key.contains(self.held) {
            self.writes.fetch_add(1, Ordering::SeqCst);
            return std::future::pending().await;
        }
        if key.contains("/sst/") {
            return Ok(Cas::Ok);
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn private_memory() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("RssAnon:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

fn batch(number: usize, case: &str) -> Batch {
    let mut batch = Batch::new();
    if case == "conditions" {
        batch.put("t", number.to_string(), "");
        for row in 0..CONDITIONS {
            batch.require_absent("t", format!("{number}-{row:01020}"));
        }
        return batch;
    }
    for row in 0..ROWS {
        batch.put("t", format!("{number}-{row}"), vec![row as u8; MIB]);
    }
    if case == "beaten" {
        // Only one of them can be the first.
        batch.put("t", "one", "").require_absent("t", "one");
    }
    batch
}

#[test]
#[ignore = "run by the others"]
fn child() {
    let Ok(case) = std::env::var(CASE_VAR) else { return };
    let dir = tempfile::tempdir().unwrap();
    let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Redb);
    let store = |held| {
        Arc::new(Store {
            inner: LocalBackend::new(&params),
            held,
            writes: AtomicUsize::new(0),
        })
    };
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (stopped, other) = (runtime(), runtime());
    let held = match case.as_str() {
        "stored" => "",
        "upload" | "others" => "/sst/",
        "record" | "beaten" | "conditions" => "/log/",
        other => panic!("{other}"),
    };
    let (held, database) = other.block_on(async {
        let cipher = Arc::new(Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap());
        let new = NewDatabase::new(1000);
        let database = Database::open_or_create(store(""), Arc::clone(&cipher), "app/main", new, Options::default());
        let database = database.await.unwrap();
        database.create_table("t", WAIT).await.unwrap();
        let held = store(held);
        // So that they all go in the same record.
        let options = Options::default().with_batch_wait(Duration::from_millis(100));
        let database = Database::open(Arc::clone(&held) as Arc<dyn Backend>, cipher, "app/main", options).await;
        (held, database.unwrap())
    });
    let before = private_memory();
    let commits = |database: Database| {
        let batches = (0..COMMITS).map(|number| batch(number, &case));
        futures::future::join_all(batches.map(move |batch| {
            let database = database.clone();
            async move { database.commit(batch, WAIT).await }
        }))
    };
    let mut calls = Box::pin(commits(database.clone()));
    // Whoever has this one goes on waiting.
    let mut small = Batch::new();
    small.put("t", "small", "");
    let mut other_call = {
        let database = database.clone();
        Box::pin(async move { database.commit(small, WAIT).await })
    };
    stopped.block_on(async {
        if case == "stored" {
            for ended in calls.as_mut().await {
                ended.unwrap();
            }
            return;
        }
        let began = async {
            while held.writes.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        tokio::select! {
            // So that they are asked for in this order.
            biased;
            _ = calls.as_mut() => panic!("nothing ends"),
            _ = other_call.as_mut(), if case == "others" => panic!("it goes after them"),
            () = began => {}
        }
    });
    let during = private_memory().saturating_sub(before) / MIB;
    drop(calls);
    let grown = || {
        if case != "conditions" {
            return private_memory().saturating_sub(before) / MIB;
        }
        // The allocator doesn't return what is as small as a key, but uses it again before asking for more.
        let again: Vec<_> = (0..COMMITS * CONDITIONS).map(|_| vec![1_u8; 1024]).collect();
        let grown = private_memory().saturating_sub(before) / MIB;
        drop(again);
        grown.saturating_sub(during)
    };
    // Some of it may be freed in a thread apart.
    let start = Instant::now();
    while grown() > 8 && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(10));
    }
    println!("\nduring: {during}\ngrown: {}", grown());
    if case == "others" {
        stopped.block_on(other_call).unwrap();
    }
    drop((stopped, database));
}

/// Commits small rows until there is no more memory for them.
#[test]
#[ignore = "run by the others"]
fn small_rows() {
    let Ok(order) = std::env::var(CASE_VAR) else { return };
    let dir = tempfile::tempdir().unwrap();
    let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Redb);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let cipher = Arc::new(Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap());
        let options = Options::default()
            .with_batch_wait(Duration::ZERO)
            .with_max_unflushed_bytes(UNFLUSHED);
        let store = Arc::new(LocalBackend::new(&params));
        let database = Database::open_or_create(store, cipher, "app/main", NewDatabase::new(1000), options);
        let database = database.await.unwrap();
        database.create_table("t", WAIT).await.unwrap();
        // For what is reserved once.
        let mut rows = 0_u32;
        let mut before = None;
        loop {
            let mut batch = Batch::new();
            for number in rows..rows + 1000 {
                let number = if order == "scattered" {
                    number.reverse_bits()
                } else {
                    number
                };
                batch.put("t", number.to_be_bytes(), "12345678");
            }
            match database.commit(batch, Duration::from_secs(1)).await {
                Ok(_) => rows += 1000,
                Err(error) => {
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Overloaded, "{error:#}");
                    break;
                }
            }
            before.get_or_insert_with(private_memory);
        }
        let grown = private_memory() - before.unwrap();
        println!("\nrows: {rows}\ngrown: {grown}");
    });
}

/// Neither more than the limit, nor so much less that commits wait for a flush that isn't needed.
#[test]
fn the_memory_for_small_rows_is_what_they_take() {
    for order in ["ascending", "scattered"] {
        let number = run("small_rows", order);
        let (rows, grown) = (number("rows:"), number("grown:"));
        println!("{order}: {rows} rows, {grown} bytes, {} for each", grown / rows);
        assert!(
            grown <= UNFLUSHED + UNFLUSHED / 20,
            "{order}: {grown} bytes go over the limit"
        );
        // 12 bytes of key and value, and what the maps and the allocator add.
        assert!(rows >= UNFLUSHED / 250, "{order}: only {rows} rows fit");
    }
}

fn assert_frees_all(case: &str) {
    let number = run("child", case);
    println!("{case}: {} and then {} MiB", number("during:"), number("grown:"));
    if case != "stored" {
        assert!(number("during:") >= ROWS, "nothing was measured");
    }
    assert!(number("grown:") <= 8, "{case}: {} MiB stay", number("grown:"));
}

fn run(test: &str, case: &str) -> impl Fn(&str) -> usize {
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--ignored", "--nocapture"])
        .env(CASE_VAR, case)
        // Memory that was freed goes back, instead of being kept by each thread.
        .env("MALLOC_ARENA_MAX", "1")
        .env("MALLOC_MMAP_THRESHOLD_", "65536")
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout).into_owned();
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{out}\n{err}");
    move |name| {
        let line = out.lines().find_map(|line| line.strip_prefix(name)).unwrap();
        line.trim().parse().unwrap()
    }
}

#[test]
fn the_rows_go_with_their_callers_during_an_upload() {
    assert_frees_all("upload");
}

#[test]
fn the_rows_go_with_their_callers_while_the_record_is_sent() {
    assert_frees_all("record");
}

/// Theirs aren't in the record, but they wait for it.
#[test]
fn the_rows_of_those_that_lose_go_with_their_callers_too() {
    assert_frees_all("beaten");
}

/// They wait in the runtime that nobody drives, so none of them notices.
#[test]
fn the_rows_go_with_their_callers_while_others_wait() {
    assert_frees_all("others");
}

#[test]
fn the_conditions_go_with_their_callers_while_the_record_is_sent() {
    assert_frees_all("conditions");
}

#[test]
fn the_rows_of_commits_that_ended_do_not_stay() {
    assert_frees_all("stored");
}

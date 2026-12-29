//! One run's own corner of the bucket, and the figures taken in it.

use crate::real_s3_server::params;
use crate::wire;
use anyhow::Result;
use s3db::{Backend, Cas, ErrorKind, S3Backend};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Run {
    pub writer: S3Backend,
    /// Its own connections, so that what it reads didn't come the way it was written.
    pub reader: S3Backend,
    prefix: String,
    written: Mutex<BTreeSet<String>>,
}

impl Run {
    pub fn new() -> Self {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        Run {
            writer: S3Backend::new(&params()).unwrap(),
            reader: S3Backend::new(&params()).unwrap(),
            prefix: format!("s3db-measure-{:032x}/", u128::from_be_bytes(id)),
            written: Mutex::default(),
        }
    }

    /// A key to write, noted before the request: one that fails may still have landed.
    pub fn key(&self, name: &str) -> String {
        let full = self.under(name);
        self.written.lock().unwrap().insert(full.clone());
        full
    }

    pub fn under(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }

    /// Makes the driver ask the server about conditions, and opens connections,
    /// outside of what is timed. Stops here, before the bulk of the traffic, if
    /// the responses can't be counted.
    pub async fn warm_up(&self) {
        let key = self.key("warm-up");
        let created = self.writer.put_cas(&key, b"warm".to_vec(), None).await;
        if let Err(error) = &created {
            assert_ne!(
                ErrorKind::of(error),
                ErrorKind::Refused,
                "the driver refuses to write to this server, or its credentials can't, so there is nothing to measure"
            );
        }
        assert_eq!(expect("warm-up create", created), Cas::Ok);
        expect("warm-up read", self.reader.get(&key).await);
        assert!(!wire::seen().is_empty(), "no response was seen in the SDK's trace");
    }

    pub async fn remove_all(&self) {
        let written: Vec<String> = self.written.lock().unwrap().iter().cloned().collect();
        let outcome = expect("cleanup delete", self.writer.delete_many(&written).await);
        let left = expect("cleanup list", self.writer.list_prefix(&self.prefix).await);
        println!(
            "\ncleanup: {}/{} keys deleted, {} listed under {} afterwards",
            outcome.confirmed,
            outcome.attempted,
            left.len(),
            self.prefix
        );
        assert!(
            outcome.ensure_complete().is_ok() && left.is_empty(),
            "objects were left behind"
        );
    }
}

pub async fn probes(backend: &S3Backend) -> usize {
    expect("list of probes", backend.list_prefix(".conf/s3-delete-probe/").await).len()
}

pub fn expect<T>(what: &str, result: Result<T>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{what} failed: {:?}", ErrorKind::of(&error)),
    }
}

#[derive(Default)]
pub struct Times {
    taken: Vec<Duration>,
    failed: u32,
}

impl Times {
    /// Times `request`. A failure is counted apart and doesn't stop the run.
    pub async fn time<T>(&mut self, request: impl Future<Output = Result<T>>) -> Option<T> {
        let start = Instant::now();
        let result = request.await;
        match result {
            Ok(value) => {
                self.taken.push(start.elapsed());
                Some(value)
            }
            Err(error) => {
                self.failed += 1;
                println!("  request failed: {:?}", ErrorKind::of(&error));
                None
            }
        }
    }

    pub fn add(&mut self, taken: Duration) {
        self.taken.push(taken);
    }

    /// `n / p50 / p95 / p99 / max` in milliseconds, by nearest rank.
    pub fn summary(&self) -> String {
        let mut sorted = self.taken.clone();
        sorted.sort();
        if sorted.is_empty() {
            return format!("n=0 failed={}", self.failed);
        }
        let at = |percent: usize| {
            let rank = (sorted.len() * percent).div_ceil(100);
            sorted[rank - 1].as_secs_f64() * 1000.0
        };
        format!(
            "n={} p50={:.0} p95={:.0} p99={:.0} max={:.0} ms failed={}",
            sorted.len(),
            at(50),
            at(95),
            at(99),
            at(100),
            self.failed
        )
    }
}

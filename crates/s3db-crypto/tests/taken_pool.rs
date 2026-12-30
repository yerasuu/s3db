//! Callers that take up every thread that a runtime has for what blocks, each waiting there for a call to this crate,
//! which has files to read and write.

use s3db_crypto::{Cipher, CipherAlgorithm};
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};
use tokio::runtime::Builder;

/// For calls that would otherwise hang.
const PATIENCE: Duration = Duration::from_secs(60);

fn seal_and_open_from_all_threads(callers: usize, len: usize) {
    let dir = tempfile::tempdir().unwrap();
    let full = Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(callers)
        .build()
        .unwrap();
    let (sender, ended) = mpsc::channel();
    // None starts before all the threads are taken.
    let all = Arc::new(Barrier::new(callers));
    for caller in 0..callers {
        let (handle, sender, all) = (full.handle().clone(), sender.clone(), Arc::clone(&all));
        let path = |name: &str| dir.path().join(format!("{name}-{caller}"));
        let (plain, sealed, opened) = (path("plain"), path("sealed"), path("opened"));
        full.spawn_blocking(move || {
            let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
            let body: Vec<u8> = (0..len).map(|at| (at / 251 + caller) as u8).collect();
            std::fs::write(&plain, &body).unwrap();
            all.wait();
            handle.block_on(async {
                cipher.seal_stream("k", &plain, &sealed).await.unwrap();
                cipher.open_stream("k", &sealed, &opened).await.unwrap();
            });
            assert!(std::fs::read(&opened).unwrap() == body);
            sender.send(()).unwrap();
        });
    }
    drop(sender);
    let deadline = Instant::now() + PATIENCE;
    let left = || deadline.saturating_duration_since(Instant::now());
    let returned = std::iter::from_fn(|| ended.recv_timeout(left()).ok()).count();
    // Or it would wait for the callers, who may be there for good.
    full.shutdown_background();
    assert_eq!(returned, callers, "a call hangs, or panicked");
}

#[test]
fn files_of_several_chunks_are_sealed_and_opened() {
    seal_and_open_from_all_threads(1, 9_000_001);
}

/// More than are run elsewhere at once.
#[test]
fn many_callers_at_once_all_return() {
    seal_and_open_from_all_threads(40, 1000);
}

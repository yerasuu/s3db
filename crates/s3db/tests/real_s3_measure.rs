//! How a real server behaves: latencies, who wins a race to create a key, what a
//! busy key is answered with, and whether reads and listings see a write at once.
//!
//! It measures rather than checks, so it is a binary of its own: it takes a few
//! minutes, some thousands of requests and a few hundred MiB, which nobody running
//! `real_s3.rs` asked for. Ignored, same `S3DB_REAL_S3_*` variables. Nothing of an
//! error but its class is printed, as a server may echo the access key in one.
//!
//! ```sh
//! cargo test -p s3db --all-features --test real_s3_measure -- --ignored --nocapture
//! ```

// `put_stream` is the only unconditional `PUT` of the public surface.
#![cfg(feature = "streaming")]

#[path = "real_s3_measure/behaviour.rs"]
mod behaviour;
#[path = "real_s3_measure/latency.rs"]
mod latency;
mod real_s3_server;
#[path = "real_s3_measure/run.rs"]
mod run;
#[path = "real_s3_measure/wire.rs"]
mod wire;

use run::Run;
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn how_the_server_behaves() {
    wire::listen();
    let run = Arc::new(Run::new());
    // The driver writes these outside the run's prefix, and removes them itself.
    let probes = run::probes(&run.reader).await;
    let measured = Arc::clone(&run);
    let outcome = tokio::spawn(async move {
        measured.warm_up().await;
        latency::measure(&measured).await;
        behaviour::races(&measured).await;
        behaviour::one_busy_key(&measured).await;
        behaviour::consistency(&measured).await;
    })
    .await;
    // Also after a failure, so that nothing is left in the bucket.
    run.remove_all().await;
    println!(
        "driver probe objects before and after: {probes} / {}",
        run::probes(&run.reader).await
    );
    println!("\nevery response of the run: {}", wire::since(&Default::default()));
    if let Err(failed) = outcome {
        std::panic::resume_unwind(failed.into_panic());
    }
}

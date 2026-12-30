//! Waiting a little without a thread each.

use std::io;
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::Duration;
use tokio::sync::watch;

/// How long to leave what somebody else has to change first before trying again.
const NAP: Duration = Duration::from_millis(5);
/// Closes when the nap under way ends.
static NAPPING: Mutex<Option<watch::Receiver<()>>> = Mutex::new(None);

/// Waits for the end of the nap that everybody in this process who waits is in.
///
/// It is timed by a thread of its own. The runtime may have no timer, and a nap on its
/// blocking pool would hold up whoever is waited for.
///
/// # Errors
///
/// If that thread can't be started.
pub async fn nap() -> io::Result<()> {
    let mut nap = {
        let mut napping = NAPPING.lock().unwrap_or_else(PoisonError::into_inner);
        match napping.as_ref().filter(|nap| nap.has_changed().is_ok()) {
            Some(nap) => nap.clone(),
            None => {
                let (ends, nap) = watch::channel(());
                thread::Builder::new().name("s3db-nap".into()).spawn(move || {
                    thread::sleep(NAP);
                    drop(ends);
                })?;
                napping.insert(nap).clone()
            }
        }
    };
    // Nothing is ever sent, so this only returns once it is closed.
    let _ = nap.changed().await;
    Ok(())
}

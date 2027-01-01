//! Upkeep of a bucket that is written with [`crate::S3Params::experimental_arbitration`], and of no other.
//!
//! Each write there removes what it replaces. What a process that died left halfway stays: see [`sweep`].

use crate::backend::Backend;
use crate::capped::Capped;
use anyhow::Result;
use std::cell::RefCell;

/// What one [`sweep`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "what the sweep couldn't read or finish is only reported here"]
pub struct BallotSweep {
    /// Objects that nobody needed any more and that it removed, without those of [`Self::settled`] keys.
    pub removed: u64,
    /// Keys whose last write or delete had been left halfway, or that had many claims of writes that came to nothing. Each
    /// has the same value as before, or none if it had none.
    pub settled: u64,
    /// Files that were uploaded and never came to be the value of a key, and that it removed.
    pub uploads_removed: u64,
    /// Files and keys left for a later sweep because whoever was writing them may still be alive: less than a day has
    /// gone by, or more for a large file. Also if the store doesn't say what time it is, or when they were stored.
    pub too_recent: u64,
    /// What the names of objects begin with that aren't any of this version's, or that contradict each other. All of the
    /// key was left as it is, and it can't be read either.
    pub damaged: Capped<String>,
    /// Keys and files that something failed at. The cause is in the log, and the next sweep tries again.
    pub failed: Capped<String>,
}

impl BallotSweep {
    /// Whether it went over everything. What is [`Self::too_recent`] doesn't matter.
    pub fn is_complete(&self) -> bool {
        self.damaged.is_empty() && self.failed.is_empty()
    }

    fn add(&mut self, page: BallotSweep) {
        let BallotSweep {
            removed,
            settled,
            uploads_removed,
            too_recent,
            damaged,
            failed,
        } = page;
        self.removed += removed;
        self.settled += settled;
        self.uploads_removed += uploads_removed;
        self.too_recent += too_recent;
        self.damaged.append(damaged);
        self.failed.append(failed);
    }
}

/// What the driver is asked for, and what it says to it.
#[derive(Default)]
struct Page {
    after: Option<String>,
    swept: Option<(BallotSweep, Option<String>)>,
}

tokio::task_local! {
    /// Set while a page is listed by [`sweep`].
    static SWEEPING: RefCell<Page>;
}

/// Goes over the whole bucket and removes what writes and deletes that nobody finished have left in it. Run it now and
/// then, once a day for example, from one process. It takes a request for every 1000 objects, and a few more for each key
/// that has something to remove.
///
/// It can run while others read and write, and so can another sweep. No value changes: what it removes can't be the value of
/// any key any more. Only what may still be of somebody alive goes by age, by the clock of the store: files being
/// uploaded, and keys that somebody has begun to write. Those of less than a day stay.
///
/// On a backend without [`crate::S3Params::experimental_arbitration`] it lists one object and does nothing. So it does
/// through a [`Backend`] from outside this crate that lists in another task.
///
/// # Errors
///
/// If the bucket can't be listed, or isn't written as this backend does. What was done until then stays done.
pub async fn sweep(backend: &dyn Backend) -> Result<BallotSweep> {
    let mut report = BallotSweep::default();
    let mut after = None;
    loop {
        let page = RefCell::new(Page { after, swept: None });
        let listing = async {
            backend.list_page("", None, 1).await?;
            anyhow::Ok(SWEEPING.with(RefCell::take).swept)
        };
        let Some((page, next)) = SWEEPING.scope(page, listing).await? else {
            return Ok(report);
        };
        report.add(page);
        let Some(next) = next else {
            return Ok(report);
        };
        after = Some(next);
    }
}

/// If the listing being run comes from [`sweep`], what the page before it ended with.
pub(crate) fn sweeping_after() -> Option<Option<String>> {
    SWEEPING.try_with(|page| page.borrow().after.clone()).ok()
}

/// Tells [`sweep`] what came of a page, and what to ask for the next one with.
pub(crate) fn tell_swept(swept: BallotSweep, next: Option<String>) {
    let _ = SWEEPING.try_with(|page| page.borrow_mut().swept = Some((swept, next)));
}

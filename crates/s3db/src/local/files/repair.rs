//! Numbers again the objects whose version counter is damaged or lost. Only when asked:
//! nothing in the bucket tells whether damage is one bad file or a disk that is failing.

use super::{
    DB_FILENAME, FILE_TIME_STEP, FLOOR_KEY, FilesBackend, Links, REV_SUFFIX, clock_version, holds_object, is_reserved,
    locks, read_counter, read_rev, replace_file, visit_files, with_suffix,
};
use crate::capped::Capped;
use crate::error::is_corrupt;
use crate::gathered::Gathered;
use crate::local::MAX_VERSION;
use anyhow::Result;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::path::Path;

/// The version counters of a `files` bucket that need repair, or got it: see
/// [`FilesBackend::repair_counters`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CounterReport {
    /// Keys whose counter isn't a number, or is one that no clock gives (above 2^62),
    /// sorted. A delete that was cut off can have left one without its object, and if it
    /// isn't a number that keeps the key from being created.
    pub damaged: Capped<String>,
    /// Keys of the objects without a counter, sorted. They work without it, and the next
    /// write gives them one.
    pub missing: Capped<String>,
    /// Whether the record of the highest version deleted in the bucket was damaged, or
    /// below a version that is ahead of the clock. One that isn't there is no fault: a
    /// bucket where nothing was deleted has none.
    pub floor: bool,
    /// Keys whose counter couldn't be checked or written, sorted.
    pub failures: Capped<CounterFailure>,
}

impl CounterReport {
    /// Whether there was nothing to repair, and nothing that couldn't be checked.
    pub fn is_clean(&self) -> bool {
        *self == Self::default()
    }
}

/// A key that [`FilesBackend::repair_counters`] couldn't deal with.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CounterFailure {
    pub key: String,
    /// The error with its causes, as text.
    pub error: String,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Check,
    Repair,
}

enum Fault {
    Damaged,
    Missing,
}

/// What one pass over the files finds, without a lock.
struct Found {
    /// Keys whose counter looked damaged or missing. A write under way looks like that too.
    suspects: BTreeSet<String>,
    /// What limits `suspects`: a copy without its counters has every key there.
    gathered: Gathered,
    /// The highest version that a counter or the name of an archived version has.
    highest: u64,
}

impl FilesBackend {
    /// What [`Self::repair_counters`] would repair. Changes no object and no counter.
    pub async fn check_counters(&self) -> Result<CounterReport> {
        self.go_over_counters(Mode::Check).await
    }

    /// Gives a new version to every object whose counter (`<key>.s3dbrev`) is damaged or
    /// missing, and makes the bucket's own record of versions again if that is damaged.
    /// The objects aren't changed, and nothing is deleted.
    ///
    /// Safe while others use the bucket on the same machine: each counter is looked at
    /// again and written under the lock that every read and write of its key takes.
    ///
    /// The new version is above every one that the clock, the times of the files, the other
    /// counters and the archived versions tell of, so whoever still holds an etag from
    /// before gets a [`crate::Cas::Conflict`]. What none of those shows can't be ruled out:
    /// versions given while the clock was ahead, if it was set back since and nothing of
    /// them is left.
    ///
    /// The value under a damaged counter is the last one that was written, which the writer
    /// may not have been told if it died right then. A delete of the object that wasn't
    /// confirmed stays in doubt, see [`crate::GcReport::tombstones_in_doubt`].
    ///
    /// Goes through the whole bucket and on past a key that fails, which is then in
    /// [`CounterReport::failures`]. An error means that no object got a number, as when the
    /// keys to repair take more than [`max_list_bytes`](crate::LocalParams::max_list_bytes).
    pub async fn repair_counters(&self) -> Result<CounterReport> {
        self.go_over_counters(Mode::Repair).await
    }

    async fn go_over_counters(&self, mode: Mode) -> Result<CounterReport> {
        self.check_directory().await?;
        let gathered = Gathered::up_to(self.max_list_bytes, "the keys without a good version counter");
        let (Found { suspects, highest, .. }, floor) = self
            .run(move |files| Ok((find(&files.root, gathered)?, files.recorded_floor()?)))
            .await?;
        let mut report = CounterReport {
            // Releases up to 0.7.1 didn't record the versions ahead of the clock.
            floor: floor.is_none_or(|floor| floor < highest && highest > clock_version()),
            ..Default::default()
        };
        if mode == Mode::Repair && (report.floor || !suspects.is_empty()) {
            // Before any number is given, since each starts above this. Versions ahead of the
            // clock go up one by one, so the lost one is a bit above what is left of them.
            let step = u64::try_from(FILE_TIME_STEP.as_micros()).unwrap_or(0);
            let lowest = highest.saturating_add(step);
            self.attempt(None, move |attempt| {
                attempt.check_writable(FLOOR_KEY)?;
                attempt.raise_floor(lowest)
            })
            .await?;
        }
        for key in suspects {
            match self.go_over_counter(&key, mode).await {
                Ok(Some(Fault::Damaged)) => report.damaged.push(key),
                Ok(Some(Fault::Missing)) => report.missing.push(key),
                Ok(None) => {}
                Err(e) => report.failures.push(CounterFailure {
                    key,
                    error: format!("{e:#}"),
                }),
            }
        }
        Ok(report)
    }

    /// `None` if there is nothing wrong with `key`, now that no write of it is under way.
    async fn go_over_counter(&self, key: &str, mode: Mode) -> Result<Option<Fault>> {
        let lock = match mode {
            Mode::Check => locks::Mode::Shared,
            Mode::Repair => locks::Mode::Exclusive,
        };
        let key_owned = key.to_string();
        self.attempt(Some((key, lock)), move |attempt| {
            let key = &key_owned;
            if mode == Mode::Repair {
                attempt.check_writable(key)?;
            }
            let Some(lock_file) = attempt.lock_existing(key, lock)? else {
                return Ok(None);
            };
            let rev_path = attempt.rev_path(key);
            let fault = match read_rev(&rev_path) {
                Ok(Some(version)) if version <= MAX_VERSION => return Ok(None),
                Ok(Some(_)) => Fault::Damaged,
                Ok(None) if !holds_object(&attempt.data_path(key))? => return Ok(None),
                Ok(None) => Fault::Missing,
                Err(e) if is_corrupt(&e) => Fault::Damaged,
                Err(e) => return Err(e),
            };
            if mode == Mode::Repair {
                let version = attempt.version_after(key, None)?;
                lock_file.change(|| replace_file(&rev_path, version.to_string().as_bytes()))?;
            }
            Ok(Some(fault))
        })
        .await
    }
}

fn relative_key(path: &Path, root: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).to_string_lossy().into_owned()
}

fn find(root: &Path, gathered: Gathered) -> Result<Found> {
    let mut found = Found {
        suspects: BTreeSet::new(),
        gathered,
        highest: 0,
    };
    let mut looked = Ok(());
    let _ = visit_files(root, Links::Refused, |path| {
        // No key has a name that isn't UTF-8.
        if path.to_str().is_some() {
            looked = look_at(&relative_key(path, root), path, &mut found);
        }
        if looked.is_ok() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    })?;
    looked.map(|()| found)
}

fn look_at(key: &str, path: &Path, found: &mut Found) -> Result<()> {
    let has_counter = with_suffix(path, REV_SUFFIX).exists();
    // With a counter of its own it is an object that an older version stored under such a
    // name, and a number would take the place of its contents.
    if let Some(counted) = key.strip_suffix(REV_SUFFIX).filter(|_| !has_counter) {
        let version = read_counter(path)
            .ok()
            .and_then(|counter| counter.trim().parse().ok())
            .filter(|version| *version <= MAX_VERSION);
        match version {
            Some(version) => found.saw(version),
            // Not an object's: `floor` in the report tells of it.
            None if counted == FLOOR_KEY => {}
            None => found.suspect(counted)?,
        }
        return Ok(());
    }
    if !has_counter && key != DB_FILENAME && !key.rsplit('/').next().is_some_and(is_reserved) {
        found.suspect(key)?;
    }
    // `<collection>/.history/<name>/<etag>.json`, the version it was stored under.
    let archived = key.rsplit_once('/').filter(|(dir, _)| dir.contains("/.history/"));
    let version = archived.and_then(|(_, file)| file.strip_suffix(".json")?.parse().ok());
    if let Some(version) = version {
        found.saw(version);
    }
    Ok(())
}

impl Found {
    fn suspect(&mut self, key: &str) -> Result<()> {
        self.gathered.take(key)?;
        self.suspects.insert(key.to_string());
        Ok(())
    }

    fn saw(&mut self, version: u64) {
        if version <= MAX_VERSION {
            self.highest = self.highest.max(version);
        }
    }
}

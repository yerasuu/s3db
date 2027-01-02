//! Deletes many keys, each as [`S3Backend::delete_by_ballots`] does, but for what that leaves, which goes in requests that
//! they share.

use super::deciding::{Goal, Left};
use super::names::Key;
use super::{S3Backend, is_turned_down, note_failed_delete, report_delete};
use crate::backend::{DeleteOutcome, is_contended, is_undecided};
use anyhow::{Error, Result};
use futures::{FutureExt, StreamExt};

/// Keys deleted at once. MEGA S4 takes some 50 changes of a bucket per second, whatever their kind, and it takes this many
/// writers to get there: each waits for its `PUT`, one in twenty of them for three seconds. More would only wait longer.
const CONCURRENT_KEYS: usize = 32;
/// How many share the requests that take away what is left of them. Mostly a deletion leaves four objects, half of them
/// for each of two requests.
const SHARING_KEYS: usize = 100;

impl S3Backend {
    /// As on other endpoints, it ends at the first requests that do nothing: if of the keys that share them none could be
    /// deleted, the rest aren't tried, and count as unconfirmed.
    ///
    /// # Errors
    ///
    /// A permanent one, or one of a damaged key, only if nothing was deleted, nor may have been.
    pub(in crate::s3) async fn delete_many_by_ballots(&self, names: &[String]) -> Result<DeleteOutcome> {
        // If any can't be deleted, none is.
        let keys = names.iter().map(|name| Key::new(name)).collect::<Result<Vec<_>>>()?;
        let mut outcome = DeleteOutcome::new(names.len(), 0);
        if keys.is_empty() {
            return Ok(outcome);
        }
        self.prepare_to_write().await?;
        let mut left = Vec::new();
        for (round, keys) in keys.chunks(SHARING_KEYS).enumerate() {
            let begin = round * SHARING_KEYS;
            // What the keys before these left goes meanwhile: otherwise the store would do nothing else while the last ones
            // of each round are waited for. It is the same for each key, whose own requests keep their order.
            let before = std::mem::take(&mut left);
            let (mut failed, ()) = futures::join!(self.delete_leaving(keys, &mut left), self.clean_together(before));
            let confirmed = keys.len() - failed.len();
            let is_nothing_done = round == 0 && confirmed == 0 && !failed.iter().any(|(_, error)| is_undecided(error));
            if is_nothing_done && let Some(at) = failed.iter().position(|(_, error)| is_turned_down(error)) {
                self.clean_together(left).await;
                return Err(failed.swap_remove(at).1);
            }
            for (at, error) in &failed {
                note_failed_delete(&names[begin + at], &keys[*at], error);
            }
            outcome.confirmed += confirmed;
            if confirmed == 0 {
                let mut transient = failed.iter().filter(|(_, error)| !is_turned_down(error)).peekable();
                if transient.peek().is_some() {
                    let is_contended = transient.all(|(_, error)| is_contended(error));
                    for name in &names[begin + keys.len()..] {
                        report_delete(name, is_contended);
                    }
                }
                break;
            }
        }
        self.clean_together(left).await;
        Ok(outcome)
    }

    /// The positions of those that aren't confirmed to be deleted, and why. What they leave is added to `left`.
    async fn delete_leaving<'a>(&self, keys: &'a [Key], left: &mut Vec<(&'a Key, Left)>) -> Vec<(usize, Error)> {
        let goal = Goal::deletion();
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let deletions: Vec<_> = (keys.iter().enumerate())
            .map(|(at, key)| self.decide_leaving(key, &goal).map(move |decided| (at, decided)))
            .collect();
        // In any order: one that takes long would keep the place of those that end before it.
        let decided: Vec<_> = futures::stream::iter(deletions)
            .buffer_unordered(CONCURRENT_KEYS)
            .collect()
            .await;
        let mut failed = Vec::new();
        for (at, (answer, leftover)) in decided {
            left.extend(leftover.map(|leftover| (&keys[at], leftover)));
            if let Err(error) = answer {
                failed.push((at, error));
            }
        }
        failed
    }
}

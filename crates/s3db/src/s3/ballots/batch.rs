//! Deletes many keys, each as [`S3Backend::delete_by_ballots`] does, but for what that leaves, which goes in requests that
//! they share.

use super::deciding::Goal;
use super::names::Key;
use super::{S3Backend, is_turned_down, note_failed_delete, report_delete};
use crate::backend::{DeleteOutcome, is_contended, is_undecided};
use anyhow::{Error, Result};
use futures::StreamExt;

/// Keys deleted at once.
const CONCURRENT_KEYS: usize = 16;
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
        for (round, keys) in keys.chunks(SHARING_KEYS).enumerate() {
            let begin = round * SHARING_KEYS;
            let mut failed = self.delete_sharing(keys).await;
            let confirmed = keys.len() - failed.len();
            let is_nothing_done = round == 0 && confirmed == 0 && !failed.iter().any(|(_, error)| is_undecided(error));
            if is_nothing_done && let Some(at) = failed.iter().position(|(_, error)| is_turned_down(error)) {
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
        Ok(outcome)
    }

    /// The positions of those that aren't confirmed to be deleted, and why.
    async fn delete_sharing(&self, keys: &[Key]) -> Vec<(usize, Error)> {
        let goal = Goal::deletion();
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let deletions: Vec<_> = keys.iter().map(|key| self.decide_leaving(key, &goal)).collect();
        let decided: Vec<_> = futures::stream::iter(deletions)
            .buffered(CONCURRENT_KEYS)
            .collect()
            .await;
        let (mut failed, mut left) = (Vec::new(), Vec::new());
        for (at, (answer, leftover)) in decided.into_iter().enumerate() {
            left.extend(leftover.map(|leftover| (&keys[at], leftover)));
            if let Err(error) = answer {
                failed.push((at, error));
            }
        }
        self.clean_together(left).await;
        failed
    }
}

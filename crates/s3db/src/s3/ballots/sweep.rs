//! Removes what dead processes have left: see section 9 of `docs/s3db-slot-arbitration.md`.
//!
//! What can't count any more is removed as it is. Anything else first gets a ballot of this call on top, and what a dead
//! process left is under it then: a claim is never deleted for being old, nor the deletion of somebody else.

use super::super::{Listed, MIN_UPLOAD_BYTES_PER_SEC, RESPONSE_TIMEOUT, Retries, S3Backend, listed_entries, listing};
use super::Ballots;
use super::deciding::{Goal, Left};
use super::names::{Key, ROOT, SEPARATOR, UPLOADS, is_upload};
use super::objects::Objects;
use crate::arbitration::{BallotSweep, tell_swept};
use crate::backend::ListPage;
use crate::store_clock;
use anyhow::Result;
use futures::StreamExt;
use std::time::Duration;

/// How old something has to be for whoever was at it to be taken for dead, on top of the longest that its requests can take.
/// Far more than they wait for one another, as nobody is asked.
const ABANDONED_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
/// Keys seen to at once.
const CONCURRENT_KEYS: usize = 16;

/// Whether something stored at `stored_ms` is older than `age`. Not if that isn't known.
fn is_past(now_ms: u64, stored_ms: Option<u64>, age: Duration) -> bool {
    let age_ms = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
    stored_ms.is_some_and(|stored_ms| now_ms.saturating_sub(stored_ms) >= age_ms)
}

struct Page {
    listed: Vec<Listed>,
    has_more: bool,
    /// Never later than what the store says, by whose clock the objects have their times.
    now_ms: u64,
}

/// The objects that one page showed of what seems to be a key.
struct Group {
    /// What all their names begin with. If that is of no key, it is all of the name of a single one.
    start: String,
    listed: Vec<Listed>,
    is_cut: bool,
}

/// What to do with a key.
enum Work {
    /// It is as it should be.
    Nothing,
    /// To remove these, which can't count any more.
    Remove(Vec<String>),
    /// The same, and there are more than the page has.
    RemoveBelow(Box<Left>),
    Settle,
}

impl S3Backend {
    /// One page of a [sweep](crate::arbitration::sweep), which goes over the uploads and then over the keys.
    pub(in crate::s3) async fn sweep_page_by_ballots(
        &self,
        state: &Ballots,
        after: Option<String>,
    ) -> Result<ListPage> {
        self.ensure_bucket_of_ballots(state).await?;
        let mut swept = BallotSweep::default();
        let after = after.filter(|after| !after.is_empty());
        let next = match after {
            Some(after) if !after.starts_with(UPLOADS) => self.sweep_keys(&after, &mut swept).await?,
            after => {
                let next = self.sweep_uploads(after, &mut swept).await?;
                Some(next.unwrap_or_else(|| ROOT.to_string()))
            }
        };
        tell_swept(swept, next);
        Ok(ListPage {
            entries: Vec::new(),
            next_after: None,
        })
    }

    async fn page_to_sweep(&self, root: &str, after: Option<&str>) -> Result<Page> {
        let mut listing = listing::Listing::new(&self.bucket, root, after);
        let mut retries = Retries::LeftAbove;
        loop {
            let request = self.client().list_objects_v2().bucket(&self.bucket).prefix(root);
            let request = request
                .set_start_after(after.map(str::to_string))
                .set_continuation_token(listing.token().map(str::to_string));
            let page = store_clock::listed(self, self.send_listing(root, request, retries));
            let ((page, _), now) = page.await?;
            retries = Retries::OfTheSdk;
            let listed = listed_entries(&page)?;
            let has_more = listing.advance(&page, &listed)?;
            if has_more && listed.is_empty() {
                continue;
            }
            return Ok(Page {
                listed,
                has_more,
                now_ms: now.now_ms(),
            });
        }
    }

    /// Those of nobody: whoever uploads one removes it, and only a process that died, or a request that landed once its
    /// caller had gone, leaves it. If one is removed under a process that is only slow, its copy finds nothing, and
    /// stores nothing.
    async fn sweep_uploads(&self, after: Option<String>, swept: &mut BallotSweep) -> Result<Option<String>> {
        let Page {
            listed,
            has_more,
            now_ms,
        } = self.page_to_sweep(UPLOADS, after.as_deref()).await?;
        let next = listed.last().filter(|_| has_more).map(|last| last.key.clone());
        let mut old = Vec::new();
        for upload in listed {
            // By the clock of some servers it is stored when it begins to arrive.
            let size = u64::try_from(upload.size).unwrap_or(0);
            let longest = RESPONSE_TIMEOUT + Duration::from_secs(size / MIN_UPLOAD_BYTES_PER_SEC);
            if !is_upload(&upload.key) {
                swept.damaged.push(upload.key);
            } else if is_past(now_ms, upload.stored_ms(), ABANDONED_AFTER + longest) {
                old.push(upload.key);
            } else {
                swept.too_recent += 1;
            }
        }
        match self.remove_objects(&"some abandoned uploads", &old).await {
            Ok(()) => swept.uploads_removed += old.len() as u64,
            Err(error) => {
                note_failure("some abandoned uploads", &error);
                old.into_iter().for_each(|name| swept.failed.push(name));
            }
        }
        Ok(next)
    }

    async fn sweep_keys(&self, after: &str, swept: &mut BallotSweep) -> Result<Option<String>> {
        let Page {
            listed,
            has_more,
            now_ms,
        } = self.page_to_sweep(ROOT, Some(after)).await?;
        let (groups, next) = grouped(listed, has_more);
        let mut to_remove = Vec::new();
        let mut keys_to_remove = Vec::new();
        let mut others = Vec::new();
        for group in groups {
            // Of the last that came. Not known if it isn't of any of them.
            let newest = group.listed.iter().map(Listed::stored_ms);
            let newest = newest.reduce(|one, other| Some(one?.max(other?))).flatten();
            let Ok((name, key, work)) = Group::work(group.listed, group.is_cut) else {
                swept.damaged.push(group.start);
                continue;
            };
            match work {
                Work::Nothing => {}
                Work::Remove(names) => {
                    to_remove.extend(names);
                    keys_to_remove.push(name);
                }
                // Whoever it is of would lose its turn, and be told that nobody knows what came of its write.
                Work::Settle if !is_past(now_ms, newest, ABANDONED_AFTER) => swept.too_recent += 1,
                work => others.push((name, key, work)),
            }
        }
        match self.remove_objects(&"some keys", &to_remove).await {
            Ok(()) => swept.removed += to_remove.len() as u64,
            Err(error) => {
                note_failure("some keys", &error);
                keys_to_remove.into_iter().for_each(|name| swept.failed.push(name));
            }
        }
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let others: Vec<_> = others
            .into_iter()
            .map(|(name, key, work)| self.see_to(name, key, work))
            .collect();
        let mut others = futures::stream::iter(others).buffered(CONCURRENT_KEYS);
        while let Some((name, done)) = others.next().await {
            match done {
                Ok(()) => swept.settled += 1,
                Err(error) => {
                    note_failure(&crate::redact::key(&name), &error);
                    swept.failed.push(name);
                }
            }
        }
        Ok(next)
    }

    async fn see_to(&self, name: String, key: Key, work: Work) -> (String, Result<()>) {
        let done = match work {
            Work::RemoveBelow(left) => self.sweep_below(&key, *left).await,
            _ => self.decide(&key, &Goal::Settle).await.map(|_| ()),
        };
        (name, done)
    }
}

impl Group {
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] if this crate wouldn't have left it like that.
    fn work(listed: Vec<Listed>, is_cut: bool) -> Result<(String, Key, Work)> {
        let first = listed.first().map_or("", |first| first.key.as_str());
        let (name, key) = Key::of_object(first)?;
        let objects = Objects::read(&key, listed, is_cut)?;
        if !objects.is_settled() {
            return Ok((name, key, Work::Settle));
        }
        let names = match objects.view().ballot() {
            None => objects.strays(&key),
            Some(ballot) => objects.outdated(&key, ballot),
        };
        let work = match is_cut.then(|| Left::of_a_value(objects)).flatten() {
            Some(left) => Work::RemoveBelow(Box::new(left)),
            None if names.is_empty() => Work::Nothing,
            None => Work::Remove(names),
        };
        Ok((name, key, work))
    }

    /// What comes after all the ballots of the key, also those that land later: some of its objects without the others
    /// would be taken for all of it.
    fn end(&self) -> String {
        let last = self.listed.last().map_or("", |last| last.key.as_str());
        if !self.start.ends_with(SEPARATOR) {
            return last.to_string();
        }
        // Names beyond that aren't of any ballot, and the listing has to advance all the same.
        format!("{}~", self.start).max(last.to_string())
    }
}

/// What the names of all the objects of the same key begin with. All of `name` if it is of none.
fn start_of(name: &str) -> &str {
    let end = name.find(SEPARATOR).map_or(name.len(), |at| at + SEPARATOR.len_utf8());
    &name[..end]
}

/// The groups of a page that are whole, or its only one, and what the next page begins after.
fn grouped(listed: Vec<Listed>, has_more: bool) -> (Vec<Group>, Option<String>) {
    let mut groups: Vec<Group> = Vec::new();
    for object in listed {
        let start = start_of(&object.key);
        match groups.last_mut().filter(|group| group.start == start) {
            Some(group) => group.listed.push(object),
            None => groups.push(Group {
                start: start.to_string(),
                listed: vec![object],
                is_cut: false,
            }),
        }
    }
    if !has_more {
        return (groups, None);
    }
    // The rest of it may be in the next page, and what is there isn't to be read without this.
    let split = groups.pop();
    if let Some(last) = groups.last() {
        let next = last.end();
        return (groups, Some(next));
    }
    let Some(split) = split else {
        return (groups, None);
    };
    let next = split.end();
    (vec![Group { is_cut: true, ..split }], Some(next))
}

fn note_failure(what: &str, error: &anyhow::Error) {
    tracing::warn!(
        target: "s3db::s3",
        %what,
        cause = %crate::redact::cause(error.as_ref()),
        "a sweep couldn't remove what was left in the bucket"
    );
}

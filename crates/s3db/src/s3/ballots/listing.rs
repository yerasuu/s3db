//! Lists keys by the objects that they are made of.
//!
//! What a key has is only told by objects that were there at the same time, which those of one page were. So a key whose
//! objects may go on in the next page isn't read from this one: the next begins with it. All the others are read as
//! section 5 of `docs/s3db-slot-arbitration.md` says, and one whose last value isn't firm is made so, as a read does.

use super::super::{Listed, Retries, S3Backend, listed_entries, listing};
use super::deciding::Goal;
use super::names::{Key, before_objects, past_objects};
use super::objects::{Content, Objects};
use super::{Ballots, MAX_LOOKS};
use crate::backend::{ListPage, is_before_removing, is_noticing_creations, notice_creations, tell_stored_time};
use crate::error::fail;
use crate::gathered::Gathered;
use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};

/// The most objects that a page can have.
const PAGE: usize = 1000;
/// Keys of a page seen to at once, of those that take more than the page.
const CONCURRENT_KEYS: usize = 16;

/// A key with all that one page showed of it.
struct Found {
    /// As its callers know it.
    name: String,
    key: Key,
    objects: Objects,
}

impl Found {
    /// Whether the page is enough to say what the key has.
    fn is_told(&self) -> bool {
        let is_firm = self.objects.view().is_firm && !self.objects.is_cut;
        is_firm && !(is_before_removing() && self.may_be_created())
    }

    fn may_be_listed(&self) -> bool {
        !self.is_told() || self.objects.view().content().is_some()
    }

    /// Whether nothing is there, and somebody may still be about to change that.
    fn may_be_created(&self) -> bool {
        let view = self.objects.view();
        view.content().is_none() && (self.objects.is_cut || !view.is_firm || self.objects.has_open_claim())
    }
}

/// Some keys in order, and whether there may be more after them.
struct Keys {
    found: Vec<Found>,
    has_more: bool,
}

impl S3Backend {
    pub(in crate::s3) async fn list_page_by_ballots(
        &self,
        state: &Ballots,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        self.before_listing_ballots(state, prefix).await?;
        self.page_of_keys(prefix, after, limit, Retries::LeftAbove).await
    }

    pub(in crate::s3) async fn list_prefix_by_ballots(
        &self,
        state: &Ballots,
        prefix: &str,
    ) -> Result<Vec<(String, u64)>> {
        self.before_listing_ballots(state, prefix).await?;
        let mut room = self.max_list_bytes;
        let mut entries = Vec::new();
        let mut after = None;
        loop {
            // To begin again from above would be to begin with the first page.
            let retries = match after {
                None => Retries::LeftAbove,
                Some(_) => Retries::OfTheSdk,
            };
            let page = self.page_of_keys(prefix, after.as_deref(), PAGE, retries).await?;
            room = self.room_left(prefix, room, &page.entries)?;
            entries.extend(page.entries);
            if page.next_after.is_none() {
                return Ok(entries);
            }
            after = page.next_after;
        }
    }

    /// For one of [`crate::backend::creations_ended`] it also tells of the keys under `prefix` that somebody may be about
    /// to create, from whatever machine, which takes going over all of them.
    async fn before_listing_ballots(&self, state: &Ballots, prefix: &str) -> Result<()> {
        self.ensure_bucket_of_ballots(state).await?;
        if !is_noticing_creations() {
            return Ok(());
        }
        let mut gathered = Gathered::up_to(self.max_list_bytes, "the keys that may still be created");
        let mut keys = Vec::new();
        let mut after = None;
        loop {
            let mut page = self.scan(prefix, after.as_deref(), PAGE, Retries::OfTheSdk).await?;
            after = page.found.last().map(|last| last.name.clone());
            page.found.retain(Found::may_be_created);
            for Found { name, .. } in page.found {
                gathered.take(&name)?;
                keys.push(name);
            }
            if !page.has_more {
                notice_creations(keys);
                return Ok(());
            }
        }
    }

    /// Sees to it that nothing that anybody sent before this lands after it as the value of any key, from whatever machine.
    /// One that goes on with a write afterwards begins it again, with what it knows by then.
    ///
    /// # Errors
    ///
    /// Also if an object there isn't one of a key: nobody can tell what it is then.
    pub(super) async fn close_all(&self) -> Result<()> {
        let mut after = None;
        loop {
            let page = self.scan("", after.as_deref(), PAGE, Retries::OfTheSdk).await?;
            after = page.found.last().map(|last| last.name.clone());
            let open = page.found.into_iter().filter(|found| !found.objects.is_closed());
            // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
            let open: Vec<_> = open.map(|found| self.close(found)).collect();
            let closing = futures::stream::iter(open).buffer_unordered(CONCURRENT_KEYS);
            closing.try_collect::<()>().await?;
            if !page.has_more {
                return Ok(());
            }
        }
    }

    async fn close(&self, found: Found) -> Result<()> {
        let closed = self.decide(&found.key, &Goal::Close).await;
        let closed = closed.with_context(|| format!("{}: what may be on its way to it couldn't be stopped", found.key));
        closed.map(|_| ())
    }

    /// Up to `limit` keys that have a value. As the callers of [`crate::Backend::list_page`] take a page without entries
    /// for the end, it goes on until there are some, or no more keys.
    async fn page_of_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        mut retries: Retries,
    ) -> Result<ListPage> {
        let limit = limit.clamp(1, PAGE);
        // Those of each key, and one more, which tells that the last of them is whole.
        let objects = (2 * limit + 1).min(PAGE);
        let mut after = after.map(str::to_string);
        loop {
            let Keys {
                mut found,
                mut has_more,
            } = self.scan(prefix, after.as_deref(), objects, retries).await?;
            retries = Retries::OfTheSdk;
            let mut room = limit;
            let taken = found.iter().take_while(|found| {
                let fits = room > 0;
                if fits && found.may_be_listed() {
                    room -= 1;
                }
                fits
            });
            let taken = taken.count();
            has_more |= taken < found.len();
            found.truncate(taken);
            after = found.last().map(|last| last.name.clone());
            // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
            let sizes: Vec<_> = found.into_iter().map(|found| self.size_of(found)).collect();
            let sizes = futures::stream::iter(sizes).buffered(CONCURRENT_KEYS);
            let entries: Vec<_> = sizes.try_filter_map(|entry| async { Ok(entry) }).try_collect().await?;
            if !entries.is_empty() || !has_more {
                let next_after = after.filter(|_| has_more);
                return Ok(ListPage { entries, next_after });
            }
        }
    }

    /// `None` if the key has no value.
    async fn size_of(&self, found: Found) -> Result<Option<(String, u64)>> {
        let content = match found.is_told() {
            true => found.objects.view().content().cloned(),
            false => self.find_to_list(&found.key).await?,
        };
        Ok(content.map(|content| {
            tell_stored_time(&found.name, || content.stored_at);
            (found.name, content.size)
        }))
    }

    /// The last value of `key`, from a listing of its own.
    async fn find_to_list(&self, key: &Key) -> Result<Option<Content>> {
        for _ in 0..MAX_LOOKS {
            match self.find(key).await? {
                None if !self.stays_absent(key).await? => {}
                found => return Ok(found),
            }
        }
        fail!(
            Unconfirmed,
            "{key} was written each time it was about to be listed as absent"
        )
    }

    /// The keys under `prefix` and after `after` that one page of `limit` objects has. If they aren't all, and the page
    /// has no whole one, there is only its first, [cut](Objects::is_cut).
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] if any object there isn't one of a key: it may be of a later version, and a listing
    /// without its key would say that there is none.
    async fn scan(&self, prefix: &str, after: Option<&str>, limit: usize, mut retries: Retries) -> Result<Keys> {
        let root = before_objects(prefix);
        let start = after.map(past_objects);
        let mut listing = listing::Listing::new(&self.bucket, &root, start.as_deref()).shown_as(prefix);
        let (listed, has_more) = loop {
            let request = self.client().list_objects_v2().bucket(&self.bucket).prefix(&root);
            let request = request
                .set_start_after(start.clone())
                .set_continuation_token(listing.token().map(str::to_string))
                .max_keys(i32::try_from(limit).unwrap_or(i32::MAX));
            let (page, _) = self.send_listing(prefix, request, retries).await?;
            retries = Retries::OfTheSdk;
            let listed = listed_entries(&page)?;
            let has_more = listing.advance(&page, &listed)?;
            if !has_more || !listed.is_empty() {
                break (listed, has_more);
            }
        };
        let mut found: Vec<Found> = Vec::new();
        let mut listed = listed.into_iter().peekable();
        while let Some(first) = listed.next() {
            let (name, key) = Key::of_object(&first.key)?;
            let mut own = vec![first];
            while let Some(next) = listed.next_if(|next: &Listed| next.key.starts_with(&key.prefix)) {
                own.push(next);
            }
            let is_cut = has_more && listed.peek().is_none();
            let objects = Objects::read(&key, own, is_cut)?;
            if is_cut && !found.is_empty() {
                break;
            }
            found.push(Found { name, key, objects });
        }
        Ok(Keys { found, has_more })
    }
}

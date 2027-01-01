//! Goes from one page of a listing to the next, and makes sure that it gets anywhere.
//!
//! What comes after a page is up to the endpoint, which could go on for ever: with the same page, with two in turns, or
//! with pages that have nothing. S3 lists in ascending order of key, so a listing that advances never has a key at or
//! before one that it has had, and that needs no memory of the earlier pages. What would come out of any other isn't
//! only endless: a caller takes a key that isn't listed for one that is gone.
//!
//! Nor may a page have a key that isn't under the prefix, as from an endpoint that takes no notice of it. Sweeps delete
//! what they list, so this is what keeps them from deleting the rest of the bucket.

use super::Listed;
use anyhow::Result;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;

/// How many pages in a row may have no keys. S3 may send some, and says that there are more all the same.
const MAX_EMPTY_PAGES: u32 = 1000;

pub(super) struct Listing<'a> {
    bucket: &'a str,
    prefix: &'a str,
    /// What errors call it, if not by the prefix.
    shown: &'a str,
    /// The last key so far, or the one that the listing begins after.
    last: Option<String>,
    empty_pages: u32,
    token: Option<String>,
}

impl<'a> Listing<'a> {
    pub(super) fn new(bucket: &'a str, prefix: &'a str, after: Option<&str>) -> Self {
        Listing {
            bucket,
            prefix,
            shown: prefix,
            last: after.map(str::to_string),
            empty_pages: 0,
            token: None,
        }
    }

    pub(super) fn shown_as(self, shown: &'a str) -> Self {
        Listing { shown, ..self }
    }

    /// What asks for the next page. `None` for the first one.
    pub(super) fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    pub(super) fn last(&self) -> Option<&str> {
        self.last.as_deref()
    }

    /// Takes `listed`, all the keys of `page`, for the next ones. `false` if it is the last page.
    ///
    /// # Errors
    ///
    /// If a key isn't under the prefix, or the listing doesn't advance or can't be continued. The caller must not return
    /// what it has so far: it would be taken for complete.
    pub(super) fn advance(&mut self, page: &ListObjectsV2Output, listed: &[Listed]) -> Result<bool> {
        let mut last = self.last.as_deref();
        for Listed { key, .. } in listed {
            // Not left out: what is under the prefix may be missing from such a page.
            if !key.starts_with(self.prefix) {
                return Err(self.broken("S3 listed a key that isn't under the prefix it was asked for"));
            }
            if last.is_some_and(|last| key.as_str() <= last) {
                return Err(self.broken("S3 listed a key again, or not in ascending order"));
            }
            last = Some(key);
        }
        self.last = last.map(str::to_string);
        if !page.is_truncated().unwrap_or(false) {
            return Ok(false);
        }
        self.empty_pages = if listed.is_empty() { self.empty_pages + 1 } else { 0 };
        if self.empty_pages > MAX_EMPTY_PAGES {
            return Err(self.broken("S3 keeps returning truncated pages without keys"));
        }
        match page.next_continuation_token() {
            Some(token) if Some(token) != self.token() => self.token = Some(token.to_string()),
            _ => return Err(self.broken("S3 returned a truncated page with no way to continue it")),
        }
        Ok(true)
    }

    fn broken(&self, what: &str) -> anyhow::Error {
        crate::backend::permanent(anyhow::anyhow!(
            "listing {} in {}: {what} (check the S3 endpoint/proxy)",
            self.shown,
            self.bucket
        ))
    }
}

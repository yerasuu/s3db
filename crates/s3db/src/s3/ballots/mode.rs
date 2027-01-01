//! Which buckets are written with ballots. One that is has a mark, as whoever doesn't know of them would take it for an
//! empty one.

use super::super::{DELETE_PROBE_PREFIX, Retries, S3Backend, listed_entries, listing};
use super::probe::Verdict;
use super::{Ballots, requests};
use crate::backend::{is_permanent, permanent};
use crate::error::{ErrorKind, fail};
use crate::pulse::Pulse;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::sync::Arc;

pub(in crate::s3) const MARK_KEY: &str = ".conf/s3-arbitration.json";
/// Always the same bytes, so it doesn't matter who writes them last.
const MARK: &[u8] = b"{\"protocol\":\"ballots\",\"version\":1}\n";
/// Far more than one has.
const MAX_MARK_BYTES: u64 = 4096;

/// What any version of the mark says.
#[derive(Deserialize)]
struct Mark {
    protocol: String,
    version: u32,
}

impl S3Backend {
    /// Call it before reading anything.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Corrupt`] if the mark is damaged, and [`ErrorKind::Refused`] if it is of something else or there is
    /// none and the bucket has data.
    pub(super) async fn ensure_bucket_of_ballots(&self, state: &Ballots) -> Result<()> {
        if state.is_marked.get().is_some() {
            return Ok(());
        }
        if self.has_mark().await? {
            let _ = state.is_marked.set(());
            return Ok(());
        }
        if !self.has_anything().await? {
            return Ok(());
        }
        // Another process may have begun since.
        if self.has_mark().await? {
            let _ = state.is_marked.set(());
            return Ok(());
        }
        Err(permanent(anyhow::anyhow!(
            "the bucket {} has objects, and they weren't written with `experimental_arbitration`, which wouldn't see \
             them: it needs a bucket of its own, empty to begin with. Nothing was written",
            self.bucket
        )))
    }

    /// Call it before writing anything. The first time, it also finds out whether the endpoint can be used.
    ///
    /// # Errors
    ///
    /// Also if the endpoint can't be used, which is a permanent one, or if that can't be told, which isn't remembered.
    pub(super) async fn prepare_to_write(&self) -> Result<()> {
        let Some(state) = &self.ballots else {
            return Err(permanent(anyhow::anyhow!("this backend doesn't write with ballots")));
        };
        if state.is_ready.get().is_some() {
            return Ok(());
        }
        let pulse = Pulse::new();
        pulse.follow(self.begin_writing(state, &pulse)).await
    }

    /// For the call that `pulse` follows.
    async fn begin_writing(&self, state: &Ballots, pulse: &Arc<Pulse>) -> Result<()> {
        let _first = state.probing.turn(pulse).await;
        if state.is_ready.get().is_some() {
            return Ok(());
        }
        self.ensure_bucket_of_ballots(state).await?;
        let verdict = match state.verdict.get() {
            Some(known) => known,
            None => {
                let verdict = self.probe_ballots().await.with_context(|| {
                    format!(
                        "couldn't check that this S3 endpoint can be used with `experimental_arbitration`, so nothing \
                         was written (the credentials need read, write and delete access to {DELETE_PROBE_PREFIX}/)"
                    )
                })?;
                if let Verdict::Unfit(why) = &verdict {
                    tracing::error!(target: "s3db::s3", why, "this S3 endpoint can't be used with ballots, so every write is refused");
                }
                state.verdict.get_or_init(|| verdict)
            }
        };
        if let Verdict::Unfit(why) = verdict {
            return Err(permanent(anyhow::anyhow!(
                "this S3 endpoint can't be used with `experimental_arbitration`: {why}, so writes would be silently \
                 lost. Nothing was written"
            )));
        }
        if state.is_marked.get().is_none() {
            requests::store(self, MARK_KEY, MARK).await?;
            let _ = state.is_marked.set(());
        }
        let _ = state.is_ready.set(());
        Ok(())
    }

    async fn has_mark(&self) -> Result<bool> {
        let (body, etag) = self.read(MARK_KEY, MAX_MARK_BYTES).await?;
        if etag.is_none() {
            return Ok(false);
        }
        let body = body.unwrap_or_default();
        if body == MARK {
            return Ok(true);
        }
        match serde_json::from_slice::<Mark>(&body) {
            Ok(Mark { protocol, version }) if (protocol.as_str(), version) != ("ballots", 1) => {
                Err(permanent(anyhow::anyhow!(
                    "the bucket {} is written with version {version} of the protocol {protocol:?}, which this release \
                     of s3db doesn't know",
                    self.bucket
                )))
            }
            _ => fail!(
                Corrupt,
                "{MARK_KEY} is damaged, which says how the bucket {} is written: it has to be {}",
                self.bucket,
                String::from_utf8_lossy(MARK).trim_end()
            ),
        }
    }

    /// Whether the bucket has any object but those that an endpoint is tried out with.
    async fn has_anything(&self) -> Result<bool> {
        let mut listing = listing::Listing::new(&self.bucket, "", None);
        loop {
            let request = self.client().list_objects_v2().bucket(&self.bucket);
            let request = request.set_continuation_token(listing.token().map(str::to_string));
            let (page, _) = self.send_listing("the bucket", request, Retries::LeftAbove).await?;
            let listed = listed_entries(&page)?;
            let is_probe = |key: &str| {
                key.strip_prefix(DELETE_PROBE_PREFIX)
                    .is_some_and(|rest| rest.starts_with('/'))
            };
            if listed.iter().any(|object| !is_probe(&object.key)) {
                return Ok(true);
            }
            if !listing.advance(&page, &listed)? {
                return Ok(false);
            }
        }
    }

    /// For a backend without ballots, before the first write of each kind, before what a removal goes by is read and
    /// before a database is opened: it would take the bucket for an empty one, and say that what is there is deleted, and
    /// nobody with ballots would see what it writes.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Config`] if the bucket is written with them, whatever the version. Also if that can't be told,
    /// which isn't remembered.
    pub(in crate::s3) async fn ensure_plain_bucket(&self) -> Result<()> {
        if self.is_plain.get().is_some() {
            return Ok(());
        }
        match self.read(MARK_KEY, MAX_MARK_BYTES).await {
            Ok((_, None)) => {}
            Ok((_, Some(_))) => {
                return Err(ErrorKind::Config.tag(permanent(anyhow::anyhow!(
                    "the bucket {} is written with `experimental_arbitration`, and this backend doesn't have it: it would \
                     see none of its data. Nothing was written",
                    self.bucket
                ))));
            }
            // Credentials limited to some prefixes were enough before there were any such buckets.
            Err(error) if is_permanent(&error) => {
                tracing::debug!(target: "s3db::s3", error = %error, "couldn't look for the mark of `experimental_arbitration`");
            }
            Err(error) => {
                return Err(error.context("couldn't check how the bucket is written, so nothing was"));
            }
        }
        let _ = self.is_plain.set(());
        Ok(())
    }
}

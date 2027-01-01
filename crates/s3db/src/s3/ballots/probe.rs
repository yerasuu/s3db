//! Whether this endpoint can be used with ballots, which rest on a listing showing all that was stored or deleted before
//! it was asked for.
//!
//! It proves nothing. It only turns down an endpoint that gets it wrong almost always, from one machine and at this
//! moment: one that fails now and then passes, and loses writes without a sign.

use super::super::conditional_put::{WRITERS, race_body};
use super::super::{DELETE_PROBE_PREFIX, Listed, REMOVAL_TIMEOUT, Retries, S3Backend, listed_entries};
use super::deciding::bare;
use super::requests::{store, url_encoded};
use crate::doubt::md5_etag;
use crate::error::fail;
use anyhow::{Context, Result};
use futures::future::join_all;

const ROUNDS: u32 = 3;
/// In their order. What a key ends with, and what the names of its ballots have in place of some characters, come first.
const ORDERED: [&str; 4] = ["!", "\"0", "#", "a"];

#[derive(Debug)]
pub(super) enum Verdict {
    Fit,
    Unfit(&'static str),
}

impl S3Backend {
    /// 37 requests: 4 `HEAD`, 15 `PUT`, 1 copy, 15 listings and 2 batch deletes.
    pub(super) async fn probe_ballots(&self) -> Result<Verdict> {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).context("generating a probe id")?;
        let root = format!("{DELETE_PROBE_PREFIX}/ballots-{:032x}/", u128::from_be_bytes(id));
        let mut keys = Vec::new();
        let verdict = self.try_out_ballots(&root, &mut keys).await;
        // Also after an error, which may come from a write that did land.
        let removal = tokio::time::timeout(REMOVAL_TIMEOUT, self.remove_objects(&root, &keys)).await;
        if !matches!(removal, Ok(Ok(()))) {
            tracing::warn!(target: "s3db::s3", prefix = root, "couldn't delete some probe objects, which are safe to delete by hand");
        }
        verdict
    }

    /// The keys that it writes are added to `keys`.
    async fn try_out_ballots(&self, root: &str, keys: &mut Vec<String>) -> Result<Verdict> {
        // Or the first writer could be done before the others are even sent.
        self.connect_writers(&format!("{root}none")).await;
        for round in 0..ROUNDS {
            if !self
                .writers_see_each_other(&format!("{root}{round}/"), round, keys)
                .await?
            {
                return Ok(Verdict::Unfit(
                    "its listings don't always show what was stored before they were asked for",
                ));
            }
        }
        self.try_out_listing(&format!("{root}order/"), keys).await
    }

    /// Several write an object each, all at once, and then list. Of any two, whoever lists last has to see both.
    async fn writers_see_each_other(&self, prefix: &str, round: u32, keys: &mut Vec<String>) -> Result<bool> {
        let names: &Vec<String> = &(0..WRITERS).map(|writer| format!("{prefix}{writer}")).collect();
        keys.extend_from_slice(names);
        let writers = names.iter().enumerate().map(|(writer, name)| async move {
            store(self, name, race_body(writer, round).as_bytes()).await?;
            let listed = self.list_probe(prefix, None).await?;
            anyhow::Ok(names.iter().map(|name| is_listed(&listed, name)).collect::<Vec<_>>())
        });
        let seen = join_all(writers).await.into_iter().collect::<Result<Vec<_>>>()?;
        let sees = |one: usize, other: usize| seen[one][other] || seen[other][one];
        Ok((0..WRITERS).all(|one| (one..WRITERS).all(|other| sees(one, other))))
    }

    async fn try_out_listing(&self, prefix: &str, keys: &mut Vec<String>) -> Result<Verdict> {
        let names = ORDERED.map(|end| format!("{prefix}{end}"));
        keys.extend_from_slice(&names);
        let [first, second, third, copied] = &names;
        for (writer, name) in [first, second, third].into_iter().enumerate() {
            store(self, name, race_body(writer, 0).as_bytes()).await?;
        }
        let copy = self.client().copy_object().bucket(&self.bucket).key(copied);
        let copy = copy.copy_source(url_encoded(&format!("{}/{first}", self.bucket)));
        copy.send()
            .await
            .with_context(|| format!("couldn't copy {first} in S3"))?;

        let listed = self.list_probe(prefix, None).await?;
        if !listed.iter().map(|object| &object.key).eq(&names) {
            return Ok(Verdict::Unfit(
                "a listing doesn't show what was just stored, in the order of its bytes",
            ));
        }
        let bodies = [0, 1, 2, 0].map(|writer| race_body(writer, 0));
        let has_md5 = |(object, body): (&Listed, &String)| {
            let etag = object.etag.as_deref().map(bare);
            etag == Some(bare(&md5_etag(body.as_bytes())))
        };
        if !listed.iter().zip(&bodies).all(has_md5) {
            return Ok(Verdict::Unfit(
                "the ETag that its listings give of an object isn't the MD5 of what was stored",
            ));
        }
        let after = self.list_probe(prefix, Some(second)).await?;
        if !after.iter().map(|object| &object.key).eq(&names[2..]) {
            return Ok(Verdict::Unfit("its listings don't begin where they are asked to"));
        }
        self.remove_objects(&prefix, std::slice::from_ref(second)).await?;
        let left = self.list_probe(prefix, None).await?;
        if !left.iter().map(|object| &object.key).eq([first, third, copied]) {
            return Ok(Verdict::Unfit(
                "a listing doesn't show what there is after an object was deleted",
            ));
        }
        Ok(Verdict::Fit)
    }

    async fn list_probe(&self, prefix: &str, after: Option<&str>) -> Result<Vec<Listed>> {
        let request = self.client().list_objects_v2().bucket(&self.bucket).prefix(prefix);
        let request = request.set_start_after(after.map(str::to_string));
        let (page, _) = self.send_listing(prefix, request, Retries::OfTheSdk).await?;
        if page.is_truncated().unwrap_or(false) {
            fail!(Unconfirmed, "S3 cut a listing short that has only a few objects");
        }
        listed_entries(&page)
    }
}

fn is_listed(listed: &[Listed], name: &str) -> bool {
    listed.iter().any(|object| object.key == name)
}

//! Reads, writes and deletes one key, among any number of processes that do the same.
//!
//! It is section 4.2 of `docs/s3db-slot-arbitration.md`, and its rules are those of `tests/arbitration_model`, which tries
//! them in every order: what looks like one listing or one check too many here loses a write there.

#[cfg(feature = "streaming")]
use super::super::content_md5;
use super::super::{Retries, S3Backend};
use super::names::{Ballot, Key, Origin, Part, Replaced, Source};
use super::objects::{Content, CutShort, Objects, Value, View};
use super::requests::{Copied, Delivery, copy_time};
use crate::backend::{contended, is_permanent, overtaken, permanent, undecided};
use crate::doubt::md5_etag;
use crate::error::{ErrorKind, fail, is_corrupt};
use crate::resilience::full_jitter_backoff;
use anyhow::Result;
use bytes::Bytes;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::Instant;

/// How many ballots one call takes before it gives up. Each leaves a claim behind until somebody writes the key.
const MAX_BALLOTS: u32 = 8;
/// How long a call goes on taking them. More than one request without an answer takes.
const MAX_TIME: Duration = Duration::from_secs(120);
/// How often a reader looks again at a value that isn't firm, which mostly is of somebody halfway, before it finishes it.
const PATIENT_LOOKS: u32 = 3;
/// What the wait after a lost turn grows from: about what a request takes.
const FIRST_WAIT: Duration = Duration::from_millis(100);
/// How often a call looks at least, during a longer wait, whether its value was replaced. To store one takes several
/// requests, so there won't have been many since. With a store that answers sooner than this, others need less for that too,
/// and it waits no longer than the last answer took.
const LOOK_EVERY: Duration = Duration::from_millis(50);
/// The longest wait is this many doublings of it.
const MAX_DOUBLINGS: u32 = 5;
/// What the removal of each object adds to the time that a cleaning has. MEGA S4 takes them one by one, however they are
/// sent: 20 ms each with nobody else about, and more for every writer, as all that changes the bucket shares one limit.
const REMOVAL_TIME: Duration = Duration::from_millis(100);

pub(super) enum Goal<'a> {
    Read,
    Write {
        expected: Expected<'a>,
        new: New,
    },
    /// What a sweep does to a key that takes a ballot: its last value, or that there is none, goes on top under one of
    /// this call, which then can take the rest away. It answers as a read.
    Settle,
    /// The same, also where somebody may have begun to write over the last value: nothing that was sent before this can
    /// count after it.
    Close,
}

/// What a key is to have.
pub(super) enum New {
    /// Nothing: to delete it.
    Nothing,
    Body(Bytes),
    /// What is under this name, which nobody else knows.
    #[cfg(feature = "streaming")]
    Uploaded(Content),
}

impl Goal<'_> {
    /// Of a delete of whatever there is.
    pub(super) fn deletion() -> Self {
        Goal::Write {
            expected: Expected::Anything,
            new: New::Nothing,
        }
    }

    /// How much a write is to store.
    fn size(&self) -> u64 {
        match self {
            Goal::Write {
                new: New::Body(body), ..
            } => body.len() as u64,
            _ => self.uploaded().map_or(0, |source| source.size),
        }
    }

    /// What is to be copied to the key.
    fn uploaded(&self) -> Option<&Content> {
        match self {
            #[cfg(feature = "streaming")]
            Goal::Write {
                new: New::Uploaded(source),
                ..
            } => Some(source),
            _ => None,
        }
    }
}

pub(super) enum Expected<'a> {
    Anything,
    Absent,
    /// With this etag.
    Version(&'a str),
}

impl Expected<'_> {
    fn is_met(&self, found: Option<&Content>) -> bool {
        match (self, found) {
            (Expected::Anything, _) | (Expected::Absent, None) => true,
            (Expected::Version(etag), Some(content)) => bare(etag) == bare(&content.etag),
            (Expected::Absent, Some(_)) | (Expected::Version(_), None) => false,
        }
    }
}

/// An etag as it is without what servers and proxies add to it or take off.
pub(super) fn bare(etag: &str) -> &str {
    etag.strip_prefix("W/").unwrap_or(etag).trim_matches('"')
}

pub(super) enum Answer {
    /// What a read found, which is firm.
    Found(Option<Content>),
    Written,
    Conflict,
}

/// The last value of its own that a call sent.
struct Sent {
    origin: Origin,
    /// The last one that it was sent under before it was seen to be there. It stays when its call puts it under another
    /// then, as it may have counted under this one.
    ballot: Ballot,
    /// The write that it was to replace.
    over: Option<Origin>,
    /// Whether that one is an earlier value of the same call, which the store has with other bytes.
    mends: bool,
    /// Whether the store was seen to have this one with other bytes too.
    is_garbled: bool,
    /// Whether it was sent under an earlier ballot too, and wasn't seen to be cut there: it may have counted under that one.
    is_elsewhere: bool,
    /// Whether all that the store ever had of it was seen to be cut. Then it never counted, and nobody has copied it.
    is_cut: bool,
}

impl Sent {
    /// Whether the write `origin` is of the call that sent this.
    fn is_of_the_same_call(&self, origin: Origin) -> bool {
        origin == self.origin || self.mends && Some(origin) == self.over
    }

    /// Whether it may have counted, and been replaced since. To write again then would be to do it twice.
    ///
    /// It can still come to count, until what is above it is firm: somebody who saw it there may be about to store it again
    /// under a ballot that is higher still.
    fn is_lost(&self, objects: &Objects, view: &View<'_>) -> bool {
        let last = view.origin();
        if last == Some(self.origin) {
            return false;
        }
        // An absent key isn't "the same one" as when it was absent before.
        let is_over_the_same = last.is_some() && last == self.over;
        let can_still_count =
            objects.has_claim(self.ballot) && view.ballot().is_none_or(|ballot| ballot <= self.ballot);
        !is_over_the_same && !can_still_count
    }

    /// Whether the last value may have gone over this one, though it isn't [lost](Self::is_lost). Its last ballot is higher, but
    /// it was sent under another before, and who took one in between may have found it there.
    fn may_be_below(&self, view: &View<'_>) -> bool {
        let is_of_another = |last| last != self.origin && Some(last) != self.over;
        self.is_elsewhere && view.origin().is_some_and(is_of_another)
    }

    /// What `last`, the last value, says of this one, which [`Self::is_lost`]. `None` if nothing: so many came in between that
    /// it doesn't go that far back, or this one went over a key without anything, of which there can have been several, and
    /// [`Call::never_counted`] tells more.
    ///
    /// It only holds once `last` is firm. Until then that of somebody who saw this one there can still come above it.
    fn fate(&self, last: &Value) -> Option<Fate> {
        // From the last one back: this one would be found before what it was to replace.
        last.source.replaced.iter().find_map(|replaced| {
            if replaced.is_of(self.origin) {
                return Some(Fate::Landed);
            }
            let is_over_the_same = self.over.is_some_and(|over| replaced.is_of(over));
            is_over_the_same.then_some(Fate::Missed)
        })
    }
}

enum Fate {
    /// The last value, or one before it, took its place.
    Landed,
    /// Another took the place of what it was to replace, or the store never had all of it.
    Missed,
    /// Nothing tells until the last value is firm.
    Untold,
}

/// What to answer once the value that was sent is firm.
enum Then {
    Read,
    Written,
    Conflict,
    Undecided,
    /// Nothing yet: it tells what became of the value of the call itself.
    LookAgain,
}

enum Turn {
    Over(Then),
    /// With what was copied, and the write that it is of, if it is a value of somebody else.
    Sent(Then, Option<(Origin, Content)>),
    /// To somebody else, or what was sent arrived damaged. Nothing is stored under the ballot, nor will be.
    Lost,
}

/// What a call that is over has to take away: see [`S3Backend::clean`].
pub(super) struct Left {
    /// Those of its key when its value was seen to be firm.
    objects: Objects,
    /// Of the call itself.
    ballot: Ballot,
}

impl Left {
    /// Of a key whose firm value is somebody else's. Not for a deletion: see [`S3Backend::clean`].
    pub(super) fn of_a_value(objects: Objects) -> Option<Self> {
        let view = objects.view();
        view.content().filter(|_| view.is_firm)?;
        let ballot = view.ballot()?;
        Some(Left { objects, ballot })
    }

    fn is_of_a_deletion(&self) -> bool {
        let settled = self.objects.settled(self.ballot);
        settled.is_some_and(|value| value.content.is_none())
    }
}

struct Call<'a> {
    driver: &'a S3Backend,
    key: &'a Key,
    goal: &'a Goal<'a>,
    sent: Option<Sent>,
    /// Of the body that it is to write, which several listings are compared with.
    etag: OnceLock<String>,
    /// The claims that were there before anything that it sent could count, over a key without a value: see
    /// [`Call::never_counted`].
    early: BTreeSet<Ballot>,
    ballots_left: u32,
    waits: u32,
    began: Instant,
    left: Option<Left>,
    /// What it copied last, if the store has other bytes in the copy, and the write that it is of.
    garbled: Option<(Origin, Content)>,
    /// What the store has of what was sent under the last ballot, if it isn't all of it.
    cut_short: Option<CutShort>,
    /// Whether the store failed at any of its writes, which then may not have lost their turn to others.
    has_failed: bool,
    /// Whether what was sent last arrived damaged.
    is_damaged: bool,
    /// Whether what it sent [is lost](Sent::is_lost) under a value that was firm. From then on it can't come to count,
    /// whatever fails.
    is_overtaken: bool,
    /// How long the last listing took.
    answers_in: Duration,
}

impl S3Backend {
    /// # Errors
    ///
    /// For a write, one that [`undecided`] made if it may have been carried out. After any other nothing was written,
    /// and nothing of it can land any more.
    pub(super) async fn decide(&self, key: &Key, goal: &Goal<'_>) -> Result<Answer> {
        let (decided, left) = self.decide_leaving(key, goal).await;
        if let Some(left) = left {
            self.clean(key, left).await;
        }
        decided
    }

    /// [`Self::decide`] for a caller that sees to what is left.
    pub(super) async fn decide_leaving(&self, key: &Key, goal: &Goal<'_>) -> (Result<Answer>, Option<Left>) {
        let mut call = Call {
            driver: self,
            key,
            goal,
            sent: None,
            etag: OnceLock::new(),
            early: BTreeSet::new(),
            ballots_left: MAX_BALLOTS,
            waits: 0,
            began: Instant::now(),
            left: None,
            garbled: None,
            cut_short: None,
            has_failed: false,
            is_damaged: false,
            is_overtaken: false,
            answers_in: Duration::ZERO,
        };
        let decided = call.run().await;
        let decided = decided.map_err(|error| match call.sent {
            // As if nothing had been sent.
            Some(Sent { is_cut: true, .. }) => error,
            Some(_) if call.is_overtaken => overtaken(&format!("the change of {key}"), &error),
            Some(_) => undecided(&format!("the change of {key}"), &error),
            None => error,
        });
        (decided, call.left)
    }
}

impl Call<'_> {
    async fn run(&mut self) -> Result<Answer> {
        let mut looks = 0;
        // What the last wait ended with, if it had to look.
        let mut seen = None;
        loop {
            let objects = match seen.take() {
                Some(objects) => objects,
                None => self.list().await?,
            };
            if let Some(answer) = self.look(&objects)? {
                return Ok(answer);
            }
            // To take the turn of whoever is about to make its value firm would be to begin again.
            let waits_for_another = matches!(self.goal, Goal::Read) || self.has_lost(&objects, &objects.view());
            let may_end_on_its_own = waits_for_another && !objects.is_short_of_a_value();
            if may_end_on_its_own && looks < PATIENT_LOOKS {
                looks += 1;
                seen = self.wait().await;
                continue;
            }
            let Some(ballot) = self.claim(&objects).await.map_err(|error| self.of_finishing(error))? else {
                seen = self.wait().await;
                continue;
            };
            let mut objects = self.list().await?;
            let turn = self.take_turn(&mut objects, ballot).await;
            let (then, copied) = match turn.map_err(|error| self.of_finishing(error))? {
                Turn::Over(then) => return self.answer(then, objects.view().content()),
                Turn::Sent(then, copied) => (then, copied),
                Turn::Lost => {
                    seen = self.wait().await;
                    continue;
                }
            };
            let objects = self.list().await?;
            self.cut_short = objects.cut_short(ballot);
            if let Some(value) = objects.settled(ballot) {
                let content = value.content.clone();
                // What is below goes once this one is firm, so it has to be as good.
                if let (Some((origin, source)), Some(stored)) = (copied, &content)
                    && !stored.is_like(&source)
                {
                    tracing::warn!(
                        target: "s3db::s3",
                        key = %self.key,
                        size = stored.size,
                        "the store says that it copied a value, and has other bytes: it is copied again"
                    );
                    self.garbled = Some((origin, source));
                    continue;
                }
                // The same, and the one that it comes from landed since.
                if !objects.view().is_firm {
                    continue;
                }
                if matches!(then, Then::Written) && !self.is_own(content.as_ref()) {
                    // Until a good one is above it, it is the value that everybody reads.
                    tracing::warn!(
                        target: "s3db::s3",
                        key = %self.key,
                        size = self.goal.size(),
                        "the store says that it stored a value, and has other bytes: it is sent again"
                    );
                    continue;
                }
                self.left = Some(Left { objects, ballot });
                if matches!(then, Then::LookAgain) {
                    self.is_overtaken = true;
                    continue;
                }
                return self.answer(then, content.as_ref());
            }
            if objects.highest_claim().is_some_and(|highest| highest > ballot) {
                seen = self.wait().await;
            }
        }
    }

    async fn list(&mut self) -> Result<Objects> {
        let retries = match self.goal {
            Goal::Read => Retries::LeftAbove,
            // Nobody above can go on from here.
            Goal::Write { .. } | Goal::Settle | Goal::Close => Retries::OfTheSdk,
        };
        let asked = Instant::now();
        let mut objects = self.driver.list_ballots(self.key, retries).await?;
        self.answers_in = asked.elapsed();
        objects.recall(self.garbled.clone());
        let view = objects.view();
        // Now, as somebody may have replaced it and taken it away by the next one.
        if self
            .sent
            .as_ref()
            .is_some_and(|sent| view.origin() == Some(sent.origin))
        {
            let is_garbled = !self.is_own(view.content());
            self.sent.iter_mut().for_each(|sent| {
                sent.is_garbled = is_garbled;
                sent.is_cut = false;
            });
        }
        if let Some(sent) = &mut self.sent {
            // What it mends did count.
            sent.is_cut |= !sent.mends && !sent.is_elsewhere && objects.cut_short(sent.ballot).is_some();
        }
        Ok(objects)
    }

    /// Whether `stored`, which is there for the value of the call, is what it sent. Only its caller can tell, as all that
    /// its name says is how long it is.
    fn is_own(&self, stored: Option<&Content>) -> bool {
        let (Goal::Write { new, .. }, Some(stored)) = (self.goal, stored) else {
            return true;
        };
        match new {
            New::Nothing => true,
            // The probe has seen that it is the MD5 in the listings of this store.
            New::Body(body) => {
                let etag = || self.etag.get_or_init(|| md5_etag(body));
                stored.size == body.len() as u64 && bare(&stored.etag) == bare(etag())
            }
            #[cfg(feature = "streaming")]
            New::Uploaded(source) => {
                // The probe saw the MD5 of small objects. A store may give one this large another kind of ETag.
                stored.size == source.size && !content_md5::are_of_different_bytes(&stored.etag, &source.etag)
            }
        }
    }

    /// The answer, if what is listed gives it.
    fn look(&mut self, objects: &Objects) -> Result<Option<Answer>> {
        if objects.is_short_of_a_value() {
            return Ok(None);
        }
        let view = objects.view();
        let (expected, new) = match self.goal {
            Goal::Read => return Ok(view.is_firm.then(|| Answer::Found(view.content().cloned()))),
            Goal::Close if !objects.is_closed() => return Ok(None),
            Goal::Settle | Goal::Close => {
                return Ok(objects.is_settled().then(|| Answer::Found(view.content().cloned())));
            }
            Goal::Write { expected, new } => (expected, new),
        };
        match self.fate(objects, &view, view.is_firm)? {
            Some(Fate::Landed) => return Ok(Some(Answer::Written)),
            Some(Fate::Missed) => self.forget(),
            Some(Fate::Untold) => return Ok(None),
            None => {}
        }
        if let Some(sent) = self.sent.as_ref().filter(|sent| !sent.is_cut) {
            let is_there = view.origin().is_some_and(|origin| sent.is_of_the_same_call(origin));
            let is_written = view.is_firm && is_there && self.is_own(view.content());
            return Ok(is_written.then_some(Answer::Written));
        }
        if view.is_firm && !expected.is_met(view.content()) {
            return Ok(Some(Answer::Conflict));
        }
        Ok((matches!(new, New::Nothing) && objects.is_empty()).then_some(Answer::Written))
    }

    /// Takes a ballot above all there are. `None` if its claim got no answer: whether it is there or not, it isn't used.
    async fn claim(&mut self, objects: &Objects) -> Result<Option<Ballot>> {
        let key = self.key;
        if self.ballots_left == 0 || self.began.elapsed() > self.max_time() {
            if let Some(CutShort { size, stored, .. }) = self.cut_short {
                if self.sent.as_ref().is_some_and(|sent| sent.is_cut) {
                    // It was given every chance already, and none of it can land any more.
                    return Err(permanent(anyhow::anyhow!(
                        "the store says that it stored {key}, and only ever had {stored} bytes of {size}: nothing was written"
                    )));
                }
                fail!(
                    Unconfirmed,
                    "the store says that it stored {key}, and has {stored} bytes of {size}"
                );
            }
            if self.sent.as_ref().is_some_and(|sent| sent.is_garbled) {
                fail!(
                    Unconfirmed,
                    "the store says that it stored {key}, and has other bytes than those that were sent"
                );
            }
            if self.is_damaged {
                fail!(
                    Unconfirmed,
                    "{key}: what is sent to the store is damaged on its way, and the store refuses it"
                );
            }
            // Out of time with turns left, it was the store that took it.
            if self.ballots_left == 0 && !self.has_failed {
                return Err(contended(format!("{key}: others kept taking the turn")));
            }
            fail!(
                Unconfirmed,
                "{key}: others kept taking the turn, or the store didn't answer"
            );
        }
        if !matches!(self.goal, Goal::Write { .. }) {
            self.driver.prepare_to_write().await?;
        }
        self.ballots_left -= 1;
        let view = objects.view();
        let ballot = Ballot::above(objects.ceiling(), key)?;
        let claim = Part::Claim(view.ballot().filter(|_| view.is_firm));
        match self.driver.put_once(key, key.name(ballot, &claim), Bytes::new()).await {
            Ok(Delivery::Arrived) => Ok(Some(ballot)),
            Ok(Delivery::Damaged) => Ok(None),
            Err(error) if is_permanent(&error) => Err(error),
            Err(error) => {
                tracing::debug!(target: "s3db::s3", %key, error = %error, "a claim got no answer");
                self.has_failed = true;
                Ok(None)
            }
        }
    }

    /// Sends a value under `ballot`, now that its claim is among the `objects`: its own, or the last one if it isn't firm
    /// and nothing can go over it before it is.
    async fn take_turn(&mut self, objects: &mut Objects, ballot: Ballot) -> Result<Turn> {
        if objects.highest_claim() != Some(ballot) {
            return Ok(Turn::Lost);
        }
        let is_gathered = objects.is_short_of_a_value();
        if is_gathered {
            self.gather(objects).await?;
        }
        let view = objects.view();
        let then = match self.goal {
            Goal::Read | Goal::Settle | Goal::Close => Then::Read,
            Goal::Write { expected, new } => {
                // Firm by what several pages say isn't enough: they are of different moments.
                let is_sure = view.is_firm && !is_gathered;
                let has_to_wait = match self.fate(objects, &view, is_sure)? {
                    Some(Fate::Landed) => return Ok(Turn::Over(Then::Written)),
                    Some(Fate::Missed) => {
                        self.forget();
                        false
                    }
                    Some(Fate::Untold) => true,
                    None => false,
                };
                let known = self.sent.as_ref().map(|sent| sent.origin);
                let mends = self.sent.as_ref().is_some_and(|sent| sent.mends);
                let own = view.top.map(|(_, last)| last.source).filter(|last| {
                    let sent = self.sent.as_ref();
                    sent.is_some_and(|sent| sent.is_of_the_same_call(last.origin))
                });
                // Under any other ballot it still replaced the same.
                if let Some(source) = own.filter(|_| self.is_own(view.content())) {
                    return Ok(match self.send_own(ballot, source, new).await? {
                        Delivery::Arrived => Turn::Sent(Then::Written, None),
                        Delivery::Damaged => Turn::Lost,
                    });
                }
                if has_to_wait {
                    Then::LookAgain
                } else if own.is_some() || !mends && expected.is_met(view.content()) {
                    // Several pages are of different moments.
                    if view.content().is_none() && !is_gathered {
                        self.early.extend(objects.claimed());
                    }
                    let over = view.origin();
                    // What the store made of it may have been read, and written over. So what mends it is another write,
                    // which goes over it as over that of anybody else. Of one that is cut nobody has read anything.
                    let origin = known.filter(|known| over != Some(*known)).unwrap_or(ballot.random);
                    let others: Vec<_> = objects.claimed().filter(|claim| *claim != ballot).collect();
                    let replaced = Replaced::by_what_goes_over(view.top.map(|(_, last)| last.source), &others);
                    // What the call had sent before, if anything, is still what it has there.
                    if self.send_own(ballot, Source { origin, replaced }, new).await? == Delivery::Damaged {
                        return Ok(Turn::Lost);
                    }
                    let before = self.sent.as_ref().filter(|sent| sent.origin == origin);
                    self.sent = Some(Sent {
                        is_elsewhere: before.is_some_and(|before| !before.is_cut),
                        is_cut: false,
                        origin,
                        ballot,
                        over,
                        mends: own.is_some(),
                        is_garbled: false,
                    });
                    return Ok(Turn::Sent(Then::Written, None));
                } else if self.sent.as_ref().is_some_and(|sent| !sent.is_cut) {
                    Then::Undecided
                } else {
                    Then::Conflict
                }
            }
        };
        // One that it has to wait for goes above all that it sent, also if it is firm.
        let settles = is_gathered || matches!(then, Then::LookAgain) || matches!(self.goal, Goal::Settle | Goal::Close);
        if view.is_firm && !settles {
            return Ok(Turn::Over(then));
        }
        // What took several pages goes on top also if it is firm, so that whoever comes next finds it in the first.
        let Some((_, last)) = view.top else {
            // Not as the write of this call, which may still have another to send.
            let source = Source {
                origin: ballot.random,
                replaced: Replaced::default(),
            };
            return Ok(match self.send_own(ballot, source, &New::Nothing).await? {
                Delivery::Arrived => Turn::Sent(then, None),
                Delivery::Damaged => Turn::Lost,
            });
        };
        // Under the name of who wrote it, who may be looking for it, as whoever wrote what it replaced.
        let sent = match view.content() {
            None => {
                let name = self.key.name(ballot, &Part::Deletion(last.source));
                self.driver.put_once(self.key, name, Bytes::new()).await
            }
            Some(content) => {
                let (size, source) = (content.size, last.source);
                let name = self.key.name(ballot, &Part::Value { size, source });
                match self.driver.copy_once(self.key, content, name).await {
                    // Something else is firm by now.
                    Ok(Copied::SourceGone) => {
                        self.garbled = None;
                        return Ok(Turn::Lost);
                    }
                    copied => copied.map(|_| Delivery::Arrived),
                }
            }
        };
        if self.unless_turned_down(sent)? == Delivery::Damaged {
            return Ok(Turn::Lost);
        }
        let copied = view.content().map(|content| (last.source.origin, content.clone()));
        Ok(Turn::Sent(then, copied))
    }

    /// Goes over the next pages of a key whose first one only has claims, until there is a value or no more of it.
    ///
    /// Only for who has its claim above all of them: what was firm by then is still there, or something that this call
    /// will notice took its place, and nothing below can become firm. Before that, it could be replaced in between.
    async fn gather(&self, objects: &mut Objects) -> Result<()> {
        while objects.is_short_of_a_value() {
            if self.began.elapsed() > self.max_time() {
                fail!(
                    Unconfirmed,
                    "{} has so many abandoned ballots that its value wasn't found in time",
                    self.key
                );
            }
            let after = objects.last_name(self.key);
            let next = self.driver.list_ballots_after(self.key, after, Retries::OfTheSdk);
            objects.join(self.key, next.await?)?;
        }
        Ok(())
    }

    /// # Errors
    ///
    /// Only if it can't have been stored. Without an answer it may have been, and the next listing tells.
    async fn send_own(&mut self, ballot: Ballot, source: Source, new: &New) -> Result<Delivery> {
        let (part, body) = match new {
            New::Nothing => (Part::Deletion(source), Bytes::new()),
            New::Body(body) => {
                let size = body.len() as u64;
                (Part::Value { size, source }, body.clone())
            }
            #[cfg(feature = "streaming")]
            New::Uploaded(uploaded) => {
                let size = uploaded.size;
                let name = self.key.name(ballot, &Part::Value { size, source });
                let copied = self.driver.copy_once(self.key, uploaded, name).await;
                if let Ok(Copied::SourceGone) = copied {
                    fail!(
                        Unconfirmed,
                        "what was uploaded for {} is gone: somebody else deleted it",
                        self.key
                    );
                }
                return self.unless_turned_down(copied.map(|_| Delivery::Arrived));
            }
        };
        let name = self.key.name(ballot, &part);
        let sent = self.driver.put_once(self.key, name, body).await;
        self.unless_turned_down(sent)
    }

    /// [`Delivery::Arrived`] also if there was no answer, as it may have.
    fn unless_turned_down(&mut self, sent: Result<Delivery>) -> Result<Delivery> {
        self.is_damaged = matches!(sent, Ok(Delivery::Damaged));
        self.has_failed |= self.is_damaged;
        match sent {
            Err(error) if !is_permanent(&error) => {
                tracing::debug!(target: "s3db::s3", key = %self.key, error = %error, "a value got no answer");
                self.has_failed = true;
                Ok(Delivery::Arrived)
            }
            known => known,
        }
    }

    /// Enough for another turn after a copy that got no answer.
    fn max_time(&self) -> Duration {
        self.goal
            .uploaded()
            .map_or(MAX_TIME, |source| MAX_TIME + copy_time(source.size))
    }

    fn answer(&mut self, then: Then, found: Option<&Content>) -> Result<Answer> {
        Ok(match then {
            Then::Read => Answer::Found(found.cloned()),
            Then::Written => Answer::Written,
            Then::Conflict => Answer::Conflict,
            Then::Undecided | Then::LookAgain => return Err(self.lost_track()),
        })
    }

    fn has_lost(&self, objects: &Objects, view: &View<'_>) -> bool {
        self.sent.as_ref().is_some_and(|sent| sent.is_lost(objects, view))
    }

    /// What became of the value of the call, if it is lost or may be. `None` if it isn't. `is_firm` is whether the last value
    /// is for sure.
    ///
    /// # Errors
    ///
    /// If nothing tells, and nothing will.
    fn fate(&mut self, objects: &Objects, view: &View<'_>, is_firm: bool) -> Result<Option<Fate>> {
        let Some(sent) = &self.sent else {
            return Ok(None);
        };
        if !sent.is_lost(objects, view) {
            // Once the last value is above all that was sent, it tells as any other.
            return Ok(sent.may_be_below(view).then_some(Fate::Untold));
        }
        if sent.is_cut {
            return Ok(Some(Fate::Missed));
        }
        let told = view.top.and_then(|(_, last)| {
            let missed = || self.never_counted(objects, last).then_some(Fate::Missed);
            sent.fate(last).or_else(missed)
        });
        match told {
            // What was there and was replaced is what the store had made of it: neither its value, nor nothing.
            Some(Fate::Landed) if is_firm && sent.is_garbled => Err(self.lost_track()),
            Some(Fate::Missed) if is_firm && sent.mends => Err(self.lost_track()),
            Some(fate) if is_firm => Ok(Some(fate)),
            None if is_firm || self.is_overtaken => Err(self.lost_track()),
            _ => Ok(Some(Fate::Untold)),
        }
    }

    /// Whether `last`, the last value, comes from a key that had nothing, and that nobody had cleared since before what the
    /// call sent could count. It says all that was replaced then, and that isn't among it. As [`Sent::fate`], it only holds
    /// once `last` is firm.
    ///
    /// Whoever clears a key first takes away all the claims that were there before its deletion was firm, and no name comes
    /// back. So nobody did since if one of those that were there before is there still, or if whoever found the key without
    /// anything saw one.
    fn never_counted(&self, objects: &Objects, last: &Value) -> bool {
        let replaced = last.source.replaced;
        let mut early = self.early.iter();
        replaced.are_all()
            && early.any(|claim| objects.has_claim(*claim) || replaced.claims().any(|seen| seen.is_of(claim.random)))
    }

    /// For a call whose value never counted and never will, which is then as one that has sent none.
    fn forget(&mut self) {
        self.sent = None;
        self.is_overtaken = false;
    }

    /// For a call whose value may have counted before that of somebody else, which is firm, and can't any more.
    fn lost_track(&mut self) -> anyhow::Error {
        self.is_overtaken = true;
        contended(format!("{} was written since by somebody else", self.key))
    }

    /// What a read says if it can't make firm what it found. It has no value to give then.
    fn of_finishing(&self, error: anyhow::Error) -> anyhow::Error {
        if !matches!(self.goal, Goal::Read) || is_corrupt(&error) {
            return error;
        }
        ErrorKind::Unconfirmed.tag(error.context(format!(
            "{}: its last value may not be stored for good, and to finish it takes writing to the bucket",
            self.key
        )))
    }

    /// Until it is worth to try for a turn again. What was sent may be replaced meanwhile, and the last value only tells of it
    /// until there have been too many more, so it goes on looking: what it gives back is a listing that tells.
    async fn wait(&mut self) -> Option<Objects> {
        let wait = full_jitter_backoff(FIRST_WAIT, self.waits.min(MAX_DOUBLINGS));
        self.waits += 1;
        let until = Instant::now() + wait;
        while self.sent.is_some() && Instant::now() + self.look_every() < until {
            tokio::time::sleep(self.look_every()).await;
            // Whoever lists next says what is wrong.
            let objects = self.list().await.ok()?;
            let view = objects.view();
            if view.is_firm && self.has_lost(&objects, &view) {
                return Some(objects);
            }
        }
        tokio::time::sleep_until(until).await;
        None
    }

    /// See [`LOOK_EVERY`].
    fn look_every(&self) -> Duration {
        self.answers_in.min(LOOK_EVERY)
    }
}

impl S3Backend {
    /// Removes what the value of `left`, which its call has just seen to be firm, leaves without use. Nobody depends on
    /// it, so a failure is only logged.
    ///
    /// Only whoever wrote a deletion takes it away, which is why its ballot has to be of this call: until all the deletes
    /// that it sent are confirmed it covers the claims they name, one of which may be of somebody about to write. Nobody
    /// knows that of the deletes of others.
    async fn clean(&self, key: &Key, left: Left) {
        let objects = left.objects.count();
        in_time(key, objects, self.try_clean(key, left)).await;
    }

    /// [`Self::clean`] for who has nothing else to do.
    ///
    /// # Errors
    ///
    /// If something may be left.
    pub(super) async fn sweep_below(&self, key: &Key, left: Left) -> Result<()> {
        self.try_clean(key, left).await
    }

    /// [`Self::clean`] of several keys with the same requests.
    pub(super) async fn clean_together(&self, left: Vec<(&Key, Left)>) {
        let (cut, whole): (Vec<_>, Vec<_>) = left.into_iter().partition(|(_, left)| left.objects.is_cut);
        let objects = whole.iter().map(|(_, left)| left.objects.count()).sum();
        let what = format!("{} keys", whole.len());
        in_time(&what, objects, self.try_clean_together(&whole)).await;
        // These take more listings, each of its own.
        for (key, left) in cut {
            self.clean(key, left).await;
        }
    }

    /// For keys that had no more objects than those in `left`.
    async fn try_clean_together(&self, left: &[(&Key, Left)]) -> Result<()> {
        let what = format!("{} keys", left.len());
        let below = left
            .iter()
            .flat_map(|(key, left)| left.objects.outdated(key, left.ballot));
        // All of them confirmed before any deletion goes, as for a single key.
        self.remove_objects(&what, &below.collect::<Vec<_>>()).await?;
        let deletions = left.iter().filter(|(_, left)| left.is_of_a_deletion());
        let own = deletions.flat_map(|(key, left)| left.objects.names_of(key, left.ballot));
        self.remove_objects(&what, &own.collect::<Vec<_>>()).await
    }

    async fn try_clean(&self, key: &Key, left: Left) -> Result<()> {
        let is_deletion = left.is_of_a_deletion();
        let Left { mut objects, ballot } = left;
        loop {
            let outdated = objects.outdated(key, ballot);
            self.remove_objects(key, &outdated).await?;
            if !objects.is_cut {
                let own = is_deletion.then(|| objects.names_of(key, ballot));
                return self.remove_objects(key, &own.unwrap_or_default()).await;
            }
            // The claims above take all of the page, and whoever they are of cleans the rest.
            if outdated.is_empty() {
                return Ok(());
            }
            objects = self.list_ballots(key, Retries::OfTheSdk).await?;
            let view = objects.view();
            if !view.is_firm || view.ballot() != Some(ballot) {
                return Ok(());
            }
        }
    }
}

/// Runs `cleaning`, which is to remove what is left of `what`, for as long as its caller can wait: no longer than a store
/// that works takes for so many `objects`. What stays under a deletion is there until a sweep a day later.
async fn in_time(what: &impl Display, objects: usize, cleaning: impl Future<Output = Result<()>>) {
    let longest = REMOVAL_TIME.saturating_mul(u32::try_from(objects).unwrap_or(u32::MAX));
    let longest = longest.saturating_add(super::super::REMOVAL_TIMEOUT);
    let error = match tokio::time::timeout(longest, cleaning).await {
        Ok(Ok(())) => return,
        Ok(Err(error)) => error,
        Err(late) => anyhow::Error::new(late),
    };
    tracing::warn!(
        target: "s3db::s3",
        key = %what,
        cause = %crate::redact::cause(error.as_ref()),
        "couldn't remove what a write replaced or a deletion left, which stays in the bucket until the next write"
    );
}

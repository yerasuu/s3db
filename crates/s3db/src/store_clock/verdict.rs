//! Which of several clocks is wrong.
//!
//! Two clocks that differ don't say which of them is right, so it takes a third: a time server, if any is configured.
//! AWS and Cloudflare keep theirs, and their answers come over TLS, so the clock of a bucket of theirs counts for two. That
//! of any other endpoint is one like this machine's, and may be the very same.
//!
//! Without a majority nobody is believed: what is written gets the latest of the times, and what is deleted for its age goes
//! by the earliest, so that whichever is right nothing goes too early.

use super::{EARLIEST_POSSIBLE, LATEST_POSSIBLE, TOLERATED, millis};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// What is known of the clocks, see [`crate::clock_skew`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClockVerdict {
    /// Nothing has been heard yet, or the store doesn't say its time, as the `local` engines.
    Unknown,
    /// Those there are agree, to five minutes.
    Right,
    /// That of this machine is wrong. The right time is used in its place.
    MachineWrong,
    /// That of the store is. This machine's is used.
    StoreWrong,
    /// Those of this machine and of the store both are, by the time servers, whose time is used.
    BothWrong,
    /// That of a time server is, or those of several differ. It isn't used.
    TimeServerWrong,
    /// They differ, and nothing says which is wrong. What is written gets the latest time, and what is deleted for its age
    /// goes by the earliest.
    Undecided,
}

/// [`crate::clock_skew::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ClockStatus {
    pub verdict: ClockVerdict,
    /// How many seconds later than this machine the store says it is, negative if earlier, and 0 up to five minutes. If it
    /// contradicts itself, the furthest. `None` if it hasn't said.
    pub store_ahead_secs: Option<i64>,
    /// The same of the time servers, not rounded, and the furthest if there are several. `None` if none is configured or has
    /// answered.
    pub time_server_ahead_secs: Option<i64>,
    /// For how long the clocks have been found to differ, `None` if they don't.
    #[serde(rename = "lasting_secs", serialize_with = "in_seconds")]
    pub lasting: Option<Duration>,
}

fn in_seconds<S: serde::Serializer>(lasting: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&lasting.map(|lasting| lasting.as_secs()), serializer)
}

impl ClockStatus {
    pub(crate) const UNKNOWN: ClockStatus = ClockStatus {
        verdict: ClockVerdict::Unknown,
        store_ahead_secs: None,
        time_server_ahead_secs: None,
        lasting: None,
    };

    /// `true` if some clock is wrong.
    pub fn is_skewed(&self) -> bool {
        !matches!(self.verdict, ClockVerdict::Unknown | ClockVerdict::Right)
    }

    /// Whether some difference is one that a time zone gives. It only goes in the text: nothing is corrected by it.
    fn looks_like_a_zone(&self) -> bool {
        const HALF_AN_HOUR: u64 = 30 * 60;
        const FURTHEST_ZONE: u64 = 14 * 60 * 60;
        const SLACK: u64 = 2 * 60;
        let is_like_one = |ahead: i64| {
            let apart = ahead.unsigned_abs();
            let beyond = apart % HALF_AN_HOUR;
            (HALF_AN_HOUR - SLACK..=FURTHEST_ZONE + SLACK).contains(&apart)
                && (beyond <= SLACK || beyond >= HALF_AN_HOUR - SLACK)
        };
        self.is_skewed()
            && [self.store_ahead_secs, self.time_server_ahead_secs]
                .into_iter()
                .flatten()
                .any(is_like_one)
    }
}

/// `3725` as `1h 2m 5s`.
fn in_words(seconds: u64) -> String {
    let (days, hours) = (seconds / 86400, seconds / 3600 % 24);
    let (minutes, seconds) = (seconds / 60 % 60, seconds % 60);
    match (days, hours, minutes) {
        (0, 0, 0) => format!("{seconds}s"),
        (0, 0, _) => format!("{minutes}m {seconds}s"),
        (0, _, _) => format!("{hours}h {minutes}m {seconds}s"),
        _ => format!("{days}d {hours}h {minutes}m"),
    }
}

/// What is wrong, what is done about it and how to put it right.
impl fmt::Display for ClockStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.verdict {
            ClockVerdict::Unknown => "nothing has said what time it is but the clock of this machine",
            ClockVerdict::Right => "the clocks agree",
            ClockVerdict::MachineWrong => "the clock of this machine is WRONG",
            ClockVerdict::StoreWrong => "the clock of the STORE is WRONG, and that of this machine is right",
            ClockVerdict::BothWrong => "the clocks of this machine and of the store are both WRONG",
            ClockVerdict::TimeServerWrong => "a time server is WRONG: it isn't what this machine and the store say",
            ClockVerdict::Undecided => {
                "the clocks of this machine, of the store and of any time server DISAGREE, and nothing tells which is wrong"
            }
        })?;
        let said = [
            ("the store", self.store_ahead_secs),
            ("the time server", self.time_server_ahead_secs),
        ];
        for (who, ahead) in said {
            match ahead {
                None => {}
                Some(ahead) if ahead.unsigned_abs() <= TOLERATED.as_secs() => {
                    write!(f, "; {who} says the same as this machine, to five minutes")?;
                }
                Some(ahead) => {
                    let direction = if ahead > 0 { "later" } else { "earlier" };
                    let apart = in_words(ahead.unsigned_abs());
                    write!(f, "; {who} says that it is {apart} {direction} than this machine does")?;
                }
            }
        }
        if let Some(lasting) = self.lasting {
            write!(f, "; found {} ago", in_words(lasting.as_secs()))?;
        }
        const SET_MACHINE: &str = "Set the clock of this machine with NTP (chrony, systemd-timesyncd). A container or a pod \
                                   has that of its host or node, so it is set there";
        match self.verdict {
            ClockVerdict::Unknown | ClockVerdict::Right => return Ok(()),
            ClockVerdict::MachineWrong => write!(
                f,
                ". s3db writes and deletes by the right time meanwhile, and the rest of the application doesn't. \
                 {SET_MACHINE}"
            ),
            ClockVerdict::StoreWrong => f.write_str(
                ". s3db writes by this machine's meanwhile, and deletes by the earlier of the two. Set the clock of the \
                 server that the store runs on",
            ),
            ClockVerdict::BothWrong => write!(
                f,
                ". s3db writes by the time servers meanwhile, and deletes by the earlier of theirs and the store's. \
                 {SET_MACHINE}, and that of the server that the store runs on"
            ),
            ClockVerdict::TimeServerWrong => {
                f.write_str(". s3db doesn't go by it. Put another one in `time_servers`, in the configuration of the store")
            }
            ClockVerdict::Undecided => f.write_str(
                ". s3db writes the latest of the times meanwhile, and deletes by the earliest, so what has a deadline \
                 stays longer. Set `time_servers` in the configuration of the store to find out which is wrong, or look at \
                 each clock (`date -u`) and set it with NTP"
            ),
        }?;
        if self.looks_like_a_zone() {
            f.write_str(
                ". The difference is that of a time zone: a common cause is a hardware clock kept in local time instead of \
                 UTC (`timedatectl set-local-rtc 0`), or a clock set by hand in the wrong zone",
            )?;
        }
        Ok(())
    }
}

/// What the clocks say, each as how many milliseconds later it is than this machine's.
pub(super) struct Heard<'a> {
    pub(super) machine: SystemTime,
    /// The earliest and the latest that the store has said.
    pub(super) store: Option<(i64, i64)>,
    /// Whether it is one of those whose clock is kept, see the module.
    pub(super) is_store_kept: bool,
    pub(super) servers: &'a [i64],
}

/// What to go by, as milliseconds later than this machine's clock.
#[derive(Debug, Clone, Copy)]
pub(super) struct Judged {
    pub(super) verdict: ClockVerdict,
    pub(super) to_write_ms: i64,
    pub(super) to_delete_ms: i64,
    /// The right time, if two that don't depend on each other say it.
    pub(super) proven_ms: Option<i64>,
    /// Whether the store is one of those that say it.
    pub(super) is_store_proven: bool,
}

#[derive(Clone, Copy)]
struct Voice {
    offset_ms: i64,
    who: Who,
}

#[derive(Clone, Copy, PartialEq)]
enum Who {
    Machine,
    Store,
    Server,
}

fn are_apart(a: i64, b: i64) -> bool {
    a.abs_diff(b) > millis(TOLERATED).unsigned_abs()
}

impl Heard<'_> {
    pub(super) fn judge(&self) -> Judged {
        let possible = UNIX_EPOCH + EARLIEST_POSSIBLE..UNIX_EPOCH + LATEST_POSSIBLE;
        // As one that starts without a battery, in 1970.
        let is_machine_possible = possible.contains(&self.machine);
        let voice = |offset_ms, who| Voice { offset_ms, who };
        let mut voices = Vec::with_capacity(self.servers.len() + 2);
        voices.extend(is_machine_possible.then(|| voice(0, Who::Machine)));
        // One that contradicts itself says nothing that can be believed.
        let is_consistent = self
            .store
            .is_some_and(|(earliest, latest)| !are_apart(earliest, latest));
        voices.extend(
            self.store
                .filter(|_| is_consistent)
                .map(|(_, latest)| voice(latest, Who::Store)),
        );
        voices.extend(self.servers.iter().map(|offset_ms| voice(*offset_ms, Who::Server)));

        let said = voices.iter().map(|voice| voice.offset_ms);
        let said = said.chain(self.store.into_iter().flat_map(|(earliest, latest)| [earliest, latest]));
        let earliest_ms = said.clone().min().unwrap_or(0);
        let latest_ms = said.max().unwrap_or(0);

        let best = voices.iter().max_by_key(|voice| self.votes(&voices, voice.offset_ms));
        let votes = best.map_or(0, |best| self.votes(&voices, best.offset_ms));
        let is_tied = best.is_some_and(|best| {
            voices.iter().any(|other| {
                are_apart(other.offset_ms, best.offset_ms) && self.votes(&voices, other.offset_ms) == votes
            })
        });
        let is_disputed = are_apart(earliest_ms, latest_ms);
        let Some(best) = best.filter(|_| !is_tied && (votes >= 2 || !is_disputed)) else {
            return Judged {
                verdict: match voices.is_empty() {
                    true => ClockVerdict::Unknown,
                    false => ClockVerdict::Undecided,
                },
                to_write_ms: latest_ms,
                to_delete_ms: earliest_ms,
                proven_ms: None,
                is_store_proven: false,
            };
        };
        let believed = |who| {
            let is_near = |voice: &&Voice| voice.who == who && !are_apart(voice.offset_ms, best.offset_ms);
            voices.iter().find(is_near).map(|voice| voice.offset_ms)
        };
        let (machine, store) = (believed(Who::Machine), believed(Who::Store));
        // The store's before a time server's: every machine that uses the bucket hears that one.
        let right_ms = machine.or(store).unwrap_or(best.offset_ms);
        Judged {
            verdict: match (machine, store, self.store) {
                (Some(_), None, None) if self.servers.is_empty() => ClockVerdict::Unknown,
                (Some(_), None, Some(_)) => ClockVerdict::StoreWrong,
                (Some(_), _, _) if self.servers.iter().any(|said| are_apart(*said, best.offset_ms)) => {
                    ClockVerdict::TimeServerWrong
                }
                (Some(_), _, _) => ClockVerdict::Right,
                (None, None, Some(_)) => ClockVerdict::BothWrong,
                (None, _, _) => ClockVerdict::MachineWrong,
            },
            to_write_ms: right_ms,
            // Also by one that is wrong: others that use the bucket have written what it says.
            to_delete_ms: self.store.map_or(right_ms, |(earliest, _)| earliest.min(right_ms)),
            proven_ms: (votes >= 2).then(|| believed(Who::Server).unwrap_or(right_ms)),
            is_store_proven: votes >= 2 && store.is_some(),
        }
    }

    /// How many that don't depend on each other say about that.
    fn votes(&self, voices: &[Voice], offset_ms: i64) -> usize {
        let near = voices.iter().filter(|voice| !are_apart(voice.offset_ms, offset_ms));
        let count = |who| near.clone().filter(|voice| voice.who == who).count();
        let (machine, store, servers) = (count(Who::Machine), count(Who::Store), count(Who::Server));
        servers
            + match self.is_store_kept {
                true => machine + 2 * store,
                // It may run on this very machine.
                false => machine.max(store),
            }
    }
}

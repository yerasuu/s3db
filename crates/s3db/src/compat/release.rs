//! Released versions, for saying which of them wrote something.

use std::fmt;

/// A released version of this crate. All of them are `0.minor.patch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Release {
    minor: u8,
    patch: u8,
}

impl Release {
    /// The version whose formats this code writes.
    pub const CURRENT: Release = Release::new(8, 0);

    pub const fn new(minor: u8, patch: u8) -> Self {
        Release { minor, patch }
    }

    pub const fn minor(self) -> u8 {
        self.minor
    }

    pub const fn patch(self) -> u8 {
        self.patch
    }
}

impl fmt::Display for Release {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v0.{}.{}", self.minor, self.patch)
    }
}

/// The releases that wrote something a given way, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Era {
    pub since: Release,
    /// `None` while the current release still writes it.
    pub until: Option<Release>,
}

impl Era {
    /// `until` is `None` for what the current release still writes.
    pub const fn new(since: Release, until: Option<Release>) -> Self {
        Era { since, until }
    }

    pub(crate) const fn between(since: Release, until: Release) -> Self {
        Era {
            since,
            until: Some(until),
        }
    }

    pub(crate) const fn since(since: Release) -> Self {
        Era { since, until: None }
    }

    /// Whether the current release still writes it.
    pub fn is_current(&self) -> bool {
        self.until.is_none()
    }
}

impl fmt::Display for Era {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.until {
            Some(until) if until == self.since => write!(f, "{until}"),
            Some(until) => write!(f, "{} to {until}", self.since),
            None => write!(f, "{} or later", self.since),
        }
    }
}

// The releases at which a stored format changed. v0.1 and v0.1.0 wrote the same.
pub(crate) const V0_1_0: Release = Release::new(1, 0);
pub(crate) const V0_2_1: Release = Release::new(2, 1);
pub(crate) const V0_3_0: Release = Release::new(3, 0);
pub(crate) const V0_4_0: Release = Release::new(4, 0);
pub(crate) const V0_6_3: Release = Release::new(6, 3);
pub(crate) const V0_7_0: Release = Release::new(7, 0);
pub(crate) const V0_7_1: Release = Release::new(7, 1);

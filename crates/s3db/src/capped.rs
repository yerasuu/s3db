//! Bounds what a report lists. A bucket can have any number of damaged objects, and whoever can
//! write to it can make more, so a pass over it that kept something of each could run out of memory
//! before its end, and never do its work.

use std::fmt;

/// How many entries are kept. Whoever deals with them one by one gets the rest from the next run.
const MAX_KEPT: usize = 1000;

/// What a pass over many objects came to, in its report: the first 1000, and how many more there
/// were.
///
/// It isn't a slice, so that the entries it keeps aren't taken for all there are:
/// [`Self::is_empty`] and [`Self::total`] count the omitted ones too. It equals an array or a
/// `Vec` only if nothing was omitted.
///
/// ```
/// use s3db::{Backend, UnhashedClearReport};
///
/// /// Gives up the entries that no lookup finds, once the application knows that it needs none.
/// async fn drop_missing(backend: &dyn Backend, report: &UnhashedClearReport) -> anyhow::Result<()> {
///     backend.delete_many(report.missing.kept()).await?.ensure_complete()?;
///     if report.missing.omitted() > 0 {
///         println!("{} more: run clear_unhashed again", report.missing.omitted());
///     }
///     Ok(())
/// }
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Capped<T> {
    kept: Vec<T>,
    omitted: u64,
}

impl<T> Capped<T> {
    /// Whether there was none at all.
    pub fn is_empty(&self) -> bool {
        self.total() == 0
    }

    /// How many there were, those omitted included.
    pub fn total(&self) -> u64 {
        self.omitted.saturating_add(self.kept.len() as u64)
    }

    /// How many aren't in [`Self::kept`].
    pub fn omitted(&self) -> u64 {
        self.omitted
    }

    /// The first ones. **Not all of them** unless [`Self::omitted`] is 0.
    pub fn kept(&self) -> &[T] {
        &self.kept
    }

    /// As [`Self::kept`], with what was omitted lost from sight.
    pub fn into_kept(self) -> Vec<T> {
        self.kept
    }

    /// Goes over [`Self::kept`].
    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.kept.iter()
    }

    /// What there is of `entries`, as [`Self::push`] keeps them one by one.
    pub(crate) fn of(entries: impl IntoIterator<Item = T>) -> Self {
        let mut capped = Capped::default();
        entries.into_iter().for_each(|entry| capped.push(entry));
        capped
    }

    pub(crate) fn push(&mut self, entry: T) {
        if self.kept.len() >= MAX_KEPT {
            self.omitted = self.omitted.saturating_add(1);
        } else {
            self.kept.push(entry);
        }
    }

    /// Adds those of another report. What there is no room for is omitted.
    pub fn append(&mut self, other: Capped<T>) {
        self.add(other, |entry| entry);
    }

    /// [`Self::append`] for another kind of entry, each as `entry` gives it.
    pub(crate) fn add<U>(&mut self, other: Capped<U>, entry: impl FnMut(U) -> T) {
        other.kept.into_iter().map(entry).for_each(|entry| self.push(entry));
        self.omitted = self.omitted.saturating_add(other.omitted);
    }

    pub(crate) fn sort_by_key<K: Ord>(&mut self, key: impl FnMut(&T) -> K) {
        self.kept.sort_by_cached_key(key);
    }
}

impl<T> Default for Capped<T> {
    fn default() -> Self {
        Capped {
            kept: Vec::new(),
            omitted: 0,
        }
    }
}

/// As the list that it is while nothing is omitted.
impl<T: fmt::Debug> fmt::Debug for Capped<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        list.entries(&self.kept);
        if self.omitted > 0 {
            list.entry(&format_args!("and {} more", self.omitted));
        }
        list.finish()
    }
}

impl<'a, T> IntoIterator for &'a Capped<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: PartialEq<U>, U, const N: usize> PartialEq<[U; N]> for Capped<T> {
    fn eq(&self, other: &[U; N]) -> bool {
        self.omitted == 0 && self.kept == *other
    }
}

impl<T: PartialEq<U>, U> PartialEq<Vec<U>> for Capped<T> {
    fn eq(&self, other: &Vec<U>) -> bool {
        self.omitted == 0 && self.kept == *other
    }
}

//! What a bucket holds, grouped by which releases can have written it.

use super::release::{Era, Release};

/// A kind of stored thing whose format has a history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Family {
    /// `.conf/encryption.json`.
    EncryptionConfig,
    /// What [`crate::Cipher::seal`] wrote: entries, records, index values, the
    /// parts of blobs and of SSTables.
    SealedObjects,
    /// What [`crate::Cipher::seal_stream`] wrote.
    Streams,
    /// Records of [`crate::txn::run`], under `.conf/txn/`.
    Transactions,
    /// Records and locks of [`crate::run_update`], under `.conf/txn-update/`.
    UpdateTransactions,
    /// Records of the `wal` module, under `.conf/wal/`. Nothing reads them.
    WriteAheadRecords,
    /// `<prefix>/.deleted/`.
    Tombstones,
    /// `<prefix>/.schema.json`.
    SchemaState,
    /// `<prefix>/.expiry-at/`.
    ExpiryMarks,
    /// `.conf/snapshots/`, and what sweeps record under
    /// `.conf/snapshots-unreadable/` of the leases they can't read.
    SnapshotLeases,
    /// `.conf/backups/<id>/….manifest.json`.
    BackupManifests,
    /// `<root>/MANIFEST.json` of an LSM table.
    LsmManifests,
    /// Index entries under `.h1/`. Those of the layout every release wrote
    /// can't be told from other objects by their keys, and aren't listed.
    IndexEntries,
    /// What a migration (`<prefix>/.rewrites/`) and `reencrypt`
    /// (`.conf/reencrypted/`) record of the objects they wrote again, for the
    /// deletes that were pending then. Sweeps of older releases ignore them.
    RewriteRecords,
}

/// Objects of one [`Family`] in a format that only some releases wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Evidence {
    pub family: Family,
    pub era: Era,
    /// What tells this format from the others of its family.
    pub mark: &'static str,
    pub count: u64,
    /// Up to [`MAX_EXAMPLES`] of their keys.
    pub examples: Vec<String>,
}

/// How many keys an [`Evidence`] or a finding names, so that a report on a large
/// bucket stays small.
pub const MAX_EXAMPLES: usize = 5;

/// Which releases wrote what a bucket holds. Part of a
/// [`CheckReport`](super::CheckReport).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Detection {
    /// Sorted by family, then by era.
    pub evidence: Vec<Evidence>,
    /// Objects listed.
    pub objects: u64,
    /// Whether the records could be opened: without a cipher only names,
    /// headers and the encryption config tell anything.
    pub records_read: bool,
}

impl Detection {
    pub(crate) fn add(&mut self, family: Family, era: Era, mark: &'static str, key: &str) {
        let found = self
            .evidence
            .iter()
            .position(|evidence| evidence.family == family && evidence.era == era && evidence.mark == mark);
        let at = found.unwrap_or_else(|| {
            self.evidence.push(Evidence {
                family,
                era,
                mark,
                count: 0,
                examples: Vec::new(),
            });
            self.evidence.len() - 1
        });
        let evidence = &mut self.evidence[at];
        evidence.count += 1;
        if evidence.examples.len() < MAX_EXAMPLES {
            evidence.examples.push(key.to_string());
        }
    }

    pub(crate) fn sort(&mut self) {
        self.evidence
            .sort_by_key(|evidence| (evidence.family, evidence.era.since, evidence.era.until));
    }

    /// Some release up to this one wrote to the bucket: the oldest format found
    /// was last written by it. `None` if everything found is still written.
    pub fn written_at_or_before(&self) -> Option<Release> {
        self.evidence.iter().filter_map(|evidence| evidence.era.until).min()
    }

    /// Some release from this one on wrote to the bucket: the newest format
    /// found was first written by it.
    pub fn written_at_or_after(&self) -> Option<Release> {
        self.evidence.iter().map(|evidence| evidence.era.since).max()
    }

    /// Whether releases that can't be the same one wrote to the bucket: it has
    /// a format that one stopped writing before another format it also has
    /// began.
    pub fn is_mixed(&self) -> bool {
        match (self.written_at_or_before(), self.written_at_or_after()) {
            (Some(before), Some(after)) => before < after,
            _ => false,
        }
    }

    /// Whether every format found is one the current release writes.
    pub fn is_current(&self) -> bool {
        self.evidence.iter().all(|evidence| evidence.era.is_current())
    }

    pub fn of(&self, family: Family) -> impl Iterator<Item = &Evidence> {
        self.evidence.iter().filter(move |evidence| evidence.family == family)
    }
}

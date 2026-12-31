//! Buckets written by older releases: finding out what one holds, and bringing
//! it to what this release writes.
//!
//! Every release reads what the ones before it wrote, so **upgrading needs no
//! migration to keep working**, with one exception: a bucket created by v0.3.0
//! or older has to have its encryption config rewritten once
//! ([`Issue::UnwrappedEncryptionConfig`]). What this module is for is the rest:
//! work that an older release left halfway and that a newer one finishes
//! differently, formats that are still read but weaker than the current ones,
//! and leftovers nothing reads any more.
//!
//! - [`check()`] reads a bucket and writes nothing. It says which releases wrote
//!   what is there ([`Detection`], by [`Family`] and [`Era`], also for a bucket
//!   several releases wrote to) and what that asks for ([`Finding`]).
//! - [`apply()`] runs the [`Step`]s chosen, each of them an operation the crate
//!   already had. It refuses to rewrite while something is unfinished, deletes
//!   nothing unless told to, reports what it couldn't bring up to date, and is
//!   resumed by running it again.
//! - [`config`] renames the keys of a configuration file that changed.
//!
//! `s3db-inspect compat` runs the three from a shell.
//!
//! # What each release changed, and what it takes
//!
//! "Read" means the current release opens it as it is, with nothing to do.
//!
//! | Stored thing | Written by | Now |
//! |---|---|---|
//! | `.conf/encryption.json`, key derived from the passphrase | v0.1.0 to v0.3.0 | **Refused.** `bootstrap::migrate_unwrapped_meta` rewrites that one object |
//! | `.conf/encryption.json`, wrapped key, no `format` | v0.4.0 to v0.6.3 | Read, and kept in that shape |
//! | `.conf/encryption.json` with `format` and `bucket_id` | v0.7.0 on | Read |
//! | Objects sealed with XChaCha20-Poly1305 | every release | Read. v0.1.0 had no algorithm in the header, which reads as this one |
//! | Objects sealed with AES-256-GCM, header `0x1_` | v0.2.1 to v0.7.1 | Read; [`Step::ResealOlderFormats`] gives them the current protection |
//! | Streams with unbound chunks (`GQCSTRM0`, `1`, `2`) | v0.1.0 to v0.6.3 | Read; same step |
//! | Streams with AES-256-GCM and bound chunks (`GQCSTRMc`) | v0.7.0, v0.7.1 | Read; same step |
//! | Records without a `format` number | v0.1.0 to v0.7.1 | Read as format 0 |
//! | `.conf/txn/` records without `sealed_hashes` | v0.1.0 to v0.6.3 | Read; an unfinished one is removed and its keys left ([`Issue::LegacyUnfinishedTransactions`]) |
//! | `.conf/txn/` records | v0.7.0 on | Read; [`Step::RecoverTransactions`] |
//! | `.conf/txn-update/` records and locks, lock names of any length | v0.4.0 to v0.7.1 | Read, also a lock under its long name; [`Step::RecoverUpdates`] |
//! | `.conf/wal/` | v0.1.0 to v0.7.1 | Ignored; [`Step::RemoveWalRecords`] |
//! | `<prefix>/.schema.json` with a cursor and no `pending` | v0.4.0 to v0.6.3 | **Refused** while entries are left ([`Issue::LegacyUnfinishedMigration`]) |
//! | Entries in two shapes and no cursor: a migration that died within its first 200 entries | v0.4.0 to v0.6.3 | **Transformed again** by the same migration. [`Issue::MixedEntryFields`] finds those whose fields give it away |
//! | `<prefix>/.schema.json` with a cursor | v0.7.0 on | Read; the same migration goes on |
//! | Archived versions under `<prefix>/.history/` | every release | Read. `put` keeps them since v0.8.0, so a migrated collection may need `migrate_history` |
//! | Times of archived versions at `<version>.meta.json` | v0.1.0 on | Read, and written there still |
//! | Times of archived versions at `<version>.time`, where the store refuses the usual key for its length | v0.8.0 on | Read. Older releases take those versions for ones without a time |
//! | Creation times at `<prefix>/.created/.by-hash/<SHA-256 of the name>.json`, where the store refuses `<name>.json` for its length, or the `files` engine has another name's in its way (`a` and `a.json/b`) | v0.8.0 on | Read; the latter only by the local engines, so [`Step::MoveTimes`] moves those of a bucket copied to another store. To older releases those entries have no creation time, and with a name too long they can neither delete nor overwrite them there |
//! | Deadlines at `<prefix>/.expiry-at/.by-hash/<SHA-256 of the name>.json`, where the store refuses `<name>.json` for its length, or the `files` engine has another name's in its way | v0.8.0 on | Read; the latter only by the local engines, so [`Step::MoveTimes`] moves those of a bucket copied to another store. Older releases don't see them |
//! | Markers of deadlines at `<prefix>/.expiry/<deadline>/<name>.json` | v0.4.0 to v0.7.1 | Read. One goes when its deadline is met or replaced |
//! | Markers of deadlines at `<prefix>/.expiry/<deadline>/.by-hash/<SHA-256 of the name>.json` | builds of v0.8.0 from before its release | Read likewise |
//! | Markers of deadlines at `<prefix>/.expiry/<deadline>/.by-hash/<SHA-256 of the name>-<id>.json`, each at a key of its own, which the deadline names in `due_id` | v0.8.0 on | Read. Older releases don't expire those entries, builds of v0.8.0 from before its release included |
//! | A deadline of "never" with a marker of its own | v0.4.0 to v0.7.1 | Read; the next `expire_due` stores it anew and drops the marker |
//! | Archived versions that lost the record of their time | up to v0.7.1 | Read; `gc::sweep` dates them when it first sees them and prunes them later |
//! | `.conf/snapshots/<random>.json`, a lease named by a random id alone | v0.1.0 to v0.7.1 | Read. One that can't be holds back all history pruning for [`crate::GcConfig::unreadable_lease_max_age`], from the first sweep that finds it. That is recorded under `.conf/snapshots-unreadable/` |
//! | `.conf/snapshots/<opened>-<duration>-<random>.json` | v0.8.0 on | Read. One that can't be only holds back what its name says |
//! | Tombstones at `<prefix>/.deleted/<name>.json`, one key for every delete of the name | v0.1.0 to v0.7.1 | Read, as older than any at a key of its own; [`Step::MoveTombstones`] moves them |
//! | Tombstones that say who is removing them, or that they are a copy not checked yet, where the store has no conditional delete | v0.8.0 on | Read. The first are deleted by whoever removes them next, and the second count for nothing: [`Step::MoveTombstones`] or a `gc::sweep` finishes with them. Builds of v0.8.0 from before its release take both for any other |
//! | Objects of 20 bytes, `s3db deleted object` and a newline, in place of what was deleted, undone or released where the store has no conditional delete | v0.8.0 on | Taken for no object by the `s3` and `r2` drivers. Older releases find a damaged one there |
//! | Objects of 20 bytes that begin with `s3db gone` and a newline, for a while in place of one of those, before it is deleted | v0.9.0 on | The same |
//! | Creation times, deadlines and their marks, writer leases | as introduced | Read |
//! | An entry claimed by an expiry sweep that stopped | v0.4.0 on | Read; the next `expire_due` frees it |
//! | Index entries under `.h1/` without their value | builds of v0.8.0 from before its release | Read. A rehash reports them instead of moving them ([`Issue::HashedWithoutValue`]); `reindex`, or writing one again through its index, gives it the value |
//! | Backups, manifest without `kind`; the layout of v0.6.3 for prefixes with `/` | v0.1.0 to v0.7.1 | Restored as before |
//! | Backups with entries, blobs, tombstones, creation times or deadlines under a `.by-hash/`, for names whose usual key the store refuses or has another one in the way of | v0.8.0 on | Restored. Older releases fail to restore them |
//! | LSM tables: `MANIFEST.json` without `generation`, SSTables with an unmarked bloom filter | v0.3.0 to v0.6.3 | Read; a compaction rewrites them |
//! | `SecondaryLsmIndex` entries | v0.3.0 on | Read, and written the same way unless the secondary key contains a `0x00` |
//! | `SecondaryLsmIndex` entries whose secondary key contains a `0x00`, escaped | v0.8.0 on | Read. Older releases refused such keys |
//! | Local logs of LSM tables, written in the clear | v0.3.0 to v0.4.0 | **Refused** and left as they are. Flush the table with the release that wrote them, before upgrading |
//! | Local logs of LSM tables without a count of their records | v0.4.1 to v0.7.1 | Read, and continued as they are; the next flush begins one with a count. Until then, one cut exactly between two records passes for a whole one |
//! | `local` directories of both engines, counter etags | every release | Read |
//! | Spool files, `spool.redb` included | v0.4.11 on | Emptied by `SpooledBackend::recover_pending`: a write that 0.8.x or older left queued after an error isn't delivered, but set aside in a file (see [`crate::spool`]) |
//! | Queued writes with their body as a list of numbers | v0.4.11 to v0.8.1 | Read likewise. This release stores the body as binary, which those releases take for a damaged entry: they count it as pending and leave it |
//! | Cache files written as `dir/<key>` | up to v0.6.3 | Ignored: delete them by hand |
//! | Config keys `ttl`, `base_backoff`, `open_duration`, `history_max_age`, `tombstone_*_age` | up to v0.7.1 | **Refused.** [`config::upgrade_tree`] |
//!
//! Every release stored indexes the same way, so none needs migrating.
//! Naming their entries by a keyed hash is new in v0.8.0 and a choice:
//! [`Step::HashIndexes`] makes the copies for it when asked.
//!
//! # Before copying a bucket of the `files` engine to another store
//!
//! That engine can't have the record of when an entry was created, or of when it
//! expires, for both of two names such as `a` and `a.json/b` next to each other. It has
//! the second one at another key, which only the local engines look at. A bucket copied
//! from there object by object to S3, R2 or any other store has it there too, where that
//! entry seems to have no creation time nor deadline, and never expires.
//!
//! [`check()`] reports them as [`Issue::TimesAtHashedKeys`], and [`Step::MoveTimes`] moves
//! them to their usual keys. It never runs unless asked for:
//!
//! 1. **On the copy, before anything uses it.** Every one of them has room there. This is
//!    the run that counts, and the only one needed.
//! 2. On the source, if the copy has to be right from the start. Where the record of the
//!    other name is still in the way, or an empty directory that it left, it stays, works
//!    there as before, and is in [`ApplyReport::unmigrated`]. If that happens, run it on
//!    the copy too. Moving the bucket to the `redb` engine first (`s3db-local-migrate`)
//!    avoids it.
//!
//! The source can go on being used, and new pairs of names go to those keys again.
//!
//! In a copy used before that, a name may have been given another deadline, which stays.
//! One whose deadline was cancelled there gets the old one back: nothing tells it from
//! one that an `expire_due` on the copy found no deadline for.
//!
//! # Before the first write of this release
//!
//! Stop every process of an older release, **its sweeps included**. Besides
//! what the tables say:
//!
//! - A `gc::sweep` of v0.7.x reads the time this release gives an archived
//!   version that had none (`archived_at_ms: 0` with `first_seen_at_ms`) as
//!   1970, and prunes that version at once.
//! - A `gc::sweep` of v0.7.1 ignores what a migration (`<prefix>/.rewrites/`)
//!   and a `reencrypt` (`.conf/reencrypted/`) of this release record about
//!   their rewrites, and can record as done a delete that is still owed.
//! - A `gc::sweep` of v0.7.x with `history_max_age` still fails for as long as
//!   there is a snapshot lease it can't read.
//! - No older release finds the tombstones of this one. Its `restore` says that
//!   there is nothing to restore, and one that it stores counts as older than any
//!   of this release, even if its delete came later.
//! - A migration that this release began must not be resumed by v0.7.1: it
//!   writes the cursor back without the fields it doesn't know.
//!
//! # Going back to an older release
//!
//! Nothing here does it. Whether a bucket this release wrote to can be opened
//! again by an older one depends on what was written:
//!
//! | Written by this release | Older release |
//! |---|---|
//! | Records with `format: 1` | v0.7.x reads them and ignores the field. Fine |
//! | Anything, with XChaCha20-Poly1305 or without encryption | Read by v0.7.x. Streams are read from v0.7.0, objects by every release |
//! | Anything, with AES-256-GCM | **Not read** by v0.7.1 or older ("unknown cipher algorithm"). Going back means sealing every such object again with the older release's code, which this one can't do |
//! | A lock on a key over 187 bytes | Not seen by v0.7.x: finish every `run_update` first, then it is safe |
//! | History kept by `put` and `update` | Read by every release; older ones just don't add to it |
//! | Times given to archived versions that had none | **Misread** by a `gc::sweep` of v0.7.x, which prunes those versions at once |
//! | A migration's cursor, its records under `.rewrites/` and those of `reencrypt` under `.conf/reencrypted/` | v0.7.1 drops the cursor's new fields: **don't resume** a migration with it. Its sweeps ignore the records and can lose a pending delete |
//! | Index entries under `.h1/`, each with the value it is of | Not found by older releases, which look for the entries of the old layout: keep those until nothing older reads the index |
//! | Snapshot leases, named after their time and duration | Read by every release, which goes by what they hold. `.conf/snapshots-unreadable/` is ignored and can be deleted |
//! | Tombstones, each under `<prefix>/.deleted/.by-hash/` | **Not found** by older releases: `restore` has nothing to restore, and a `gc::sweep` fails on one that is due |
//! | `SecondaryLsmIndex` entries whose secondary key contains a `0x00` | **Not read** by any older release: a `scan` with one in its range fails ("not a composite secondary-index key"). `lookup` of other keys, writes, flushes and compactions work, and keep them. Delete them with this release first |
//! | Deadlines | v0.7.x reads and replaces them, but **doesn't expire** the entries: it fails on each marker once it is due, after expiring what it set itself. Set them again there |
//! | Backups, other LSM tables | Read by v0.7.x. A backup's `kind` and `.rewrites/` are ignored |
//! | Local logs of LSM tables | **Refused** by v0.7.x ("isn't a valid record"), which changes nothing in them; one whose first bytes are damaged too it takes for an empty log, and overwrites. Flush and close every table, then move its log away |
//! | The record left by a deadline that was cancelled or carried out where deletes can't be conditional, or whose marker a sweep had to clean up | v0.7.x takes it for a deadline that never comes, and replaces it with the next one set |
//! | `.conf/encryption.json` of a bucket created by v0.7.0 or later | **Not opened** by v0.6.3 or older, by design |
//! | SSTables, logs and streams | Not read by v0.6.3 or older |
//!
//! So: back to v0.7.x is possible for a bucket that doesn't use AES-256-GCM,
//! once transactions and migrations are finished. What this release deleted
//! can't be restored there, and the sweeps of a collection fail once one of its
//! tombstones is due. Further back isn't possible, for a bucket created since
//! v0.7.0.

mod apply;
mod check;
pub mod config;
mod detect;
mod move_times;
mod release;
mod shapes;

pub use apply::{ApplyOptions, ApplyReport, HashedIndex, Step, StepOutcome, Unmigrated, apply};
pub(crate) use check::Dated;
pub use check::{CheckOptions, CheckReport, Finding, Issue, Severity, check};
pub use detect::{Detection, Evidence, Family, MAX_EXAMPLES};
pub use release::{Era, Release};

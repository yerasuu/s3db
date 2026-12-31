# Backup, restore and migration

[Wiki index](README.md)

## Backup

A logical copy of one `Collection` (or `Blob`), entry by entry, into the same or another backend. Entries are
decrypted with the source cipher and sealed again with the destination's.

```rust
use s3db::backup::{BackupOptions, Destination, Source, backup_collection};

let manifest = backup_collection(
    Source::new(b, &cipher),
    Destination::new(dest.as_ref(), &dest_cipher),
    &NOTES,
    "2026-01-01",
    BackupOptions::default(), // .without_tombstones() to leave them out
)
.await?;
println!("{} entries", manifest.entity_count);
```

Included: live entries, archived versions, creation times, expiry deadlines, tombstones.

**Not included:** indexes, LSM tables, singletons and other raw objects, `.conf/encryption.json`,
`.conf/index-hash.json`, and databases of the new engine (`s3db::db`, see below). It is not a point-in-time backup: entries may be from different instants of the run. A
finished backup id is never written again; several collections may share one. `backup_collection` refuses to copy a
version whose archive time is damaged: delete the object its error names.

What is [queued](cache-and-spool.md#write-spool) isn't in a backup either, of a collection or of blobs: call
`recover_pending` first, in each process that has something queued.

**A database of the new engine (`s3db::db`) isn't copied like this.** A collection with an empty suffix, or one that
could end the key of an object of a database, such as `.sst`, would take those of a database below its prefix for entries:
`Collection::new_with_suffix("app", "")` with a database at `app/main`. `backup_collection`, `restore_collection` and
`migrate_entries` refuse that with `ErrorKind::Refused`, before writing anything, and `restore_collection` also refuses
a backup in which an earlier release copied one. So do they with what is left of a database, and with an entry
`<something>/FORMAT` that can't be opened or has a `format` field, since it may be of one. Keep databases out of the
prefix of such a collection.

### Copying a database of `s3db::db`

There is no backup call for one yet. **Its objects are not leftovers**: `<root>/FORMAT` and what is under
`<root>/log/`, `<root>/ckpt/`, `<root>/sst/` and `<root>/blob/`. Without them the database is lost, or opens without part
of what it had. To copy it:

1. Stop every process that uses it.
2. Copy every object under `<root>/` byte for byte with the tools of the store, keeping each key: with encryption an
   object only opens under its own, and needs the same `.conf/encryption.json`. With the `redb` engine the objects are
   inside its file: copy that whole, once no process has it open.

A copy opens at the root it was made of, in the same bucket or in another one. **At another root it doesn't**, also
without encryption: it fails with `ErrorKind::Corrupt`, and without encryption the error says which root it is of. Two of
them would be taken for one database. [Make a database of its own out of it](#a-database-of-its-own-out-of-a-copy) to use
it there. To delete such a copy, use the tools of the store.

**The copy has the same database id as the original**
([section 11 of the specification](../s3db-commit-log.md#11-lo-que-detecta-y-lo-que-no)), and putting it back
goes on with that same database. Before that, stop every process that has it open: one left running would write after a
state that no longer exists. If you can't be sure, make a new database out of the copy instead. Nor is it detected that a
copy is older than what there was, or lacks its last commits.

### A database of its own out of a copy

`Database::adopt` makes a new database, with an id of its own, out of a copy: to have both, or when some process may still
have the original open.

```rust
use s3db::db::{Database, Options};

// `app/main/` was copied to `restored/main/`, in this bucket.
let id = Database::adopt(backend.clone(), cipher.clone(), "app/second", "restored/main", "app/main").await?;
let database = Database::open(backend, cipher, "app/second", Options::default()).await?;
```

- The roots are, in this order, where the new one goes, where the copy is, and which one the copy was made of. The last
  two are the same for a copy in another bucket at its own root. The new root can be neither, so that nobody who still
  has the original open can write to the new database.
- **The copy is only read.** Pointing at the original by mistake does it no harm.
- It has everything that the copy has, with the same versions. If the copy lacks a commit in the middle or an object, or
  one is damaged, the call fails with `ErrorKind::Corrupt`.
- **If it fails or the process dies, call it again** with the same copy: it goes on from where it was. Until it ends the new
  database doesn't open (`ErrorKind::Refused`). To give up, get the id of the half with `Database::id_at` and call
  `Database::destroy`.
- Call `flush` and `checkpoint` before copying a large database: the commits that weren't flushed are written one by one.
- The copy stays, and is still the database that it was made of. Delete it once you don't need it.
- From a terminal, `s3db-inspect adopt-database`: see [command line tools](command-line-tools.md).

## Restore

```rust
use s3db::backup::{OnExisting, RestoreOptions, restore_collection};

let report = restore_collection(
    Source::new(dest.as_ref(), &dest_cipher),      // where the backup is
    Destination::new(target.as_ref(), &target_cipher),
    &NOTES,
    "2026-01-01",
    RestoreOptions::default().on_existing(OnExisting::Refuse), // the default
)
.await?;
```

- A destination that has entries is refused unless `OnExisting::Overwrite`, which replaces same-named entries that have
  another value, once that one is archived, and leaves the others. Each entry of the backup is also looked for by its
  key (since 0.8.1), one more read for each, because MinIO can
  [leave one out of its listings](configuration-and-backends.md#looking-for-hidden-entries).
- Without `OnExisting::Overwrite` it is also refused, with `ErrorKind::Conflict`, while an entry is
  [queued](cache-and-spool.md#write-spool) to be created there: call `recover_pending`, or delete it. With it, what is
  queued for an entry of the backup is set aside in `rejected` when its turn comes, and any other is delivered.
- **What the application writes while it runs, or before an interrupted restore is run again, isn't lost.** The restore
  decides entry by entry, by what is there then:

  | In the collection | `Refuse` | `Overwrite` |
  |---|---|---|
  | The value of the backup | Not written again | Not written again |
  | Another value | Stays: `report.kept` | Archived and replaced. `without_history`, or if it can't be opened: only replaced, `report.replaced_unarchived` |
  | Deleted since the restore began | Stays deleted: `report.left_deleted` | The same |

  Each list has up to 1000 names (fewer if they are very long) and counts the rest: see `omitted()`. "Since the
  restore began" goes by the clocks of the two machines, or [the store's](history-ttl-gc.md#a-wrong-clock) for one that is wrong. A delete that leaves no
  tombstone, as one by raw key (`Backend::delete`, `BatchOp::delete`), can't be told: the entry may come back if the
  restore is interrupted and run again.
- Keep writers out until it returns all the same if entries have to agree with each other: some would be of the backup
  and others of now.
- An interrupted restore continues when run again, with the options that it began with;
  `abandon_restore` gives it up, leaving the collection half restored, so that another backup can be restored over it
  (for when its backup is damaged by then). A version whose archive time is damaged in the backup comes back without it.
- Then [rebuild the indexes](queries-and-indexes.md#rebuilding-indexes) before letting writers back, and until then
  lookups by an indexed value find nothing, and a unique value can be claimed by somebody else. Keep
  `.conf/encryption.json` safe separately.

## Blobs

```rust
use s3db::Blob;
use s3db::backup::{BlobSource, backup_blobs, restore_blobs};

let pages = Blob::new("pages");
backup_blobs(
    BlobSource::new(&backend, &cipher),            // `&Arc`s
    Destination::new(dest.as_ref(), &dest_cipher),
    &pages,
    "2026-01-01",
)
.await?;
let dest_cipher = Arc::new(dest_cipher);
restore_blobs(
    BlobSource::new(&dest, &dest_cipher),
    Destination::new(target.as_ref(), &target_cipher),
    &pages,
    "2026-01-01",
    RestoreOptions::default(),
)
.await?;
```

`restore_blobs` keeps no cursor: run again after a failure, it starts over, and with `OnExisting::Refuse` takes the
blobs that are there with the contents of the backup for restored, refusing any other. One created while it runs stays,
and is in `report.kept`. **Blobs have no history**: `OnExisting::Overwrite` replaces those with other contents for good,
with their names in `report.replaced_unarchived`. It looks for each blob of the
backup by its key too (since 0.8.1), and refuses while the manifest of a blob is queued, as `restore_collection` does.

`delete_backup(backend, id)` deletes everything stored under a backup id. It waits for, or refuses over, a write of that
backup that is still on its way, as [`delete_prefix`](blobs-and-streaming.md) does.

## Schema migrations

A versioned, resumable rewrite of every entry of a collection. State is in `<prefix>/.schema.json`.

```rust
use s3db::migrate::{Rewrite, migrate_entries, migrate_history, require_max_known_version, schema_state};

// Refuse to run old code against newer data.
require_max_known_version(b, &cipher, &PEOPLE, 1).await?;

let split = |old: OldUser| {
    let (first, last) = old.name.split_once(' ').unwrap_or((&old.name, ""));
    Ok(Rewrite::Write(NewUser { first: first.into(), last: last.into() })) // or Rewrite::Keep
};
let report = migrate_entries(b, &cipher, &PEOPLE, 1, "split name", split).await?;
assert!(report.is_clean());
assert_eq!(schema_state(b, &cipher, &PEOPLE).await?.version, 1);

// Optional: also rewrite archived versions, so `get_version` and `restore` work. Destroys the originals.
let report = migrate_history(b, &cipher, &PEOPLE, 1, "split name", split).await?;
```

- **Stop writers while it runs.** A lost race leaves the entry in `report.conflicted` and the migration unfinished;
  run it again.
- **Deliver what is [queued](cache-and-spool.md#write-spool) first.** With a write of one of the entries queued, by any
  process that shares the spool directory, a migration fails with `ErrorKind::Conflict`: it would land in the old shape
  afterwards. Call `recover_pending`, in the process that queued it if that is running, and run the migration again.
- `baseline(.., version, note)` marks a collection as already at a version without rewriting. It refuses while a
  migration is unfinished. Progress is kept in a stored cursor.
  `abandon_migration` gives up an unfinished one, leaving the collection half rewritten.
- **On MinIO, look for [hidden entries](configuration-and-backends.md#looking-for-hidden-entries) first.** A migration is
  refused (`ErrorKind::Refused`), and stays unfinished, if an object at the key of the collection's directory hides its
  entries, but it can't tell of those hidden by another entry (`a.json/b` next to `a`): it logs a warning and leaves them
  in the old shape.

## Buckets and configs from older releases

`s3db::compat` reports what older releases left in a bucket and brings it up to date. For what changed between
versions and what to do, read [upgrading to 0.8.0](../upgrading/0.8.0.md); for how to check and convert a bucket,
[upgrading from older releases](upgrading-from-older-releases.md).

```rust
use s3db::compat::{self, ApplyOptions, CheckOptions};

let report = compat::check(b, Some(&cipher), &CheckOptions::default()).await?; // writes nothing
for finding in &report.findings {
    println!("{:?} {:?}: {}", finding.severity, finding.issue, finding.advice);
}
let applied = compat::apply(b, &cipher, &ApplyOptions::default().with_steps(report.plan())).await?;
println!("complete: {}", applied.is_complete());

let mut config = serde_json::json!({ "gc": { "history_max_age": 1 } });
let upgrade = compat::config::upgrade_tree(&mut config); // renames old keys
```

The same is available from the shell: [`s3db-inspect compat`](command-line-tools.md#compat).

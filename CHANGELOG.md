# Changelog

## Unreleased

### Known limits

- **A transaction can be seen half done**, except on `redb`: no read looks at its records or locks, so `get`, listings,
  lookups, snapshots and backups can see some keys of a batch without the others, and, with `txn::run`, values that are
  undone later. Keep values that must be read together in one entry. See
  [What readers see meanwhile](docs/wiki/transactions.md#what-readers-see-meanwhile).

### Breaking changes

- **`run_update` refuses an `UpdateOp::update` on the key of a collection's entry**, with `ErrorKind::InvalidInput` and
  nothing of the batch written. It kept no history, so a `put` or `update` without an answer whose value it had replaced
  couldn't find out that it had been stored, and **its change was made twice**. **To upgrade**, build the op with the
  collection: `USERS.put_op(name, &value, Some(&etag))` instead of `UpdateOp::update(USERS.key(name)?, &value, &etag)`. With
  `without_history()` on the collection it writes the same as before.
  - What tells is the record of when the entry was created, `<prefix>/.created/<name>.json`. For a collection with a hash
    prefix or another suffix than `.json` it now has the key of the entry too, in the new optional field `keys`. Older
    releases ignore it, and leave it out if they write the record again.
  - An `UpdateOp::update` takes some reads more to look for it: two for `notes/a.json`, five for `app/notes/a.json`. Other
    ops make the same requests as before.
  - **It can't tell every entry**: not those that a release before 0.9 created in a collection with a hash prefix or another
    suffix, nor those created without that record. There it goes ahead as before: look for `UpdateOp::update` in your
    code. [The list](docs/wiki/transactions.md#history).
- **`txn::run` and `run_update` refuse a `Backend` of your own whose `delete_cas` always refuses**, with
  `ErrorKind::Refused` and nothing written. `run_update` **returned success and left its keys locked for good**, and a `txn::run`
  that failed stayed half applied. A decorator that forwards `delete_cas` to `s3` or `r2` from another task is one of those
  on R2, MinIO and other endpoints without conditional deletes: **forward it in the same task.** A `Backend` of
  your own gets one `delete_cas` more for each transaction, of a key that isn't there; the drivers and decorators of this
  crate make the same requests as before. To get it only until the first answer, implement the new, optional
  [`Backend::delete_cas_check`](docs/wiki/configuration-and-backends.md#asked-once-about-conditional-deletes). Keys that
  were left locked are freed by `recover_stale_updates` once `delete_cas` works. [More in the wiki](docs/wiki/transactions.md#stores-without-conditional-deletes).
- **`Backend::delete_cas` is a required method.** It had a body that always failed, and on a `Backend` of your own without
  it several deletes read the key again and then deleted it with no condition: **a write that landed in between was
  deleted, also one already reported as done.** That went for the release of index claims, `clear_unhashed`, undoing a
  `txn::run`, the locks of `run_update`, `abandon_restore` and the end of a restore, and the times of archived versions that a
  sweep made up or can't read. None of those does it now. The drivers and decorators of this crate already have the
  method. **To upgrade:**
  - A decorator forwards it: `self.inner.delete_cas(key, expected_etag).await`, in the same task. From another one, those
    deletes fail on R2, MinIO and other endpoints without conditional deletes, where they were made without a condition.
  - A driver compares the etag and deletes in one step. If its store can't, return an error made with
    `s3db::backend::permanent`: those calls then fail and delete nothing. [More in the
    wiki](docs/wiki/configuration-and-backends.md#writing-your-own-backend).
- **The first write to a `redb` bucket of an older release reads the whole database once, and from then on 0.7.x and 0.8.x
  can't write to it.** It records the length of every object in a table of its own (see [Memory](#memory)), and they would
  leave the wrong one for what they replace. They fail with an error about the type of `s3db_etag_floor`, and can still
  read. **Stop them before upgrading**, git hooks and sweeps included, and allow for that write to take as long as a
  listing of the bucket did. Nothing else has to be done: until then the bucket is read as it is. Don't let 0.6.3 or older
  write to it: nothing stops those. [More in the
  wiki](docs/wiki/configuration-and-backends.md#a-redb-bucket-of-an-older-release).
- **The `files` engine follows no symbolic link inside its bucket.** A subdirectory that linked elsewhere was read and
  written through, its keys were left out of a listing of the whole bucket (and so of backups and migrations) without a
  sign, and a download could write over its files under the name they have outside. Now every call on a key that comes
  to a link (the object, its counter, its lock or a directory above it) fails with `ErrorKind::Config`, and so does every
  listing, counter check or `etag_floor` that reaches one. **Before upgrading, look for links** (`find <bucket> -type l`)
  and put what they lead to in their place; a directory on another disk can be bind mounted there. The bucket directory
  itself may still be a link.
- **`s3db-inspect verify` exits with 2 if it didn't verify everything** and nothing failed. It exited with 0, so a script
  took for verified a bucket with large stream-sealed objects, objects of a newer format, or objects with rows that it
  didn't look for. **A bucket with stream-sealed objects now always gives 2**: accept that status only if you check them
  some other way. 0 means that all was verified and 1 that something failed, as before. A line that says `INCOMPLETE`
  counts what wasn't verified. An object deleted while it ran and a file that isn't an object are still `SKIP` with 0.
- **The `redb` engine starts no bucket in a directory with a symbolic link below it that leads to a directory, or to
  nothing.** With all the objects of a `files` bucket behind such links, and no encryption config, it opened as an empty
  bucket. It is `ErrorKind::Config` now, with the path of the link: take it out, or put what it leads to in its place. A
  bucket that already has data opens as before, and the directory itself and `s3db.redb` may be links.
- **`Cipher::seal_stream` and `open_stream` only read regular files.** A pipe, a device or anything else fails at once,
  with nothing written. `seal_stream` took the length from the file's metadata, `0` for a pipe, so it sealed an empty
  stream and returned `Ok`: **check what you sealed from a pipe, a device or a file of `/proc`.** It also fails now for a
  file that isn't as long as it says, or that grows or shrinks while it is read, which could give a stream that opens as
  whole and was cut short. To open a stream that comes through a pipe, use `open_stream_to`.
- **`Cipher::seal_stream` and `open_stream` replace their destination only once the whole result is there**, through a
  `.s3db-download-*` file next to it. They emptied it first, and a failed `open_stream` then deleted it, also a file
  that had been there before. A call that fails or is dropped now leaves the destination as it was: **don't rely on a
  failed `open_stream` to remove what a previous one wrote.** A destination that is a pipe, a device, an open descriptor
  by name or a mount point is refused with nothing written; both calls always ended in an error for a pipe, after
  writing into it. The destination's directory has to take new files and have room for both. A replaced file loses its
  hard links, ACLs and extended attributes.
- **A call that reads one file and writes another refuses to write over what it reads.** `Cipher::seal_stream(p, p)`
  emptied `p` and failed, and `open_stream(p, p)` emptied it and then deleted it, also through a symlink or a hard link:
  **data lost that way can't be recovered from this library.** `Backend::get_stream` of the `local` driver returned `Ok`
  and put the object over its own file, and with `redb` over the database, **which left the bucket as that one object.**
  A destination named by descriptor (`/proc/self/fd/N`) was emptied before it was read. All of them now fail with
  nothing written; `get_stream` with `ErrorKind::InvalidInput`.
- **`Backend::get_stream` writes nothing into what the library keeps data in**, with every driver and through every
  wrapper: the bucket of a `local` backend, a spool (writes not sent yet), a `disk` or `redb` cache `dir`, and the files
  of an LSM log (`wal_path` and `<wal_path>.*`). A destination there could be an object, its version counter, the
  database, a queued write or the log of rows not flushed, and with `files` a download over the object being written
  raced with `put`: **if you ever downloaded into one of them, check what is in it.** Every name that leads in is refused
  (`..`, symlinks, bind mounts, what is mounted inside, an open descriptor), and so is a path through such a directory to
  a link that leads out, with `ErrorKind::InvalidInput` and nothing written. So is a destination written in place (by
  descriptor, or a file that is a mount point) that has more than one hard link. The list is one per process and is never
  shortened, so **a cache or spool `dir` that holds other things further down now refuses downloads there.** Give each its
  own directory, and download outside; to write an object, use `put_cas` or `put_stream`. What other processes keep isn't
  known.
- **`Cipher::seal_stream` and `open_stream` refuse the same destinations**, with nothing written: they could write over
  an object, a queued write or a log of this process. `open_stream_to` and `reseal_stream` write to the writer they are
  given and can't tell.
- **`get_stream`, `Cipher::seal_stream` and `open_stream` sync what they write**: the new file before it takes the
  destination's name, and the directory after, so that a power cut leaves no empty destination. A sync that fails is an
  error. **A destination on a file system that can't sync a directory, such as an SMB share, is refused** with nothing
  written (`ErrorKind::Config` from `get_stream`), and its directory has to be readable by whoever writes. Only if the
  sync after the rename fails is the new content there all the same, and the error says so. Downloads take the time of
  the syncs, also the temporary file that `ThrottledBackend::get_stream_to` goes through.
- **`Backend::put_stream` only uploads regular files**, with every driver and wrapper. A pipe, a device or anything else
  is `ErrorKind::InvalidInput`, with nothing written. The `s3` and `r2` drivers took the length from the file's metadata,
  `0` for a pipe, so they **stored an empty object over what was there and returned `Ok`: check what you uploaded from a
  pipe, a device or a file of `/proc`.** `files` and `redb` did store what came through a pipe, and no longer take one:
  write it to a file first. `files` also waited for the pipe on the async worker. Nor is a file stored that isn't as long
  as it says, or that grows or shrinks while it is read: `ErrorKind::Conflict`. The `s3` and `r2` drivers stored the
  first part of one that grew, as if it were all of it, and now read every attempt from the file they opened, whatever
  the path names by then.
- **`s3db` builds for Linux only.** Any other `target_os`, Windows and macOS included, stops with a `compile_error!`.
  The stand-ins that other systems got are gone: no sync of directories, no owner-only modes, no guard against an older
  version opening a `redb` bucket. Nothing changes on Linux.
- **The `s3` and `r2` drivers no longer read an object over 256 MiB whole.** `Backend::get` took all that the server sent
  into memory, whatever its length. It now fails with `ErrorKind::Refused`, also if the server gives a wrong length or
  none. The new `max_get_bytes` of `S3Params` and `R2Params` changes the limit, from 32 MiB up. Raise it if you read
  larger objects with `get`, or to run `reencrypt` or `scan_key_usage` on a bucket that has them. `get_range`, the streams
  and compacting LSM tables aren't limited, and `get_range` no longer downloads the rest of an object from a server that
  ignores `Range`.
- **Nor do the `local` engines.** `LocalParams` has the same `max_get_bytes`, with the same default, and `get` fails with
  `ErrorKind::Refused` for a larger object. With `redb` so do `put_stream`, `get_stream` and `get_stream_to`, which hold
  the object in memory there: raise it if you stream larger ones. With `files` the streams have no limit.
  `s3db-local-migrate` still moves objects of any size.
- **`RangeBackend::range` and `SecondaryIndex::resolve_range` fail if what they find has more than `max_get_bytes` in all**, with
  `ErrorKind::Refused`, instead of taking any amount into memory. Ask for shorter ranges or raise the limit. That
  includes the entries that `resolve_range` reads one by one, those whose value the end of the range begins with, and it
  counts them decompressed too: a few stored megabytes could open to gigabytes. The new
  `RangeBackend::max_range_bytes` tells the limit, 256 MiB for a backend of your own unless it says otherwise.

- **`Backend::list_prefix` of the `s3` and `r2` drivers fails once its keys take more than 1 GiB of memory**, with
  `ErrorKind::Refused`: some 8 million keys of 100 bytes. It gathered as many as the server listed, which could be without
  end. A listing is never cut short. The new `max_list_bytes` of `S3Params` and `R2Params` changes the limit, from 32 MiB
  up. Raise it if you list more than that at once, or to run `reencrypt` or `scan_key_usage` on such a bucket.
  `list_page` isn't limited.
- **The same limit is now for what is gathered from several pages**: `MultiIndex::members`, `members_with` and
  `members_unverified`, `Collection::find_hidden`, the entries of earlier secrets that `clear_unhashed` compares, the
  collections that `rest` shows and `destroy`. They kept every name, however many the server listed or somebody had
  stored. They fail with `ErrorKind::Refused` and return nothing. `MultiIndex::count` holds one page now and has no
  limit. The new `Backend::max_list_bytes` tells the limit: it is 1 GiB for a backend of your own unless it says
  otherwise, and a decorator of your own should forward it.
- **The `local` engines have that limit too**, for `list_prefix` and for what is gathered from several pages.
  `LocalParams` has the same `max_list_bytes`, with the same default. Raise it for a bucket with more than some 8 million
  keys that you list at once, or run `reencrypt` or `scan_key_usage` on. `s3db-local-migrate` and `s3db-inspect` still
  list any number of them. With `files`, `list_page` no longer holds every name of the directories that it goes into.
- **The values that `Collection::list_all`, `find_all` and `MultiIndex::members_with` return have the same limit**, apart
  from the names: over `max_list_bytes` they fail with `ErrorKind::Refused` and return nothing. They kept them all, up to
  the whole bucket. Each counts what it was decoded from and the size of its type. For more, load each `list_names_page`
  with `get_many`, or raise the limit. `find_all` only keeps, and counts, what the predicate accepts. The three now stop
  at the first entry that can't be read instead of reading the rest before failing.
- **A listing of the `s3` and `r2` drivers that doesn't advance is an error**, `ErrorKind::Refused`: a key that is at or
  before one already listed or before the start of the page, or over 1000 pages in a row without keys. A server that sent
  the same pages in turns, or took no notice of `start-after`, kept `list_prefix`, and whatever goes page by page, busy
  for ever. This also turns down a server that doesn't list in ascending order of key, as S3 does, where a listing by
  pages missed keys without a sign.
- **The lists of reports are `Capped` instead of `Vec`**: `unreadable` of `SweepReport`, `GcReport` and `ReindexReport`,
  `failures` of `ExpiryReport`, `conflicts`, `skipped`, `missing` and `without_value` of `ReindexReport`,
  `HashedCopyReport`, `RehashReport` and `UnhashedClearReport`, `unmigrated` of `compat::ApplyReport`, `skipped`,
  `unreadable`, `set_aside_*`, `queued_files` and `unseen_files` of `ReencryptReport` and `KeyUsageReport`, and
  `damaged`, `missing` and `failures` of `CounterReport`. They had an
  entry for each damaged or left object, however many there were, so a bucket with enough of them could use up the memory
  of every sweep. Now a list has the first 1000 (`kept()`, `iter()`) and the exact number of the others (`omitted()`).
  `is_empty()`, `total()` and the `is_complete()` of the report count them all. It isn't a slice, so that one that was cut
  isn't taken for all there is: replace `len()` by `total()`, and `&report.missing` by `report.missing.kept()`.
- **`Collection::list_tombstones` has that limit too**, for what it returns: over `max_list_bytes` it fails with
  `ErrorKind::Refused`, never with a part of the list. So do the tombstones of one name, damaged ones included, for
  whoever reads them: a sweep then deletes nothing of that name, goes on with the others and returns the error.
  A sweep now reads the tombstones of one name at a time instead of holding those of the whole collection, so it has
  no limit on their number.
- The `files` engine no longer keeps a list of the directories that it has yet to go into when it goes over all its
  files, as to check or repair the version counters: any number of them could be side by side.
- `FilesBackend::check_counters` and `repair_counters` fail with `ErrorKind::Refused`, having changed nothing, if the keys
  to repair take more than `max_list_bytes`.
- **A listing of the `files` engine fails if it comes to a file whose name isn't UTF-8**, with `ErrorKind::Refused` and the
  path of the file. It gave such a file a name of its own making, which `get` and `delete` didn't find, or which was that
  of another entry: a sweep could then delete or expire the wrong one. Rename the file, or move it out of the bucket.
  `s3db-local-migrate` stops at the first one.

- **`Collection::update` and `update_existing` no longer make a change twice.** If a write landed without an answer and
  somebody else replaced the value before it was sent again, they took that for a lost race and ran the closure once more:
  a counter went up by two, and a deleted entry came back. `put`, also of an entity, returned `Cas::Conflict` for a value
  that had been stored. They now look for that value in the history of the entry: if it is there, the write is done. That
  takes one to three reads, and only in that case. Conflicts that the history explains are retried as before.
  - **They fail with `ErrorKind::Unconfirmed`, new in that case, where the history can't tell**: `without_history`, etags
    that aren't the MD5 of the body (SSE-KMS, SSE-C, the `local` engines), an entry that is gone with no copy of the
    value, or a history that can't be read. The change may have been made: look before calling again.
  - `Singleton::put` and `update`, which have no history, and `WriteCoalescer::write_confirmed`, which said that nothing
    was stored, always fail with it in that case.
  - They also find a value that a `run_update` overwrote as it landed, by the copy that it now keeps, with any etags and
    without history too. If a `run_update` whose caller had read the value replaces it at that moment, they
    find it too **if its op is from the new `Collection::put_op`**. With `UpdateOp::update` the change can still be made
    twice: that leaves no trace.
  - `Backend::put_cas`, `put_json` and `SecondaryIndex::put_raw` still return `Cas::Conflict`.
- **`Collection::put` no longer brings back an entry that somebody else deleted** (CWE-362). If a creation landed without
  an answer and the entry was deleted before `RetryBackend` sent it again, it was created once more, over a delete that had
  been confirmed. The same went for an `update` of an entry that isn't there. The history of the entry is now looked at
  first, two reads that only a repeated creation takes: if the value is there, `put` is `Cas::Ok` and the entry stays
  deleted. If the history can't be read, it fails with `ErrorKind::Unconfirmed`, new in that case.
  - **It can still come back** where the history has no such copy: after `delete_without_archive` or an expiry that isn't
    `soft`, if `reencrypt` or a migration had stored the entry again, with etags that aren't the MD5 of the body (SSE-KMS,
    SSE-C, the `local` engines), or if the first attempt lands only while the second is on its way.
  - So can any other key that is created through `RetryBackend`: with `Backend::put_cas`, `put_json`, a `Singleton`, the
    claim of an index or a transaction. The ballots of servers that take simultaneous conditional writes don't do this.
- **A `delete` without an answer keeps its key from being written for up to 31 minutes, with the `s3` and `r2` drivers**
  (CWE-367). A `delete` or `delete_many` that timed out or lost its connection may still be carried out by the store, also
  when a retry succeeded. It then took a later write of the key, whose writer had been told that it was stored. Now
  `put_cas`, `put_stream` and all that uses them fail for those keys with `ErrorKind::Conflict` and nothing sent, until it
  can't land any more; the error has the key and the seconds left. **This affects availability after network errors**: for
  keys that are written again soon, use `delete_object_cas`, which blocks nothing, as the entries of a `Collection` and
  the claims of an index do.
  Deleting again, reads and other keys work. Nothing is blocked if no connection was made or the store answered.
- **`SecondaryIndex::release`, `release_typed` and `MultiIndex::remove` delete the version they read**, so that a value or a
  member can be claimed or added again at once if the store never answers. That takes one read more, and they fail if it
  can't be read for now. On an endpoint without conditional deletes (R2, MinIO) a released claim leaves the 20 bytes of a
  marker, as with `release_if_held_by`. `MultiIndex::remove` stays a plain delete there, so that removed members don't pile
  up in listings: after one without an answer, `add` of that member fails with `ErrorKind::Conflict` for up to 31 minutes.
- **`restore_collection` deletes the version of `<prefix>/.restore.json` that it wrote**, so that a removal the store never
  answers keeps no other restore of the collection from beginning. On an endpoint without conditional deletes (R2, MinIO)
  that leaves the 20 bytes of a marker there. If another runner has written the record meanwhile, it is left and the call
  fails with `ErrorKind::Conflict`.
- **Nothing that is removed through a `SpooledBackend` comes back with a write given up before that** (CWE-367). If a
  caller gave up on creating an entry, as with a timeout, and created it with a second try, `Collection::delete` returned
  `Ok` and the first write could still land after it: the entry was there again. The same went for `delete_cas`,
  `delete_object_cas`, `delete_without_archive`, `Blob::delete`, `expire_due`, `release_if_held_by`,
  `release_if_unused`, `ShardedIndex::release`, `abandon_restore` and the sweeps, also when they found nothing to remove. Now
  every delete through that backend waits for the writes of its own key that were given up, as `delete` did. This **changes
  when `delete_cas` answers**: it used not to wait. They fail with `ErrorKind::Conflict` if nobody goes on with that write,
  and, for up to 31 minutes, if it was a creation and a runtime that was shut down took it along. Nothing changes for keys
  without such a write.
  - Transactions don't wait to take back their own locks and writes, so they leave no key locked for longer.
  - A `delete` is no longer refused for those 31 minutes over a `put_cas` that replaced a version or a `delete_cas`: neither
    can bring the key back.
- **Nor does a creation without an answer bring back what was deleted after it** (CWE-367). Nothing is refused for it: a
  delete of such a key leaves the 20 bytes of a marker, on AWS S3 too, which reads as no object. So do the removals above
  that find nothing at the key. Only where the creation
  was over a marker and the endpoint has no conditional deletes, `delete_object_cas` and what uses it fail with
  `ErrorKind::Conflict` meanwhile. So do `Database::destroy_leaving_nothing` after a commit without an answer, and
  `forget_key` after any write without one, which could be sealed under the key.
- **On an endpoint with conditional deletes, as AWS S3, old markers go away by themselves.** A listing that comes across one
  that is over 31 minutes old replaces it by another kind of marker, and a later listing deletes that once it is as old:
  up to 32 for each page, on condition, and only if the backend has written and deleted something by then, so what only
  reads still sends no writes. **Releases before 0.9 take the second kind, 20 bytes that begin with `s3db gone`, for a
  damaged object**: don't go on using a bucket with them next to 0.9, nor go back to one, or delete those objects first
  with every process stopped.
- **`delete_prefix`, `MultiIndex::clear` and `delete_backup` delete the old markers under their prefix too**, on any
  endpoint, instead of leaving them for good. On MinIO, where one at `docs/a` hides `docs/a/b`, they now delete what it
  hid as well: they said that all was gone. One less than 31 minutes old stays, with what it hides.
  - **On MinIO they fail with `ErrorKind::Refused` if a marker at the directory itself, such as `docs` for `docs/`, hides
    all there is in it.** They said that there was nothing. With nobody writing that key, delete it with
    `Backend::delete` and run them again. A removal that finds nothing takes one `HEAD` more, except where conditional
    deletes work.
- **What is removed by prefix stays removed as well** (CWE-367): `delete_prefix`, `MultiIndex::clear`, `delete_backup`,
  `Collection::forget_deleted_history` and the destruction of a database. They delete what a listing shows, and a creation
  still on its way is in none: it could land after they had said that all was gone. Now they see to the creations of
  keys under what they remove, and of no other:
  - Through a `SpooledBackend` they wait for those that were given up. If a runtime that was shut down took one along,
    they fail with `ErrorKind::Conflict` for up to 31 minutes, before deleting anything.
  - With the `s3` and `r2` drivers nothing is refused for a creation without an answer: a marker keeps its key taken, and
    one that waits for a marker finds none. Only an upload to an endpoint without conditional writes, and a commit of a
    database that is being destroyed, are waited out with that error.
- **Nor does a queued write bring back what was removed by prefix** (CWE-367). No listing shows what `enqueue` accepted for
  a key, so `delete_prefix` and `MultiIndex::clear` reported that all was gone and the next `recover_pending` created it.
  Once they end, what was queued before for keys under the prefix is dropped, as a `delete` of each key did: also what
  another process that shares the spool directory has queued, or one that is gone. If the removal fails, it stays queued.
  - **They fail with `ErrorKind::Unconfirmed` if the disk of the spool fails, or `order/counter` is damaged, while something
    is queued**, as it could still be delivered. Call them again once that is fixed. With nothing queued they don't touch it.
  - **`enqueue` refuses the copies of history (`/.history/`) and the keys of the rows and the log of a database**, with
    `ErrorKind::InvalidInput`: `forget_deleted_history` and the destruction of a database couldn't tell that they were
    queued. Nothing in this crate queues them.
- **Nor does what a process that is gone left queued, while a `recover_pending` delivers it** (CWE-367). A delete waited
  for the delivery of what its own `SpooledBackend` had queued, but not of what it had adopted from the file of another
  process: that creation could land just after `delete`, `delete_prefix` or any other removal had returned `Ok`, and the
  key was back. Now every removal waits for the delivery to its keys that a sweep of the same backend has begun, also if
  the sweep was given up, and fails with `ErrorKind::Conflict` if nobody goes on with it. Nobody waits over other keys.
  - A sweep leaves the queued writes of a key that is being removed for the next one, and counts them in
    `RecoveryReport::still_pending`.
- **Nor does a queued write whose key had nothing in the store yet** (CWE-367). `Collection::delete`,
  `delete_without_archive`, `Blob::delete`, `ShardedIndex::release`, `SecondaryIndex::release_if_held_by` and
  `release_if_unused` (so the `release_<field>` of an entity) and `expire_due` read the key first. For one that was only
  queued they found nothing, returned `Ok`, and the next `recover_pending` created it: **a deleted entry, a freed value or
  an expired one came back.** They now drop what was queued, by any process that shares the spool directory, as a plain
  `delete` did. If the removal fails, it stays queued. With nothing queued they make no request more.
  - No copy is kept of an entry that was only queued: `Collection::restore` can't bring it back, nor after a soft expiry.
    `ExpiryReport::expired` counts it.
  - **They fail with `ErrorKind::Unconfirmed` if the key has nothing but a queued write, and the disk of the spool fails or
    `order/counter` is damaged.** Call them again once that is fixed.
  - `release_if_held_by` and `release_if_unused` only drop the claims of that holder, also those that another running
    process has queued: the `order` directory of the spool now has the body of each queued creation of up to 4 KiB, as
    sealed as it was given. If there is one that nothing tells the holder of (a longer one, or of 0.8.x), they fail with
    `ErrorKind::Conflict`. `SecondaryIndex::release` drops it.
  - What is queued goes too when the answer to a delete is lost and `Blob::delete` finds the key gone.
- **`clear_unhashed` and `ShardedIndex::complete_rebalance` see to the creations on their way to the old layout** (CWE-367).
  One that landed after them was left where nobody looks, though the report was complete or the rebalance over. They wait
  for those that were given up through a `SpooledBackend`, and fail with `ErrorKind::Conflict`, for up to 31 minutes, over
  those that a shutdown cut off. With the `s3` and `r2` drivers a marker keeps their key taken. What is on its way to the
  names in use keeps nobody waiting.
  - Queued ones aren't dropped, as the new layout may not have what they claim: `clear_unhashed` counts them in
    `unconfirmed`, and `complete_rebalance` fails with `ErrorKind::Conflict`. Call `recover_pending` and then try again.
    Also those of another process that is running, which now notes in the `order` directory of the spool the key of each
    write it queues. There may be some that 0.8.x queued, which doesn't: that is logged as a warning.
- **A claim that a `ShardedIndex` never acknowledged doesn't stay in an earlier layout for good.** A caller that wrote it
  where a rebalance had just ended, and died before it could take it back, left an object there that nothing looks for.
  Now `complete_rebalance` lists the whole index once more when it is over and deletes those, and `maybe_rebalance`
  deletes the ones it comes across. `claim_once` also takes back one whose write failed without telling whether it
  landed, if the layout has changed.
  - They could also be claims that 0.8.x and earlier lost by ending a rebalance halfway, which nothing finds either. **On
    stores that hide keys, as MinIO**, where that did happen, one whose value nobody has claimed since is left, and a
    warning is logged: run `reindex`, and then delete it. If you suspect some elsewhere, run `reindex` first too.
- **`migrate_entries` is no longer recorded as applied while an entry has a write queued.** One that `enqueue` had
  accepted in the old shape landed after the migration, and nothing transformed it: read as the new type, its renamed
  fields came back empty with no error. It is now refused with `ErrorKind::Conflict`, before anything is written if the
  write was queued by then, whichever process that shares the spool directory queued it. Call `recover_pending` there and
  run the migration again. If it was queued halfway, for an entry that the migration had gone past, store that entry again
  in the new shape before going on: the error says so. **If you migrated with writes queued, look for entries in the old
  shape** (`compat::check` reports `MixedEntryFields`).
- **`Collection::forget_deleted_history` keeps the versions of an entry that is queued to be created.** It took the name for
  a deleted one and removed the history of its earlier life, and with it the copy by which `recover_pending` tells that a
  creation had already landed: one that had got no answer was then stored again after its entry had been deleted. Now they
  stay, with a warning in the log, whichever process that shares the spool directory queued it. **To leave no copy of a
  secret, delete the entry first**, which drops what is queued, as before.
- **`Blob::sweep_orphan_parts` and `sweep_all_orphan_parts` leave the parts of a blob whose manifest is queued.** They were
  removed as nobody's, and once the manifest was delivered the blob had no contents. Nothing in this crate queues a
  manifest, only an application that copies raw objects with `enqueue`. The first sweep after the delivery removes those
  that aren't in use.
- **A delete that got no answer is no longer undone by a queued write once somebody else finishes it** (CWE-367).
  `Collection::retry_pending_purge` and `gc::sweep` found the entry gone and settled its tombstone, and a creation queued
  before the delete was then delivered. `delete_cas` through a `SpooledBackend` now notes that it is about to delete the
  version that the key has, and without an answer a creation queued earlier is **set aside in `rejected`** if the key has
  nothing when its turn comes. The same holds if the process dies during the delete. Only for a key with something queued,
  this takes one read more.
- **`expire_due` also removes what was queued when a sweep that died began with an entry** (CWE-367). If that one had
  claimed the deadline and not got further, the next one dropped the deadline and left what was queued, or had been
  delivered since, without any. What was queued or stored after the first sweep began stays, as before.
- **A restore into an empty place sees what is queued to be created there.** `restore_collection` and `restore_blobs`
  without `OnExisting::Overwrite` took it for empty, and the queued entries turned up among the restored ones, or were
  set aside because the backup had them too. They now fail with `ErrorKind::Conflict` and write nothing, whichever
  process of the spool directory queued them: call `recover_pending`, delete them, or pass `OnExisting::Overwrite`.
  Backups, `reindex`, `ReadSnapshot` and reads still go by what is stored, and the documentation says so: call
  `recover_pending` before a backup or a `reindex` that has to include what is queued.
- **A restore no longer loses what the application writes meanwhile** (CWE-367). `restore_collection` looked for
  entries once, at the start, and then wrote over whatever there was, archiving nothing. An entry stored while it ran
  was lost, and so was a change to any of the last 200 restored when an interrupted one was run again, which also
  brought back those deleted since. Now each entry is compared with the one in the backup:
  - With the same value it isn't written again, and keeps its etag.
  - With another, `OnExisting::Refuse` leaves it, and `OnExisting::Overwrite` archives it first: **a restore over a
    live collection now leaves a version in the history of each entry that it changes**, with the requests of an
    overwrite. One `without_history`, or that can't be opened, is replaced as before.
  - One deleted since the restore began stays deleted, by the clock of who deleted it. A tombstone of the backup no
    longer takes the place of one that the application has left since either.
  - `RestoreReport` has the names in `kept`, `left_deleted` and `replaced_unarchived`: **look at them after a
    restore.**
  - An interrupted restore goes on with the options it began with. If 0.8.x began it, it goes by those given now: pass
    `OnExisting::Overwrite` again if it had it.
- **`restore_blobs` returns a `RestoreReport`**; the `BackupManifest` is its `manifest`. A blob created while it runs
  with `OnExisting::Refuse` stays and is in `kept`, instead of failing the restore halfway. With
  `OnExisting::Overwrite`, one with the contents of the backup isn't written again, and the names of the others that it
  replaces are in `replaced_unarchived`: blobs have no history. One whose parts don't open is replaced, as before.
- **`clear_expiry` never waits for a `set_expiry` that was given up, nor is it refused over one.** That could take 31
  minutes, and the entry expired meanwhile. If the store may still apply what an earlier `set_expiry` or `clear_expiry` of
  the name sent, it now leaves a small object under `.expiry-at/` that says that there is no deadline, on any endpoint, as
  it always did on R2 and MinIO. The deadline does nothing when it lands. All versions read that object, and the name
  keeps one from then on.
- **`put_stream` of the `s3` and `r2` drivers uploads with a condition.** One without an answer could land over a later write
  or upload. It now takes a `HEAD` more, and the first one of a backend checks the endpoint as the first `put_cas` does (17
  requests, once, with write and delete access to `.conf/s3-delete-probe/`). It still replaces whatever is there. On an
  endpoint without conditional writes it goes without one, and if it gets no answer, every change of the key is refused
  for up to 31 minutes.
- **Requests without an answer are known after a restart, and to the other processes that share the spool directory**
  (`local_dir`). For those the same table holds, for up to 32 minutes: a write can fail with `ErrorKind::Conflict` because
  another process, or an earlier run, never got the answer to a `delete` of that key. The keys are noted in
  `<local_dir>/spool/unanswered`, which is only there while there are any. Nothing is written while requests get their
  answers. **Requests of a process that was killed while they were on their way aren't known, nor those of other machines
  or of a backend without a spool.** The wiki has
  [the whole table](docs/wiki/configuration-and-backends.md#requests-without-an-answer) and
  [what nobody knows of](docs/wiki/configuration-and-backends.md#requests-of-other-processes).
- **New: `Collection::put_op(name, &value, expected_etag)`**, a write of an entry for a `run_update` batch, and `Entity::put_op`.
  It keeps history as `put` does: the value replaced is archived before the transaction commits, and creations have their
  time recorded, also if `recover_stale_updates` finishes it. Snapshots see the past of those entries, and a `put` or
  `update` without an answer isn't made twice when a transaction replaces its value. **Use it instead of
  `UpdateOp::update(collection.key(name)?, ..)`**, which is now refused. It costs what history does in `put`;
  other ops, and those of a collection `without_history`, make the same requests as before. See
  [History](docs/wiki/transactions.md#history).
- **`run_update` no longer loses the value of a plain write that it overwrites.** A `put` that landed on a key of a committed
  transaction was told that it was stored, and was then replaced. The transaction still wins, but first it stores a
  copy of that value under `.conf/txn-update-replaced/`. If the copy can't be confirmed the key isn't written, and the
  transaction is `Unfinished` until `recover_stale_updates` can. **Nothing deletes the copies but you**: the new
  `UpdateReport::kept_copies` has their keys, and `compat::check` reports them as `Issue::ReplacedValues`. A batch that meets
  no such write makes the same requests as before. See
  [Values that a transaction replaced](docs/wiki/transactions.md#values-that-a-transaction-replaced).
  - **What was overwritten by 0.8.x is gone**; `overwrote_unlocked` was the only sign, and there was none if a recovery did it.
- **`recover_stale_updates` returns an `UpdateRecoveryReport` instead of a number**, with what it overwrote: `overwrote_unlocked`
  and `kept_copies`. It said nothing of it. Replace the number by `report.recovered`. Every overwrite is also a warning in
  the log, of `run_update` too.
- **`run_update` unlocks each key once it is written**, not all of them at the end. If it died in between, the recovery
  wrote the finished keys again, over what plain writes had stored in them since.
- **A machine whose clock is wrong now goes by the right time.** One that was ahead deleted for good what wasn't old
  enough yet. One that was behind wrote times in the past, by which the others deleted too early. Nothing told: the SDK
  makes up for a wrong clock when it signs. With the `s3` and `r2` drivers, if the machine and the store are more than five
  minutes apart, what s3db writes and compares goes by whichever is right: history, tombstones, `set_ttl`, expiry,
  snapshots, writer leases, transactions, backups, and the ages of every sweep. [More in the
  wiki](docs/wiki/history-ttl-gc.md#a-wrong-clock).
  - **The clock of AWS or R2 is believed. That of any other endpoint isn't, since it may be the one that is wrong**: set
    the new `time_servers` of the configuration (`["ntp.example.com"]`, SNTP), the same for every machine, and two if the store
    runs on the machine of the application. Without any, for as long as the two differ, what is written gets the later time
    and what is deleted goes by the earlier, so deadlines come later than they should and nothing goes too early. No time
    server is ever asked unless you set one.
  - **It is an error in the log about once a minute, for as long as it lasts** (target `s3db::clock`): which clock is wrong,
    by how much, what s3db does meanwhile and how to put it right. There is a warning when it is over.
  - New `s3db::clock_skew`: `status` (no request, for health checks), `learn` and `proven_time`. `HealthProbe::clock` and
    `GET /clock` of the REST browser say the same.
  - New `s3db-inspect clock` prints it, in UTC, and `clock --set --yes` sets the clock of the system by the right time if two
    clocks that don't depend on each other agree on it. It takes root with `CAP_SYS_TIME`; without them it says what to do on
    the host or node. The library never sets a clock.
  - It takes no request but for one `GET` of `.conf/clock`, which is never there, if s3db needs the time before anything
    else has been read. Another one follows if the store takes any signature.
  - `expire_due` takes your `now` back by as much as the machine is ahead, and never moves it forward.
  - **`set_expiry` takes your date for a time of this machine's clock**, and moves it by as much as that is wrong, so that
    `SystemTime::now()` and an hour is an hour from now. A date from elsewhere is moved as well: nothing tells it apart.
    `expiry_of` gives the deadline back by this machine's clock. With a clock that is right neither changes.
  - **Nothing is deleted for its age if the store doesn't say its time**, or never twice the same, with a warning in the
    log. S3, R2, MinIO and any server that follows HTTP do say it.
  - 0.8.x writes the time of its machine: update every one. What a wrong clock has written already stays as it is until you
    correct it, and **only what one that was ahead wrote can be told**. New `s3db-inspect clock stored`
    (`clock_skew::check`) finds it by when the store says that it stored each record, and `clock stored --apply`
    (`clock_skew::repair`) corrects it, but nothing that a sweep would then delete at once unless you say so. `set_ttl` records
    from now on what it counted from, so that a deadline can be corrected too; older ones can't. [More in the
    wiki](docs/wiki/history-ttl-gc.md#times-stored-by-a-wrong-clock).
  - **If you know that a clock was wrong, and nothing proves it, you can say so**: one that was behind, or deadlines of 0.8.1
    and older. `clock stored --clock-behind-secs 3600 --from 2026-12-01T08:00:00Z --to 2026-12-03T16:30:00Z`
    (`RepairOptions::with_wrong_clock`, with a `WrongClock`) corrects what was stored in that period and is off by that much.
    What was stored again since is listed and stays. Deadlines that don't say what they were counted from only move with
    `--unsaid-deadlines` (`with_unsaid_deadlines`), all those of the period. A time without its zone is refused. **No time is
    ever corrected twice**: each corrected record has a mark, the new optional field `corrected_from_ms`, which older releases
    ignore. [More in the wiki](docs/wiki/history-ttl-gc.md#a-clock-that-you-know-was-wrong).
  - A decorator of your own has to forward `max_list_bytes`, which is also how the time gets through.
  - Nothing changes with the `local` engines, and with backends from outside this crate: there is no other clock.
- **`RetryBackend::delete_cas` no longer takes a key that it finds gone for its own delete.** If an attempt got no answer
  and the next one was refused or met a conflict, it was `Cas::Ok` as long as the key was gone, **also when somebody else
  had deleted it, or had replaced that version and deleted theirs**. Two calls could be told that the same delete was
  theirs. Nothing tells the two cases apart, so it is now `ErrorKind::Unconfirmed`, through `delete_object_cas` too, and
  also if the delete was its own. **To upgrade**, if you only need that version gone, read the key again on that error: if
  it isn't there, there is nothing left to do.
  - `Collection::delete`, `Blob::delete`, `clear_expiry`, the releases of an index, transactions and the rest still go
    through when the key is gone: they look at it, or only need the version gone.
  - `Collection::forget_tombstone` is then `false`, and `gc::sweep` doesn't count that tombstone. `expire_due` has an entry
    whose deadline record it can't tell who removed among its failures, and `clear_unhashed` counts it as unconfirmed.
    `abandon_restore` fails with `Unconfirmed`.
  - **It is `Unconfirmed` too, and no longer `Cas::Conflict`, if the next attempt finds another version there** (CWE-362).
    The first one may have deleted the version that it named, and somebody have created the key since. `Cas::Conflict` says
    that nothing was deleted, so **`Collection::delete` went on and deleted the new entry as well**. **To upgrade**, don't
    read the new etag and delete again on that error, unless what is there now may go too.
  - `Collection::delete`, `delete_without_archive`, `clear_expiry`, `release`, `release_if_held_by` and `release_if_unused`
    of `SecondaryIndex`, `ShardedIndex::release` and `MultiIndex::remove` then fail with `Unconfirmed` if they find
    something that may have been stored after their delete, and keep it. Before, they deleted it. `Blob::delete` keeps the
    new blob and returns `Ok`. `expire_due` keeps the new entry, without a deadline, and doesn't count it as expired.
    With `experimental_arbitration = "ballots"` this can happen without any failed request, when several processes write
    one key at once.
  - The delete of an entry stays owed. `gc::sweep` and `retry_pending_purge` settle it and keep the new entry.
  - A `RetryBackend` over a `SpooledBackend` leaves what is queued for the key then, as somebody may have queued it after
    that other delete. The spool sets aside by itself a creation queued before a delete that landed.

### Security

- **Opening a crafted object no longer takes up to 128 MiB for a small one** (CWE-409). A zstd frame says how large a
  window its decoder needs. `Cipher::open` and `open_oversized` now refuse more than 2 MiB, which is what every release
  has written, so all stored data still opens.
- **A listing of the `s3` and `r2` drivers with a key outside the prefix asked for is an error**, `ErrorKind::Refused`.
  With an endpoint or a proxy that ignores `prefix`, `delete_prefix`, `MultiIndex::clear` and the other sweeps deleted
  whatever it listed, up to the whole bucket with its encryption config. Nothing is deleted now. The same goes for the
  `Backend::list_page` that a backend of your own gets from `list_prefix`.

### MinIO

- **A write to a key that MinIO has a directory at is refused until the directory is gone.** Some MinIO versions answer
  `XMinioObjectExistsAsDirectory` for `par` while `par/kid` is stored, older ones as a `409` and newer ones as a `400`.
  `put_cas` and `put_stream` now fail with `ErrorKind::Refused` at once; a `409` is no longer retried as a passing
  conflict or counted against the circuit breaker, and `Blob::put` no longer leaves the parts of a blob turned down
  with a `400`. One queued with `enqueue` stays queued, with a warning, until the objects below it are deleted.
- **The same goes for a write below an object, where MinIO says so.** Some MinIO versions answer
  `400 XMinioParentIsObject` for `par/kid` while `par` is stored. `put_stream` now fails with `ErrorKind::Refused`, and
  `Blob::put` no longer leaves the parts of a blob whose manifest was turned down this way.

### R2

- **Uploads to R2 carry a `Content-MD5`**, so that one damaged on its way is turned down instead of stored. They had no
  checksum, as the CRC32 that the AWS SDK adds isn't one that R2 documents. `put_stream` reads the file twice for it.
- **`put_stream` notices if R2 answers that it stored something else than the file**, going by the MD5 in the ETag of that
  answer, and stores it again: see "Damaged uploads". Only the length was checked.
- **So do batch deletes**, which still had that CRC32: one damaged on its way is turned down and sent again.
- **Downloads from R2 are checked against the MD5 in the ETag**, where it is one: not for an object uploaded in parts,
  stored with a `Content-Encoding` or encrypted with a key of yours. They weren't checked at all, as R2 has no checksum
  for the AWS SDK to compare. A damaged one is `ErrorKind::Unconfirmed` from `get`, which `RetryBackend` repeats, and
  from `get_stream_to`. `get_stream` repeats it by itself. `get_range` can't check a part of an object.

### Damaged uploads

- **A write that a store turns down as damaged on its way (`BadDigest`) is sent again**, by `RetryBackend` and by
  `put_stream`, on S3 as well as on R2. It was taken for a request that can never succeed.
- **So is one turned down with `XAmzContentSHA256Mismatch` or `XAmzContentChecksumMismatch`**, which is how some servers
  call it.
- **An upload or a batch delete turned down with `SignatureDoesNotMatch` is sent once more**, by the `s3` and `r2` drivers
  themselves. MEGA S4 was seen to say that of a damaged upload too. Refused again, it fails as it did, so a wrong
  credential costs one more request and no endless retries.
- **So are the objects that the first conditional delete tries the server out with.** One damaged on its way made that
  delete fail for good.
- **`put_cas` and `put_stream` store an object again if the store answers that it has something else than what was sent**,
  on condition that the key still has that damaged object, so that nothing of anybody else is replaced. It was `Cas::Ok`.
  They do so once. If that doesn't help, or somebody else wrote the key meanwhile, they fail with
  `ErrorKind::Unconfirmed`: the key may have the damaged object then, and `RetryBackend` doesn't send the write of a
  `put_cas` again. Without conditional writes `put_stream` only fails. It goes by the MD5 in the ETag of the answer,
  without any other request: on R2, and with `s3` if the objects that the driver writes to check for conditional writes
  had their MD5 there. Nothing is compared for an object encrypted with SSE-KMS or a key of yours.
- **`put_stream` also stores an object again if the store has cut it short**, whatever its ETags are. That was noticed by its
  length, and only failed with `ErrorKind::Unconfirmed`. It does so once, only where conditional writes work, and only if what
  is there has the ETag that the answer to the upload gave.
- **A write damaged on its way while the server is tried out for conditional deletes costs only that try**, and not the
  delete: others follow. If all of them are damaged the delete fails with a passing error, also when they are refused
  with `SignatureDoesNotMatch`, and the next one tries again. A wrong credential is still a permanent error, from the
  write of an object that nothing overlaps.
- **A `BadDigest` while the server is tried out for conditional writes, or while an object for the conditional delete
  check is created, no longer fails the write or delete**: a write that nothing else overlaps is sent once more. Writes
  that race each other aren't, also if refused for their signature: a second attempt came after the others, and what it
  got could pass a server that mishandles simultaneous writes. If refused writes leave no race able to tell, the check
  fails with a passing error and is made again.

### Damaged downloads

- **`get_stream` downloads an object again if it doesn't match the checksum that S3 has of it**, up to four times in all,
  as it already did on R2. It failed at the first one. What it writes to directly, such as a pipe or a device, still
  gets one attempt.
- **A download from S3 that doesn't match its checksum is `ErrorKind::Unconfirmed`**, from `get`, `get_stream` and
  `get_stream_to`, as on R2. It was `ErrorKind::Other`.

### Memory

- **The `redb` engine refuses an object over `max_get_bytes` without reading it** (CWE-770). `redb` only tells how long an
  object is once it has all of it in memory, so one of any size was taken there first, and so was every object that a
  listing or a `range` came to. The lengths are now apart, and `list_prefix` and `list_page` read no object: they take as
  long as there are keys, whatever is stored at them. Nor does reading a small object take a large one into memory that is
  next to it, unless an older release wrote it. Replacing or deleting an object, and `get_range`, still read it whole.

- **The log that a spool keeps for a key in its `order` directory no longer grows with every write ever queued**
  (CWE-770). It was only removed once no other process had a queue file in the directory, so next to a long-running one
  it grew without end. From 16 KiB it is compacted, also each time it doubles. What no queued write needs goes: writes
  that are out of their queue and whose value a later delivery replaced. A log whose key never has a write delivered
  still grows.

- **The `s3` and `r2` drivers no longer read an answer of any length that isn't an object.** Listings, the answers to
  batch deletes and the text of errors were read whole, so a broken or hostile endpoint could use up the memory of the
  process. Now it is 8 MiB at most for a page of a listing and a batch delete, and 1 MiB for anything else. Nor may the
  first two have more than 64000 XML tags: 8 MiB of the shortest elements took 190 MiB once the AWS SDK had parsed them.
- **A 404 whose text can't be read is an error.** It was taken for a missing key, though it could be the bucket that is
  missing. Nor is such a 409 taken for a conflict.
- **The `files` engine no longer reads a whole object to know its etag** when it has lost its version counter and is
  written or deleted, nor a version counter (`<key>.s3dbrev`) too long to be a number, which is `ErrorKind::Corrupt`.
- **The files of a spool can't fill the memory.** `reencrypt`, `scan_key_usage`, `forget_key` and `compat::check` read
  each file of the `rejected` directory whole, however large it was. One with more than a write of the queue can take
  is no longer read, and still counts: it is in `set_aside_unreadable`, or in `set_aside_skipped` as
  `SkipReason::TooLarge`, and `forget_key` refuses. If it does hold a write, raise `max_queued_bytes`. What is in the
  `order` directory is read a line at a time.

- **The local log of an LSM table is read a stretch at a time.** `Table::open`, `Table::read_log`, `Table::salvage_log` and
  a `flush` after one that failed took both files of the log whole, the first and the last of them twice over. Now a log
  of any size takes the memory of the rows left in it, and that of its largest record. No limit applies to the log
  itself, as it holds accepted writes.
- **Searching a damaged log of an LSM table for the rows after the damage no longer reads and decrypts what only looks
  like a large record** (CWE-770). With large rows there were thousands of such places, each up to 64 MiB: it took many
  times as long as reading the log, and memory for records that aren't there. The lengths in each are now looked at first,
  as they are in the record right at the damage, whose own length may be wrong.
  So `Table::salvage_log` and `Table::open` also find a row over 1 MiB with damage both right before it and in the
  length and header after it, which they passed over.

### Disk cache

- **`CacheBacking::disk` checks what it reads back.** If a file of it had changed on disk, `get` returned those bytes as the
  value of the object, for as long as `ttl`: opening it then failed, or without encryption gave a wrong value. Such an
  object is now dropped from the cache and read from the store again. No more of a file is read than what was stored,
  as one that had grown was taken whole into memory.

### Several runtimes

- **The future of every public `async fn` is `Send`**, so that `tokio::spawn` takes it, and a test now keeps it so.
- **An S3 or R2 backend used from several tokio runtimes no longer waits on the connections of one that nobody drives.**
  They looked open, so a request from another runtime was sent over one of them and ended a minute later without an
  answer, once for each. Each runtime now has connections of its own, which it keeps for as long as it uses the backend
  every 90 seconds, up to 512 runtimes. Nor does a
  write or a conditional delete wait more than 5 seconds for another one that is finding out what the endpoint does, or
  about one if nobody goes on with that one.
- **`ThrottledBackend` no longer loses a permit to a call left halfway in a runtime that nobody drives any more**, as one
  of a single thread is once its `block_on` returns. The call kept it for good, also if it was only waiting for one, so
  with enough of them every other call hung. One that was the trial of an open circuit breaker had all the others turned
  down for good. Now those that wait get the permit within about a second.
- **Nor does `WriteCoalescer::write_confirmed` wait for good for a task of such a runtime.** Another call for the key goes
  on with it. Those whose value was already being sent get `ErrorKind::Unconfirmed`.
- **Nor does anything keep a lock of the `local` engines, the `redb` cache, the spool file or an LSM table for a call left
  halfway in such a runtime** (CWE-833). With `files`, every other call on the key waited for good, in this process and in
  others, and so did every creation and deletion in the bucket if that call was changing the record of versions. With
  `redb`, it was all of them if the file was being opened; with a `Table`, its writes, flushes, scans and
  `release_lease`. Now a lock is only taken by work that gets to its end by itself, and whoever only has the turn
  loses it once nobody goes on with the call. If somebody does later, it undoes nothing of what was written meanwhile: a
  flush that another one has taken over fails with `ErrorKind::Unconfirmed`.
- **A `Table::open`, `read_log` or `salvage_log` left halfway in such a runtime no longer keeps the table from being
  opened** (CWE-833). It had the lock of the local log until it was dropped, and every other `open` failed with
  `ErrorKind::Conflict`. Now the next one in the process drops what is left of it. If somebody goes on with it later, it
  fails with `ErrorKind::Conflict` and has changed nothing since. To tell, an `open` next to another that hasn't ended
  waits for up to a second before it fails. One left in another process still keeps the lock until that process ends.
- **`Table::get` and the scans no longer wait for a write or a flush that is syncing the local log.**

### Key rotation

- **What the checks of a store leave behind no longer keeps a rotation from ending.** The small unencrypted objects under
  `.conf/s3-delete-probe/`, and those named `s3db-listing-witness-` in the directories of indexes, stay if a process
  dies halfway or the credentials can't delete there. `reencrypt` reported them in `unreadable`, so it was never
  complete, and `forget_key` refused for good. Both now pass over them, and so does `scan_key_usage`: they aren't in
  `checked` either. Only an object with such a key and exactly that content is passed over; any other is still looked at.
- **Nor does such an object keep `compat::check` from finding a bucket clean.** With a cipher and `sealed_formats`, one
  left in a hashed index was reported as `UnreadableRecords`, and counted as evidence of `IndexEntries`. It is now passed
  over for both, under the same rule. Without a cipher or `sealed_formats` entries aren't read, and it is still counted.
- **`compat::check` no longer counts the epoch record of a sharded index as evidence of `IndexEntries`.** A hashed index
  keeps `.shard-epoch.json` in its own directory, and it isn't an entry.
- **`forget_key` no longer misses a write that the store applies after its runtime was shut down** (CWE-367). The request
  was sent, and with its runtime gone nobody waited for its answer, so the key could be dropped right before a value sealed
  under it landed: that value would never open again. Now `forget_key`, `reencrypt`, `scan_key_usage` and what else looks
  at the queue of a spool fail with `ErrorKind::Conflict` for 31 minutes after that, through the same backend.
- **Nor does such a change undo what was written after it** (CWE-367). A `delete`, a `put_stream` or a batch that a shutdown
  cut off could still land over a later write of the key, which was lost after its writer was told that it was stored, or
  bring back a key that was deleted since. For those 31 minutes the changes that it could undo now fail with
  `ErrorKind::Conflict` through the same `SpooledBackend`, with nothing sent, and `recover_pending` leaves the queued
  writes of the key for later. Repeating a `delete` that was cut off works, and so do conditional writes after another one.
  Backends that share the spool directory do the same, also after a restart. Those with another one, and other machines,
  aren't kept from writing: **let writes end before shutting their runtime down.**

### New engine, under construction

- **`s3db-inspect verify` reports a record missing from the log of a database**, and exits with 1. It can't tell that
  the last records are gone, unless a checkpoint that the prefix takes was made from them. A
  `FORMAT`, a record or what a trimmed one leaves that opens but isn't a whole value is now a `FAIL` too, which without
  encryption was reported as healthy.
- **`s3db-inspect verify` reports a database whose first record, or whole log, is gone while it has checkpoints or
  objects under `sst/`**, as a hole, whatever part of them the prefix takes. Objects under `log/` that are no records
  don't count as one.
- **`s3db-inspect verify` reports a database whose `FORMAT` is missing while it has records, checkpoints or objects under
  `sst/`**, whatever part of them the prefix takes, and checks that a checkpoint is a whole value, as it does with the rest.
- **`s3db-inspect verify` reports an object with rows that a database needs and is missing**, both those that `flush`
  stored and those of large batches, and **a trimmed database that can only be opened from one checkpoint**, or from none,
  whatever part of the database the prefix takes. Both make it exit with 1. It reads the newest checkpoint and the commits
  after it for that, and reads each of those once, not once more to check them. It prints `SKIP`, not that an object is missing, when it
  couldn't read the log to its end (a record that is damaged or of a newer version), for a database of a newer format,
  and for what was deleted since it was listed, as a trim or a sweep does meanwhile. A record of a log that is gone
  still fails. Of a database that is still being made out of a copy it says so, and no longer lists what it lacks
  as lost. It looks for 131072 objects with rows of a database at most, and says how many more are named.
- **`s3db-inspect verify` reports a record that was trimmed although no flush had taken its rows out**, as a `FAIL`,
  and goes on. It looked at the database again and again and gave up with "checkpoints changed", with the rest of the
  bucket not verified. A database whose checkpoints do keep changing is now a `SKIP`, not the end of the run.
- **`s3db-inspect verify` says `SKIP` for a record or a checkpoint of a newer version from before the last flush**,
  which it counted as checked.
- **Going over many files that a spool set aside no longer takes a time that grows with the square of their number**:
  it listed the whole directory for each thousand of them, and now does for each 65536.
- **The files that a spool set aside are gone over a thousand at a time**, and those still queued or in use are no
  longer all listed in memory before the reports keep the first thousand. What the reports count is unchanged.
- **`s3db-inspect get` says what an SST or a part of a large value is**, and to check it with `verify`, instead of
  failing to decrypt it as if it were damaged.
- **`CachedBackend` no longer downloads each SST of a database after storing it.** It read back up to 64 MiB and kept
  it for reads that never came, since those objects are read by range. Other keys are cached as before.
- **New module `s3db::db`**, the engine that will take the place of the current one: a log of commits shared by every
  process that writes. `Database::open_or_create` and `Database::open` create and open a database. What decides the
  contents of a database, `NewDatabase`, is given when it is created and stored in it; `Options` is what each process
  chooses.
- **Tables of rows, with keys and values of any bytes.** `Database::create_table` creates one, and `Database::commit`
  writes a `Batch` of puts and deletes, whole or not at all, and returns its `Version` once it is stored for good. The
  commits of a handle keep the order they were asked in, and several processes can write at once.
- **Commits asked for at once share a request to the store.** Each still ends on its own, with its own `Version`.
  `Options::with_batch_wait` is how long one waits for others, 5 ms if not set. The queue of a handle has a limit, by
  default 64 MiB and 10 000 commits: with it full, a commit waits for room and ends as `ErrorKind::Overloaded` if there is
  none within its timeout. `Options::with_max_queued_bytes` and `with_max_queued_commits` change it.
- **A batch can have conditions**: `Batch::require_absent`, for a row that has to be new, and `Batch::require_version`,
  for one that must not have changed since it was read. If one doesn't hold nothing is written, and the commit fails with
  `ErrorKind::Conflict`.
- **A commit ends stored, not stored, or not known, and it says which.** `commit` and `create_table` take a timeout.
  An error other than `ErrorKind::Unconfirmed` means that nothing was written, nor will be; if the store couldn't be
  reached in time, it is the new `ErrorKind::Unavailable`. With `Unconfirmed` the error has a `db::Unknown`, and
  `Database::settle` finds out whether it was stored, from any process: `Unknown::new` builds it again from its `lsn`,
  `record` and `digest`. A handle works again as soon as the store does.
- **`Database::settle` doesn't say that a commit is stored if its record was altered in the store.** Without encryption
  nothing else tells. `db::Unknown` has the SHA-256 of what was sent, `Unknown::digest`, `Unknown::new` takes it as a third
  argument, and what a trimmed commit leaves has it too.
- **A handle can be used from several runtimes, also if one of them is shut down or left without anybody driving it**, as
  one of a single thread is once its `block_on` returns. If it was committing, a call that waits in another runtime goes on
  with all that was asked for: at once if it was shut down or all of its own calls had ended, and after half a second or so
  otherwise. Objects that were stored by then aren't stored again. The rows and the conditions of a large batch are freed
  as soon as nobody waits for it, or half a second or so later if others still wait, also if nobody drives its runtime.
- **A write asked of `s3db::db` outside of a tokio runtime fails with `ErrorKind::InvalidInput`**, instead of a panic that
  left the handle locked for everybody. One that is polled there halfway ends as if its time were over. So does any other
  call that needs a runtime, such as `Database::open`, `latest`, `checkpoint`, `trim`, `destroy` or a `Snapshot::get` of
  rows that aren't in memory. The same goes for a runtime that was built without timers (`enable_time` or `enable_all`).
- **A call of `s3db::db` in a runtime that is shut down fails instead of panicking**, whether it was so from the start or
  it happens halfway: `ErrorKind::Unconfirmed`, or `Unavailable` for a write that wasn't sent.
- **Reads are of a `Snapshot`**, which never changes: `Database::snapshot` is what the handle knows, without any
  request, and `Database::latest` has every commit confirmed before the call. It ends also while others commit faster than
  it reads, as do `Database::open`, `flush` and `checkpoint`. `Snapshot::get` returns a `Row`, with its value and the
  version that wrote it.
- **`Database::flush` moves the rows out of the log** to objects under `sst/`, which frees their memory. Reads and
  conditions go on working on them, with a request or two each: `Snapshot::get` can now fail as `Unconfirmed`, `Refused`,
  `Corrupt`, `Config` or `Conflict` (the snapshot is too old), and never says that there is no row because one of those
  objects is damaged or missing. A handle keeps what it read last of them, up to 32 MiB, and doesn't ask for it again:
  `Options::with_max_block_cache_bytes` changes the limit, and 0 keeps nothing. What tells which rows each object has is
  within it too.
  Nothing calls `flush` by itself.
- **`Database::flush` also takes care of commits without rows**, such as those that create a table, so that `trim` can drop
  them: the log of a database that only had tables could never get any shorter. It returns `true` then, and `false` only if
  there was nothing to do.
- **A batch over 64 KiB has its rows in an object of its own**, also under `sst/`, which is stored before the record that
  names it. Those who follow the log don't download them: they are read when they are needed, and the next `flush` moves
  them along with the others. Such a commit takes two requests, and the commits asked for after it wait for both.
- **Opening a database and catching up with it read up to 16 commits at once**, and apply them in their order, so that a
  handle that is far behind doesn't wait for a round trip for each. With nothing new it is still a single request.
- **`Database::checkpoint` stores what opening a database needs**, under `ckpt/`, and returns the position in the log that
  it is of. From then on opening reads the newest checkpoint, the commits whose rows weren't flushed by then and the later
  ones, not the whole log. Call it after `flush`: nothing calls it by itself. A checkpoint that is damaged, or that a
  listing leaves out, never makes a database look as if it had less: opening takes longer, or fails.
- **`Database::checkpoint` replaces a damaged checkpoint of the same position.** It failed with `ErrorKind::Corrupt` until
  there was another commit. Only one whose digest is wrong is replaced: one that is whole and says something else, is under
  another key or is of a newer version stays as it is, and is an error.
- **`key_window` of `NewDatabase` counts commits, as it says.** It counted records, which have up to 1000 commits each, so
  the idempotency keys in memory and in each checkpoint could be a thousand times as many. Nor does maintenance use up the
  window any more. A retry with fewer than `key_window` commits after the first attempt is still recognised.
- **`NewDatabase::new` takes only the `key_window`**, and `NewDatabase::with_retention` changes the retention, 1000
  commits if not set.
- **The retention keeps what was replaced for that many commits at least.** It counted records, and those of
  a flush or a new table have no commit, so it could be fewer. It is still kept for that many records too, so that a
  record with up to 1000 commits doesn't take it away from whoever is reading. Checkpoints stored by earlier builds of
  this unreleased version can't be read if they list any replaced object.
- **`Database::checkpoint` is enough to have two good checkpoints again.** With the older one damaged or lost and nobody
  committing, there was no way to store a second one, and losing the other was losing the database. It now adds a commit
  without changes then, and stores a checkpoint of it. The damaged one stays until the next `trim`.
- **`Database::trim` drops from the log the commits that the stored checkpoints make needless**, and the older checkpoints,
  and returns how many commits it dropped. Call it after `flush` and `checkpoint`: nothing calls it by itself. No row is
  lost. Each commit leaves an object of some 200 bytes for good, so that no write that arrives late takes its place. A
  handle that is behind, or that was stopped with a commit on its way, goes on from the checkpoint, and `settle` still
  tells whether a trimmed commit is stored.
- **A damaged checkpoint no longer keeps a database from opening.** `trim` keeps the last two checkpoints and only drops the
  commits that the older one covers, and opening passes over a damaged one, with a warning, for the one before it and the
  log. It fails with `ErrorKind::Corrupt` if that doesn't show everything there was. The first `trim` of a database drops
  nothing, as there is one checkpoint alone, and from then on each drops the commits of the maintenance before.
- **An object of a database that was altered is found out also without encryption.** `FORMAT`, commits, what `trim` leaves
  of them and checkpoints end with the SHA-256 of the rest, and it is `ErrorKind::Corrupt` if it doesn't match. A
  checkpoint with, say, a table of another name was taken for sound, and so was any change to the last commit. Those under
  `sst/`, which the log has the digest of, end with that of their footer for `s3db-inspect verify`. Whoever can write to
  an unencrypted bucket can still forge one. **Databases created by earlier builds of this unreleased version can't be
  opened or destroyed any more**: delete everything below their root with the tools of the store.
- **A database copied to another root of the bucket no longer opens there without encryption**, as it never did with it.
  `FORMAT` says which root it is of, and `Database::open`, `open_or_create`, `id_at` and `destroy` fail with
  `ErrorKind::Corrupt` at any other. Both would have been taken for the same database while each went its own way.
  Copying one back to its root, in this bucket or in another, works as before, and `Database::adopt` makes another
  database out of a copy. `s3db-inspect verify` reports such a copy too. **Databases created by earlier builds of this unreleased
  version can't be opened or destroyed any more**: delete everything below their root with the tools of the store.
- **`Database::adopt` makes a database of its own out of a copy of another one**, with a new id and at a root of its own. The
  copy can be at another root of the bucket, or at its own in a bucket apart. It is only read, so the original isn't harmed
  if it is given by mistake, and no process that has either open can write to the new one. The new database has all the rows,
  with their versions, and the idempotency keys. It checks first that the copy is whole (`ErrorKind::Corrupt` if not), and
  until the call ends the new one can't be opened: cut short at any point, another call goes on.
  `s3db-inspect adopt-database <copy> --copied-from <root> --into <new-root>` does the same. A database that isn't whole yet
  has a `FORMAT` that builds before this one take for that of a newer version.
- **`Database::trim` drops nothing while an object with flushed rows is missing or damaged.** It looks for every object
  under `sst/` that the database names, and reads whole, some 4 MiB at a time, those with rows of the commits that it is
  about to drop: the log may be the last thing that has them. It fails with `ErrorKind::Corrupt` and names the object. Lifecycle rules
  that expire objects must not cover the root of a database, and `s3db` can't see them.
- **A database that lost its log doesn't open as an empty one** if `flush` or a large batch had stored any object under
  `sst/`: `Database::open` and `open_or_create` fail with `ErrorKind::Corrupt`, also with `FORMAT` gone, and nothing is
  created over what is left. `Database::destroy` is the way to delete one, also with both `FORMAT` and the whole log gone,
  as what a process stores right after its database was deleted: the checkpoints and the objects under `sst/` say which
  database they are of. All of them have to be readable and say the same, or nothing is changed.
- **How to use it, and what it can't do yet, is in the wiki**: [databases](docs/wiki/databases.md).
- **`Database::destroy` deletes a whole database**, for good, and nothing else does. It needs the id of the database
  (`Database::id`, `Database::id_at`, the new type `DatabaseId`), so that a mistyped root isn't taken for it, and works on
  a damaged one too. If its `FORMAT` is missing, everything left in its log has to be readable and of that same id. First
  it ends the log, so that no handle that is up to date commits any more (`ErrorKind::Refused`), then the database can't
  be opened, and only then is anything deleted: cut short at any point it never opens empty, and another call goes on. An
  object of some 200 bytes stays for each commit, and no handle can ever commit to it.
- **`Database::destroy_leaving_nothing` deletes those objects too**, and the root can be used again. Only for when no
  process has the database open, as one that is behind could get an `Ok` for a commit that is lost.
- **`s3db-inspect destroy-database <root> --id <id>`** does the same, and with `--leave-nothing` the second. Without
  `--id` it prints the id and changes nothing.
- **Commits wait for a flush once the rows that aren't flushed take up 256 MiB of memory**, and end as
  `ErrorKind::Overloaded`, with nothing written, if there is none within their timeout. Whoever wrote faster than somebody
  called `flush` used up the memory of every process with the database open. `Options::with_max_unflushed_bytes` changes
  the limit, 16 MiB at least. A row takes up its key, its value and some 230 bytes, so those are some million small rows.
  Any process can flush. Reads, `flush`, `create_table` and `settle` don't wait. Nothing
  flushes by itself, so a database that nobody maintains stops taking commits.
- **Large commits no longer keep the thread of the runtime from other tasks.** With 500 waiting that had 10 000 conditions
  each, judging and freeing them kept it for some 300 ms, and for 1.5 s if their rows were flushed. It is up to 3 ms now,
  and so it is with 16 large batches stored at once, which took 19 ms.
- **It is not for real data yet.** Nothing merges or deletes the objects that
  `flush` stores.
- **It doesn't work on the `files` engine**, bare or under any decorator of this crate: it fails with
  `ErrorKind::Config`. Move those buckets to `redb` with `s3db-local-migrate`.
- **The older tools don't take such a database for leftovers.** Backups don't include it: the
  [backup guide](docs/wiki/backup-restore-migration.md#copying-a-database-of-s3dbdb) says how to copy one.
  `GET /collections` of the `rest` server no longer lists a first segment that holds nothing but databases as an empty
  collection, and `s3db-inspect names` says that a prefix holds one instead of only counting no entries.
- **`s3db-inspect verify` opens what a trimmed record of such a database leaves**, a remnant with a clear header, instead
  of reporting it as damaged.
- **`scan_key_usage` and `forget_key` open what a trimmed record leaves** to tell which key it is under. They would have
  counted each as unreadable, and no key of a bucket with a trimmed database could have been forgotten, not even one that
  the database never used.
- **`s3db-inspect verify` no longer takes what `s3db` left behind for damage**: the objects that it writes in the clear to
  check the listings and the conditional requests of a store, when they couldn't be deleted, as after a `destroy` that
  died. They are counted as skipped, and any other object with such a name is still reported.
- **`s3db-inspect verify` checks the objects that `flush` stores**, block by block, instead of reporting each of them as
  damaged.
- **`key_rotation::reencrypt` and `Step::ResealOlderFormats` of `compat::apply` refuse a bucket that holds such a
  database**, or what is left of one, before changing any object: sealing its records again in place would break it.
  `reencrypt` fails with `ErrorKind::Refused`, and the step ends as `StepOutcome::Refused`. An object
  named `FORMAT` that can't be opened is taken for a database too. So for now the keys of such a bucket can't be
  rotated to the end. Buckets without one are not affected.
- **`compat::check` reports such a database as a blocker**, the new `Issue::NewEngineDatabase`. So `compat::apply` no
  longer runs the other rewriting steps before finding out that the reseal can't be done: it refuses all of them, also if
  the reseal isn't among those asked for, and names the database in `blocked_by`. The recovery steps run as before. On a
  store that hides nested keys, as MinIO does, `apply` also finds one that isn't listed if the reseal is asked for;
  `check` doesn't, since finding out whether a store does that takes writing.
- **`backup_collection`, `restore_collection` and `migrate_entries` refuse a collection that would take the objects of
  such a database for entries**, with `ErrorKind::Refused` and before writing anything. That takes a collection whose
  suffix is empty, or could end one of those keys, as `.sst` could, and a database below its prefix, or what is left
  of one: `Collection::new_with_suffix("app", "")` with a database at `app/main`. A migration rewrote its objects, and
  a restore with `OnExisting::Overwrite` wrote over them, either of which destroys it. A restore also refuses a backup
  that has the objects of a database, as earlier releases copy them. If one of those left such a restore halfway, give
  it up with `abandon_restore`. These collections cost one more listing for each call, and any other nothing.
- **`delete_prefix`, `MultiIndex::clear` and `s3db-inspect rm` refuse to delete the objects of such a database**, or of
  what is left of one. They took part of it without noticing: after deleting only its `log/`, for instance, it opened
  empty with no error. The first two fail with `ErrorKind::Refused`, and look at everything under the prefix before
  deleting anything, so a prefix with more than 1000 keys is now listed twice, unless no database can be there (a part
  with a dot in it, as in `a.b/`). On a store that hides nested keys, as MinIO does, a database hidden below another
  object is only found once that object is deleted: the database stays whole, and the error says how much went before.
  - `delete_prefix` and `clear` take an encrypted object `<something>/FORMAT` for a database, since they have no key
    to open it. If it is an entry of your application, delete it first with `delete_object`. `rm` opens it, and so
    needs `S3DB_PASSPHRASE` for an object with that name.
  - There is no call yet that deletes a database whole. `delete_object` and `Backend::delete` look at nothing,
    as before.

- **`scan_key_usage` finds such a database on a store that hides nested keys, as MinIO does**, if an object at its root
  keeps it out of the listings, and looks at each of its objects. It said that the key was unused, and forgetting it as
  the error of `forget_key` told to lost the database. One below an object further up, at `app/main` with an object at
  `app`, can only be found by its name: scan with `app/main/` as the prefix too. To know what the store does, the scan
  may write a few small objects under `.conf/s3-delete-probe/` and remove them, as `forget_key` does.
- **`scan_key_usage` reports the directories of such a database that the store hides**, as `app/main/log/` with an object
  at `app/main/log`, in `unreadable`. It said that the key was unused though the records there could need it, and
  forgetting it then lost them. It also reports the log if what hides it is what a conditional delete left. Where only
  hidden records are left of a database and there is an object at its `log`, `forget_key` now names it, and `reencrypt`
  and the reseal of `compat::apply` refuse the bucket.
- **`forget_key` names the database in its errors and says to keep the retired passphrase**, instead of telling to run
  `reencrypt`, which refuses such a bucket.
- **`s3db-inspect rebind` refuses the objects of such a database**, also without `--apply`. Each record has the digest of
  the one before, so sealing the moved ones again broke the log for good. Move them back to the keys they had instead.
- A trim takes no more than the last 1000 checkpoints before the one that it goes by, so a database with more of them
  deletes the rest over the next ones.
- `s3db-inspect verify` remembers no more than the databases that the key at hand is below and the last losses that it
  told, 1000 of them: past that a loss may be told twice, and none is left out.

### Retries

- **`RetryBackend::put_cas` tells apart the attempts that the circuit breaker stopped.** A refusal that came after nothing
  but such attempts was `ErrorKind::Unconfirmed`, though nothing had been sent before it: it is now returned as it is,
  `Refused` as a rule. A conflict after them no longer reads the key back.
- **So do `RetryBackend::delete` and `delete_many`.** A refusal that came after nothing but such attempts was
  `ErrorKind::Unconfirmed`: it is now returned as it is.
- **`RetryBackend::delete_cas` does too.** If the key was gone, a refusal or a conflict that came after nothing but such
  attempts was `Cas::Ok`, as if this call had deleted it. They are now returned as they are. And if the circuit breaker
  stopped the last attempt after another one without an answer, the error says that the delete may have landed.
- **A `Backend` of your own without conditional deletes is also found out behind `RetryBackend` if it fails at first.**
  The refusal of the next attempt was taken for a delete that was done, since the key wasn't there. So `run_update` and
  `txn::run` started, the first leaving its keys locked, and `ShardedIndex::begin_rebalance` began what couldn't be
  completed. They now fail with `ErrorKind::Refused` and nothing written.
  - The same goes behind a retry decorator of your own that reads the key back after a failure: a `Cas::Ok` of that
    delete, which nothing can be the true answer to, is now asked about once more, at the cost of one request then.

### Data loss on some S3 servers

- **A server that accepts several simultaneous conditional writes is refused.** Some S3-compatible servers check
  `If-None-Match` and `If-Match` only against writes that are over: when several overlap they answer all of them with a
  success and keep one. MEGA S4 does, with both headers, every time it was tried. **s3db 0.8.1 and earlier lose data on
  such a server without a sign**: two writers of the same entry, index claim or lock are both told that they won. The
  check of 0.8.1 before the first write didn't notice, as it sent one request after another.
  - Now four writers meet at one key, for each header, before the first conditional write of each `s3` or `r2` backend.
    If more than one wins, every conditional write fails with `ErrorKind::Refused`, says why, and writes nothing.
    Reads, listings and plain deletes go on working, so the data can be copied to another server.
  - **If you use such a server, move to one that checks the headers atomically**, as AWS S3 and R2 document.
    What was already lost can't be told now. Until then, with 0.8.x, let a single process write, one write at a time.
  - The check takes 17 small requests instead of 4, and leaves two objects instead of one under
    `.conf/s3-delete-probe/` if the credentials can't delete there. It needs no other permission than before.
  - A server that fails only now and then can still pass. See
    [Conditional writes](docs/wiki/configuration-and-backends.md#conditional-writes).

- **A conditional delete is no longer trusted on a server that applies it over a write under way.** One that compares the
  etag of a `DELETE` with `If-Match` when the request arrives, and not again when it removes the object, deletes a
  version stored in between, though its writer was told that it was there. No server is known to do it; the check of
  0.8.1 and earlier wouldn't have noticed.
  - Now deletes and writes compete for one object, twice, before the first conditional delete of each `s3` or `r2`
    backend. If one of each is carried out, the server is used as one without conditional deletes, such as R2 or
    MinIO: entries, blobs, locks and claims are replaced by a marker of 20 bytes, and a direct `Backend::delete_cas`
    fails with `ErrorKind::Refused`. Writes go on working.
  - The check takes 21 small requests instead of 3 where the server refuses a wrong etag, and the same 3 where it
    doesn't. Deletes that come at the same time now share one check. It needs no other permission than before, and what
    it may leave under `.conf/s3-delete-probe/` is safe to delete.
  - A server that fails only now and then can still pass. See
    [Conditional deletes](docs/wiki/configuration-and-backends.md#conditional-deletes).

### Servers that take simultaneous conditional writes, under construction

- **`experimental_arbitration = "ballots"` in the `s3` driver** (`S3Params::experimental_arbitration`, `Arbitration`) is for
  servers such as MEGA S4, which store all the conditional writes that arrive at the same moment, and which the driver
  refuses to write to. It decides with listings instead of conditions: see
  [the design](docs/s3db-slot-arbitration.md). It is never turned on by itself.
  - Everything that goes through a `Backend` works with it: collections, blobs, keyrings, databases and the write queue.
    What was queued without the mode is not delivered with it, nor the other way round: **deliver it all before you copy
    the data to the new bucket.**
  - `forget_key` first sees to it that nothing that a process sent before it died can still be stored, from whatever
    machine, so a write without an answer doesn't make it wait 31 minutes. It goes over the whole bucket twice more, and
    needs to be able to write to it.
  - **Run `s3db::arbitration::sweep` now and then**, once a day for example. It removes what processes that died have left:
    old values, deletions that weren't finished, and files that were uploaded and never came to a key. It goes by the
    clock of the store, and leaves for a day what somebody may still be writing. What it couldn't do, and damaged
    objects, are in the `BallotSweep` that it returns.
  - `put_stream` uploads the file under `.s3db-ballots-data/` and has the server copy it to its key, so the key has what it
    had until all of the file is there, and the bucket needs room for it twice meanwhile.
  - Everything takes more requests: 5 to create a key, 6 to replace it and 7 to delete it, the cleaning included
    (`delete_many` shares it among its keys), and a listing has 499 keys in each. [The guide](docs/wiki/ballots-mode.md)
    tells more.
  - MEGA S4 was measured to take some 50 changes of a bucket per second, each object that is deleted being one, and to delete
    a key takes 6. So `delete_many` deletes 7 or 8 keys per second there, and can't go faster, and while it runs other
    writes to the bucket are slower.
  - What a write or a delete leaves without use is removed before it returns, for 10 seconds at most and 0.1 more for each
    object. With a fixed limit, many keys deleted together could leave objects for the next `sweep`.
  - Several processes that write one key at once can get `ErrorKind::Unconfirmed` even if no request fails, when a write
    is replaced before its writer sees it there. The next three writes to the key tell whether it was, and who waits for its
    turn goes on looking meanwhile, with a listing every 50 ms, or as often as the server answers if that is sooner. So that
    only happens if there have been more since. `Collection::put` and `update` then find out from the history. `put_cas`,
    `Singleton::update` and collections `without_history()` can't.
  - Of several processes that create one key at once, those that lose get `Cas::Conflict`, as from any other server. They
    still get `ErrorKind::Unconfirmed` if the key was deleted and created again before they looked, if four or more writes
    came first, or if more than three other processes were after it.
  - `SecondaryIndex::claim_once` and `ShardedIndex::claim_once` then look at who has the value: `false` if it is claimed for
    something else. Claims and rebalances of a `ShardedIndex` at the same time no longer fail because another rebalance
    deleted or wrote the same entry first.
  - `Singleton::put` and `update` and `WriteCoalescer::write_confirmed` look at what the key has before they answer
    `ErrorKind::Unconfirmed`, and succeed if it is what they wrote. It takes one more read, only when in doubt.
  - Calls that others keep from going on, as with many writers of one key, don't count as failures for the circuit breaker:
    the store answered them all. By default, five in a row stopped every other read, write or listing for 10 seconds.
  - `Collection::put` and `update` don't take a write for one that was never there while another process may still be
    finishing it, which **made its change twice** without any request failing.
  - A write whose value arrives late and is replaced, while the same write is being sent again, is no longer stored once
    more on top. That **left the key unreadable**, with `ErrorKind::Corrupt`, or **made the change twice** if there had been
    three other writes since. It took a request without an answer, two other processes and a reader at the same moment.
  - A value that the server stored cut short while it answered that all went well is never read: the key has what it had
    before, also if the process that was writing it dies then. Who wrote it sends it again, and if the server keeps cutting
    it short the write fails with `ErrorKind::Refused`, as nothing was written.
  - If the server keeps as many bytes as were sent and not the same ones, only who wrote it can tell, and sends it again.
    Until then others read what there is: a sealed value doesn't open. If somebody else wrote over it before, the write fails
    with `ErrorKind::Unconfirmed`. What it was to replace stays in the bucket until a good one is there.
  - What is damaged on its way to the server is sent again. Each upload goes with a `Content-MD5`, and MEGA S4 refuses one that
    doesn't match and stores nothing, so it leaves no doubt of whether the value was written. One
    refused with `SignatureDoesNotMatch` is sent once more, as without this mode. It says nothing of what the
    server damages once it has checked it. `put_stream` reads the file twice for it, as with `r2`.
  - `put_stream` compares what was uploaded with the MD5 of the file before it has the server copy it to its key. If the
    server kept other bytes and answered that all went well it uploads the file again, and if that goes on it fails with
    `ErrorKind::Unconfirmed` and the key has what it had. It returned `Ok`, and the key had the damaged value. The copy is
    compared with the file too. An ETag that isn't an MD5 tells nothing, and isn't an error.
  - Whoever can write to the bucket can stop a key by making up a claim with the last number that a ballot can have. Its
    calls fail with `ErrorKind::Corrupt` and say so, and deleting that object by hand is enough to have the key back.
  - A conditional delete that fails before it has written anything doesn't count as one that may have been carried out:
    `RetryBackend` tries it again, and answers `Cas::Conflict` if the key isn't there. It was `Cas::Ok`.
  - A key can have up to 879 bytes, 2 for each character up to `"` in it, such as a space. A longer one is
    `ErrorKind::Refused`.
  - **It loses writes without a sign if the server ever lists less than it has stored**, which MEGA doesn't promise
    that it never does. Don't keep there the only copy of anything. Each backend that is opened says so in the log.
  - It needs a bucket of its own, empty to begin with, which it marks with `.conf/s3-arbitration.json`. Everything that uses
    the bucket has to turn it on and go through the same endpoint. Without it this release doesn't write to such a
    bucket, delete anything there, forget a data key nor open a database (`ErrorKind::Config`); **older releases see it
    empty and do write**.
  - Without the mode nothing else changes, but for one `GET` of that mark before the first write or delete of each backend,
    and before a database is opened.

### Migrating from `files`

- **`s3db-local-migrate` no longer holds two copies of the bucket in memory.** It copies one object at a time, still in
  a single write transaction, and checks each against its SHA-256 instead of a second copy of its body. Its memory now
  grows with the number of keys and the size of the largest object. It reads each file twice.
- **A name that is listed but has no object stops the migration**, and so does a symbolic link or a file name that isn't
  UTF-8. A link to nothing or to a directory, and such a name, were stored as an empty object and reported as verified,
  without what was behind them. Check a bucket migrated before for empty entries under such names; the old files are
  still there.
- New `RedbBackend::migrate_files`, which the tool uses: it copies `files` objects of the same directory into the
  database that way.

### Expiry

- **`set_expiry` and `clear_expiry` no longer succeed on an entry that is then deleted.** It happened if `MoveTimes`
  died halfway, a sweep claimed the entry after its deadline was copied, and the original record of the deadline was
  then damaged or written by a newer version. Whether a sweep has claimed the entry can't be told in that state, so
  both calls, and `restore_collection`, now refuse to change the deadline of an entry that exists, also where they used
  to go ahead and no sweep was running:
  - If the record is damaged, with `ErrorKind::Corrupt`. The error says what to do: write the entry again, with the
    same value if need be, or delete it, and repeat the call. The damaged record is replaced then.
  - If it is of a newer version, with `ErrorKind::Config`, whether the entry exists or not. Change the deadline with
    that version.
- **A deadline that no sweep can finish says how to change it.** If the copy did say that a sweep had begun deleting
  the entry, those calls failed with `ErrorKind::Conflict` however often they were tried. They now fail as above.
- **`restore_collection` no longer succeeds on an entry that a running sweep then deletes.** It happened if `MoveTimes`
  died halfway, a sweep had claimed the entry, and the copy of the deadline was damaged: the restore replaced the copy
  and left the claim. It now stops that sweep first, also if the original record of the deadline is damaged. If that
  one is of a newer version, the restore fails with `ErrorKind::Config`: restore with that version. If the `files`
  engine can't tell its version number, it fails with `ErrorKind::Corrupt` until `repair-counters` is run.

### Archived versions

- **The time of a version restored while it is being removed is no longer lost on R2 and MinIO.** Where deletes can't be
  conditional, a plain delete could take the time that `restore_collection` had just written, and the version was left
  with a damaged one or the one a sweep had given it. `forget_history_version`, `forget_deleted_history` and `gc::sweep`
  now replace a record that a restore could write over by the same 20-byte marker as deleting an entry does.
  - **`forget_history_version` and `forget_deleted_history` leave one marker there for each version**, which reads and
    listings take for nothing. AWS S3 and the local drivers leave nothing, as before.
  - `gc::sweep` leaves one only for a version that a sweep had to date itself, instead of the whole record and a warning
    each time, or whose record is damaged. The others still go with a plain delete, so that pruning leaves nothing
    behind. What that can still lose is in [Conditional deletes](docs/wiki/configuration-and-backends.md#conditional-deletes).
- **`forget_history_version` logs a warning if it leaves the time of the version** because somebody wrote it again
  meanwhile, without the version. It said nothing. With two records left, it now warns of both.
- **`GcReport::history_times_unreadable` and `history_times_newer_format` count each record that can't be read.** Of a
  version with two, as after moving a bucket between stores, only one was counted. Nor was one of a newer version that
  a sweep ran into after failing to remove the old one: that report could pass for complete.

### Index claims

- **`SecondaryIndex::claim_self_healing` no longer takes a claim that was just released for one of the default value.** If it
  was released after refusing the new one, a caller that claimed `T::default()` **was told that it had the value, and nobody
  did**: another one could then claim it. For any other caller `is_genuine` was asked about a default holder that nobody had
  stored, and the value could be refused although it was free. Now it is claimed like any free one.
  - It reads the claim past the caches, as `confirm_claim` does.
  - It fails with `ErrorKind::Conflict` if the value was claimed and released again and again during the call.
- **Two `ShardedIndex::claim_once` of one value, for equal pointers, can no longer both return `true`.** It took a rebalance
  that ended just then: whoever had written to the old layout recognized its claim by the pointer, and so also the one
  of somebody else. Now it goes by which write the entry was made from.
  - **It can fail with `ErrorKind::Unconfirmed` in that case**: the value is claimed for an equal pointer and nothing says by
    whom. It also can if a process with 0.8.x or older runs the rebalance, or `reencrypt` runs during it. Keep who owns it
    in the pointer, and `resolve` tells. `reindex` counts such a claim as made, as before.
  - Every entry that a rebalance moves keeps the mark that says so, which takes 34 bytes more, and moving it takes two
    requests less. Until now only a few kept it. The `ShardedIndex` of 0.7.0 and later reads them, but `get_json`,
    `HashedEntry::parse` and `s3db-inspect get` of older releases don't: now they do.

### Indexes on MinIO

- **`ShardedIndex::complete_rebalance` no longer ends a rebalance with claims left behind.** With an object at exactly
  the key of an old shard's directory, such as `users.index/email/0`, or the marker of a deleted one, MinIO lists none
  of the claims of that shard. It is now `ErrorKind::Refused`, with the rebalance in flight and every claim reachable:
  delete that object and complete it again. To find out, it writes and removes a small object in each old shard, only
  on stores that hide keys.
- **`ShardedIndex::clear_unhashed` deletes the epoch record only after checking each shard the same way.** An object
  created above the claims and deleted again while they were being looked for, or the marker of a deleted one, made it
  delete the record with claims left, which nothing finds without it. It is now in `skipped`.
- **A rebalanced `ShardedIndex` that lost its epoch record is `ErrorKind::Corrupt` also when its claims aren't listed**,
  because of an object at the directory of the index (`users.index/email`) or of a shard. It read as never rebalanced,
  and its values could be claimed again. As one that really never was looks the same, new claims and `begin_rebalance`,
  `rehash` and `clear_unhashed` are `ErrorKind::Refused` in both until the object is deleted; what is claimed can
  still be resolved and released. The first call on an index that lists nothing yet makes a few more requests.
- **`clear_unhashed` is no longer complete when old entries became hidden while it ran**, in any index: each directory
  with some that MinIO stopped listing counts in `unconfirmed`. Delete the object above them and run it again. Of a
  `MultiIndex`, it logs a warning that members such as `a.json/b`, hidden from before, aren't seen.
- **`copy_to_hashed` and `rehash` no longer report that they are complete when entries weren't listed**, in any index,
  because of an object at the key of the directory they are in, such as `users.index/email`, or the marker of a deleted
  one. With `checked: 0`, or halfway, the application would switch to an index without those values. They are now
  `ErrorKind::Refused`, and the step `HashIndexes` of `compat::apply` is `Failed`: delete that object and run them
  again. To find out, they may write and remove a small object there, only on stores that hide keys.
  In a `MultiIndex`, members hidden from before by another member, or by a marker at the directory of one value, still
  aren't seen: a warning is logged.
- **`reindex` is refused in the same way** if an object at the key of the collection's directory, such as `users`, or its
  marker, hides entries: it was complete with none indexed. On stores that hide keys it also logs a warning, since
  those hidden by another entry aren't seen, nor any in a collection whose suffix has no dot.
- **`migrate_entries` and `migrate_history` no longer record a migration that didn't see every entry**, because of an
  object at the collection's directory, such as `users`, or at `users/.history`, or the marker of a deleted one. The
  entries kept the old shape for good, and were read as the new one, often with empty fields and no error. It is now
  `ErrorKind::Refused`, also halfway, and the migration stays unfinished: delete that object and run it again. To find
  out, they may write and remove a small object there, only on stores that hide keys.
  - Entries hidden by another one (`a.json/b` next to `a`), or by an object at a directory within the collection, still
    aren't seen, and only a warning is logged: look for them with `Collection::find_hidden` first.
  - A migration that an earlier version recorded that way isn't run again. If `entries_rewritten` in `schema_state` is
    lower than it should be on such a store, migrate to one more version, with a transform that keeps what is already
    in the new shape.
- **The small object written for these checks is removed also when writing it returned an error**, as it may have been
  stored all the same. If it can't be removed, a warning names it; one left behind is harmless and safe to delete.
- **The steps `SettleDeletes`, `MoveTombstones` and `MoveTimes` of `compat::apply` log a warning** on stores that hide
  keys, as `ResealOlderFormats` did: they can end as `Done` without the objects that aren't listed.
- **`IndexHasher::get_or_create` refuses to create a secret in a bucket that already holds objects**
  (`ErrorKind::Refused`), besides its encryption config: hashed entries that MinIO doesn't list may need one that was
  lost, and with another their values could be claimed again. A bucket that has its secret isn't affected. If no index
  was ever hashed there, call **`IndexHasher::get_or_create_unchecked`**, new.
- **`IndexHasher::begin_rehash` takes a generation up to 16 million higher**, at random, instead of the next one, which
  hidden entries could have if an older copy of the secret was put back. The directories are named accordingly:
  `.h1-7340212/` instead of `.h1-2/`.

### LSM tables

- **The rows of a `lsm::Table` that aren't flushed no longer take any amount of memory** (CWE-770). `flush_threshold_bytes`
  only said when a flush was due, so writes faster than the flushes, a bucket that turned them down, or a table that
  nobody flushed used up the memory of the process. Now a write that finds 64 MiB of them, or four times the threshold if
  that is more, flushes first or waits for the flush under way. **If that fails, the write fails with
  `ErrorKind::Overloaded`** and nothing logged, also with `Acknowledge::InLocalLog`, which used to go on for as long as
  there was memory: try it again later. No acknowledged row is lost or changes its place, and deleting one that isn't
  flushed always works. The new `TableConfig::max_unflushed_bytes` (`with_max_unflushed_bytes`) sets another limit: raise
  it for a table that has to take writes for long without the bucket.
- **The local log of a `lsm::Table` no longer grows without limit** (CWE-770). It holds every write since the last flush,
  and neither `flush_threshold_bytes` nor the limit to the rows counted the ones written over: a table that changed the
  same few keys all the time and wasn't flushed filled the disk. `Table::should_flush`, and so `tick`, now also says that
  a flush is due once the log takes `max_unflushed_bytes` (64 MiB if not set). At four times that a write flushes first,
  waits for the flush under way, or **fails with `ErrorKind::Overloaded`** if it fails. A table that doesn't write over
  its unflushed rows never gets there.
- **Flushing a `lsm::Table` again after a failure, with nothing written since, no longer copies its log** nor makes it
  longer.
- **The log of a table stays locked until the last write to it has ended**, also if that one was cancelled. If a `put`,
  `delete` or `flush` was dropped before the disk was done with it, as by a timeout, and then the `Table` was too, the lock
  was given up with the write still to come. Another handle could open the log in between, and the late write went into
  what it was appending to: a damaged log, or one with an acknowledged row missing. `Table::open` now fails with
  `ErrorKind::Conflict` for that moment, as it does while the other handle is open. Try again if you open a table
  right after giving up on a write to it.

### Local drivers

- **The `files` engine no longer gives out a write or delete that a power loss could still undo.** If a process died, or
  got an error, after changing the files of a key and before syncing their directory, others could read the result, act
  on it, and find it gone after a power loss. The next call on that key now syncs the directory first, and fails if it
  can't. Other reads don't sync and cost the same; a write and a listing do slightly more work. A delete left that way
  can still be missing from a listing, and what a process of 0.8.1 or older leaves isn't noticed.
- **A bucket on a file system that refuses to sync directories, such as an SMB share, takes no more writes**: see
  [Breaking changes](#breaking-changes). Reading one logs a warning, "the file system refuses to sync a directory".
- **Calls no longer hang when they take up all of tokio's blocking threads.** With every thread of that pool inside
  `Handle::block_on` on a call to s3db, the local drivers, the cache, the spool, the LSM tables' logs and the uploads and
  downloads of files had nowhere to do their work, and nobody returned. What the pool doesn't begin within some 20 ms now
  runs on a thread of s3db's own, 16 at most and none while nothing waits. What still needs the pool is in the wiki, under
  "Calling from tokio's blocking threads".
- **`Cipher::seal_stream` and `Cipher::open_stream` no longer hang then either.** They read and wrote their files on that
  pool alone.
- **Nor do many `RedbBackend::migrate_files` at once, or downloads into pipes that nobody reads.** 16 of either took up all
  of s3db's own threads, and nothing else went on. A download into a pipe that isn't open for reading, or is full, now
  waits without a thread, and ends when its call is dropped.
- **Nor does a new connection to an S3 or R2 endpoint fail then.** Its host was looked up on that pool alone, so with
  every thread taken the connection timed out after 10 seconds. The connections that a backend opens at once now share
  one lookup.
- **A cache on disk that is dropped with a file still to be written no longer leaves its directory behind.** The late
  write created it again, and it stayed until another cache was started on the same directory.
- **A `redb` bucket works again after a disk that was full or failed.** One read or write of `s3db.redb` that failed left
  the backend answering "Previous I/O error occurred. Please close and re-open the database" to every call until the
  process ended. The call that finds the failure still fails, and the next one opens the database again, once whatever
  was under way has ended. If the file is gone by then, or is another one, every call fails with `ErrorKind::Config`
  instead of starting an empty bucket.
- **A write to a `redb` bucket that fails while it is being committed is now `ErrorKind::Unconfirmed`**, as it may be
  stored; it was `Other`. Read the key to know: once the database is open again, what it shows is on disk. After any
  other error nothing was written.
- **A write to a `redb` bucket that was given up no longer undoes a later one** (CWE-367). If the future of a `delete`,
  `delete_many`, `put_stream`, `commit_batch` or a `put_cas` that creates a key was dropped, as by a timeout, before the
  write got its turn, it was still done afterwards: a later write that had returned `Ok` could be deleted or replaced,
  and a deleted key come back. Now such a write changes nothing, and one that had its turn already is done before any
  that begins after the drop. `files` did so already. Nor does a dropped `RedbBackend::bulk_load_*` or `migrate_files`
  go on to store what it was still loading.
- **A `redb` bucket in a directory that takes no new files syncs twice for each write**, as it does anywhere else. With
  a single sync, one that failed could leave the database damaged after a power loss.
- **A `redb` bucket keeps at most 64 MiB of its database in memory** for each backend that has it open, and not up to
  1 GiB. `LocalParams::redb_cache_bytes`, also in a config file, sets another limit. A write can go beyond it by its own
  size.
- **A cache with `CacheBacking::Redb` caches again after its disk was full or failed.** One read or write of its file that
  failed left every later one failing, so nothing was cached until the process ended. It now starts again with a new, empty
  file, which also gives back the room of the old one.
- **It also keeps at most 8 MiB of its file in memory**, and not up to 1 GiB.
- **Nor does it wait for the disk with each object it stores.** Each took a sync or two, for a file that nothing reads once
  the process ends. What is read from the file is now checked, and an object that isn't what was stored is read from the
  store again, with the cache starting empty.

### Retries

- **A write that may have landed is no longer reported as refused.** If an attempt got no answer and a later one was
  turned down for good, as with a credential revoked in between, `RetryBackend` (part of the resilience stack) returned
  that `ErrorKind::Refused`, as if nothing had been written. `put_cas` now reads the key back: `Cas::Ok`
  if it landed, otherwise `ErrorKind::Unconfirmed`, for which `is_permanent` is `false`. `delete_cas`, `delete` and
  `delete_many` fail with `Unconfirmed` too. A refusal of the first attempt is returned as before.
- **The same if the later attempt met a conflict and reading the key back was refused**: `is_permanent` was `true` for
  that error.
- **Creating an empty object isn't reported as done when the key is absent.** It could be, if the object was deleted
  while a write without an answer was being repeated.
- **`delete_many` on S3 and R2 no longer reports a delete that may have happened as refused**, also without the
  resilience stack:
  - If the SDK repeated a batch that got no answer and the repeated one was turned down for good, the error is
    `ErrorKind::Unconfirmed`, not `Refused`.
  - If a request fails after others of the same call, as with more than 1000 keys, it returns `Ok` with the keys of that
    request and of those not sent as unconfirmed, whatever the failure. It was an error that didn't say that the others
    were gone. Check `DeleteOutcome::ensure_complete`, and the log for the cause.
  - `RetryBackend` then repeats only those keys. It repeated the whole call, and could delete what had been written
    since at the keys already deleted.

### Write spool

- **The queue works again after its disk was full or failed.** One read or write of its file that failed left `enqueue`,
  `recover_pending` and the deletes through that `SpooledBackend` failing until the process ended, with what was queued
  waiting for another process. The call that finds the failure still fails, and the next one opens the file again. Its
  locks are held all the while, so no other process takes the queue meanwhile.
- **An `enqueue` that fails while it is being committed is now `ErrorKind::Unconfirmed`**, as the write may be queued; it
  was `Other`. After any other error nothing was queued. A delete that was done, but couldn't take out of the queue what
  it made too old, is `Unconfirmed` as well.
- **`enqueue` fails with `ErrorKind::Config` if the file of the queue is gone from its directory**, or is another one. It
  returned `Ok` for a write that nobody would find once the process ended.
- **Each `enqueue` and each record cleared takes one more sync.** With a single one, a write that failed could look stored
  and be gone after a power loss.
- **The queue keeps at most 8 MiB of each of its files in memory**, and not up to 1 GiB. `recover_pending`, a delete, and
  the checks of a key rotation take what is queued one write at a time, and no longer the whole of each file, which could
  be as much as the limit of the queue.
- **A queued write that was delivered is not sent again if its record couldn't be cleared**, as when the process died
  just then. If the key had been deleted meanwhile from a machine that doesn't share the spool directory, the next
  `recover_pending` created it again, unless its history showed the value. If it had been written instead, the delivered
  write was set aside in `rejected`. Now only its record is cleared.
  - This goes by the write itself, not by its number, which two writes to one key can share if 0.8.x lost
    `order/counter` and started again from one. So one that 0.8.x delivered isn't recognised this way: it is handled as
    any other that is still queued.
- **A write queued after deleting a damaged `order/counter` is no longer lost.** The error of a damaged counter says to
  delete it, and the numbers that tell which write is newer then started again from one. If the directory still had the
  order of an earlier write to the same key, as while another process has its queue open, the new write was taken for
  older, dropped and counted in `RecoveryReport::resolved`. In the same way, a delete could fail to supersede what
  another process had queued before it. Numbers now go on above all those recorded, also if only the last one is
  damaged.
  - A counter that 0.8.x started again is corrected when this version first queues a write or numbers a delete.
  - `order/counter` grows from 32 to 48 bytes, and its number jumps once, to the microseconds since 1970. 0.8.x can go
    on using the file, but starts from one again if it is deleted while only that version runs: upgrade every process
    that shares the directory.
- **A write that 0.8.x left queued is no longer dropped for its number alone.** If that version had lost
  `order/counter` and started again from one, a write it queued then had a lower number than an older change of its key,
  and `recover_pending` dropped it and counted it in `RecoveryReport::resolved` if the key was gone. Unless the spool
  directory shows that the key was written or deleted after it, it is now set aside in `rejected`, with a warning.
  - For the same reason, an update from `enqueue` is set aside instead of replacing the value of such a write that had
    landed, unless that one was recorded first.
- **An older copy of `order/counter` put back no longer makes a new write or delete pass for an older one.** A queued
  write could be dropped, or replaced by one queued before it, and a delete could leave a creation of another process
  queued, which brought the key back. The next change of a key that has a higher number recorded now corrects the
  counter. Still don't put one back: a number that couldn't be recorded isn't noticed, and 0.8.x doesn't look.
- **A file with a write still queued is no longer deleted if an earlier sweep was given up.** A `recover_pending` that was
  dropped while it recorded something about a write left that write held for a moment. Another one that found it so in the
  file of a process that is gone took the file for an empty one and deleted it, and the write was lost.
- **A queued write is held until what was begun with it has ended**, also if the call was cancelled. A `recover_pending`
  dropped while it set a write aside let another one do the same meanwhile, and the file in `rejected` came back after
  somebody had dealt with it. Likewise a sweep could deliver a write whose `enqueue`, or a delete of its key, had been
  dropped, before its order was on disk. The next sweep now leaves such a write for later, and a delete waits for it.
- **A process killed while it creates the file of its queue leaves nothing to report.** It left a file that can't be
  opened, and every `recover_pending` from then on counted it in `still_pending`, and every `forget_key` refused, until
  somebody deleted it. The file now gets its name once it is whole, and sweeps delete what is left of one that never was.
  Those that earlier versions left are deleted as well, but only if nothing was ever written after their header: any
  other file that can't be opened may hold a write, and is still kept and reported.
- **A write that its caller gives up on goes on to its end.** Dropping the future of a `put_cas` through a
  `SpooledBackend`, as a timeout does, left whatever had been sent on its way with nothing waiting for it. So
  `key_rotation::forget_key` could drop a key while a value sealed under it was about to land, and nothing could open that
  value again. It now waits until such a write has ended, and so does a delete for the delivery of a `recover_pending`
  that was given up, which could bring back what it deleted.
  - The retries of the layers below go on too, so a write can land some time after its caller gave up. Until now it
    could as well, but only if its request had been sent.
  - While the writes given up take 256 MiB of memory, others fail at once with `ErrorKind::Overloaded`, and nothing of
    them is sent.
- **So does every other change through a `SpooledBackend`**: a `put_stream`, a batch and a delete. `forget_key` didn't
  wait for the first two at all, nor for an `enqueue` that hadn't ended, and could drop the key of the value they were
  about to store. A delete that was given up could take effect with the writes queued for its key still in the queue,
  and the next `recover_pending` brought the key back.
  - A `put_stream`, a delete or a batch with one has no condition, so it could land over a later change. Until one that was
    given up ends, other changes of its keys through the same backend wait, and `recover_pending` leaves the writes
    queued for them in `still_pending`. Give a call that must not wait a timeout.
  - A `put_stream` that was given up goes on reading its file. If that is gone it fails, and stores nothing.
- **A call left halfway no longer makes others wait for ever.** One whose future isn't polled any more, or whose runtime
  nobody drives, as one of a single thread once its `block_on` returns, keeps what it holds in the spool. A `forget_key`
  or a delete that needed it never returned. After some 5 seconds it now fails with `ErrorKind::Conflict`, with nothing
  done, as the store may still get what that call sent. Go on with it or drop its runtime, and try again. A write that is
  only slow is still waited for.
- **What is queued over an `s3` or `r2` driver inside a decorator of your own is only delivered to its bucket.** The file
  of the queue didn't say which one it was for, so any backend that shared the directory delivered it to its own, also
  to a bucket written with `experimental_arbitration`, or from one.
  - The decorator has to forward `max_list_bytes`. Otherwise, or with several drivers in it, all stays as it was.
  - It now takes what the same driver queued without the decorator too. **If yours changes the keys or the bodies, give it
    a directory to itself**, as until now, or deliver first what was queued before you put it in.
  - Files that earlier versions left still name no bucket, and any backend takes them: call `recover_pending` before
    you point that directory at another one.
- **A batch or a `put_stream` counts as a change of its keys for what is queued.** After a transaction that deleted a key,
  `recover_pending` could create it again from a write that had been queued earlier.

### Breaking changes

- **Nothing is written on a file system that refuses to sync directories, as SMB shares can.** A power loss there can take
  away files whose write was confirmed. With either local engine, every write and delete now fails with
  `ErrorKind::Config` before anything is changed; so do `SpooledBackend::enqueue`, `Table::open` if the log of the table
  is there, and `FilesBackend::repair_counters` if there is something to repair. Until now the `files` engine failed
  halfway, with the old value under a new version, and `redb` wrote to a database that was there. What is stored can
  still be read, and `Table::read_log` still reads a log. **Before upgrading, move such a directory to a local file
  system** such as ext4, XFS or Btrfs, with every process that uses it stopped. Nothing changes on Windows, where
  directories aren't synced.
- **A write that returns an error is never applied later.** With the resilience stack, or a `SpooledBackend` of your own,
  every failed `put_cas` used to stay in a local queue, and a later `recover_pending` delivered it: a write its caller had
  been told had failed, or a creation that brought back a key deleted from another machine meanwhile. Now a write
  reaches the store or returns an error, and that is the end of it. It may still have been applied if only the answer was
  lost, so read before retrying.
  - Code that counted on the queue during an outage has to repeat the write, or ask for it to be queued: see the next
    entry.
  - A write no longer waits for the local disk, where each one used to be recorded first.
- **New: `SpooledBackend::enqueue(key, body, expected_etag)`** queues a write on purpose, to be delivered by
  `recover_pending`. `ResilientBackend::spool` gives you the `SpooledBackend`. It is a weaker promise: the write is on
  this disk only, its condition is checked on delivery, and a creation can still bring back a key deleted from
  another machine. It holds up to 256 MiB for a directory and then returns the new `ErrorKind::Overloaded` (`InvalidInput` for a write that alone is over that). Set another
  limit with `ResilienceConfig::max_queued_bytes` (`max_queued_bytes` in a config file, where zero is an error) or
  `SpooledBackend::with_max_queued_bytes`, the same in every process that shares the directory. See
  [the write spool](docs/wiki/cache-and-spool.md#write-spool).
- **What 0.8.x left queued is not delivered.** `recover_pending` moves each of those writes to a JSON file in the
  `rejected` directory of the spool, with a warning, and counts it in `RecoveryReport::set_aside`, unless it had already
  landed or its key was deleted since. Nothing is lost, but nothing is applied by itself either. **To have them
  delivered, call `recover_pending` with 0.8.x before upgrading**, until `still_pending` and `skipped_files` are zero.
  Upgrade every process that shares the directory: a 0.8.x one still delivers what it finds in the files of the others.
- **What is queued is stored in another form.** The body of a queued write is now MessagePack binary, and takes its own
  size. It was a list of numbers, which takes twice as much of the limit of the queue, and of the disk, for the bytes from
  128 on: half of those of a sealed value. What earlier versions left queued is read as before. **Those versions can't
  read what this one queues**: they count it as still pending and leave it there. To go back to one, call
  `recover_pending` with this version first, until nothing is left.
- **A queued update that lost to another write is set aside** in `rejected`, not dropped with a warning: it had been
  accepted. The files there have a new field, `order`, higher the later the write was queued.
- **A delete that fails leaves what is queued for its key.** It used to drop it before the delete was sent.

## v0.8.1 - 2026-12-29

A patch release over 0.8.0: nothing to convert, and no change of the storage format.

### Check before upgrading

- **`s3` and `r2`: whoever writes needs write access to `.conf/s3-delete-probe/`**, and delete access or one small object
  stays there for each backend that writes. Without it every write fails. A server that ignores conditional writes is
  now refused. See [Security](#security).
- **`get_stream` writes to a `.s3db-download-*` file and renames it over the destination.** The destination's directory
  has to take new files and have room for both; hard links, ACLs and extended attributes of a replaced file are lost.
  See [Downloads](#downloads).
- **On MinIO**, some new index claims and members, LSM tables and transaction creates are refused, and `clear_unhashed`
  now keeps entries that it used to delete. See [Keys on MinIO](#keys-on-minio).
- **Reads by key that weren't made before, on any store**: `object_exists`, `list_deleted_names`, and the two restores
  with `OnExisting::Refuse`. The credentials need read access, and a read that fails fails the call.
- **`files`**: listings under a prefix with a `.` directory, such as `dir/./`, are now empty.

### Setting a bucket up

- **Probe objects no longer stop encryption being set up.** `get_or_create_cipher` and `get_or_create_keyring` took
  what is under `.conf/s3-delete-probe/` for data and refused with `ErrorKind::Config`: one of two instances starting
  at once on an empty bucket could fail, and a probe object left behind blocked initialization until it was removed by
  hand. Any other object is still refused.

### Ranged reads

- **`get_range` on the `s3` and `r2` drivers fails as on the local ones**: `ErrorKind::NotFound` for a missing key and
  `ErrorKind::InvalidInput` for a range past the end of the object. The first and a range starting past the end were
  `ErrorKind::Refused`, one running past the end `ErrorKind::Other`, which `RetryBackend` retried. From an endpoint that
  ignores `Range`, a range past the end could return the object's first bytes as if they were the ones asked for.

### Raw objects

- **`delete_object_cas(backend, key, etag)`**, new: deletes an object only while it is still the version you read, also
  on R2, MinIO and other endpoints without conditional deletes, where a direct `Backend::delete_cas` fails. There it
  leaves the same 20-byte marker as deleting an entry does: reads and listings take it for no object, and a create
  replaces it. It works through every decorator of this crate, and nothing changes for a `Backend` of your own.

### Security

- **A server that ignores conditional writes is refused.** Everything s3db promises when several writers meet rests on
  the server honouring `If-None-Match` and `If-Match` on `PUT`, and nothing checked it: one that ignores them answers
  as if the condition had been met, and overwrote other writers' data without a sign. The `s3` and `r2` drivers now find
  out before the first conditional write of each backend. Where either header is ignored every conditional write fails
  with `ErrorKind::Refused`, says why, and writes nothing; reads go on working.
  - It takes four requests, once for each backend: three small `PUT`s to a key of its own under
    `.conf/s3-delete-probe/`, and its `DELETE`.
  - **Check your credentials before upgrading**: whoever writes now needs write access to that prefix, and delete access
    or one small object stays there for each backend that writes. Without write access every write fails, as nothing
    tells whether it would be safe. Read-only users aren't affected.
  - If the check gets no answer, that write fails with the error and the next one checks again.
  - A bucket that was written to through such a server may have lost updates already, which nothing can tell now.
- **An expected etag of `*` no longer matches any version.** The `s3` and `r2` drivers sent the etag given to `put_cas`,
  `delete_cas` or `delete_object_cas` as it came, and in `If-Match` a `*` is met by whatever is stored, and a list of
  etags by any of them. An application that takes the etag from its own clients let them overwrite or delete a version
  they had never read. Both drivers now refuse those, an empty etag and anything else that can't name one version with
  `ErrorKind::InvalidInput`, and send nothing. Etags as servers give them out, quoted or not, weak or multipart, work
  as before. The local engines were never affected: there it is a `Cas::Conflict`.
  - A write like that left in a spool by an earlier version is set aside in `rejected/` rather than sent.
  - A `Backend` of your own that sends the etag in a header has to check it itself.

### Keys on MinIO

Only where the store leaves an object below another one's key out of its listings, as MinIO does. AWS S3 and RustFS
aren't affected.

- **An index under the key of an entry takes no new claims or members** (`ErrorKind::Refused`), as a collection there
  already didn't: one whose root, first part apart, or kind has a part that ends in `.json`, such as `notes/par.json`.
  This covers `SecondaryIndex`, `MultiIndex` and `ShardedIndex`, their transaction ops and `reindex`. What is stored can
  still be read, replaced and released. `copy_to_hashed`, `rehash` and rebalances of such an index are refused too:
  they go by listings, and would lose what isn't listed. Move it to another root with `reindex`.
- **`copy_to_hashed` and `rehash` of a `MultiIndex` with a member such as `a.json/b`** are refused before anything is
  copied (`ErrorKind::Refused`), as adding that member already was: the copy could have been left out of listings. Add
  it under another name and remove it, then run them again. They now also log a warning on such a store, since a member
  that is hidden already isn't copied and can't be reported.
- **A new LSM table with such a root** (`Table::open`, `SecondaryLsmIndex::open`, `WriterLease::acquire`) is refused.
  One that has a manifest or a lease in the bucket opens and is written as before. If a table was never flushed, all it
  has is its local log: `Table::read_log` returns the rows, to put them in a table with another root.
- **`TxnOp::create` and `UpdateOp::create` with a key of a collection whose suffix isn't `.json`** are refused as its
  `put` is: `plain/par.cfg/kid.cfg`. All they have is the key, so they go by its extension, and refuse any key with a
  part before a `/`, other than the first, that has the same one. That includes a few that hide nothing, such as
  `sites/a.toml/config.toml` where the suffix is `/config.toml`: `Entity::create_op`, which knows the suffix, takes
  them.
- **`Collection::find_hidden` and `s3db-inspect hidden <collection>`**, new, look for entries that are hidden already,
  and for those that would be once another is created: `par` can still be created where an earlier version stored a
  `par.json/kid`, and hides it. They only read, except that `--probe` writes a few objects of its own to find out
  whether the store hides any. MinIO tells of a hidden entry only to whoever knows its name, so they try the names you
  give and those that archived versions and other records have, can miss others, and never call such a store clean. See
  [looking for hidden entries](docs/wiki/configuration-and-backends.md#looking-for-hidden-entries).
- Documented: `Backend::put_cas`, `put_json` and `WriteCoalescer` take any key, so they can create ones that such a store
  hides.
- **`Collection::forget_deleted_history` no longer removes the archived versions of an entry that is there but hidden.**
  It took it for a deleted one. The entry itself was never touched; versions already removed can't be brought back.
- **`Collection::list_deleted_names` no longer gives an entry that is there but hidden.** An application that removes the
  history of what it gives, with `forget_history_version`, lost that of a live entry. It now asks for each name it is
  about to give, on any store: two more requests for each, 16 names at a time, for which the credentials need read
  access. If one fails, so does the call.
- **`restore_collection` with `OnExisting::Refuse` no longer writes over a hidden entry.** Once the entry that hid it was
  deleted, the collection could look empty, and the restore replaced the value without archiving it. It is now
  `ErrorKind::Conflict`, with nothing written, if any entry of the backup is there, for one more read of each.
- **`ShardedIndex::clear_unhashed` no longer deletes the epoch record of claims that became hidden while it ran.** If an
  object above them was created meanwhile, such as the entry `par` of `notes` for an index `notes/par.json`, the rest of
  the old claims were no longer listed: it took them for gone, reported that all was done, and without the record they
  couldn't be found. The record now stays and is in `skipped`, for one more listing. Run it again once that object is
  gone.
- **`restore_blobs` with `OnExisting::Refuse` finds a hidden blob before it writes.** One with other contents than the
  backup's was only noticed when its turn came, with others already written, and one with the same contents failed the
  call though it needed nothing. The first is now refused with nothing written and the second taken for restored, for
  one more read of each blob of the backup that isn't listed.
- **`clear_unhashed` no longer deletes an entry of an earlier hash secret that the index doesn't have**, in any of the
  three indexes. Entries that don't say their value, as builds from before v0.8.0 left them, are compared by how many
  hold the same: with one of them hidden the count was short, and another that was missing passed for present. On such a
  store they now all stay, in `missing`, along with those that hold the same. Once you know that none is needed, give
  that list to `Backend::delete_many`.
- **`SecondaryIndex::clear_unhashed` from `Segment::Base64` no longer takes a text for a typed key** when an object
  created above the index hides, for a moment, the entries that tell it has both. If the text had been copied wrong, its
  only right entry was deleted. Those entries are now in `skipped`.
- **`object_exists` finds a hidden object**, and `Collection::forget_history_version` says `true` for a hidden version
  that it removed. Both said there was none. When the listing doesn't show a key with a `/`, `object_exists` now reads it
  too, on any store: one more `GET` for an absent object, for which the credentials need read access, and an error if
  that read fails.
- `claim_op` of a hashed index whose root is a single part ending in `.json`, such as `users.json`, is no longer refused.
- Known limits, left for 0.9.0, found by reading the code and not reproduced: a few rare cases of sharded index
  rebalances, `clear_unhashed` and `IndexHasher` don't see hidden objects, and can end a rebalance, drop an epoch record,
  replace a lost secret or report complete too early. See
  [the list](docs/wiki/configuration-and-backends.md#looking-for-hidden-entries).

### Indexes

- **`clear_unhashed` counts a damaged entry of an earlier hash secret as one that may hold the same as the others.** It
  left them out of the comparison by number of the entries that don't say their value, so one that the index didn't have
  could pass for present and be deleted. Those that may be missing now stay, in `missing`. The damaged ones were in
  `skipped` already: with them repaired or deleted, the next run compares the rest again.

### Spool

- Sealing a set-aside write again (`key_rotation::reencrypt`, and `compat::apply` with `Step::ResealOlderFormats`,
  as run by `s3db-inspect compat apply --spool`) no longer hands its file to the user who runs it: run as `root`, it
  left the application unable to read it. On Unix the new file keeps the owner, the group and the owner's permissions
  of the old one. Where they can't be kept the call fails and that file is left as it was. A file already taken over
  has to be given back by hand (`chown`).

### Downloads

- **A dropped or failed `get_stream` no longer touches the destination.** The `files`, `redb`, `s3` and `r2` drivers
  wrote into it: a call cancelled by a timeout could go on to truncate or overwrite what a retry to the same path had
  downloaded, and a failed one left part of an object there. The object now goes to a `.s3db-download-*` file next to
  the destination, renamed over it once whole.
  - The destination's directory has to accept new files, and have room for the object while the old file is there.
  - A replaced file keeps its permissions (the `files` driver still gives it those of the stored file) and, on Unix,
    its owner and group as far as the process may set them, but not its hard links, ACLs or other extended attributes.
    Links are followed.
  - A handle already open on the destination keeps the old file and its content: open it again to read the new one.
  - Pipes, devices, open descriptors by name (`/dev/stdout`, `/dev/fd/N`, `/proc/self/fd/N`) and, on Linux, files that
    are a mount point themselves are written to directly as before, without this protection.
  - A process killed during a download leaves its `.s3db-download-*` file. s3db never removes one, as it can't tell it
    from a download still running: delete them when nothing is downloading into that directory.
  - The `.s3db-download-*` file is never open to more users than the finished one, from its creation on. With `files`
    that is the stored file's mode, 0600 unless you changed it, also while an existing file is being replaced.
  - `files`: a destination directory that isn't there is still `ErrorKind::NotFound`, and the message now names the
    destination instead of the key.

### Local drivers

- `files`: a listing under a prefix with a `.` directory, such as `dir/./`, gave stored files back under that spelling
  (`dir/./b` for `dir/b`), and `object_exists` took such an alias for a stored key. Those listings are now empty, as on
  the other drivers. Data that release 0.6.3 or older wrote under such a key is listed under its plain spelling only.
- `redb`: on 32-bit targets, `get_range` with an offset or end over 4 GiB was cut to its low half, giving the wrong bytes
  or panicking. It fails with `ErrorKind::InvalidInput`, as `files` does, and so does an offset and length that overflow
  on any target.

### LSM tables

- A manifest whose flush count has no successor (forged or damaged) is refused with `ErrorKind::Corrupt`. The next
  flush overflowed on it: a panic in debug builds, and a count back at zero in release ones.
- On 32-bit targets, a damaged or forged length in an SSTable is refused with `ErrorKind::Corrupt`. The bloom filter
  and block lengths could overflow (a panic), and a footer length over 4 GiB was cut to its low half. A value length
  near 4 GiB in a local log could overflow too (a panic in debug builds).
- `s3db-inspect verify`: on 32-bit targets, a forged block length in an SSTable could overflow (a panic in debug
  builds). The block is reported as cut short.
- **A log left by v0.4.0 or older is refused with encryption disabled too when a row in it passes for a sealed
  record.** Past about 1.5 KB, a row with the right bytes could be read as one, and the table opened with other rows
  than the ones written. The log is refused with `ErrorKind::Corrupt` and kept.
  - Without encryption nothing in the file proves which of the two formats it has, so two cases remain. A log cut short
    in its first write, or whose rows were made to pass for sealed records right up to its end, is still read as a
    sealed one. And a log begun by v0.4.1 to v0.7.1 that a crash cut short can be refused, if by chance it also reads as
    a clear one. That takes certain sizes of the first row, and with them happens to about one log in 30,000, or one in
    256 at worst.
- **A directory created for an LSM log is synced before it is used.** `Table::open` synced the missing parents of the
  log only after creating them all, and never again: after a sync that failed, or a process that died in between, the
  next open took them as they were, and a power loss could take the log with its acknowledged writes. Each directory is
  now synced before the next is created, and one that can't be synced is removed and the open fails.

### Upgrade check

- `compat::check` reports a record under `.conf/txn-update/` that `recover_stale_updates` would refuse, one that is
  not what its key says or can't be decoded, as `UnreadableRecords`. It was `UnfinishedUpdates`, whose advice was to
  run that recovery. Such a record is no longer a blocker for `compat::apply`.

### Garbage collection

- `gc::sweep` counts in `history_times_newer_format` the time of an archived version that a newer version of s3db wrote
  while the sweep was removing it, also if that was the second of the two times of one version. It stayed, and the
  report could be complete. One that can't be read by then for being damaged, or sealed under another key, counts in
  `history_times_unreadable`.
- `gc::sweep` counts in those two fields the second time of a version that it prunes by the first, when it can't read that
  second one. It only did so in the next sweep.
- `gc::sweep` also counts such a time when it was written just before its request to remove the earlier one failed, or
  for a version that had none or was brought back during the sweep. That only showed in the next one.
- On stores without conditional deletes (R2, MinIO), `gc::sweep` and `Collection::forget_history_version` no longer
  delete the time of an archived version that a newer version of s3db has just written. The sweep did if an earlier one
  had begun to remove that time and failed, or if the version had two.
- `gc::sweep` returns the error when the store fails to give the tombstone of an earlier delete, as it did for that of
  the last one. The rest of the sweep still runs. Before, nothing told of it, and the report could be complete.
- `GcReport::unreadable` has the record that keeps an unconfirmed delete from being finished: that of what a migration or
  `reencrypt` rewrote, damaged or written by a newer version of s3db, or a newer version's of when the entry was created
  or archived. Until now such a delete only counted in `tombstones_retried`, sweep after sweep, and nothing in the
  report said why.
- `gc::sweep` no longer stops halfway when a delete is finished and that can't be recorded. If the store fails to write
  or remove the tombstone, the delete counts in `tombstones_retried` and not in `tombstones_purged_now`, and the next
  sweep records it. If a newer version of s3db has just written the tombstone, it is in `GcReport::unreadable`. If the
  store fails to give one that somebody else has just written, the sweep returns that error, once it is over.
- With `history_max_age`, `gc::sweep` returns the error when the store fails to give the time of an archived version that
  is already gone, or to say that the version is. The rest of the sweep still runs. Before, it only showed in the log,
  and the report could be complete.
- A tombstone that a newer version of s3db writes exactly while `gc::sweep` removes it for its age, or for a later
  delete, is no longer deleted. It stays and is in `GcReport::unreadable`, as any other of a newer version.
  `Collection::restore`, `Collection::forget_tombstone` and `restore_collection` leave it too, and fail with
  `ErrorKind::Config` if it is that of the last delete. The two that restore have brought the entry back by then.
- The tombstone of an earlier delete that a newer version of s3db wrote is no longer deleted by a later
  `Collection::delete`, `delete_without_archive`, `restore` or `forget_tombstone`, nor by `restore_collection`.
  - Restoring brings the entry back and also leaves the tombstone of the last delete, as purged, so `list_tombstones`
    still has the name. Without it, `list_tombstones` and backups of the whole collection would fail.
    `restore_collection` failed with `ErrorKind::Config` over such an entry, and now restores it.
  - `forget_tombstone` returns `Ok(false)` and removes nothing: call it, or sweep, with the newer version.
  - A delete takes one more read for each earlier tombstone of the name, and removes them one by one.

### Expiry

- An expiry cancelled or changed exactly while `compat::apply` with `Step::MoveTimes` copied it no longer comes back if
  that run died right after the copy. `expiry_of` went on giving the old deadline, and `expire_due` could delete the
  entry when it came. Now `expiry_of` and backups ignore such a copy, and `expire_due` finishes the move before it
  decides. Copies that earlier runs left are covered too.
- Restoring a backup gives a deleted entry its deadline back also where such a copy is left. The copy passed for a
  deadline the collection had, so the one in the backup was skipped and the entry, once restored, never expired.
- `clear_expiry` cancels a deadline that was set exactly while `Step::MoveTimes` copied the record of a cancelled one, if
  that run died right after the copy. It returned `Ok` without cancelling anything, and `expire_due` deleted the entry.
- `set_expiry` and `clear_expiry` finish the move of a deadline that `Step::MoveTimes` has only copied before they change
  it. Going by the copy, they returned `Ok` while an `expire_due` that had begun before it was made went on to delete the
  entry, or failed with "an expiry sweep is currently purging this entry" when that sweep had already given up.
- Restoring a backup over such a copy that is damaged no longer lets the old deadline come back. With no deadline in the
  backup it did at once, otherwise when the restored one was cancelled, and `expire_due` could delete the entry.

### REST browser

- `GET /collections` no longer lists index roots such as `users.index`: names ending in `.index` with no
  `<name>/<entry>.json` directly under them. A collection so named whose entry names all contain `/`, or that uses hash
  prefixes, is left out too; reading it by name works as before.
- `GET /collections/{name}/{entry}` converts stored strings without an internal `expect`. No stored value was found
  to reach it, so responses don't change.
- `GET /collections/{name}/{entry}` no longer drops map entries whose keys read the same as text, such as the integer
  `1` and the string `"1"`: only one of them was in the answer. The others are now there as `"1 <2>"`, `"1 <3>"` and so
  on. Maps without such keys are answered as before.

## v0.8.0 - 2026-12-27

Coming from 0.7.1? [Upgrading to 0.8.0](docs/upgrading/0.8.0.md) lists every breaking change, by area. From 0.6.x or
0.7.0, start at [its section for you](docs/upgrading/0.8.0.md#coming-from-061-to-070).

### Licence

- The three crates are now under MPL-2.0 instead of AGPL-3.0-or-later. A program that
  uses them may be closed source; if you change their files and distribute the result,
  those files stay under the MPL. Versions up to 0.7.1 stay under the AGPL.

### Breaking changes

For whoever comes from 0.7.1, in this order: what to do before upgrading, what changes in
the bucket and how to go back, what no longer compiles, and what compiles but behaves
differently. The sections further down give the detail.

#### Before you upgrade

1. **Stop every process of 0.7.x before the first write of this release**, sweeps
   included, and every one that shares a spool directory. A `gc::sweep` of 0.7.x doesn't
   find the new tombstones, ignores what `migrate` and `reencrypt` record about their
   rewrites (so it can record a pending delete as done) and takes the time this release
   gives an archived version that had none for 1970, pruning it at once. Its `expire_due`
   doesn't see the new deadlines. A `recover_pending` of 0.7.x still delivers what had
   returned an error, a change of `.conf/encryption.json` included. Its transactions don't see
   the locks of long keys, and its LSM writers don't notice this release's.
   - With `CipherAlgorithm::Aes256Gcm`, upgrade the read-only processes first: they can't
     read what this release writes until they are upgraded. Then stop all the old
     writers and start the new ones.
2. Run `recover_stale_updates` with 0.7.x if you use `run_update` with keys longer than 187 bytes.
3. Don't try to empty the spool with 0.7.x first. After upgrading, run
   `SpooledBackend::recover_pending` with 0.8.0, before `sweep_orphan_parts`,
   `sweep_all_orphan_parts` or `abandon_migration`: it delivers what 0.7.x queued, drops
   the failed changes of state it can tell apart (see Security) and sets aside what can
   never be stored.
4. Flush, with the old release, any LSM table whose local log was written by v0.4.0 or
   older: this release refuses such a log.
5. Finish, with the release that began it, a migration of v0.6.3 or older that was left
   unfinished.
6. Rename the keys of your config files (table below), and decide on the new defaults:
   history is kept and grows without bound, expired entries are kept (`soft`), and the
   cache is bounded.
7. On R2 and MinIO, look for the deletes that 0.7.x refused (`list_tombstones`, `Pending`):
   the first `gc::sweep` of this release carries them out if the entry hasn't been written
   since. `restore` the names you want to keep.
8. If your code builds or matches enum variants with named fields (`EncryptionMode::Enabled`,
   `CacheBacking::Disk`, `BatchOp::Put` and others), change it to their constructors and to
   patterns with `..`: the table is in Compile errors, under "Types and attributes".
9. On MinIO, look for hidden entries before you next forget a key: those with a name such
   as `par.json/kid`, that is, with a part before a `/` that ends in `.json` or in the
   suffix of the collection. MinIO stops listing them once `par` exists, so no backup,
   migration or `reencrypt` has seen them. If a key was forgotten already, they can only
   be opened with a copy of `.conf/encryption.json` from before. Only MinIO's disks tell
   which there are. Give this the directory of the bucket on every drive:

   ```sh
   find /mnt/drive*/my-bucket -name xl.meta -printf '%P\n' | sed 's|/xl.meta$||' | sort -u |
     awk '{ seen[$0] } END { for (key in seen) { above = key
       while (sub("/[^/]*$", "", above)) if (above in seen) { print key; break } } }'
   ```

   Read each entry with its name, write it under another and delete it.

`compat::check` (`s3db-inspect compat check`) reads a bucket, writes nothing and says what
older releases left in it and what that asks for.

#### Storage format changes, and going back to 0.7.x

This release reads buckets, tables, logs, history and deadlines of 0.7.x as they are.
**0.7.x does not read everything this release writes, and there is no tool to convert it
back**:

- **Tombstones**: every delete stores its own, at
  `<prefix>/.deleted/.by-hash/<SHA-256 of the name>/<order>-<random>.json`, instead of all
  those of a name sharing `<prefix>/.deleted/<name>.json`. So a plain delete can't take the
  tombstone of another one, and stores without conditional deletes can remove old ones.
  0.7.x doesn't find them: its `restore` says there is nothing to restore and its
  `gc::sweep` fails when it gets to one that is due. One that it writes after this release
  did counts as older than any new one. Those already there are read as before;
  `compat::apply` moves them with `Step::MoveTombstones` (`move-tombstones`), run by
  default, and there is no way back to the old keys. Backups keep the layout they had. If
  you read `.deleted/` yourself, use `Collection::list_tombstones`.
  Of two deletes of different values of a name that ran at once and both died before
  finishing, `restore` brings back the later one by the clocks of the two machines; both
  values stay in the history.
- **Deadlines**: due markers are at
  `<prefix>/.expiry/<deadline>/.by-hash/<SHA-256 of the name>-<id>.json` instead of
  `<prefix>/.expiry/<deadline>/<name>.json`, with the name in them, and
  `<prefix>/.expiry-at/<name>.json` says which is its own in `due_id`. Those already there
  need no migration. Older releases don't expire an entry whose deadline this one set, and
  their `expire_due` fails once it is due, after expiring what they set themselves. **If
  you go back, stop their sweeps until you have set those deadlines again.** The mark of a
  sweep that is deleting an entry has a new `deadline_ms` in its `claim`. To 0.7.x, the
  record of a cancelled deadline on a store without conditional deletes is a deadline that
  never comes.
- **AES-256-GCM** (only with `CipherAlgorithm::Aes256Gcm`): objects and streams have a new
  format that 0.7.1 and older refuse to open ("unknown cipher algorithm"), never returning
  wrong data. There is no setting to keep writing the old one. A bucket created by this
  release with AES-256-GCM can't be opened by older ones, and after going back they can't
  read what was written meanwhile. What was written before stays readable and is protected
  when it is next written, or by `compat::apply` with `Step::ResealOlderFormats`.
  XChaCha20-Poly1305 and unencrypted buckets keep their formats. Any upgraded process that
  writes, `gc::sweep` and other maintenance included, counts as a writer.
- **Format numbers**: the crate's own records (transaction records and locks, tombstones,
  migration state, leases, deadlines, creation and archive times, backup and blob
  manifests, restore progress, migration rewrites, shard epochs and LSM manifests) store
  `format: 1` (the new `format: RecordFormat` field of their types); your values don't
  change. Records without a number are read as they were, and 0.7.x ignores the field. A higher number is an error ("written by a newer version of
  s3db") from this release on, never taken for a damaged record to step over, replace or
  delete; 0.7.x has no such check.
- **Migrations**: don't resume with 0.7.1 a migration this release began: it writes the
  cursor back without its new fields.
- **Long transaction keys**: the lock of a `run_update` key longer than 187 bytes is named
  by its SHA-256, to fit the 255 bytes of a path segment. 0.7.x and 0.8.0 don't see each
  other's lock on such keys.
- **LSM local log**: it counts its records. 0.7.x (and any release from v0.4.1 on) refuses
  a log begun by this one ("holds a sealed frame that isn't a valid record"). Before going
  back, flush and close every table and move its log away. A log begun by an older release
  is read as before and stays readable by it until the next flush, or until the table is
  opened with no rows in it.
- **LSM secondary keys with `0x00`**, newly accepted, are stored in a form 0.7.x can't
  read: its `scan` fails over a range holding one.
- **Entries with very long names** can have their creation time, deadline or archive times
  at `.by-hash/` keys or `<version>.time`, and backups can hold long or clashing names at
  `.by-hash/` keys. Older releases don't read them and can't restore such a backup.
- **Hashed indexes** (`Segment::Hashed`, opt-in) live in `<root>/<kind>/.h1/` (`.h1-2/`
  after a rehash), where 0.7.x doesn't look. Once `clear_unhashed` has deleted the old
  entries, going back means building the indexes again.
- **Spool**: writes set aside as impossible go to its `rejected` directory, which 0.7.x
  doesn't look at.
- **Markers** on stores without conditional deletes (R2, MinIO): deleted entries and
  blobs, the keys of an undone transaction, freed locks and released index claims hold the
  20 bytes `s3db deleted object` and a newline, which counts as no object. For 0.7.x the
  object is damaged: it can't read or create such a key. Before going back, stop every
  process and delete the objects with that body.

To go back: stop every process of this release, deliver its queued writes with
`recover_pending`, finish its transactions, migrations and restores, flush and close LSM
tables and move their logs, and then keep the points above in mind. Deletes and deadlines
made by this release stay invisible to 0.7.x.

#### Compile errors

**`#[derive(Entity)]`** generates trait methods instead of inherent ones, so that they no
longer collide with the struct's own. `get`, `put`, `create_op`, `delete`, `list_keys`,
`write_key` and `COLLECTION` are in the new trait `s3db::Entity`; the methods of the
`#[entity(index)]` fields and their `<FIELD>_INDEX` constants are in a trait generated next
to the struct, with its visibility and named after it: `UserIndexes` for `User`.

- Calls stay the same, except `release_<field>`. Where they are made, add
  `use s3db::Entity;` (the same import as the macro's) and, for index methods outside the
  struct's module, `use crate::model::{User, UserIndexes};`.
- **A type named `<Struct>Indexes` already in the same module is now a compile error**
  (for a struct with index fields): rename it. Another imported trait with a `get`, `put`
  or `delete` implemented by the struct can make `User::get` ambiguous: write
  `<User as Entity>::get`.
- The struct has to be `Send` and `Sync`.
- A struct with a method of its own of the same name, which didn't compile, now does, and
  `user.put(...)` is its own: `Entity::put(&user, ...)` is the trait's.
- The crate has to depend on `s3db` under that name: the generated code says `::s3db`. It
  no longer needs `anyhow`, nor `serde` for what is generated.
- `release_<field>` takes the cipher, as in `user.release_email(&backend, &cipher)`, and
  returns `bool`. It used to free the claim without looking at whose it was, so an entity
  whose `claim_<field>` had returned `false` freed the real owner's. It now leaves another
  entity's claim alone and returns `false`. `User::EMAIL_INDEX.release(&backend, raw)`
  still frees it whoever holds it.

**Collections and deletes**

- `Collection::put_versioned` is gone: use `put`, with the same arguments (it keeps
  history, see below). `Collection` has a private field: build it with `new`,
  `new_with_suffix` or `new_owned`, not with a literal.
- `Collection::delete`, `delete_without_archive` and `Entity::delete` return a `PurgeState`
  instead of nothing. A function returning `Result<()>` that ended in
  `USERS.delete(&db, &cipher, "ana").await` now ends in `.await?;` and `Ok(())`. `Purged`
  means no delete is owed; `Pending`, that the entry is gone but the record of its delete
  couldn't be settled, which `gc::sweep` or another call finishes. A delete the backend
  doesn't confirm is still an error.
- `Collection::forget_tombstone` and `forget_history_version` return `bool`, whether they
  removed something, and an error if the delete was refused or not confirmed; they used to
  answer `Ok(())` whatever happened.
- `delete_object` returns `Result<DeleteOutcome>`. After `delete_object(...).await?` the
  key can still be there: it is gone if the outcome's `confirmed` equals its `attempted`
  (`.ensure_complete()?` turns the other case into an error).
- `WriteCoalescer::write` and `flush` are gone. `coalescer.write(key, value)` becomes
  `coalescer.write_confirmed(key, value).await?`, which waits for the value to be stored
  and returns a `Cas` to look at. Nothing is left to flush before exiting. See Security.

**Indexes and atomic writes**

- `SecondaryIndex::release_typed` and `MultiIndex::remove` return `Result<()>`, an error
  meaning that the claim or member may still be there. `try_release_typed` and
  `try_remove` are gone: rename them to the short names, same arguments. To go on ignoring
  a failure, `let _ = index.remove(...).await;`.
- `Segment` and `SecondaryIndex` are no longer `Copy`, because the new `Segment::Hashed`
  holds a secret: use `.clone()` (cheap) and add an arm for `Segment::Hashed(_)` to any
  `match`; a `Segment` can no longer be cast to a number either. `const BY_EMAIL: SecondaryIndex = SecondaryIndex::new(..)` still works.
- `put_with_index` takes what it writes as a `RowPut` and a `PointerPut`:

  ```rust
  // 0.7
  put_with_index(&db, &cipher, &USERS, "ana", &ana, None, &BY_EMAIL, "ana@x.org", &"ana", None).await?;
  // Now
  put_with_index(
      &db,
      &cipher,
      RowPut::new(&USERS, "ana", &ana, None),
      PointerPut::new(&BY_EMAIL, "ana@x.org", &"ana", None),
  )
  .await?;
  ```

**TTL**

- Times and durations are `SystemTime` and `Duration` instead of milliseconds (a TTL given
  to `set_expiry` was a deadline in 1970, and the entry was deleted). `ttl::now_ms` and
  `ExpiryAt` are no longer public.
  - `set_expiry(…, now_ms() + 60_000)` becomes
    `set_expiry(…, SystemTime::now() + Duration::from_secs(60))`, and `set_ttl(…, 60_000)`
    becomes `set_ttl(…, Duration::from_secs(60))`. A deadline you keep in milliseconds is
    `UNIX_EPOCH + Duration::from_millis(ms)`. One before 1970 is an error, and one between
    two milliseconds is rounded up.
  - `expire_due(…, now_ms(), &config)` becomes `expire_due(…, SystemTime::now(), &config)`,
    and `expiry_of` returns `Option<SystemTime>`.
  - For a deadline that never comes, `u64::MAX` until now, use `set_ttl(…, Duration::MAX)`,
    or none at all.

**Blobs**

- `Blob::sweep_orphan_parts` and `sweep_all_orphan_parts` take the minimum age as a
  `Duration` (`60_000` becomes `Duration::from_secs(60)`) and return an error below
  `MIN_ORPHAN_PART_AGE` (60 s), which could remove the parts of an upload in flight.
- `Blob`'s fields are private: set them with `Blob::new`, `with_part_bytes` and
  `with_max_total_bytes`, read them with `prefix()`, `part_bytes()` and `max_total_bytes()`.

**Backups**

- `backup_collection`, `restore_collection`, `backup_blobs` and `restore_blobs` take a
  source and a destination of different types instead of two pairs of backend and cipher,
  and options instead of the `bool`:

  ```rust
  // 0.7
  backup_collection(&live, &cipher, &bucket, &bucket_cipher, &USERS, "daily", true).await?;
  restore_collection(&bucket, &bucket_cipher, &live, &cipher, &USERS, "daily").await?;
  // Now
  backup_collection(
      Source::new(&live, &cipher),
      Destination::new(&bucket, &bucket_cipher),
      &USERS,
      "daily",
      BackupOptions::default(),
  )
  .await?;
  restore_collection(
      Source::new(&bucket, &bucket_cipher),
      Destination::new(&live, &cipher),
      &USERS,
      "daily",
      RestoreOptions::default(),
  )
  .await?;
  ```

  `include_tombstones: false` is `BackupOptions::default().without_tombstones()`. The two
  for blobs take a `BlobSource`, made from the same `&Arc`s as before; `restore_blobs` takes
  `RestoreOptions` too and `backup_blobs` takes no options.
- `restore_collection` returns a `RestoreReport` instead of the `BackupManifest`, which is
  its `manifest` field. `undated_versions` counts the archived versions whose time the
  backup has lost to damage.
- `BackupManifest` has a new field, `kind`: `Some(BackupKind::Collection)` or
  `Some(BackupKind::Blobs)`, and `None` in a backup of 0.7.x or earlier.

**Maintenance, migrations and snapshots**

- `run_update`'s `UpdateReport` has `state: UpdateState` (`NotApplied`, `Applied`,
  `Unfinished`) in place of `applied: bool`: use `is_committed()` where `applied` was read.
  A transaction that committed and couldn't write every key returns `Unfinished` instead of
  an error, which invited running it again.
- `count_prefix` returns `PrefixUsage { objects, bytes }` instead of a pair:
  `let PrefixUsage { objects, bytes } = count_prefix(..).await?;`, and `.0`, `.1` become
  `.objects`, `.bytes`.
- `migrate_entries` and `migrate_history` take `&dyn Backend` and `&Cipher` instead of
  `&Arc`s (pass `backend.as_ref()` for an `Arc<dyn Backend>`), and `migrate_entries` no
  longer asks for an `Old` that is `Send + 'static`.
- `ReadSnapshot::close` takes the snapshot by value and returns `Result<()>`, an error if
  the lease's delete failed or wasn't confirmed. `let _ = snapshot.close(&backend).await;`
  leaves the lease to expire.
- `GcReport`, `SweepReport`, `ExpiryReport` and `MaintenanceReport` are no longer `Copy`.
  `spool::RecoveryReport` has new fields and is `#[non_exhaustive]`.

**LSM tables**

- `Table::open` and `SecondaryLsmIndex::open` take a second argument, `WriterAccess`, that
  says what keeps a second writer off the table, since two of them silently corrupt it.
  `TableConfig::lease` and `TableConfig::with_writer_lease` are gone.
  - `Table::open(config.with_writer_lease(lease))` becomes
    `Table::open(config, WriterAccess::Leased(lease))`.
  - `Table::open(config)` becomes `Table::open(config, WriterAccess::SingleProcess)` if no
    other process can ever write that table. Otherwise acquire a `WriterLease`, a different
    one for each table and index, and renew it on a timer with `Table::renew_lease`.
  - `open_read_only` doesn't change.
- `Table::open` and `SecondaryLsmIndex::open` take a third argument, `Acknowledge`, that
  says what the `Ok` of a `put`, `put_typed` or `delete` promises. There is no default:
  - `Acknowledge::InLocalLog` is what 0.7.x does. The write is on the local disk, and
    losing the machine before the next flush loses it.
  - `Acknowledge::InBucket` returns once the write is published in the bucket (see New
    APIs for what it costs).
- `WriterLease` is no longer `Clone`: renew the lease of an open table with
  `Table::renew_lease`. If `Table::open` fails, acquire the lease again: the same holder id
  gets it at once.
- The `wal` module is gone (`put_cas_with_wal`, deprecated since v0.6.0, and
  `recover_stale`): use `SpooledBackend`, which `build_resilient_backend` already adds, or
  `Backend::put_cas`. If you ever called `put_cas_with_wal`, its leftover records are under
  `.conf/wal/`, nothing reads them, and `compat::apply` with `Step::RemoveWalRecords`
  removes them (`delete_prefix` refuses anything under `.conf/`).
- `Manifest`, `ManifestEntry`, `Generation`, the `lsm::manifest` module, `Memtable`,
  `lsm::Wal`, `lsm::sstable::build` and `SSTableMeta` are no longer exported: `Table` is
  the way to read and write a table. `lsm::sstable::BlockIndexEntry` stays.
- `TableLocation::backend_id` is a `String`; `TableLocation::with_backend_id` and
  `BackendRegistry::register` take anything that converts into one. Borrow the field where
  you need a `&str`.

**Types and attributes**

- `EncryptionConfig`, `KeyMaterial` and `ShardEpoch` are no longer exported: they are the
  stored form of `.conf/encryption.json` and `.shard-epoch.json`, and no public function
  took or returned them.
- The public types are `#[non_exhaustive]`:
  - A `match` on one of these enums needs a `_ =>` arm: `BackendConfig`, `LocalEngine`,
    `CipherAlgorithm`, `EncryptionMode`, `CompressionStrategy`, `CacheBacking`,
    `BootstrapPolicy`, `MigrationOutcome`, `Value`, `ValueKind`, `Predicate`, `MemValue`,
    `Update`, `PurgeState`, `KeyEntropy`, `Segment`, `BatchOp`, `BatchOutcome`,
    `BackupConsistency`, `RestorePhase`, `LocalBackend`, `Rewrite` and `WriterAccess`. `Cas` stays closed.
    Building their variants doesn't change, except those with named fields:
  - The variants with named fields can no longer be written as literals, and a pattern on
    one needs `..`. Their fields can still be read. Build them with:

    | Variant | Build it with |
    |---|---|
    | `BatchOp::Put`, `BatchOp::Delete` | `BatchOp::put(key, body, expected_etag)`, `BatchOp::delete(key)` |
    | `EncryptionMode::Enabled` | `EncryptionMode::enabled(algorithm)` |
    | `CompressionStrategy::Auto` | `CompressionStrategy::auto(threshold_bytes)` |
    | `CacheBacking::Disk`, `CacheBacking::Redb` | `CacheBacking::disk(dir)`, `CacheBacking::redb(dir)` |
    | `KeyEntropy::HashPrefix` | `KeyEntropy::hash_prefix(buckets)`, or `Collection::with_hash_prefix(buckets)` |

    ```rust
    // Before
    let mode = EncryptionMode::Enabled { algorithm };
    if let BatchOp::Delete { key } = op { remove(key) }
    // Now
    let mode = EncryptionMode::enabled(algorithm);
    if let BatchOp::Delete { key, .. } = op { remove(key) }
    ```

    Reading them from a config file is unchanged.
  - The types you build can no longer be written as struct literals, `..` included. Their
    fields are still public. Use the constructor and set what differs:

    | Type | Build it with |
    |---|---|
    | `S3Params` | `S3Params::new(bucket, access_key_id, secret_access_key)`, then set `region`, `endpoint_url`, `path_style`, `allow_insecure_http` |
    | `R2Params` | `R2Params::new(bucket, account_id, access_key_id, secret_access_key)` |
    | `LocalParams` | `LocalParams::new(bucket, engine)` |
    | `ColumnDef` | `ColumnDef::new(name, kind)` |
    | `RowPut`, `PointerPut` | `RowPut::new(collection, name, value, expected_etag)`, `PointerPut::new(index, raw, pointer, expected_etag)` |
    | `ChangeEvent` (to test a `ChangePublisher` of your own) | `ChangeEvent::new(key, value)` |
    | `UpdateOp`, `TxnOp` | `UpdateOp::create`, `UpdateOp::update`, `TxnOp::create`, as since 0.7.0 |
    | `MemoryBudget` | `MemoryBudget::new(max_buffer_bytes)` |
    | `ListPage`, `DeleteOutcome` (in a `Backend` of your own) | `ListPage::new(entries, next_after)`, `DeleteOutcome::new(attempted, confirmed)` |
    | `ResilienceConfig`, `CircuitBreakerConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig` | `Default::default()`, then set fields |
    | `TableConfig`, `TableLocation`, `Schema`, `Singleton`, `SecondaryIndex`, `MultiIndex` | their `new`, as before |

    So `GcConfig { history_max_age: Some(age), ..Default::default() }` becomes
    `let mut gc = GcConfig::default(); gc.history_max_age = Some(age);` (or
    `GcConfig::default().with_history_max_age(Some(age))`). Reading them from a config
    file is unchanged.
  - The types the crate hands back can't be built or destructured without `..` either:
    every `*Report`, `ReindexConflict`, `PrefixUsage`, `Tombstone`, `AppliedMigration`,
    `PendingRewrite`, `InProgress`, `SchemaState`, `BlobManifest`, `BackupManifest`,
    `RestoreProgress`, `SnapshotLease`, `LeaseRecord`, `FlushedSSTable`, `ColumnStats`,
    `BlockIndexEntry` and `ResilientBackend`. Read their fields; a test that needs one
    starts from `Default::default()`, which `BlockIndexEntry`, `FlushedSSTable`,
    `ReindexConflict` and `ResilientBackend` don't have.
- Dropping a `Cas`, a `DeleteOutcome`, an `UpdateReport`, a `MigrationReport`, a
  `RecoveryReport`, a `SweepReport`, a `GcReport`, an `ExpiryReport`, a `MaintenanceReport`
  or a `ReindexReport` is a warning (`#[must_use]`), an error under
  `-D warnings`: `put_cas(..).await?;` hid a `Conflict`. Look at the value, or write
  `let _ = ...;` where it really doesn't matter.

#### Behaviour changes

These compile and then do something else. Check each one that applies.

**On MinIO**

- `key_rotation::forget_key` always refuses, with `ErrorKind::Refused`. Run
  `scan_key_usage`, look for hidden entries (point 9 of "Before you upgrade") and call
  `forget_key_unchecked`.
- New entries, blobs and index members with a name such as `par.json/kid` are refused, and
  so is every new entry of a collection or blob whose prefix has a part, other than its
  first, ending in `.json` or in the suffix of the collection (`packages/tsconfig.json`,
  `users/bob.json`). See Security for both, and
  [which names](docs/upgrading/0.8.0.md#names-and-prefixes-refused-on-minio).

**Failed writes, sweeps and stores without conditional deletes**

- Failed changes of state are no longer queued in the spool: `delete`, the TTL calls, `Blob::put`,
  migrations, backups, restores and every change of `.conf/encryption.json`, among others. Call them
  again after an error, and after a failed key or passphrase change keep both passphrases until the
  bucket has opened with one. See Security.
- `gc::sweep` with `history_max_age` also prunes archived versions that have no time record.
- On a store without conditional deletes (R2, MinIO) old tombstones are now removed, so `restore`
  no longer works after `tombstone_purge_age`. Entries and blobs can be deleted there, and
  a `ShardedIndex` rebalanced: see Security and Indexes.

**Binaries and local engines**

- `s3db-inspect` needs `--unencrypted` to open a bucket without `.conf/encryption.json`, and
  `s3db-local-migrate` migrates nothing if any key can't be read.
- The `files` and `redb` engines refuse some cases they accepted before. See Backends.

**Configuration and defaults**

- The duration keys are named after their unit, and the config types reject keys they
  don't know instead of ignoring them. The values are still milliseconds, the Rust fields
  keep their names and nothing stored in the bucket changes.

  | Section | Old key | New key |
  |---|---|---|
  | `GcConfig` | `tombstone_retry_age` | `tombstone_retry_age_ms` |
  | `GcConfig` | `tombstone_purge_age` | `tombstone_purge_age_ms` |
  | `GcConfig` | `history_max_age` | `history_max_age_ms` |
  | `ResilienceConfig` | `base_backoff` | `base_backoff_ms` |
  | `CircuitBreakerConfig` | `open_duration` | `open_duration_ms` |
  | `CacheConfig` | `ttl` | `ttl_ms` |

  An old name is now an error, as is any other unknown key, in `GcConfig`, `ExpiryConfig`,
  `ResilienceConfig`, `CircuitBreakerConfig`, `CacheConfig`, `CacheBacking`,
  `LsmMaintenanceConfig`, `MemoryBudget`, `BackendConfig` (and so the `--config` file of
  `s3db-inspect`), `S3Params`, `R2Params`, `LocalParams`, `EncryptionMode` and
  `CompressionStrategy`. A `BackendConfig` flattened into your own struct gets every key
  that struct doesn't name, so it now refuses them; don't flatten a second catch-all next
  to it. `compat::config::upgrade_tree` and `s3db-inspect compat config` rename them.
- `CacheConfig::max_bytes` defaults to 256 MiB instead of no limit, which let a full cache
  take about 2.5 GiB. Set it to keep more, or to `None` (`null`) for no limit.

**History and expiry**

- `Collection::put` and `update` (and `Entity::put`) and `put_with_index` always keep
  history: the value they replace is archived first, for `ReadSnapshot`, `list_versions`
  and `get_version`, and creations record their time. Transactions (`txn::run`,
  `run_update`, `commit_batch`) and `Singleton` keep none, as before.
  - **History grows without bound by default**: one object with the whole old value, plus a
    small record, per overwrite. `GcConfig::history_max_age` is still `None`: set it and
    run `gc::sweep`, or add `.without_history()` to the collection
    (`#[entity(collection = "…", without_history)]`).
  - Each overwrite makes two more reads and two more writes, and each creation one more
    write. For counters and other values rewritten all the time use `without_history()`,
    which keeps `put` and `update` as in 0.7.x. Every process writing to the collection
    has to use it.
  - An overwrite is now an error, with nothing written, if the old value can't be archived,
    one that can't be decrypted included: overwrite it through `without_history()`. During
    an outage `SpooledBackend` queues creations but no longer overwrites, which fail
    before they are sent: retry them.
  - Replaced values now outlive the entry, also after `delete_without_archive` or an
    expiry that isn't `soft`. Where they must not, use `without_history()`, or remove them
    with `forget_history_version` or `forget_deleted_history`.
  - `migrate_entries` leaves archives in the old shape, so collections that had none may
    now need `migrate_history` too.
- `ExpiryConfig::soft` is `true` by default, also where a config file leaves it out: an
  expired entry can be brought back with `Collection::restore`. The value stays in the
  bucket until `GcConfig::history_max_age` prunes it, never unless you set it. To delete
  expired values for good, as before, pass `ExpiryConfig { soft: false }` as
  `ExpiryConfig::default().with_soft(false)` (`soft = false` in a config file), above all
  if they must not outlive their deadline.

**Errors that are now in a report: a `?` no longer notices them**

- `reindex`, on every kind of index, returns `Ok` when it finds damaged objects. What was
  indexed stays in the counts and the damaged objects are in `ReindexReport::unreadable`,
  each an `UnreadableObject` with its `key`, `kind` and the error as text. **Check
  `is_complete`**: until it is `true`, somebody else can claim a value that an entry has.
  The store failing is still an error, and so is a `ShardedIndex` whose layout record is
  damaged.
- `gc::sweep` and `MaintenanceScanner::run` return `Ok` when they find damaged objects, so
  what they did isn't lost. The tombstones and entries they couldn't read are in
  `GcReport::unreadable` (those of a newer version with `ErrorKind::Config`). **Check
  `is_complete` of `GcReport` or `MaintenanceReport`**: it is `false` if anything couldn't
  be read or finished. The store failing is still an error.
- `expire_due` returns its report also when some entries couldn't be expired, in
  `ExpiryReport::failures`, each with its name and error, and `MaintenanceScanner::run`
  goes on with garbage collection and the other collections. **Check `failures`**: `Err`
  is left for due markers that can't be listed.
- `Blob::sweep_all_orphan_parts` returns `Ok` when it finds a manifest that can't be read,
  or an object among the parts under a name no blob can have; it used to stop there, in
  every sweep. They are in `SweepReport::unreadable` (`Config` for a newer version,
  `Refused` for a key the store can't hold) and no part of those blobs is deleted.
  **Check `SweepReport::is_complete`.** `sweep_orphan_parts`, of one blob, still fails.
- `compat::apply`: a damaged tombstone no longer makes `Step::SettleDeletes` `Failed`; it is
  `Done` and the tombstone is in `ApplyReport::unmigrated`.

**Calls that now fail or do less**

- `restore_collection` and `restore_blobs` refuse a destination that already holds entries,
  before writing anything; they used to write over them. To keep doing that, pass
  `RestoreOptions::default().on_existing(OnExisting::Overwrite)`. An interrupted restore,
  one begun by 0.7.x included, is still finished by running it again, whatever the options.
  `restore_blobs` has no cursor: it goes on if the blobs already there are the same as in
  the backup. After `abandon_restore`, restoring another backup needs `Overwrite`.
- `ReadSnapshot::get` is an error (`Conflict`) once the snapshot's `max_duration` is over,
  also if that happens during the read; a newer value could come back as the snapshot's.
  Open a new snapshot.
- `key_rotation::forget_key` returns `ErrorKind::Conflict` while the spool of the backend it
  gets has writes queued, or files it can't look into (open elsewhere, or changed less than
  a minute ago). Run `recover_pending` first, and stop the other processes that share the
  spool directory. `forget_key_unchecked` checks nothing.
- **A `Backend` of your own that wraps another** should forward the new
  `Backend::as_spool` (`self.inner.as_spool()`): the provided `None` hides the spool, and
  `forget_key` can then drop a key that a queued file needs. `put_stream` and `get_stream`
  now have a body that fails: a wrapper has to forward them too, since leaving them out
  compiles and hides that the inner one can stream.
- LSM tables, `WriterAccess::SingleProcess`: opening fails while another writer holds a
  live lease on the table, or if the lease can't be read (release it with
  `Table::release_lease` or wait out its TTL). And such a writer is replaced by whoever
  opens the table after it: its next `flush` or `renew_lease` fails with `Conflict` and
  publishes nothing, the handle refuses writes from then on, and its log is refused at
  `Table::open` (`Table::read_log` returns its rows). Flush before moving a table to
  another host or `wal_path`. Opening writes `{root}/WRITER-LEASE.json` twice and
  `{root}/MANIFEST.json` once, and each flush and `renew_lease` reads the first once.
- LSM tables, `WriterAccess::Leased`: the same goes for a holder whose lease was taken over.
  Its next `flush`, `compact` or `renew_lease` fails with `Conflict`, where a flush or a
  compaction could go through until it noticed (see Security). Handle that error: the rows it
  acknowledged since its last flush are only in its log, and `Table::read_log` returns them.
- LSM tables: opening one to write stores `{root}/MANIFEST.json` even if it was never
  flushed, listing nothing.
- LSM tables: `Table::open` fails with `ErrorKind::Corrupt` if acknowledged writes are
  missing at the end of the local log, where it used to open without them (a log cut in the
  middle of an acknowledged record included; a write interrupted by a crash is still
  dropped). A disk or virtual machine that confirms writes it doesn't keep can now stop a
  table from opening after a power loss. `Table::salvage_log` returns the rows still
  there, and `TableConfig::accept_lost_records` (off) opens without what is missing. Not
  detected: the loss of only the last write if the power went right after it, a log
  emptied, deleted or cut within its first bytes, and an older copy of the whole file.
- Errors and logs no longer quote stored values (see Security): anything that matched on
  that text stops matching. Many errors also have a more precise `ErrorKind` than before.

**Smaller changes**

- Data that another could have planted is now `ErrorKind::Corrupt` (see Security): a blob
  manifest naming the parts of another blob, an LSM manifest listing anything but its own
  SSTables (a table copied to another root without encryption needs the keys in its
  manifest changed to its own) and a `.conf/txn-update/` record of another transaction.
- `Backend::get_range` of length zero is an empty result on `s3`/`r2` too, and the `redb`
  engine answers `NotFound` for a missing key. The `files` engine answers `Refused` to a
  write over a directory or below a stored object.
- `RetryBackend`: a retried `delete_cas` whose outcome can't be read back is an error, no
  longer `Cas::Conflict`.
- The REST browser answers 400, 404, 409 or 503 where it answered 500.
- `s3db-local-migrate --dry-run` reads every object and fails if one can't be read.

### Security

- `files` engine: a call dropped halfway (a timeout, a `select!`, a client that hangs up)
  could lose a value that another one had stored and been told so. Its last step still ran,
  without the lock:
  - After a dropped `delete` or `delete_cas` that removed the object stored meanwhile.
  - After a dropped creation of `a/b` it could make the directory `a` when a `run_update`
    had just committed a value for `a`, which could then never be written there.
  - Now a step that has begun ends under its lock, whatever becomes of the call. So a
    dropped call either did nothing or did all of it.

- `files` engine: a value could be replaced by a writer that had never seen it, without a
  `Cas::Conflict`. A `put_cas` or `put_stream` that was dropped halfway, failed (a full
  disk) or died with its process could leave the new value under the etag of the old one.
  The etag now changes before the value, so what such a write can leave is the old value
  under a new etag. Whoever holds the old etag then gets a `Cas::Conflict` though nothing
  was written, and has to read again.
  - A creation cut off there leaves nothing to be read, where it could leave its value
    without a version counter.
  - An object that 0.7.x already left like that can't be told from the others.

- `files`, `redb` and the write spool: a power loss could take a write that had been
  confirmed, if it was among the first in a new directory: a new bucket, a new spool, or
  the first keys below a new `a/`. The contents were synced to disk, but not the name of
  the directory, nor that of the database file. Both are now, before the write is confirmed.
  - If the directory above a new bucket or spool can be written but not read (mode `0300`),
    that can't be done, and creating it is an error. Create the directory yourself.

- `files` engine: calls could hang for good, neither stored nor failed, with more of them
  waiting for one key than the runtime has blocking threads (512 unless you set
  `max_blocking_threads`). Deletes, and writes of any key that need the bucket's own lock,
  could do it too. Each held a thread that whoever had the lock needed to finish. Waiting
  takes none now, and the calls of one backend get the lock of a key in the order they came.

- MinIO: an entry could be lost for good, without a warning, by rotating the key. MinIO
  stores an object below another one's key (`par.json/kid.json` next to `par.json`,
  whichever came first) and leaves it out of every listing. `reencrypt` said it was
  complete, `forget_key` dropped the key that entry needed, and backups and migrations
  were without it. Whoever can choose names could bring it about. On a store that does this:
  - Creating an entry whose name has a part before a `/` that ends in `.json`, or in the
    suffix of its collection, is `ErrorKind::Refused`, and writes nothing. So is a restore
    with such a name, a blob, a member of a `MultiIndex` and a transaction that creates
    one, and any new entry of a collection or blob whose prefix has such a part other than
    its first.
    Entries already stored can still be read, overwritten and deleted.
  - `forget_key` is `ErrorKind::Refused`, as nothing can tell whether the bucket has such
    entries from before. `forget_key_unchecked` is the way out, once you have looked.
  - `reencrypt`, `backup_collection`, `backup_blobs`, `migrate_entries` and
    `migrate_history` log a warning. A backup kept there has such names at `.by-hash/` keys.
  - Whether a store does this is found out by trying, once per backend, with five requests
    under `.conf/s3-delete-probe/`. If that fails, so does what needed to know, except that
    the calls that only warn go on. Other stores aren't affected, apart from those requests.
  - Not covered: keys written directly with `Backend::put_cas`, `put_json` or a
    `WriteCoalescer`. See [keys on MinIO and RustFS](docs/wiki/configuration-and-backends.md#minio-and-rustfs-through-s3).

- LSM tables: with two hosts whose clocks disagreed, or a lease holder whose clock was set
  back, an older row could end up over a newer one for good, with both flushes returning
  `Ok`. The other host took the lease for expired and opened the table, the first went on
  writing, and whoever flushed last won. What decides now is the store: opening a table to
  write stores the new writer in the manifest, with a conditional write, before it
  acknowledges anything, and from then on no flush or compaction of an earlier writer is
  accepted. It fails with `ErrorKind::Conflict`, its rows stay in its log
  (`Table::read_log`), and `Table::open` refuses that log, also if
  `{root}/WRITER-LEASE.json` was deleted meanwhile.
  - Costs one more write each time a table is opened to write. A flush costs the same.
  - The storage format is the same. Processes of v0.7.x don't shut anyone out when they
    open a table, so stop them all first, as "Before you upgrade" says.
  - A log with rows from v0.7.x is refused if a writer replaced before it flushed after it,
    which used to put the log's rows on top. Nothing says which are newer.

- LSM tables: `Table::scan`, `scan_typed`, `scan_typed_where`, and the `scan` and `lookup`
  of a `SecondaryLsmIndex`, could mix two moments if a flush ran while they read: a write
  without an earlier one, or a row that was moved to another key at both. They now return
  the rows of one point in time. A flush that begins while a scan reads the manifest costs
  the scan one more read of it, and after three in a row the next flush waits for that read.
  In a handle that another writer has replaced, a scan over rows it couldn't flush fails
  with `ErrorKind::Conflict` instead of putting them over the later writer's.

- AES-256-GCM: every stored byte is now authenticated. 12 of the 24 bytes stored as
  nonce were neither used nor checked, so whoever controls the storage could change
  them, in objects and in each chunk of a stream, without an error. The contents
  couldn't be read or altered that way, but code that compares stored bytes to
  recognise its own write (the `WriterLease` of an LSM table, withdrawing a
  `ShardedIndex` claim, transaction rollback) could be misled.

- Errors and logs no longer quote the stored value that couldn't be decoded, nor a
  field name found in it (`invalid type: string "…", expected struct User`,
  now `invalid type: string`). Decrypted data could end up in your logs that way: look
  through the ones you keep. They still give the object's key, the kind of problem
  and, for `.conf/encryption.json`, the line and column.
  - The text of an error raised by your own `Deserialize` is replaced too, because it
    may quote the value. A `missing field` keeps the field's name unless that text
    is somewhere in the stored value.
  - `ErrorKind` and downcasting to `rmp_serde::decode::Error` or `serde_json::Error`
    work as before.
  - `SecondaryLsmIndex` no longer quotes a stored key it can't read, which holds the
    indexed value, and `s3db-inspect --config` a credential of the wrong type.

- `Blob`: a manifest that names the parts of another blob as its own is now
  `ErrorKind::Corrupt`, in `get`, `head`, `put`, the orphan sweeps, `backup_blobs` and
  `restore_blobs`. In a bucket without encryption, whoever can write to it could store
  one: `get` of `a` then returned the contents of `a/b`, and the next `put` of `a`
  deleted the parts of `a/b`. `Blob::delete` still removes a blob with such a manifest,
  and leaves the parts of the others.
  - A stray object right under `.parts/a/b/` no longer makes `put`, `delete` or an
    orphan sweep of `a` remove the parts of `a/b`.

- LSM tables: a `{root}/MANIFEST.json` that lists anything but SSTables of its own table
  is now `ErrorKind::Corrupt`, in `Table::open` and in every read, flush and compaction.
  In a bucket without encryption, whoever can write to it could store one: reads of a
  table then returned the rows of another, and its next compaction took them over and
  deleted the SSTables of the other.
  - Without encryption, a table copied to another root along with its manifest did open,
    reading the SSTables of the original, and compacting the copy deleted them. Such a
    copy is refused too: change the keys in its manifest to its own.

- `recover_stale_updates`: a record under `.conf/txn-update/` that says it is of another
  transaction than its key does is now `ErrorKind::Corrupt`, and stays where it is. In a
  bucket without encryption, whoever can write to it could store one: the sweep then
  released the locks of the transaction it named, or deleted its record, and with it
  the values of a committed `run_update` still to be written. The rest of the sweep goes
  on, and each call returns the error until you delete that record, which its message
  names. `txn::recover_stale` never went by that id.

- An orphan sweep can no longer take the parts of a blob that is being written.
  `Blob::put` returned `Cas::Ok` for a blob that nobody could read if the upload took longer
  than the minimum age given to `sweep_orphan_parts` or `sweep_all_orphan_parts`, or if the
  sweeper's clock was ahead of the writer's. The value it had replaced was gone too.
  - Each write now keeps a small object, `<prefix>/.parts/<name>/<generation>/mark`, while it
    lasts. The writer and the sweeps take it from each other with compare-and-swap, whatever
    their clocks say. A `put` whose parts were taken uploads them again, up to three times in
    all, and then fails with `ErrorKind::Conflict`, with the earlier blob still whole.
  - A `Blob::put` makes four more requests, and five when it creates the blob.
  - The parts of a `put` that was cut off just as it replaced a blob stay until that blob is
    written or deleted again, because its manifest might still land. The next sweep after
    that removes them.
  - `SweepReport::unreadable` also has the marks that can't be read, in `sweep_orphan_parts`
    too, and the parts of those writes are kept.
  - Writers of 0.7.x keep no such object: stop them before you sweep with this release, and
    don't sweep with 0.7.x while this one writes.

- `SpooledBackend::recover_pending` delivers the updates queued for one key in the order in
  which they were asked for, so the last one stays. They were replayed in random order: the
  first to land made the others conflict, and those were dropped and counted as `resolved`,
  often with the newest value among them.
  - The order holds between processes that share the spool directory and after a restart, and
    doesn't go by any clock. It is kept in a new `order` directory of the spool: don't delete
    it while anything is queued. Each write through the spool makes one more `fsync`.
  - Nothing queued goes over what anybody else has stored in between, as before.
  - A queued creation never replaces anything, not even another queued one, so a unique index
    claim that was delivered stays with its owner. If its key already has another value, the
    creation is set aside in the `rejected` directory of the spool, with a warning, and
    counted in `RecoveryReport::set_aside`. It was dropped and counted in `resolved`. Compare
    each file with the value stored, and delete it.
  - Writes that 0.7.x left queued are still delivered, before any newer one. If there are two
    of them for one key, nothing says which came first.
  - A write that is dropped because another one got ahead of it is now a warning in the log.
  - A write in conflict stays pending while the directory has a spool file changed less than
    a minute ago, which may hold the reason.

- A write that returned an error and stayed in the spool no longer lands on a key that has
  been written or deleted since through any backend that shares the spool directory. It
  brought back a key that another process had deleted, or one that the caller had written
  again and somebody then deleted. `recover_pending` drops it and counts it in `resolved`.
  - **Known limit, left for 0.9.0:** a creation that was left queued can still bring back a
    key that was deleted meanwhile from another machine, or by a process with another spool
    directory. The store can't tell it from a creation that never arrived. The documentation
    of `spool` lists the cases. A queued update can't do that: it needs the version it was to
    replace.

- A change of `.conf/encryption.json` that returned an error is no longer applied later.
  `key_rotation::rotate`, `forget_key` and `forget_key_unchecked`,
  `bootstrap::change_passphrase` and `migrate_unwrapped_meta`, and the setup of a new
  bucket left their write in the spool (`SpooledBackend`, part of
  `build_resilient_backend` on `s3`/`r2`), and a later `recover_pending` delivered it. The
  bucket then changed its key and passphrase under a caller who had been told that it
  hadn't, who could be locked out, or lost a retired key that was still in use.
  - `recover_pending` drops such a write if v0.7.1 or older left it queued, with a warning
    in the log, and counts it in `resolved`. **Stop every process of those releases that
    shares the spool directory**: they still deliver it. If you missed a rotation or a
    passphrase change after an error, check which passphrase opens the bucket, and make
    the change again if you still want it.
  - After such an error the change may still have been stored, if only the store's answer
    was lost: keep both passphrases until the bucket has opened with one of them.

- Nor is anything else that would harm a caller who was told that it had failed. The spool
  delivered these too, days later if need be. They are no longer queued, so call them again
  after an error:
  - `Collection::delete` and `delete_without_archive`. The tombstone of a delete that said that
    nothing was deleted landed later, and the next `gc::sweep` deleted the entry.
  - `set_expiry`, `set_ttl`, `clear_expiry` and `expire_due`: an entry was deleted at a
    deadline that had failed to be set.
  - `migrate::baseline`, `abandon_migration`, `migrate_entries` and `migrate_history`. After an
    `abandon_migration` that had failed, the next run transformed again the entries already
    migrated.
  - `backup_collection`, `backup_blobs`, `restore_collection` and `restore_blobs`. A failed
    backup became a finished one, and a restore that had never begun was found unfinished, so
    the next one wrote over existing entries without `OnExisting::Overwrite`.
  - `Blob::put`: its manifest could land after `sweep_orphan_parts` had removed its parts, in
    place of a blob that was whole.
  - `ShardedIndex::begin_rebalance` and `complete_rebalance`, the lease, manifest and SSTables
    of an LSM table (a failed `WriterLease::acquire` kept every other writer out until it
    expired), and the values of a `run_update`, which are finished from its record.
  - `recover_pending` drops, as above, the tombstones, deadlines, backups, snapshot leases and
    records of a migration, restore or rebalance that v0.7.1 or older left queued. It can't
    tell the lease and manifest of an LSM table, a blob or an entry rewritten by a migration
    from other entries, and still delivers those. **After the upgrade, run it before
    `sweep_orphan_parts`, `sweep_all_orphan_parts` or `abandon_migration`.**
  - A collection made with `/.schema.json`, `/.restore.json` or `/.shard-epoch.json` for a
    suffix isn't spooled either.

- On stores without conditional deletes (R2, MinIO), a committed write could be deleted by
  the undoing of an earlier one. The key was read and then deleted, so what landed between
  those two requests went with it: the write of a retry of a failed `txn::run`, already
  reported as stored, a claim just made or confirmed in a `SecondaryIndex` or
  `ShardedIndex` while an older one was released, or the lock another `run_update` had just
  taken. Now the object is replaced, on condition that it is the one that was read, by a
  marker that the `s3` and `r2` drivers take for no object.
  - Markers are 20 bytes and stay until their key is created again, at the cost of one
    `PUT` for each release, and of a `HEAD` and a second `PUT` to create over one. Any create
    that conflicts takes one more `HEAD`, on every endpoint. See "Storage format changes".
  - Entries and blobs are deleted that way too, by `Collection::delete`,
    `delete_without_archive`, `retry_pending_purge`, `Blob::delete`, `expire_due` and
    `gc::sweep`. Since v0.7.0 those were an error there. A write that lands meanwhile is
    kept, or archived and deleted in turn.
  - Not covered: a `Backend` of your own that doesn't implement `delete_cas`. Direct calls
    to `Backend::delete_cas` still fail on those endpoints.

- `WriteCoalescer::write` returned before anything was stored: the value was lost if the
  process died first, and its flush overwrote what other processes had stored, however much
  newer. It is gone, and so is `flush`. `WriteCoalescer::write_confirmed` returns once the
  store has the value, or a newer one written through the same coalescer, and otherwise gives
  an error or, if somebody else wrote to the key meanwhile, `Cas::Conflict` with theirs left
  in place. It takes the same two requests for all the calls within `flush_interval`.

### Backups

- `restore_collection` no longer reports a finished restore as failed when only the
  reply to its last delete was lost.
- `abandon_restore` works on a store without conditional deletes (R2, MinIO). It
  always failed there, so a restore whose backup was damaged or gone could neither be
  finished nor given up.
- `restore_collection` no longer fails because the backup has a damaged record of when
  a version was archived. One that opened but made no sense was only found halfway, and
  that restore could never be finished. The version now comes back without its time,
  with a warning in the log, as one that never had any: a `ReadSnapshot` passes over
  it, and `gc::sweep` counts its age from when it first finds it, so it is not pruned
  early.
- If a newer version wrote that record, `restore_collection` refuses the backup before
  writing anything, with `ErrorKind::Config` instead of `ErrorKind::Corrupt`: restore
  with that version. The same goes for the backup's manifest, also in `restore_blobs`,
  its tombstones, creation times and deadlines, and for the record of an unfinished
  restore, also in `abandon_restore`.
- `restore_collection` replaces a damaged record of when a version was archived in the
  destination with the one the backup has. It used to stay, and no `gc::sweep` ever
  pruned that version.
- `backup_collection` fails if a record of when a version was archived opens but makes
  no sense (`ErrorKind::Corrupt`), as it did for one that doesn't open, or if a newer
  version wrote it (`ErrorKind::Config`). It copied them, and that only showed when the
  backup was restored. Delete the damaged object the error names; leave the newer one,
  and take the backup with that version. Of two such records of a version, only the one
  that counts is copied.
- A backup to a store that leaves a name no room for `.json` (242 bytes or more in the
  last part of it on the `files` engine) holds the entry with such a name, live or
  deleted, with its creation time and its deadline. It failed. The value goes to
  `.by-hash/<SHA-256 of the name>.json` of the backup, and the rest to
  `.deleted/.by-hash/<SHA-256>/`, `.created/.by-hash/<SHA-256>.json` and
  `.expiry-at/.by-hash/<SHA-256>.json`, all with the name in them and only for those
  names. Older releases can't restore a backup that has any. A restore checks each against
  its key before writing anything. The collection restored into needs room for the entry:
  on the `files` engine, one with a suffix like `/.conf/config.json`.
- In the same way a backup on the `files` engine can hold both an entry named `a` and one
  named `a.json/b`. It failed, also when the second one appeared between an interrupted
  backup and running it again.
- `backup_blobs` holds a blob whose `<name>.json` the destination refuses: on the `files`
  engine, a name with 242 bytes or more in its last part or over 255 in any other, and one
  of two such as `a` and `a.json/b`, also when the second appeared between an interrupted
  backup and running it again. It failed. The blob goes to
  `.by-hash/<SHA-256 of the name>.json` of the backup, with the name in it, and its parts to
  `.by-hash/.parts/<SHA-256>/`, only for those names. Older releases can't restore a backup
  that has any. `restore_blobs` reads each whole and checks it against its key before
  writing anything. Restore them into S3, R2 or the `redb` engine: `files` has no room for
  a blob with such a name.
- `Blob::put` removes the parts it wrote when the store refuses the blob for its name. They
  stayed until `sweep_orphan_parts`.
- `restore_collection` refuses before writing anything a backup with a tombstone that
  isn't the one its key says. It was found out halfway.

### Backends

- `Backend::get_range` with a `len` of zero is an empty result on every driver, for
  an `offset` up to the object's size; `s3`/`r2` returned
  `ErrorKind::InvalidInput`. A missing key is `ErrorKind::NotFound` and a larger
  `offset` `ErrorKind::InvalidInput`, as on `files`. The `redb` engine now gives
  `ErrorKind::NotFound` for any range of a missing key, not `ErrorKind::Other`.
- `SpooledBackend::recover_pending` no longer reports `0` and `0` while writes
  may still be queued. The spool files it doesn't look into, those modified less
  than a minute ago or held open by another backend or sweep, are counted in
  `RecoveryReport::skipped_files`; run another sweep later for them.
- `SpooledBackend`: a write to a key that the server rejects, such as one with
  more than 255 bytes between slashes on RustFS or MinIO, is no longer queued. The
  caller got the error, but the write stayed in the spool for good, retried by
  every `recover_pending`. Other failed writes of a value are still queued; failed changes of
  state aren't, see Security.
- `SpooledBackend::recover_pending` sets aside a queued write that the store can
  never hold, instead of retrying it for ever or, if the key was over 1024 bytes,
  dropping it. It is moved to a JSON file in the `rejected` directory of the spool,
  with its key, expected etag and body (in base64, sealed if it was); a warning
  names the file and the new `RecoveryReport::set_aside` counts it. Nothing deletes
  it afterwards: store the value under another key and delete the file.
- `SpooledBackend` over the `files` engine, where `a.json` and `a.json/b` can't both be
  stored:
  - A write to a key that is a directory of others is no longer queued. The caller got
    `ErrorKind::Refused`, but the write stayed in the spool for good, as the engine never
    removes a directory. `recover_pending` sets aside one it finds queued, as above.
  - A blob refused for such a clash no longer comes back after the other one is deleted.
    `Blob::put` had removed its parts, but its manifest stayed queued, and
    `recover_pending` stored it: a blob that was listed and couldn't be read.
  - Any other write of a value below a stored object is still refused and queued: it is delivered by
    the first `recover_pending` after that object is deleted.
- Those files follow a key rotation. `key_rotation::reencrypt` seals them again
  under the new data key, and `scan_key_usage` and `forget_key` check them, so a key
  that one still needs isn't forgotten. They look at the spool of the backend they
  are given: pass the one from `build_resilient_backend` and run `reencrypt` from
  every machine that has a spool. New fields:
  `ReencryptReport::{set_aside_rewritten, set_aside_skipped, set_aside_unreadable}`
  and `KeyUsageReport::{set_aside_under_this_key, set_aside_unreadable}`, which
  `is_complete` and `is_unused` take into account. A file that no key opens makes
  `forget_key` refuse, as such an object does: move it elsewhere if it doesn't matter.
  A process that dies while writing one leaves a `.s3db-rejected-*.tmp` next to them,
  a copy that nothing needs: `recover_pending` and `reencrypt` delete it once it is a
  minute old and no process has it open.
  You can rename the files in that directory: what they hold tells, and not their name.
  On `s3`/`r2` they have a `store` field for that. Another file there that isn't one of
  them only stops a rotation if it ends in `.json`, still has the 32 hexadecimal digits of
  its name, starts as a write does (`{"key":"`, `{"store":"`) or has the name of its last
  fields in it (`"body"`, `"expected_etag"`), as one that was renamed and then damaged
  does; otherwise the log warns of it.
- New `Backend::as_spool`, through which a key rotation finds that spool under the
  layers around it. A `Backend` of your own that wraps the stack has to forward it, see
  Behaviour changes.
- `key_rotation::forget_key` refuses while writes are queued in that spool, its own or
  left by a process that is gone, since they may be sealed under the key. Run
  `SpooledBackend::recover_pending` first. It also refuses while another backend has a
  file of that spool open, or one changed less than a minute ago, because what it holds
  can't be told. If several processes share a spool directory, stop the others, wait a
  minute and call it then. `forget_key_unchecked` still checks nothing, and is the way
  out if a key has to go whatever is lost.
- `scan_key_usage` and `reencrypt` count those queued writes too, in the new fields
  `KeyUsageReport::{queued, queued_files}` and `ReencryptReport::{queued, queued_files}`.
  `is_unused` and `is_complete` are `false` while there are any: `is_unused` could be
  `true` for a key that `forget_key` then refused to forget. The spool files that can't be
  looked into are in `unseen_files`, new in both reports, and make them `false` too.
- `forget_key` no longer misses a write under the old key that a sweep delivers while
  it checks. It waits for a `recover_pending` already running on the same backend, and
  looks at the spool again before it drops the key. No write waits for either.
- Nor does `reencrypt`, whose report could say `is_complete` over such a write. It goes
  over the bucket a second time if a spool file that was in use at first, or less than a
  minute old, was let go of meanwhile, and then encrypts that write too; one that is
  still queued by then counts in `queued`. `scan_key_usage` goes over it again as well.
- `reencrypt` no longer leaves in the spool a rewrite that it failed to store. It returns
  the error, as before, and the next run does it. Delivered days later, that rewrite could
  leave a pending delete in doubt.
- A sweep that adopted a spool file and couldn't deliver all of it made the file
  look new, so sweeps in the following minute left it out. They now count and
  retry it.
- `s3`/`r2`: `put_stream` waits at most 380 s for the answer to a file it has
  sent whole, and then tries again. It could wait for as long as the file was
  allowed to take to send: 1 h 48 min per 100 MiB, on each of its four attempts.
  A slow upload that keeps moving still isn't cut.
- `SpooledBackend`: a creation that ends in the error of a retried write that
  can't be confirmed is no longer queued. The store had answered that the key
  existed, so nothing was left to deliver, and `recover_pending` could create the
  key again after somebody deleted it. A creation that got no answer at all, as
  during an outage, is still queued.
- `SpooledBackend`: a creation that got no answer but did land no longer comes back
  if somebody else deleted the entry before `recover_pending` ran. On `s3`/`r2` it
  looks for the value in the entry's history, where `Collection::delete`, `put` and
  `update` leave it, and drops the queued write, with a log line, if it is there.
  Creations that never reached the store are still delivered. It costs a read or
  more per queued creation, one for each `/` in its key. Deletes that keep no
  copy, such as `delete_without_archive` or those of index claims, stores with
  SSE-KMS, and history already pruned are not covered: see the `spool` module.
- `files` engine: a write whose temporary file would have a path over the system's
  limit (4095 bytes on Linux) is now `ErrorKind::Refused`, like any other key too long
  for the file system. It happened up to 6 bytes below the limit with a key ending in a
  part of less than 7 bytes (`…/k`), or further below if the bucket is a relative path.
  The error looked like a passing one, so it was retried, counted by the circuit
  breaker and queued in the spool for good.
- `RetryBackend`: a `delete_cas` that had to be retried, and whose outcome can't be
  read back, is now an error. It was reported as `Cas::Conflict`, which says the key
  was not the expected version, so nothing was deleted by this call.

### Transactions

- `ReadSnapshot::open` checks that its lease is there when the store answers the
  write with a conflict, and fails if it isn't, instead of returning a snapshot
  that nothing protects from a sweep.

- `txn::run` and `txn::recover_stale` now undo a batch on endpoints that don't
  honour `If-Match` on `DELETE`, such as MinIO and R2. There, a batch that lost
  returned an error and left the keys it had created, and its record stayed under
  `.conf/txn/`, with `recover_stale` failing on it every time. `recover_stale` now
  clears what is stuck, those keys included, without deleting what others write
  there meanwhile: see Security.

- A key that the server rejects no longer leaves a transaction stuck. RustFS and
  MinIO take at most 255 bytes between slashes, less than a name can have here,
  and RustFS also turns down empty, `.` and `..` parts and some control characters.
  With such a key in the batch, `txn::run` failed but left the other keys it had
  created, `run_update` failed but left its record, and `recover_stale` and
  `recover_stale_updates` then failed on that record every time. Both sweeps now
  clear what is stuck. A `run` that fails because the server rejects a request
  undoes the batch at once instead of waiting for a sweep.

- `recover_stale_updates` no longer discards the value of a committed
  `run_update` that can't ever be written to its key: it is stored in
  `.conf/txn-update-aborted/<transaction id>-<n>.json` before the transaction is
  finished, and a warning in the log names that object. Nothing deletes it
  afterwards: read it with `s3db-inspect get` (with `get_json` if the bucket uses a
  `KeyRing`) and delete it once resolved. The `txn_update` module doc says what it
  holds. `key_rotation::reencrypt` covers it.
- `files` engine: a committed `run_update` of v0.7.1 or older no longer stays
  unfinished for good when it creates `a` where `a/b` is or was stored, or both of
  them. Its value is set aside as above and the transaction finished. A `SpooledBackend` built by
  hand may still hold that write and deliver it once the path is free: look at
  the key before resolving the object.
- `files` engine: a `run_update` with a key too close to the path limit to be written
  (see Backends) fails and writes nothing. It committed, left the other keys written
  and returned `Unfinished`, and no sweep could finish it.
- `files` engine: a `run_update` creating `a` while something else creates `a/b`,
  or the other way round, no longer commits a value it can't write, which stayed
  locked or was set aside. One of the two wins. A `run_update` that loses writes
  nothing and returns `UpdateState::NotApplied`, or the error that names the other key;
  any other write that loses fails. That includes creating `a/b` while a
  transaction holds the lock of `a`: a lock left by a crash has to be released by
  `recover_stale_updates` first.

- Now documented, unchanged since these calls exist: except on `redb`, readers aren't
  isolated from a transaction. While a `run_update` writes its keys, or after a crash
  until `recover_stale_updates`, a read can find some of them new and others old. With
  `txn::run` it can also find a created key that is deleted later because the batch
  didn't commit; `run_update` never shows a value that isn't committed. See "What readers
  see meanwhile" in `docs/wiki/transactions.md`.

### Collections and maintenance

- `ReadSnapshot::open`: a lease that failed to be stored is no longer left in the spool. Once
  delivered it kept `gc::sweep` from pruning history until it expired, with nobody
  able to close it.
- One snapshot lease that can't be read (damaged, sealed under another key, or
  written by a newer release) no longer makes every `gc::sweep` with
  `history_max_age` fail. The sweep goes on, without pruning what that lease may
  protect, for the new `GcConfig::unreadable_lease_max_age`
  (`unreadable_lease_max_age_ms` in a config file, 24 hours by default), and prunes
  as usual afterwards. `GcReport::snapshot_leases_unreadable` and
  `snapshot_leases_unreadable_expired` count those leases, each also a warning in the
  log. No sweep deletes them. If you open snapshots for longer than 24 hours, set it
  to at least that long. A sweep still fails when the store doesn't answer.
- A snapshot's id, and so its lease's key, is now `<opened, ms>-<duration, ms>-<random>`:
  if the lease can't be read, only the versions it could need are held back. One of
  v0.7.1 or older doesn't say, so it holds back all of them, counting from the first
  sweep that can't read it, which that sweep records under
  `.conf/snapshots-unreadable/`. v0.7.x reads the new leases as before.
- `files` engine: a snapshot lease whose version counter (`.s3dbrev`) is damaged no
  longer makes every `gc::sweep` with `history_max_age` fail: it counts as one that
  can't be read. If the counter is missing the lease is honoured, where it was
  ignored and the versions it protects could be pruned. Reading any object with a
  damaged counter is now an `ErrorKind::Corrupt`.
- `files` engine: one object whose version counter (`.s3dbrev`) is damaged no longer
  stops the passes that go over many. `LocalBackend::repair_counters` repairs it.
  - `key_rotation::reencrypt` and `scan_key_usage` failed. They go on and have it in
    `unreadable`, so the report isn't complete and `forget_key` refuses.
  - `compat::check` failed, and with it `compat::apply`. A record like that is now an
    `Issue::UnreadableRecords`, and what it says still counts: an unfinished
    transaction blocks `apply`. What a step had to leave is in
    `ApplyReport::unmigrated`, and `Step::SettleDeletes` goes on with the other
    collections when the sweep of one fails.
  - `gc::sweep` with `history_max_age` stopped at such an entry. It keeps all the
    history of that one, prunes the rest and has it in `GcReport::unreadable`. The time of
    an archived version like that counts in `GcReport::history_times_unreadable`, and
    `Collection::forget_history_version` removes it.
  - A damaged tombstone no longer stops `migrate_entries`, nor a damaged archive time
    `migrate_history` if it isn't needed, nor the restore of a backup that has it. A
    damaged entry or archived version still does, and nothing is recorded as done.
- `files` engine: an object that lost its version counter (`.s3dbrev`), or whose
  creation was cut off before writing it, is no longer taken for one that isn't there.
  `Backend::get` gives it an etag, `unnumbered-` and a hash of its content, and it can
  be replaced and deleted under that; the next write gives it a number again. Creating
  over it is now a `Cas::Conflict`, where its value was lost. Before:
  - `forget_key` could drop the key it needed, and `backup_collection` left it out of a
    backup that said it was whole, creation times included.
  - `Collection::delete` answered `Purged` and left the entry there, and `gc::sweep`
    recorded a delete still owed for it as done. That delete is now left in doubt
    (`GcReport::tombstones_in_doubt`), also after a migration, and `reencrypt` skips
    the entry as `SkipReason::PendingDelete`: nothing tells whether it was for this
    version.
  - `Collection::restore` didn't find a tombstone like that.
  - An object of 0 bytes read as absent. It is now an `ErrorKind::Corrupt`.
  - The lock of a `run_update` didn't hold its key, whose place could be taken by a
    directory. One left by a crash now stays until `recover_stale_updates`, as on any
    other store.
- `files` engine: a damaged `.s3db-etag-floor.s3dbrev`, one file for the whole bucket,
  no longer makes every create and delete there fail, and `s3db-local-migrate` with
  them. The first create or delete makes it again, no lower than any version still
  stored, the clock and the time the file was written.
- `files` engine: with the clock set back, an object whose version counter was lost or
  damaged could get a version again that it had had, once replaced, deleted and created,
  or moved to `redb`, so whoever still held that etag wrote over a value it had not
  read. The next version now starts above the time its file was written, and those ahead
  of the clock are recorded for the whole bucket, which takes one more small write each
  until the clock catches up.
- `redb` engine: a directory of the `files` engine that lost all its version counters,
  as when it was copied without them, is refused like any other instead of opening as an
  empty bucket. It is told by the lock files or, without those either, by
  `.conf/encryption.json`.
- `s3db-local-migrate --dry-run` reads every object and fails if one can't be read, as
  with a damaged version counter. It said how many keys it would migrate, and the real
  run then stopped at the first of those. Both now name them all.
- `gc::sweep` and `Collection::retry_pending_purge` no longer record a delete still owed
  as done, with the entry left there, because the entry lost its version number and got
  another from `s3db-local-migrate`, or written by hand. With the `local`
  engines, an entry that holds what was deleted now leaves such a delete in doubt
  (`GcReport::tombstones_in_doubt`), unless it was created or written over since.
- `files` engine: an entry can be replaced and deleted again when the record of when its
  version was archived, left by a write that didn't land, has a damaged version counter.
  Every `put`, `update` and `delete` of it failed. The record is written again.
- `local` backends, both engines: an object whose version is a number that no clock gives
  (above 2^62, from a damaged or hand-written `.s3dbrev`) can be replaced, and gets one of
  the clock's again. With the highest there is, every write of it failed. Deleting one
  recorded its number for the whole bucket, where nothing could be created any more: a
  bucket left like that works again. `check_counters` and `repair_counters` have such a
  counter in `CounterReport::damaged`, and such a record in `floor`.
- `files` engine: an entry can be replaced and deleted when the record of its creation
  time has a damaged version counter, and when the copy of it that a write which didn't
  land had archived does. Every `put`, `update` and `delete` of it failed. The version then
  archived has no creation time, and that copy can be read once `repair_counters` is run.
- `files` engine: `gc::sweep` and `Collection::retry_pending_purge` finish an unconfirmed
  delete when the creation time of the entry, or the archived copy of what was deleted, has
  a damaged version counter. It stayed pending for as long as the damage did.
- `reindex`, on every kind of index: a damaged entry, or a damaged object in its place in
  the index, no longer leaves out the entries listed after it. They are indexed, and the
  damaged ones are in `ReindexReport::unreadable`.
- `MaintenanceScanner::run`: a damaged object in one collection, such as a tombstone, no
  longer keeps the collections after it from being swept and expired. It is in the report
  of its own.
- `RetryBackend` and the circuit breaker: an object that is stored and can't be read
  (`ErrorKind::Corrupt`) is no longer read five times over, which was enough to open the
  breaker and cut off every other read for 10 s.
- `Collection::list_all`, `find_all` and `MultiIndex::members_with` no longer leave
  out, without an error, an entry that `CachedBackend` or `RequestCache` remembers as
  absent, read before another process created it. A listed key that reads as
  missing is now read again from the store.
- A `delete` that isn't confirmed is no longer lost when `key_rotation::reencrypt`
  rewrites the entry just before the delete is recorded: the entry stayed, with
  its delete taken for done. Each delete reads the entry once more for this.
- `Collection::restore` during a `key_rotation::reencrypt` no longer answers `Ok`
  for an entry that the next `gc::sweep` deletes again. It now writes the entry
  also when it finds the deleted value already back in place.
- A `delete` that isn't confirmed is no longer lost when `key_rotation::reencrypt`
  is killed after rewriting the entry: `gc::sweep` recorded it as done and the entry
  stayed. The nonce of a rewritten object is now a keyed hash of its previous etag,
  its key and its contents instead of random, so the sweep recognises it. That
  doesn't change the stored format. The doc of `reencrypt` says what this reveals to
  whoever holds the key.
- `gc::sweep` and `Collection::retry_pending_purge` leave a delete pending, with a
  warning in the log, when the entry now there can't be opened with the keys they
  have. They recorded it as done, which it may not be.
- `migrate_entries`: a `delete` that isn't confirmed, from before the migration or
  during it, is no longer lost when its entry is rewritten: `gc::sweep` recorded it
  as done and the entry stayed. The sweep now finishes it, also if the migration
  was killed or given up with `abandon_migration`. Each rewritten
  entry costs one more read, and its nonce is computed as in `reencrypt`.
  `Collection::restore` also works on such an entry after the migration was killed.
- `migrate_entries`: a `delete` whose process died, or whose requests failed, right
  after recording it is no longer lost when the migration had already gone past its
  entry, nor when several migrations had. For that, each rewrite is now recorded: in
  the cursor (`InProgress::recent`, `PendingRewrite::old_sealed` and `new_sealed`, all
  new), which grows by up to 50 of them, and then in one more object per 50 entries, under
  `<prefix>/.rewrites/`. `gc::sweep` deletes those objects a day later, once no
  delete is pending, for one more list request per sweep. If you migrate a
  collection you never sweep, they stay: some 350 bytes per entry rewritten.
  `reencrypt` leaves such an entry for after the sweep, as `SkipReason::PendingDelete`.
- Nor is such a `delete` lost when `key_rotation::reencrypt` rewrote the entry as well,
  before or after a migration, or twice. For that, `reencrypt` records what it rewrites,
  except what can't be an entry: one more object per 50, under `.conf/reencrypted/`,
  some 350 bytes per entry. It holds up to 50 entries in memory at once. The first run
  or `gc::sweep` more than a day later deletes them, unless a pending delete may need
  them. For that, a sweep that finds such records lists the whole bucket and reads its
  tombstones, once a day at most.
- `gc::sweep` no longer records a `delete` as done when nothing tells whether the entry
  there is the deleted one, rewritten, or a value somebody wrote since. It leaves the
  entry and the delete as they are, counts it in the new
  `GcReport::tombstones_in_doubt` and warns in the log. Three cases:
  - A `reencrypt` of v0.7.1 or older rewrote the entry and was killed. It recorded
    nothing, so the entry looks the same as an equal value written later.
  - The process of the delete was stopped for more than a day, recorded it and died,
    and meanwhile the entry was rewritten more than once and the records of that were
    pruned. Up to when they were is now noted in `pruned.json` next to them. While they
    are there, a delete stopped for that long is finished.
  - A `reencrypt` was stopped for more than a day between recording a rewrite and making
    it, and died before it recorded it again, which it does as soon as it goes on. The
    entry was rewritten again later, and the first record was pruned in the meantime. While
    it is there, the delete is finished.

  To settle one, delete the entry again, or call `Collection::restore` if it still holds
  the deleted value.

- `gc::sweep` counts in `GcReport::tombstones_forgotten` only the tombstones it
  removed. It also counted those whose delete was refused. The refused ones are now
  in `tombstones_forget_failed`, with a warning in the log, and don't stop the sweep.
  Those that a later delete of the name left behind count apart, in
  `tombstones_replaced`.
- Of several sweeps that finish an unconfirmed delete at the same time, only one counts
  it in `GcReport::tombstones_retried` and `tombstones_purged_now`. All of them did.
- Of several sweeps, or several `Collection::forget_tombstone`, at one tombstone at the
  same time, only the one that removes it counts it or answers `true`. On a store without
  conditional deletes (R2, MinIO) the tombstone says who is removing it, which takes one
  more write for each one removed. If that call fails or dies halfway, whoever comes next
  removes the tombstone, and doesn't count it or answer `true` for it.
- Of several `expire_due` at the same time, only one counts an entry in
  `ExpiryReport::expired`, on every store. All of them could. None does if the name is
  given another deadline, or its deadline is cancelled, just as the sweep finishes. Of a
  due marker dropped by one of them, the others no longer count it in `stale_markers`,
  nor does a sweep that failed to drop it. On a store without conditional deletes (R2,
  MinIO) more than one still may.
- Of several `gc::sweep` that prune an archived version at the same time, only one counts
  it in `GcReport::history_versions_pruned`. On a store without conditional deletes (R2,
  MinIO) the record of when the version was archived says which sweep is removing it, in
  the new optional field `removed_by`, which takes one more write for each version pruned.
  Older releases ignore the field. If that sweep dies before it returns, no other counts
  the version.
- `gc::sweep` also counts there a version that was gone already when it removes the record
  of when it was archived, as an interrupted sweep or `Collection::forget_history_version`
  may leave it. That version was in no count. If its record is at both of the keys that it
  can have, both go in one sweep.
- Old tombstones are removed on stores without conditional deletes too (R2, MinIO), by
  `gc::sweep` and `Collection::forget_tombstone`. Every delete of a name wrote the same
  key there, so none could be removed safely, and each stayed for good with a warning in
  every sweep.
- `Collection::restore` returns an error if the tombstone is still there afterwards. It
  ignored a refused delete, which on those stores left every restored entry recorded as
  deleted. The entry is back all the same, and calling it again removes the tombstone.
- `Collection::delete_without_archive` works on an entry whose name is too long to have
  `.json` after it, as in a collection with a suffix like `/.conf/config.json` on the
  `files` engine.
- So does everything else on such an entry (242 bytes or more in the last part of the
  name): `delete`, overwriting it with `put` or `update`, `created_at`, `ReadSnapshot::get`
  and restoring a backup over it failed, because the time it was created had no key that
  fits. Where the store refuses `<prefix>/.created/<name>.json`, that time is now at
  `<prefix>/.created/.by-hash/<SHA-256 of the name>.json`, with the name in it; everywhere
  else it stays where it was. A name with
  more than 100 bytes after its last `/` and no recorded time costs one more read, and
  creating an entry with one up to two. Older releases don't read the new key: to them
  such an entry has no creation time.
- `ttl::set_expiry`, `set_ttl`, `clear_expiry` and `expiry_of` work on those names too,
  which they refused. Where the store refuses the usual key, the deadline is at
  `<prefix>/.expiry-at/.by-hash/<SHA-256 of the name>.json`, with the name in it. Older
  releases don't see it. With more than 100 bytes after the last `/`, looking for a
  deadline that isn't there costs one more read. If a due
  marker is damaged and so is that deadline, nothing tells whose it is:
  `ExpiryFailure::name` is then the key of the marker. In a bucket moved from such a store,
  setting a deadline while another call clears it and sets it again doesn't leave one at
  each key.
- On the `files` engine, a name of 237 to 241 bytes and the same one with `.json` after it
  can both have a creation time and a deadline, whichever is created first.
- So can `a` and `a.json/b` there, in a collection with a suffix like `/.conf/config.json`.
  The second one created had no creation time, without an error, and `ttl::set_expiry`
  failed on it. Its records are now at the same `.by-hash/` keys as those of a name that is
  too long, and older releases don't read them. The `redb` engine finds them after
  `s3db-local-migrate`. S3 and R2 are not asked twice for a name because of this, so in a
  bucket copied to them from a `files` directory such an entry has no creation time and
  doesn't expire until `compat::apply` with `Step::MoveTimes` has run on the copy, see
  Compatibility with older releases. An entry created before this release still has no
  creation time.
- The `files` engine answers `ErrorKind::Refused` to a write at a key that is a directory
  of others, or below one that is stored. It was `ErrorKind::Other`, which
  `ResilientBackend` retried and `SpooledBackend` queued for good.
- Requests: `delete` lists the tombstones of the name where it read one, and sends one
  more request if there were any. `restore`, `forget_tombstone` and
  `retry_pending_purge` need one read and one listing more. So does each archived version that a sweep prunes, and
  each entry that a backup is restored over; a migration needs one listing more per
  entry it rewrites. A tombstone of v0.7.1 or older that `compat::apply` hasn't moved costs
  one or two more reads to `restore`, `forget_tombstone`, a backup restore and the sweep
  that removes it. `gc::sweep` and `list_tombstones` cost the same as before.

- `gc::sweep` and `Collection::forget_history_version`: an archived version whose delete
  fails keeps the record of when it was archived, so the next sweep tries again. That
  record was removed anyway, and without it no sweep ever pruned the version. The sweep
  counts it in `GcReport::history_versions_prune_failed`, with a warning in the log, and
  no longer in `history_versions_pruned`. Each version pruned costs one more list
  request.

- `gc::sweep` with `history_max_age` set prunes the archived versions that have no
  record of when they were archived, left so by the failure above or by a lost reply,
  which no sweep ever removed. The first sweep that finds one writes down when, counts
  it in `GcReport::history_versions_dated`, and the version is pruned once
  `history_max_age` has passed since then. `version_timestamp` still answers `None` for
  it and a `ReadSnapshot` still passes over it. If that can't be written, it is counted
  in `history_versions_date_failed`, with a warning in the log, and the next sweep tries
  again. It costs one write per such version, once. Stop the sweeps of older versions
  first: they would prune at once what this one has just dated. Each version
  without a record costs two more reads, once.
- `gc::sweep` with `history_max_age` set also deletes the record of when a version was
  archived if the version itself is gone and the record is older than that. It takes
  three reads and a conditional delete for each one. On a store without conditional
  deletes (R2, MinIO) it uses a plain one, since nobody writes the time of a version
  that is gone again. The exception there is a time that a sweep wrote for a version
  that had none: restoring a backup may replace it at that moment, so it stays, with a
  warning in the log.
- `gc::sweep` and `Collection::forget_history_version`: an archived version that a
  backup restore brings back while it is being removed keeps the record of when it was
  archived. The restore found that record still there and counted on it, and then it was
  deleted. It is now deleted conditionally, and put back if the version is there again.
  On a store without conditional deletes (R2, MinIO) `gc::sweep` leaves a time that a
  sweep wrote for a version that had none, as above. Each version removed costs one
  more read, and `forget_history_version` three. On those stores, only a restore
  of the whole version while the delete of its time is on its way can still leave it with
  the time a sweep wrote.

- An archived version whose key only just fits in the store is dated and pruned like
  any other. The key of the record of when it was archived is five bytes longer, and
  where the store refused it (paths over 4095 bytes on the `files` engine, keys over
  1024 on S3) `gc::sweep` with `history_max_age` set failed at that version, and a
  `ReadSnapshot` too. That record now goes to
  `<prefix>/.history/<name>/<version>.time` there, which is no longer than the
  version's own key. Everywhere else it stays at `<version>.meta.json`, and what is
  stored doesn't change. Looking for the time of a version that has none costs one more
  read. Versions already left without a time are dated by the next sweep. Older
  releases don't read the new key: to them such a version has no time. If a version
  has a record at both keys, as after moving a bucket, the usual one counts unless it
  is damaged and the other can be read.
- A backup no longer fails because its longer keys leave no room for those records.

- `gc::sweep` with `history_max_age` set no longer stops with an error at a record of
  when a version was archived that can't be read: damaged, sealed under another key or
  written by a newer version. One was enough for no history after it to be pruned
  again, and one whose version is gone was left without a word. The sweep goes on,
  keeps the record and its version as they are and logs a warning. The new
  `GcReport::history_times_unreadable` counts the damaged ones and those under another
  key: `Collection::forget_history_version` removes both record and version, if you
  decide to. `GcReport::history_times_newer_format` counts those of a newer version:
  leave them, and sweep with that version.
- A record like that no longer fails the reads that go by it:
  - `Collection::version_timestamp` answers `None`, with a warning in the log.
  - `ReadSnapshot::get` passes over a version whose record is damaged or under another
    key, with a warning, as over one without any. If that was the version the snapshot
    wanted, a newer value comes back. A record of a newer version is still an error,
    now `ErrorKind::Config`, since that version can read it.
  - `migrate_entries` and `key_rotation::reencrypt` no longer fail when they carry over
    an unconfirmed delete whose record is damaged. One of a newer version still stops
    them.
  - `migrate_history` after a migration that had no history pass still refuses, since
    nothing tells the shape of that version. The error now says which history pass to
    run first, which gets past it.
- What fails because a newer version wrote one of this crate's own records is
  `ErrorKind::Config` everywhere, instead of `ErrorKind::Corrupt` or
  `ErrorKind::Other`: nothing is damaged, and that version reads it. It now covers
  deadlines, creation times, blob manifests, migration state, leases, transaction
  records and locks, shard epochs, the index hash secret and LSM manifests.

- `Collection::retry_pending_purge` no longer answers `true`, nor `gc::sweep` counts
  the delete in `tombstones_purged_now`, when a `restore` or a new `delete` changed
  the tombstone before the purge was recorded.
- A delete that a store without conditional deletes (R2, MinIO) refused is settled
  once the entry it was for is gone or has been replaced. `gc::sweep` retried it on
  every run, with a warning each time, `Collection::retry_pending_purge` kept
  answering `false`, and the tombstone was never removed.

- `gc::sweep` no longer prunes a version that is replaced while it runs, if an
  earlier attempt to replace it had failed longer than `history_max_age` ago. A
  `ReadSnapshot` opened in between lost it and answered with the newer value.
- TTL: an entry whose delete the store refuses, as every one was in v0.7 on an endpoint
  without conditional deletes, or that other writers kept
  changing, no longer stays claimed by the sweep. `set_expiry` refused it from then
  on, and one rewritten meanwhile lost its deadline and never expired. It now gets
  its deadline back, also if an older version left it claimed, and every sweep
  tries again. A soft expiry no longer leaves the refused delete pending, which
  `gc::sweep` could finish after the deadline had been moved.
- TTL: `clear_expiry` works on a store without conditional deletes (R2, MinIO),
  where it always failed, and so does restoring an entry that had no deadline in
  the backup over one that has. An entry is never deleted by a sweep after its
  expiry was cancelled, and a `set_expiry` of the same name at that very moment is
  never lost. For that, the record of the deadline
  (`<prefix>/.expiry-at/<name>.json`) stays there, saying that there is none, until
  the name is given a deadline again.
- TTL: restoring a backup over a deadline that can't be read works on a store
  without conditional deletes (R2, MinIO). The restore failed there, and so did
  every attempt to finish it.
- TTL: on a store without conditional deletes, `expire_due` removes the due markers
  (`<prefix>/.expiry/`) of deadlines that were replaced or cancelled. They were never
  removed, and every sweep counted them again in `ExpiryReport::stale_markers`. Now
  `set_expiry` and `clear_expiry` drop the marker of the deadline they replace, and the
  first sweep after its deadline clears one left by an older version.
- TTL: an entry with a deadline always expires, also if a sweep died while somebody was
  setting that same deadline, already past. On a store without conditional deletes (R2,
  MinIO), one cut between two of its requests took the new marker with the old one, and
  the entry stayed until the deadline was set again. `set_expiry` sends at least two
  requests fewer. If it is cut halfway, or `clear_expiry` is, and a sweep has to clean up
  its marker, the name keeps a small object under `<prefix>/.expiry-at/` from then on, on
  every store.
- TTL: a deadline of "never" (`set_ttl` with `Duration::MAX`) has no due marker any more.
  No sweep ever got to it, so on a store without conditional deletes it stayed for good
  once the deadline was replaced. The next `expire_due` clears those that are there. It
  costs one more listing per sweep only in a collection with over 500 pending deadlines.
- `reencrypt` no longer skips an entry that never expires as `SkipReason::ExpiryClaimed`.
  One whose deadline an older version stored needs an `expire_due` first.
- TTL: on a store without conditional deletes, `expire_due` finishes with a due name
  whose entry is already gone. It reported the name in `ExpiryReport::failures` on
  every sweep, also after an entry had been created again under it. As with
  `clear_expiry`, a small object stays there for each name that expired, until it is
  given a deadline again.
- TTL: `expiry_of` goes on answering the entry's deadline while a sweep is deleting
  it. It used to be a time millions of years ahead, which made the entry look valid.
  If the sweep was one of v0.7.1 or older it is `UNIX_EPOCH`, since those don't store
  which deadline it was. It is `None` once that entry is gone, also for one written
  since under the same name.
- TTL: a due name whose entry was already gone counts in
  `ExpiryReport::stale_markers`, as documented, and no longer in `expired`.
- TTL: an entry that couldn't be expired gets back the deadline it had. It could get
  an earlier one that had been replaced, if the marker of that one was still there.

### LSM tables

- `Table::compact`, `lsm::compact` and `lsm::tick` no longer fail with
  `ErrorKind::Conflict` because a flush landed while they ran, which kept a table written
  all the time from ever being compacted. What the flush added stays, on top of the merged
  rows. Two compactions at once still conflict, and `CompactionReport::sstables_after`
  counts only the merged SSTable.
- A local log that v0.4.0 or older left unflushed is refused (`ErrorKind::Corrupt`) and
  left as it is. Those releases wrote it in the clear, and later ones could take a small one
  for a write cut short: the table opened without its rows and the next write removed them.
  Flush the table with the old release before upgrading.
- `WriterLease::acquire` and `WriterLease::current`, and so `Table::lease_holder`,
  read the lease from the store instead of a cache. A cache holding an older
  record could refuse a lease that was free or report an earlier holder, at the
  cost of one uncached read each.
- Deleting `{root}/WRITER-LEASE.json` by hand no longer starts the writer
  generations over. A writer replaced afterwards could go on without noticing and
  put its older rows over newer ones, in a flush or when its log was opened again.
  `LeaseRecord::generation` is now the time of the acquisition in milliseconds, or
  one more than the last if that isn't later. Tables of v0.7.x go on from there.
  Better not delete it at all: an expired lease is taken over anyway.
- `Table::open`, `WriterLease::acquire` and the renewal of an expired lease no longer
  fail with a `Conflict`, or give the lease up for lost, when all that changed it
  meanwhile was `key_rotation::reencrypt` sealing it again. The stored lease has a
  new field for it, a random id per acquisition, which v0.7.x ignores.
- A log with a record that the table's key can't open fails `Table::open` with
  `ErrorKind::Corrupt` instead of `Other`.
- A log that `Table::open` refuses keeps an incomplete record at its end, instead of
  losing it before the refusal.
- `SecondaryLsmIndex` takes secondary keys that contain a `0x00`, which it refused, so
  the big-endian bytes of an integer can be one. Lookups and the order of scans work
  as for any other key.
  - Existing indexes need no migration: only entries with such a key are stored in a
    new form, escaped, and the old form is read and written as before.
  - v0.7.x can't read the new form. Its `scan` fails if there is such an entry in the
    range, and its `lookup` of other keys works. Upgrade the readers before writing the
    first one.
  - In those entries each `0x00` and `0x01`, of either key, counts twice for the 4 KiB
    limit.
  - Give `scan` both bounds when they are big-endian integers: without an end it may
    read the whole index.
- `SecondaryLsmIndex::scan` compares a bound that contains a `0x00` with the secondary
  keys only, as documented. It compared the rest of the bound with the primary keys.

### Error kinds

- `recover_stale_updates` giving up on a committed write because its key keeps
  changing is `ErrorKind::Conflict`: call it again. `run_update` itself reports
  such a transaction as `UpdateState::Unfinished`.
- A value nested too deeply is `ErrorKind::InvalidInput` when it is written and
  `ErrorKind::Corrupt` when a stored one is read, instead of `ErrorKind::Other`.
- Migrations: a `.schema.json` that opens but has the wrong shape, and an entry
  that can't be opened or decoded as `Old`, are `ErrorKind::Corrupt`.
  `migrate_history` refusing to run out of order (before `migrate_entries`, after a
  later version, or over older archives) is `ErrorKind::InvalidInput`, and a cursor
  of s3db 0.6.3 or older that can't be resumed is `ErrorKind::Conflict`.
- `get_json` of one of this crate's own records (`Tombstone`, `BackupManifest`...) that
  a newer version wrote is `ErrorKind::Config`, as in the rest of the crate. It was
  `ErrorKind::Corrupt`, as if it were damaged.
- A read through an expired `ReadSnapshot` is `ErrorKind::Conflict`.
- `key_rotation::forget_key` refusing to drop the active key is
  `ErrorKind::InvalidInput`. It is `ErrorKind::Conflict` while objects or queued
  writes still need the key, and `forget_key` and `forget_key_unchecked` are too when
  the config kept changing.
- Giving up on a record that kept changing is `ErrorKind::Conflict`: the index
  hash secret (`IndexHasher::get_or_create` and the rehash calls), the time of an
  archived version, the shard layout of a `ShardedIndex` and a `copy_to_hashed`
  racing a writer. So is an etag whose history can't take another value.
  `WriterLease::renew` doing so while nobody took the lease is
  `ErrorKind::Unconfirmed`, so that `Conflict` still means the lease is lost.
- What a call, handle or backend can't do is `ErrorKind::InvalidInput`:
  `put_with_index` and `resolve_range` on a backend without the capability,
  `copy_to_hashed` between the wrong segments, growing a `ShardedIndex` past its
  ceiling, a `WriterLease` of another table, an unknown `compat::Step` and a
  `get_range` that overflows. Index hashing on an unencrypted bucket and a
  `TableLocation` naming no registered backend are `ErrorKind::Config`, and
  `bulk_load_with_etags` into a table that has rows is `ErrorKind::Conflict`.
- The index hash secret: missing is `ErrorKind::NotFound`, one of the wrong
  shape `ErrorKind::Corrupt`, and a handle a rehash has left behind
  `ErrorKind::Conflict`.
- Stored data that doesn't open or make sense is `ErrorKind::Corrupt` also where
  it was `ErrorKind::Other`: entries and archives a write, delete or restore has to
  read, tombstones, index entries, blob parts, what a backup lists, and rows of a
  typed table. `Collection::restore` with nothing to restore is
  `ErrorKind::NotFound`, and typed reads of a table without a schema, or a row that
  isn't one, are `ErrorKind::InvalidInput`.
- LSM tables: an SSTable, manifest or log that is damaged or older than it should
  be is `ErrorKind::Corrupt`, and a log that another writer has published over is
  `ErrorKind::Conflict`. Typed writes of bytes that are no row, and typed calls
  without a schema, are `ErrorKind::InvalidInput`.
- Encryption config: a damaged one is `ErrorKind::Corrupt`. `change_passphrase`,
  `rotate` and `migrate_unwrapped_meta` on a bucket never bootstrapped, and a
  retired key with no passphrase supplied, are `ErrorKind::Config`.
- A backup that isn't there to restore, and `abandon_restore` with nothing
  unfinished, are `ErrorKind::NotFound`. `set_expiry` with a deadline before 1970 is
  `ErrorKind::InvalidInput`, and an S3 upload the endpoint acknowledged but didn't
  store whole is `ErrorKind::Unconfirmed`.
- A value whose `Serialize` fails is `ErrorKind::InvalidInput`.
- Opening a local directory with the engine it doesn't belong to is
  `ErrorKind::Config`: the setting is what has to change. `is_permanent` still says
  `true`.
- A row already logged or stored that the table's schema can't take is
  `ErrorKind::Corrupt` for `flush` and the typed reads, also when it decodes and
  only its columns differ, instead of `ErrorKind::InvalidInput`.

### New APIs

- LSM tables: with `Acknowledge::InBucket`, given to `Table::open` or
  `SecondaryLsmIndex::open`, an `Ok` from `put`, `put_typed` or `delete` means that the
  write is in the bucket and listed in the manifest, so losing the machine doesn't lose it.
  - Writes under way at the same time share a flush. Write concurrently: one after another,
    each costs three or four requests in a row, two or three writes per second at 100 ms.
  - An error of kind `ErrorKind::Unconfirmed` means that the write may be published
    already, or later: it is in the local log and the next write or flush takes it along.
    With any other kind it won't be.
  - Each flush adds an SSTable to the manifest, which has room for some 1,600 with short
    keys and about fifteen with 4 KiB ones. Run `lsm::tick` all the time: compaction is due
    every four, and rewrites the whole table. With the manifest full, every write fails,
    saying so, until a compaction makes room.
- `Backend::hides_nested_keys` says whether the store leaves an object below another one's
  key out of its listings, as MinIO does. A backend of your own needs no change: the
  provided body finds out by trying, on every call. Forward it in a decorator, so that it
  is only tried once.
- `LocalBackend::repair_counters` (and `FilesBackend`'s), `files` engine: gives a new
  version, one that no etag from before has, to every object whose version counter
  (`.s3dbrev`) is damaged or missing, and repairs `.s3db-etag-floor.s3dbrev`. It changes
  no object, can run while others use the bucket, and never runs by itself. The
  `CounterReport` it returns says what was repaired and which keys failed;
  `check_counters` returns the same without changing anything. In the shell,
  `s3db-inspect --local <dir> repair-counters`, with `--apply` to repair.
- `Table::read_log(&config)` returns the rows in a table's local log without opening
  the table or changing the log. It is how to get back what a writer acknowledged and
  can't publish any more because another one opened the table. The `LogContents` it
  returns has the last write of each key, deletes included, in `unreadable_bytes`
  how much of the end of the log is not a whole record, and in `missing_records` how
  many acknowledged writes are gone from it. A log damaged before its end,
  or from another table or key, is an `ErrorKind::Corrupt`. Compare the rows with the
  table's before writing them again: nothing tells which are newer. Read the log
  before `forget_key` drops the key it was written under.
- `Table::salvage_log(&config)` returns the rows around the damage in a log that
  `Table::open` and `Table::read_log` refuse, and a `LogGap` for every place where
  something is missing: the file, the bytes, and how many acknowledged writes were
  there if the log says. It changes nothing in the log. A write lost in a gap may
  have replaced or deleted any of the rows returned.
- The REST browser answers 400, 404, 409 or 503 when the class of a failure
  (`ErrorKind`) says so, instead of 500 for every one. The body stays a fixed
  text that names nothing stored.
- `GcConfig`, `ExpiryConfig`, `ResilienceConfig`, `CircuitBreakerConfig`,
  `CacheConfig` and `LsmMaintenanceConfig` have a `with_<field>` setter for each
  field: `GcConfig::default().with_history_max_age(Some(age))`.
- `snapshot::forget_unreadable_leases` deletes the snapshot leases that can't be read
  and protect nothing any more, which every `gc::sweep` counts in
  `GcReport::snapshot_leases_unreadable_expired` with a warning for each. It never
  deletes one that can be read, or whose snapshot may still be open. Call it with
  every key the bucket has: a lease of v0.7.1 or older that only lacks its key looks
  like a damaged one.
- `Collection::update_existing` changes an entry only if it is there: `None` if it isn't,
  or if it is deleted meanwhile. `Collection::update` creates it from the default, and so
  brings back, nearly blank, one that somebody has just deleted.
- `error::is_undecodable(&error)`: whether a read failed only because the object, which was
  opened, isn't a value of the type asked for. It tells a damaged value, which a listing
  can leave out and count, from one that can't be decrypted, as none can under the wrong
  key. Both are `ErrorKind::Corrupt`. Use it instead of looking for
  `rmp_serde::decode::Error` in the chain, which takes the same `rmp-serde` as s3db's.
- `Collection::get_many` reads many names at once and answers for each in its place, with
  its etag or its own error, where `list_all` fails for one damaged entry.
- `get_json_uncached` is public: `get_json` answered by the store, not by a cache.
- `object_exists(backend, key)`: whether something is stored at a key, asked with a
  listing, so without reading the object and never answered by a cache.
- `Collection::forget_deleted_history` removes the archived versions of every entry that
  isn't there any more. `Collection::delete` archives what it deletes, also in a
  collection `without_history`: call it after deleting a secret, which otherwise stays in
  the bucket. The entries it goes over can't be restored afterwards.
  `Collection::list_deleted_names` says which they are.
- `DeleteOutcome::ensure_complete` makes a delete that the backend didn't confirm an
  `ErrorKind::Unconfirmed`: `delete_object(backend, key).await?.ensure_complete()?`.
- `cas_backoff(attempt)` waits as `Collection::update` does between tries, for a
  compare-and-swap loop of your own.
- `s3db::Entity`, the trait `#[derive(Entity)]` implements, for code generic over
  entities. `Entity::entity_key` is the `#[entity(key)]` field.
- `SecondaryIndex::release_if_held_by`: releases a value only while it points at
  the given holder.
- `SecondaryIndex::confirm_claim`: settles a claim once the entry it points to is written.
  Until then `claim_self_healing` of somebody else may take it for a stale one: this says
  so with `false`, and stops whoever is about to.
- `SecondaryIndex::release_if_unused`: `release_if_held_by` that first asks whether the
  holder still has a use for the value, without taking away a claim that is confirmed
  meanwhile.
- `s3db-crypto`: `Cipher::reseal_version` and `Cipher::is_reseal_of_version`.
- `s3db::ErrorKind` and `ErrorKind::of(&error)`: the class of an error, read from
  anywhere in its chain, so a caller no longer matches on the message. The
  classes are `InvalidInput` (a name, key or argument that isn't accepted),
  `Config` (wrong passphrase, bucket never initialized or not the pinned one,
  data from a newer version), `NotFound`, `Conflict` (a lease held or lost, a
  migration, backup or restore already running, a backup id taken, a value that
  kept changing), `Refused` (the store will never take it), `Unconfirmed` (the
  store didn't answer or confirm, or the circuit breaker is open), `Corrupt`
  (stored data that doesn't authenticate or decode) and `Other` for what isn't
  classified, which includes most errors from below the crate. The enum is
  `#[non_exhaustive]`. Return types are unchanged (`anyhow::Error`), and so are
  the messages. A lost race on one conditional write is still `Cas::Conflict`,
  not an error.
- `backend::is_permanent` and `backend::permanent` are public. A `Backend`
  written outside the crate marks with `permanent` the errors no retry can fix,
  which `RetryBackend`, the circuit breaker and `SpooledBackend` otherwise treat
  as transient; `ErrorKind::tag` gives its errors a class.

### Indexes

- `ShardedIndex` can be rebalanced on stores without conditional deletes (R2, MinIO). A
  rebalance could be started there and never completed, and every claim and miss looked in
  both layouts from then on; `complete_rebalance` finishes it now. On a `Backend` of your
  own without `delete_cas`, `begin_rebalance`, and `maybe_rebalance` once a shard is over
  the threshold, fail with `ErrorKind::Refused` and change nothing. Each start makes one
  more request.
- `Segment::Hashed(IndexHasher)` names index entries by a keyed hash of their
  value (HMAC-SHA256), so that a listing of the bucket no longer shows the indexed
  values, nor their lengths but in blocks of 256 bytes. It works on
  `SecondaryIndex`, `MultiIndex` and `ShardedIndex`, whose shards then come from
  the hash too, and with `#[entity(index(segment = "hashed"))]`, whose methods
  take the hasher after the cipher. The entries live in `<root>/<kind>/.h1/`. The
  default stays `Raw`. Still visible: equal values within one index, how many
  values and members there are, member and entry names. `resolve_range` refuses a
  hashed index.
- Each hashed entry holds the value it is of, sealed with what was stored for it,
  so that a new hash secret can name it again. `index_hash::HashedEntry::parse`
  reads the two apart from an opened entry; `get_json` at the entry's key goes on
  giving what was stored. The value has the limit of an object of its own and
  takes nothing from the payload's. Entries without it, from a build of this
  version before it or written directly at the index's `key`, answer like any
  other, and `reindex`, `copy_to_hashed` or writing them again through the index
  adds it. `compat::check` with `sealed_formats` reports them
  (`Issue::HashedWithoutValue`).
- `SecondaryIndex::claim_op` and `put_op`, and `MultiIndex::add_op` and `put_op`,
  make the operation of a transaction that writes an entry of the index, with its
  value if it is hashed. `#[derive(Entity)]` uses them.
- `IndexHasher::get_or_create` makes the bucket's secret, sealed under the data
  key at `.conf/index-hash.json` (`INDEX_HASH_KEY`); `IndexHasher::open` reads
  it and never creates one. An unencrypted bucket can't have one. A passphrase
  change leaves it alone and `reencrypt` moves it to the new key after a
  rotation. If the secret is missing and the bucket has hashed entries,
  `get_or_create` fails with `ErrorKind::NotFound` and creates nothing: a new
  secret would find none of them, and a unique value could be claimed twice. To
  know that, it lists the bucket once before creating it.
- `SecondaryIndex::copy_to_hashed` and `MultiIndex::copy_to_hashed` copy the
  entries of an existing index to their hashed names, and `clear_unhashed` (also
  on `ShardedIndex`) deletes the old entries afterwards. Both are safe to run
  again after an interruption. The copy takes a value the index is known to have,
  and is refused with nothing written unless its entry is found under the name the
  segment given makes: with the wrong segment, or a mistyped root or kind, it
  would end without any error and find none of the values. Copying from
  `Segment::Raw` is also refused when every entry has a name that
  `Segment::Base64` could have given.
- `clear_unhashed` takes the segment the old entries were made with and a known
  value too. It fails with `InvalidInput`, with nothing deleted, unless the hashed
  index has that value, and then deletes only the entries the hashed index has
  with the same stored for them. The rest stay, listed in its
  `UnhashedClearReport` as `missing`, `conflicts` or `skipped`. The entries of a
  replaced secret are compared by the value they hold, and those without it are
  deleted only when the new index has as many that hold the same. An old entry
  written again while this runs isn't deleted with what it holds now. It makes one delete request per entry. In a `SecondaryIndex` under
  `Segment::Raw`, an entry whose name is also valid base64 (a UUID, for one) may
  be of a typed key that was copied as a text: it stays, in `skipped`, unless the
  hashed index has it as both. An index that mixes texts and typed keys gets there
  with two copies, one from each segment. One that never had typed keys is cleared
  with `SecondaryIndex::clear_unhashed_untyped`, which takes the caller's word for
  it and deletes those entries like the rest. The entries of a rehash that begins
  while it runs are never deleted, completed or not: they count as `unconfirmed`.
  Those of a secret the bucket has no record of, as after putting back an older
  `.conf/index-hash.json`, are `skipped`.
- `IndexHasher::begin_rehash`, `complete_rehash`, `abandon_rehash` and
  `rehash_pending` replace the secret, for after a data key leaked. `rehash`, on
  `SecondaryIndex`, `MultiIndex` and `ShardedIndex`, moves the entries: it names
  each again under the new secret from the value it holds, in a directory of their
  own (`.h1-2/`), while the old ones go on answering, and `clear_unhashed` deletes
  those at the end. The application has nothing to claim again, but for the
  entries without their value, which the `RehashReport` lists in `without_value`
  and leaves where they are. A `rehash` with a hasher that isn't the one of the
  rehash under way fails with `ErrorKind::Conflict`, and so does that of a
  `ShardedIndex` that is being rebalanced. `complete_rehash` takes the hasher that
  `begin_rehash` returned, and fails with `ErrorKind::Conflict`, changing nothing,
  if the rehash under way is another one. `abandon_rehash` takes it too, and fails
  the same way if that rehash was completed or another one is under way.
  `IndexHasher::ensure_current` tells a hasher that was replaced. `copy_to_hashed` and `reindex` refuse one, with
  `ErrorKind::Conflict` too, unless it is the bucket's or the one of the rehash
  under way: no lookup would find what they wrote. `begin_rehash` lists the bucket
  once, so as not to share a directory with the entries of a secret that was lost
  by putting back an older `.conf/index-hash.json`.

### Compatibility with older releases

- New module `s3db::compat`, for buckets that older releases wrote to, any of them back to v0.1.0:
  - `compat::check` reads a bucket, writes nothing, and reports which releases wrote each kind of record and
    object (`Detection`, also for a bucket several releases wrote to) and what that asks for (`Finding`, each a
    `Blocker`, an `Action`, `Optional` or `Info`). Without a cipher it reports what needs no key.
  - A migration that v0.6.3 or older left with its cursor is `Issue::LegacyUnfinishedMigration`, a blocker: this
    release finishes it only if no entry is left after the cursor, and refuses otherwise.
  - `compat::apply` runs the steps chosen, most of them operations the crate already had: `RecoverTransactions`,
    `RecoverUpdates`, `SettleDeletes`, `MoveTombstones`, `MoveTimes`, `ResealOlderFormats`, `RemoveWalRecords` and `HashIndexes`. It rewrites nothing while a
    transaction, a migration or a restore is unfinished, deletes only with `allow_delete`, lists what it couldn't
    bring up to date, and is resumed by running it again.
  - `MoveTombstones` gives a key of its own to each tombstone of v0.7.1 and older, which `check` reports as
    `Issue::SharedTombstones`. A move takes three writes; a sweep removes
    the copy left by one that died, and a tombstone that a removal had begun on when it
    died is removed, not moved.
  - `MoveTimes` (`move-times`) is for copying a bucket of the `files` engine to S3, R2 or another store. That engine
    has the creation time and the deadline of one of two names such as `a` and `a.json/b` at a hashed key, where only
    the local engines look: in the copy that entry had neither, and never expired. The step moves them to their usual
    keys. Run it on the copy before anything uses it, or on the source, where those that still have no place are
    left and reported. `check` finds them as `Issue::TimesAtHashedKeys`. It only runs when asked for.
  - `ResealOlderFormats` is new: it seals again, in the current format, what v0.7.1 and older wrote with
    AES-256-GCM and the streams of v0.6.3 and older. Until now they only got the current protection when
    something happened to write them again. It includes the writes that the spool of the backend you pass set
    aside, which `check` reports by the path of their file.
    The writes still queued there in an older format, which would bring it back to the bucket, are reported by the
    path of their spool file, by `check` and in `ApplyReport::unmigrated`: deliver them with
    `SpooledBackend::recover_pending` and run it again. So is a spool file that can't be read.
    One that can't be looked into, because the application has it open or it changed less than a minute ago, is
    `Issue::UnseenSpoolFiles` in `check` and is in `ApplyReport::unmigrated` too, so `is_clean` and `is_complete`
    are `false`. `s3db-inspect compat` prints both, and never delivers what is queued. If the application lets go of
    one while `check` or that step runs, the bucket is gone over once more, so that what it delivered is found too.
  - What `apply` fails to write is in its report and isn't queued in the spool: running it again does it. In the
    shell it would stay in a file of the user who ran it, which the application may not be able to read.
  - `HashIndexes` is a choice, not an upgrade (every release stored indexes the same way): it runs
    `copy_to_hashed` on the indexes given in `ApplyOptions::hashed_indexes`, and never deletes the old entries.
  - `compat::config::upgrade_tree` and `upgrade_section` rename the configuration keys that changed, on the parsed
    tree of any format.
  - Collections under `.conf/` are checked and upgraded too, their tombstones included. Only the prefixes where the
    crate keeps its own records (`.conf/backups/`, `.conf/txn/` and the others in the README) are left out: a
    collection there can't be told from them.
  - `Issue::MixedEntryFields` warns about a `migrate_entries` of v0.6.3 or older that died within its first 200
    entries. It left no record, and running it again transforms twice what it had rewritten. `check` compares the
    fields of the first entries of the collections those releases had migrated before, and of the ones in
    `CheckOptions::collections` (`compat check --collections`). One that had rewritten every entry, or that kept the
    names of the fields, can't be found. If the entries are meant to differ, `migrate::baseline` settles it.
  - `s3db-inspect compat check`, `compat apply` and `compat config` do the same from a shell. `--collection`
    describes a collection with another suffix or with hash buckets, `--index` the indexes of `hash-indexes`, each with a value it has now (`known=` or `known-hex=`), and
    `--algorithm` and `--max-object-bytes` set what `apply` seals with and how large an object it reseals.
    `--spool <dir>` names the directory of the application's spool, which isn't looked at without it.
    A comma that is part of the name of a collection is written `\,`. An
    argument they don't take is an error. `.conf/index-hash.json` is only created once nothing blocks
    `hash-indexes`, and what is missing is said as the flag that gives it.
- `s3db-crypto`: `Cipher::sealed_format` names the format a sealed object is in from its first bytes, without a
  key, with `SealedFormat`, `SealedWith` and `SealedLayout`.
- `key_rotation::reencrypt` leaves an entry that an expiry sweep claimed and didn't finish deleting, with the
  new `SkipReason::ExpiryClaimed`. Sealed again, the entry looked like a new one with no deadline and never
  expired. The next `ttl::expire_due` finishes it.
- `key_rotation::reencrypt` no longer waits for the copy of a pending delete that a backup holds under
  `.conf/backups/`. In a local bucket written by v0.6.3 or older, whose etags repeat, that copy kept it from
  ever completing.

### Encryption

- `s3db-inspect` opens buckets with key rotation: `S3DB_PASSPHRASE` is that of
  the active key, and `S3DB_RETIRED_PASSPHRASES` holds those of the retired ones
  as JSON (`{"<key id>": "<passphrase>"}`). It opens one written with encryption
  disabled if `--unencrypted` goes before the command, and refuses that flag in a
  bucket with a `.conf/encryption.json`. `compat apply` also refuses it if it
  finds an encrypted object.
- `s3db-inspect rebind` writes an object back with the algorithm it was sealed
  with. It always used XChaCha20-Poly1305, also in a bucket that uses AES-256-GCM.
- `get_or_create_cipher*` and `get_or_create_keyring*`: of several instances
  starting at once on a new bucket, one could fail with "refusing to initialize
  bucket encryption" because another had just set the bucket up. It now opens the
  bucket with the config the other one stored.

## v0.7.1 - 2026-12-24

### Upgrading and compatibility

- No existing API is removed or changed and no stored format changes.
- Some writes that used to be accepted are now errors (an oversized or too deeply
  nested value, a `run_update` the store can't hold), and so is a retried write
  that can't be confirmed, which used to be `Cas::Conflict`: see Transactions,
  Collections and maintenance, and Resilience and caching.

### Security

- Key derivation wipes Argon2id's 64 MiB of working memory before freeing it.
  The key could be computed from what was left there.

### New APIs

- `SecondaryIndex::reindex`, `MultiIndex::reindex`, `ShardedIndex::reindex`, and
  `reindex_<field>` generated by `#[derive(Entity)]`, make an index again from
  the entries of a collection, with `ReindexReport` and `ReindexConflict`.

### Backups

- A restored bucket has no indexes: lookups by an indexed value find nothing, and
  a unique value can be claimed by somebody else. It always was so and is now
  documented, with a way to make them again from the restored entries:
  `SecondaryIndex::reindex`, `MultiIndex::reindex`, `ShardedIndex::reindex`, and
  `reindex_<field>` generated by `#[derive(Entity)]`. Run them before letting
  writers in. They only add; a unique value the index gives to something else is
  left alone and listed in the `ReindexReport`.
- With a cache in front of the bucket, `backup_collection` no longer copies what
  another process has replaced, or misses what it has created, and
  `restore_collection` no longer resumes from an outdated cursor, which wrote a
  page of entries again over newer ones before failing.
- With a cache in front of the source, `backup_blobs` no longer copies a blob
  another process has replaced, misses one it has created, or fails on parts
  already swept.
- With a cache in front of the backup, `restore_collection` and `restore_blobs`
  no longer read objects of a backup since removed with `delete_backup`, under an
  id that was then used again.

### Resilience and caching

- `RetryBackend`: a write that had to be retried, and whose outcome can't be read
  back, is now an error. It was reported as `Cas::Conflict`, so when it had landed
  `Collection::update` applied the change a second time.
- With a cache in front of the bucket, `ReadSnapshot::get` no longer shows a
  value replaced before the snapshot was opened, or one written or created after
  it, because of what this process had cached. It now reads each version's time
  from the bucket every time.
- With a cache in front of the bucket, these no longer act on what another
  process has replaced since:
  - `Blob::sweep_orphan_parts` and `sweep_all_orphan_parts` could delete the
    parts of a blob in use.
  - `gc::sweep` could prune the archived version a tombstone needs for
    `Collection::restore`, or one younger than `history_max_age`.
  - `backup_collection` and `backup_blobs` could write over a finished backup
    under the same id before refusing it.
  - `migrate_entries` could pass over an entry, which then kept the old shape.
  - `Collection::restore` could bring back an older value than the last one
    deleted, or refuse to.
  - `Blob::delete` could report as deleted a blob that stayed in place,
    `retry_pending_purge` a delete still pending, and `Blob::put` left behind
    the parts of the blob it replaced.
- `Collection::delete`, `delete_without_archive` and `retry_pending_purge` no
  longer trust a cached absence: an entry another process had just created was
  reported as deleted and left in place.
- `Collection::put_versioned` archives the value it replaces even if another
  process wrote it after this one cached the entry. The write went through
  and that value was lost.
- With `CacheConfig::max_bytes` set, reading an object larger than it no longer
  empties the cache: that object is left uncached and the others stay.

### Transactions

- `txn::run`, `run_with_publisher` and `run_update` refuse a value over
  `MAX_OBJECT_BYTES` or one that nests 256 arrays or maps or more on every
  backend. `local` buckets on redb stored them, and the nested ones could not be
  read again. An oversized one already stored can still be read, but not written
  again at that size.
- `s3`/`r2`: a `txn::run` with a key over 1024 bytes fails, as before, but no
  longer leaves a record that `txn::recover_stale` can't roll back and that made
  every call return an error. Records already left like that go too.
- `s3`/`r2`: `run_update` still refuses a key over 746 bytes, whose lock doesn't
  fit in S3's 1024, but no longer leaves the locks of the other keys and a record
  that `recover_stale_updates` can't resolve. Those already left are released.
- `s3`/`r2`: a `run_update` that creates a key S3 can't list (one with a control
  character, U+FFFE or U+FFFF) writes nothing. It used to commit, write some of
  the other keys and return an error, with its locks and record left for good.
  `recover_stale_updates` now finishes those already left: it writes the other
  keys, and drops the value of the impossible one with a warning in the log.
- `files` engine: a transaction with a key it never accepts (`../x`, `x.s3dbrev`,
  `a//b`) can always be recovered. A `txn::run` with `../x`, or a committed
  `run_update` with any of them, made every `txn::recover_stale` or
  `recover_stale_updates` return an error. Those already left are resolved: the
  other keys of the `run_update` are written, and the impossible one is dropped
  with a warning in the log.
- `files` engine: a `run_update` that creates a key the engine reserves
  (`x.s3dbrev`) or takes for another (`a//b`) writes nothing and returns an error.
  It used to commit, write some of the other keys and only then fail.
- `files` engine: `recover_stale_updates`, finishing a committed `run_update` that
  created `a//b`, no longer overwrites `a/b` when that key exists. Its value was
  lost: what replaced it couldn't be decrypted under that name.
- `files` engine: a transaction with a key whose files the file system can't name
  still fails, but no longer leaves a record that makes every sweep return an
  error; those already left are resolved. With names of 255 bytes at most, that is
  a key over 180 bytes in `run_update` (its lock holds it in base64), and one with
  a segment over 246 bytes, or a NUL, in either. These errors are no longer retried.
- `files` engine: a `run_update` that creates both `a` and `a/b`, which can't be a
  file and a directory at once, writes nothing and returns an error. It used to
  commit, write `a` and only then fail, with its locks and record left behind and
  every `recover_stale_updates` returning an error. One that clashes with a key
  already stored fails as before, but no longer leaves its locks for the sweep.
- `files` engine: a `txn::run` creating `a/b` where `a` is stored, or `a` where
  `a/b` is, still fails, but can be rolled back: every `txn::recover_stale`
  returned an error. Those already left are rolled back too. Reading such a key
  now says that it doesn't exist, as on the other engines, instead of failing.
- `recover_stale_updates`: a key of a committed `run_update` that can't be written
  yet (on the `files` engine, `a/b` while `a` is stored) no longer holds up the
  others. The keys after it stayed unwritten and all of them locked, and every
  sweep put back the old value of those before it over any newer `put`. Now the
  others are written and unlocked; that one stays locked, with its value kept,
  and is tried again by each sweep, which still returns an error until it lands.

### Collections and maintenance

- `atomic::put_with_index` refuses a row or a pointer over `MAX_OBJECT_BYTES`
  (256 KiB), as every other write of an entry does. One already stored can still
  be read, but not written again at that size.
- `Collection::restore` refuses an archived entry that nests 256 arrays or maps
  or more, instead of bringing back one that no read accepts. Flatten it first
  with `migrate::migrate_history`, which reads up to 1024 levels. Neither that
  check nor finishing an interrupted `run_update` over such a value can overflow
  the stack any more.
- An overwrite or a delete interrupted while it archives a value whose etag
  already names an older one (as `local` buckets from 0.6.3 have) no longer
  leaves the newer value with the older one's creation time. `ReadSnapshot`
  could then show it at a time before it existed.

### LSM tables

- `Table::get_typed`, `scan_typed` and `scan_typed_where` return an error for a
  row that hasn't been flushed yet and doesn't match the table's schema, as they
  already did for a flushed one. A log written without the schema, or by v0.6.3
  or older, can hold such a row; it used to be returned with values of another
  type. The error names its key, and deleting that key clears it.

### Encryption

- `key_rotation::reencrypt`: a delete that isn't confirmed while it runs is
  still finished by the next `gc::sweep`. If the entry had just been rewritten,
  the sweep recorded the delete as done and the entry stayed.

### Tools

- `s3db-inspect --local <dir>` also opens a directory of the `redb` engine. It
  took every directory for a `files` one and failed, asking for a setting that
  only `--config` has.

### Documentation

- Documented on `Collection::list_names_page`: pages come in the order of the
  keys, not of the names as it said. `a-b` comes before `a`, and a collection
  with a hash prefix has no order to speak of. `list_names` does sort by name.
- Documented on `SecondaryLsmIndex`: integers go in as `ordinal::encode_u64` or
  `encode_i64`. The big-endian bytes it recommended nearly always contain a
  `0x00`, which the index refuses.
- Documented on `ReadSnapshot`: it only sees the past of entries replaced with
  `put_versioned` or removed with `delete`. After a `put`, an `update` or a
  transaction it returns the newer value.
- Documented on `atomic::put_with_index`: an update that changes the indexed
  value leaves the old value's pointer in place, to be released afterwards.
- Documented on `Cas::Conflict`: if a write landed, its reply was lost and another
  writer replaced it before the retry, it is still reported as a conflict, so
  `Collection::update` can apply a change twice. Store an operation id with the
  value where that matters.

## v0.7.0 - 2026-12-23

### Upgrading and compatibility

- Don't run v0.6.3 and this code against the same bucket at once, a shard
  rebalance included.
- Encryption config: `.conf/encryption.json` of a bucket created by this
  version, or migrated by `migrate_unwrapped_meta`, has two new fields,
  `format` and `bucket_id`. v0.6.3 refuses to open such a bucket, reporting a
  wrong passphrase, and never rewrites the file. Configs v0.6.3 wrote open as
  before and keep their format through passphrase changes and key rotations, so
  v0.6.3 can still open them.
- LSM tables: upgrade readers before writers. New SSTables carry a marked
  bloom filter that v0.6.3 refuses, so rolling back after a flush or a
  compaction leaves tables it can't read. Old SSTables stay readable; their
  filter is ignored until a compaction rewrites them.
- Streams: upgrade readers before writers. `Cipher::seal_stream` writes a new
  format that v0.6.3 and older refuse to open ("unknown cipher algorithm"),
  never returning wrong data. Existing streams stay readable, but without the
  new protection until they are sealed again.
- LSM manifests and logs now record which flush they follow. v0.6.3 reads the
  manifests but refuses a log this version wrote to: before rolling back, flush
  and close every table, then move its log away.
- Migrations: `migrate_entries` and `migrate_history` refuse an unfinished
  migration started by v0.6.3 or older while it still has entries left, since
  some may be rewritten already. Finish migrations before upgrading. One that
  died within its first 200 entries left no record and can't be detected.
- The migration record (`<prefix>/.schema.json`) has new fields
  (`history_applied`, `history_in_progress`, `in_progress.pending`).
- A `Backend` implemented outside this crate needs `delete_cas` for
  `Collection::delete`, `Blob::delete`, `ShardedIndex::complete_rebalance`,
  `expire_due`, `clear_expiry`, transaction rollback and `restore_collection` over
  an entry deleted since the backup or one with a deadline to clear. Releasing a `WriterLease` or a
  `run_update` lock works without it.
- Transactions left unfinished by v0.6.3 or older: `txn::recover_stale` removes
  their record and never deletes their keys, so a batch may stay half applied
  and need cleaning up by hand. It logs a warning for each; the full keys are
  only logged at debug level (target `s3db::detail`). To know them beforehand,
  read the records under `.conf/txn/` before the first `recover_stale`.
- Creation times (`<prefix>/.created/<name>.json`) have a new optional field,
  `last_created_at_ms`, and those of archived versions
  (`<prefix>/.history/<name>/<etag>.meta.json`) have `created_at_ms`. v0.6.3 reads
  both records and ignores the fields; records without them are read as before.
- `run_update` records can carry a new `packed` field, for values JSON can't
  hold. v0.6.3 reads such a record but ignores the field: if its
  `recover_stale_updates` finishes the transaction, it writes the JSON form, the
  same damaged value it always wrote for those types. `txn::run` records don't
  carry it, though v0.6.3 leaves in place such a value of a batch it rolls back,
  and its sweep fails if the value holds raw bytes. Old records are read as
  before.
- The mark an expiry sweep leaves while it deletes an entry
  (`<prefix>/.expiry-at/<name>.json`) has a new `claim` field. v0.6.3 reads it
  and ignores the field; marks it left are still finished, on whatever entry the
  name holds.
- A `ShardedIndex` rebalance marks the entries it is moving (first byte `0xc1`).
  v0.6.3 can't read a marked entry and reports it as invalid. The mark goes when
  the move is over, except on a few: those of a run that died, or of a claim
  made while its entry was being moved. Unmarked entries are read as before.
- `CacheBacking::Disk`/`Redb` now work in a private subdirectory of `dir`. The
  files older versions wrote as `dir/<key>` are not removed: delete them by
  hand once.
- `local` engines: a written key gets a clock-based (microseconds) etag, still
  a `u64` that v0.6.3 reads.
- Backups of a collection whose prefix contains `/` are stored under a new
  layout. Older backups can still be restored; v0.6.3 doesn't find the new
  ones.
- v0.6.3 restores a new backup without its archived versions, creation times and
  expiry deadlines, and can't go on with a restore that this version left
  unfinished among them. This version finishes one that v0.6.3 started, going
  through the entries again if the backup has times.

### Breaking changes

- `Collection::delete` returns an error when the delete isn't confirmed,
  instead of `Ok`. The tombstone stays `Pending` and is settled as before; the
  entry may or may not still be there. Index, sharded index and `Blob` removals
  do the same.
- `ExpiryReport` has a new field, `unarchivable`. A soft expiry of an entry that
  can't be decrypted used to fail every sweep, which also kept
  `MaintenanceScanner` from reaching GC and the collections after it, and left
  `set_expiry` and `clear_expiry` refusing the entry. It is now counted there and
  logged, and keeps its deadline.
- `migrate::baseline` refuses while a migration is unfinished, instead of
  discarding its cursor. `migrate::abandon_migration` gives one up.
- An entry, index value or transaction record that nests 256 arrays or maps or
  more is refused, on writing and on reading, instead of risking a stack overflow
  that aborts the process. One already stored has to be flattened with
  `migrate::migrate_entries`, which still reads up to 1023 levels. LSM rows keep
  their own limit.
- REST (`rest` feature): such an entry is answered with an error, and a map key
  that is itself an array or map is shown as a numbered placeholder instead of
  its JSON, which doubled the answer at every level.
- Each `local` engine refuses a directory holding the other's data: `redb` one
  with `files` objects and nothing of its own, `files` one with a used
  `s3db.redb`. After `s3db-local-migrate`, set `engine = "redb"`; to roll back,
  move `s3db.redb` out of the directory first. The `files` engine no longer
  lists `s3db.redb` as an object, nor creates a key by that name.
- `TxnOp` and `UpdateOp` have a private field: build them with
  `TxnOp::create`, `UpdateOp::create` or `UpdateOp::update`, which also take a
  `serde_json::Value`.
- `s3`/`r2`: `Backend::delete_cas` is a permanent error on an endpoint that
  ignores `If-Match` on `DELETE`, where it used to delete whatever was there,
  a newer version included. Cloudflare doesn't list that condition as supported
  on R2. `Collection::delete`, `Blob::delete`,
  `ShardedIndex::complete_rebalance`, `expire_due` and transaction rollback
  fail there too; releasing a `WriterLease` or a `run_update` lock still works.
  To find out, the first `delete_cas` of each backend writes and removes an
  object under `.conf/s3-delete-probe/`, which the credentials must allow.
- `InProgress` and `SchemaState` have new public fields, so code that builds
  them field by field no longer compiles.
- `EncryptionConfig` has two new public fields, `format` and `bucket_id`, so code
  that builds one field by field no longer compiles.
- Empty index values are refused: claiming, resolving or releasing `""` fails,
  including the generated `claim_x`/`release_x`. The typed API refuses to
  claim an empty key; an existing one can still be resolved and released.
  Generated `find_by_x` returns `None` if the entity no longer holds the value.
- `gc::sweep` history pruning now covers deleted entries (keeping the version
  a tombstone would restore). `gc::sweep` also deletes expired snapshot leases.
- LSM compaction deletes SSTables over an hour old under `{root}/sst/` that no
  manifest lists.
- LSM tables refuse a second open handle on the same WAL (a `<wal>.lock` file
  is created beside it), damage in the middle of a WAL, `rows_per_block = 0`,
  and a `put` on a typed table whose bytes aren't a valid row.
- `backup_collection` includes archived versions and fails if one can't be opened
  (`Collection::forget_history_version` removes it). `BackupManifest` and
  `RestoreProgress` have new public fields, and `RestorePhase` two new variants,
  `History` and `Times`.
- `backup_collection` includes creation times and expiry deadlines and fails if one
  can't be opened; delete the object the error names. `restore_collection` gives
  each restored entry the deadline it had in the backup, or none if it had none,
  instead of leaving the one there. An entry whose deadline has passed since is
  deleted by the next sweep.
- `backup_collection` refuses a `backup_id` that already names a finished
  backup of that collection, and an interrupted one holding entries that have
  since been deleted.
- `Collection::list_names_page` with `limit = 0` is an error.
- The `local` files engine refuses to create keys that collide with its own
  files (`*.s3dbrev`, `*.s3dblock`, its temporary files) or that are another
  spelling of a path (`a//b`). Existing ones stay readable.
- Empty passphrases are refused when creating, changing or rotating a key.
  Opening a bucket that already has one still works.
- `get_json` and the config readers report an existing, empty object as an
  error instead of returning the default value.
- The REST server answers `403` unless the request's host is `localhost` or a
  loopback address (or the bound address; any IP address for a wildcard bind).
- `MultiIndex::contains`, `members` and `count` take the cipher and open every
  entry they count, one request each: anyone who could write to the bucket
  could add a member (to a group of administrators, say) by creating an object
  with the right name. An entry that doesn't open is an error.
  `members_unverified` and `count_unverified` still answer from the listing.
- `Collection::list_all`, `find_all` and `MultiIndex::members_with` return an
  error when an entry can't be read, opened or parsed. They used to leave it
  out, so a wrong key looked like an empty collection. An entry deleted while
  listing is still left out.
- Creating an entry or a blob whose name is longer than 512 bytes is an error
  (`Collection::put`, `put_versioned` and `update`, `Blob::put`,
  `atomic::put_with_index`). One already stored can still be read, overwritten,
  deleted, restored and backed up.
- `Table::open` refuses a log holding rows from before a flush that isn't its
  own: another writer has published since, or the log is an old copy. They used
  to replace the newer rows. Move the log away to open the table without them.
  Opening for writing now reads the manifest, so it needs the bucket.
- With a `WriterLease`, `Table::open` also refuses rows logged under an earlier
  lease once another holder has opened the table, even if that one never
  flushed: flush before `release_lease`. Opening takes two more requests, and a
  clone of the lease kept outside the table can no longer renew it. A writer
  whose lease was taken over can't publish over a flush of the new holder.
- Releasing a lease leaves `{root}/WRITER-LEASE.json` in place, held by nobody.
- `lsm::LeaseRecord` has two new public fields, `generation` and `last_opened`.
- A writer refuses a manifest older than the one it last wrote or its log
  follows, so an old copy put back in the bucket (or the manifest deleted) no
  longer drops what was flushed since. After restoring or deleting a table on
  purpose, move its log away too, even an empty one. Read-only tables and
  `lsm::compact` can't tell.
- `lsm::Manifest` has a new public field, `generation`, of the new type
  `lsm::Generation`: the flush count, a random id per flush and the lease
  generation of the writer.
- LSM tables refuse a `put` or `put_typed` whose key is longer than 4 KiB
  (`SecondaryLsmIndex::put`: both keys together). Longer keys already stored can
  still be read, scanned and deleted, but not overwritten.
- `Table::open` refuses a `TableConfig::root` that is empty or has an empty, `.`
  or `..` component (`t/`, `a//b`, `../t`), and a `WriterLease` acquired for
  another root. On some backends such a table took rows and could never flush
  them. `Table::open_read_only` still reads one already stored. Before upgrading,
  flush such a table: rows left in its log can't be recovered by opening it.
- `Blob::delete` takes the cipher: `delete(backend, cipher, name)`. It deletes only
  the parts the manifest names. Those of an interrupted write under that name,
  or left by a delete that was itself interrupted, now wait for
  `Blob::sweep_orphan_parts`; calling `delete` again doesn't remove them.
- `delete_prefix` refuses a prefix that covers or lies inside `.conf/`: `"."` or
  `".conf"` deleted `.conf/encryption.json`, and with it access to all data.
  An old backup goes with `backup::delete_backup`, anything else key by key.
- `Collection::delete`, and a soft expiry, return an error and delete nothing when
  the copy `restore` needs can't be stored, or when the entry can't be decrypted
  (it may be sealed under another key). They used to delete it for good.
  `Collection::delete_without_archive` removes such an entry on purpose.
- `Collection::restore` refuses when the name holds a different value, written
  after the delete, instead of replacing it. It also brings back fields the type
  doesn't have.
- `KeyRing::active` is gone. Pass `KeyRing::cipher` to collections, blobs, LSM
  tables and everything else, and take a new one after `rotate`: it seals with the
  active key and opens with the retired ones. The active key alone, which made
  older data unreadable after a rotation, is now `KeyRing::active_only`.
- `forget_key` checks every object in the bucket first and refuses while one
  needs the key or can't be opened with any other. `forget_key_unchecked` doesn't
  look.
- `KeyUsageReport` has a new field, `unreadable`, and is no longer `Copy`.
  `scan_key_usage` now counts LSM SSTables and objects over the decompression
  limit, which it used to take for not needing the key.
- A stored value with bytes left over after it is an error wherever this crate
  decodes one: entries, indexes, LSM manifests and blocks, spools, migrations,
  REST. They used to be ignored, so with encryption disabled one flipped bit
  could make an LSM manifest read as an empty table, and the next flush dropped
  its SSTables for good. `Table::put` on a table with a schema refuses such a
  row too.
- Reading an LSM table with a schema is an error where a stored column is of
  another kind than declared, as when the table is opened with a different
  schema. It returned values of the stored kind, and compaction always failed.

### Security

- The encryption config of a new bucket carries a random bucket id under its
  authentication tag. It also carries a format number, so that a config from a
  later version is refused by name instead of as a wrong passphrase.
- A bucket can be pinned, so that another one under the same passphrase served
  whole in its place is refused (see New APIs). Without a pin such a swap still
  can't be detected: pin every bucket and give each its own passphrase.
- REST server: closes DNS rebinding, over HTTP/1 and HTTP/2.
- Object keys and entry names are kept out of log messages above `debug`
  level (the `s3db::detail` target carries the full errors).
- `s3db-inspect` and `s3db-local-migrate` escape control and text-direction
  characters in what they print from the bucket.
- Key rotation and passphrase changes verify the stored encryption config
  before signing it again, and a stale `KeyRing` can't rotate or forget keys.
- The data key unwrapped at bootstrap is wiped from memory.
- R2 `account_id` is validated, so it can't redirect signed requests to
  another host.
- With encryption disabled, a forged blob manifest can no longer make
  `Blob::get` allocate or panic on its declared sizes.
- A failed or cancelled `Cipher::open_stream` deletes its partial plaintext.
- `Cipher::seal_stream` binds every chunk to its stream with a random id, so
  chunks from two versions of the same object can no longer be combined into
  one that opens. With encryption disabled this only catches accidental mixes.
- LSM compaction refuses an SSTable with blocks cut out, which takes no key to
  do. It used to drop their rows, bring deleted ones back and delete the
  original.
- A hostile or damaged object nesting hundreds of levels can no longer overflow
  the stack and abort the process, or make the REST server's answer grow
  exponentially (see Breaking changes).
- Creating an object with the right name no longer makes it a `MultiIndex`
  member (see Breaking changes).
- `delete_prefix` can no longer delete the encryption config (see Breaking
  changes).

### New APIs

- `BucketFingerprint` identifies a bucket and its data key; it isn't secret and
  is stored as text. Get it from `bootstrap::bucket_fingerprint` or
  `KeyRing::fingerprint`, keep it outside the bucket, and open with
  `bootstrap::open_pinned_cipher` or `key_rotation::open_pinned_keyring`, which
  refuse any other bucket and never create one. It survives `change_passphrase`
  and changes with `rotate`. Works for existing buckets too.
- `migrate::migrate_history`: opt-in rewrite of archived versions, replacing
  the originals. `PendingRewrite` is exported.
- `backup::backup_blobs` / `restore_blobs`.
- `backup::abandon_restore`: gives up an unfinished `restore_collection` whose
  backup is damaged or gone, so that another backup can be restored there. What it
  had restored stays. Needs `Backend::delete_cas`.
- `backup::delete_backup`: deletes everything under one backup id. Cut off halfway,
  it never leaves a backup that restores as if it were complete; run it again.
- `Cipher::open_stream_to`, `open_stream_verified`, `opens_stream_start` and
  `STREAM_START_LEN`.
- `key_rotation::reencrypt`: moves everything in the bucket to the active key
  after a rotation, next to live traffic. Run it again if it was interrupted or
  its report isn't complete.
- `Cipher::with_retired_keys`, `Cipher::reseal`, `Cipher::reseal_stream` and
  `Cipher::authenticates`.
- `Cipher::open_oversized`: recovers objects that v0.6.3 and older compressed
  beyond what `open` agrees to decompress, up to a size you give. `open` keeps
  its limit.
- `Table::recover_oversized`: the same for an LSM table. Merges its SSTables into
  one that every read accepts, if any holds blocks v0.6.3 compressed beyond that
  limit.
- `Backend::get_stream_to` (`streaming` feature) and `Backend::evict`, both
  with default bodies. Custom decorators should forward them
  (`ThrottledBackend` may still copy a download through a temporary file).
- `Backend::get_uncached`: a read answered by the store, not by a cache. The
  default body evicts the key and reads it; custom decorators should forward it.
- `TypedCache::begin_read` / `TypedRead`: fill a miss through it so a value
  replaced during the read isn't cached.
- `SecondaryIndex::try_release_typed`, `MultiIndex::try_remove`.
- `SecondaryLsmIndex::open_read_only` and `table`.
- `FilesBackend::etag_floor`, `RedbBackend::bulk_load_with_etags`.

### Backend drivers

- `s3`/`r2`: under `RetryBackend` a delete, `get`, `get_range` or listing is no
  longer retried by the SDK as well (up to 20 attempts before), and a retried
  `delete_many` sends only the keys that failed. Between attempts there is only
  `base_backoff`, shorter than the SDK's: raise it or `max_retries` to ride out
  longer outages. The later pages of a listing keep the SDK's retries.
- `s3`/`r2`: listings ask for URL-encoded keys, so a key already stored with a
  character XML can't carry (`U+FFFF`, `U+FFFE`) no longer breaks the listing
  of its prefix.
- `s3`/`r2`: conditional writes and deletes are no longer retried by the SDK,
  so a lost reply is an error rather than a conflict with your own write. Use
  `RetryBackend`, or treat the error as "may have been applied".
- `s3`/`r2`: requests now time out; an object with no `ETag` is an error
  instead of "not found".
- `s3`/`r2`: a bucket that doesn't exist is an error. It used to read as an
  empty one: every key absent and every `delete` confirmed.
- `s3`/`r2`: `put_cas` over a key deleted since it was read is a
  `Cas::Conflict`, as in the `local` engines, not a permanent error.
- `s3`/`r2`: a listing the endpoint cuts short without saying how to continue
  is an error. `list_prefix` returned the part it had as if it were everything,
  and `list_page` ended at an empty page that had more after it.
- `s3`/`r2`: a `RequestTimeout` is retried, other 4xx no longer are (408, 409
  and 429 apart), and a 409 that is not about the condition is an error instead
  of a `Cas::Conflict`.
- `s3`/`r2`: a new key XML 1.0 can't carry (`U+FFFE`, `U+FFFF`, control
  characters) is refused, and `put_stream` refuses a file over 5 GiB before
  sending it.
- `s3`/`r2`: a write to a key over 1024 bytes, which S3 never takes, is refused
  before sending it. Such a write used to stay in the spool for good, retried
  by every `SpooledBackend::recover_pending`; one already there is now dropped
  with a warning, and is in neither count of the `RecoveryReport`.
- `SpooledBackend::recover_pending` logs a warning for a queued write the store
  rejects in a way retrying won't fix, such as a `403`. It stays queued, for
  when the credentials or the clock are put right.
- `r2`: the SDK's CRC32 checksums are only sent where an operation requires
  them, instead of on every upload.
- `s3`/`r2`: a failed delete, reported as unconfirmed, is no longer a
  success to the resilience stack: it counts in `..._errors_total` and, unless
  the request was at fault, is retried and counts against the circuit breaker.
- `s3`/`r2`: backends that share a spool directory, as two do with the default
  `local_dir`, no longer replay each other's pending writes.
- `local` `redb` engine: several processes, and several backends in one process,
  can have the same directory open and write to it; a second one used to get an
  error. v0.6.3 and older still need it to themselves: whichever comes second,
  an old process or a new one, is refused. Where the filesystem has no byte-range
  locks, or the directory isn't writable, it is still one process at a time.
- `local`: etags are never reissued after a delete.
- `local` files engine: invalid keys are permanent errors, and listing a page
  stops at its end.
- `s3db-local-migrate` keeps etags and skips temporary and database files.

### Resilience and caching

- Caches no longer keep a value read before a concurrent write, delete or
  `put_stream`, and on-disk caches sharing a `dir` no longer interfere.
- A write that fails or is cancelled may still land: `CachedBackend` leaves its
  keys uncached for one `ttl`, `RequestCache` for the rest of its life.
- `WriteCoalescer` keeps a write pending, and retries, until it is stored.
- Circuit breaker: a cancelled trial call reopens it, permanent errors don't
  open it, and a zero limit is treated as one.
- A damaged spool file no longer blocks recovery of the others.
- `SpooledBackend::recover_pending` counts a spool file that `redb` panics on
  while closing it as still pending, instead of panicking itself.
- A write the driver refuses without sending it, such as a key S3 can't list, is
  not left in the spool to be retried for ever. Other failed writes stay queued,
  those rejected for a reason that can be fixed (credentials, clock) included.
- `BatchLoader` bounds the tasks it spawns, not only the fetches.

### Transactions, collections and maintenance

- Transactions, `set_expiry`, `clear_expiry` and `expire_due` no longer decide
  on cached reads. `run_update` could overwrite another process's write made
  after the caller's read, and a sweep could drop a deadline another process had
  just set. They make more requests when a cache is in the stack.
- Transactions store values exactly as `Collection::put` does. `IpAddr`,
  `Uuid`, raw bytes, maps with number keys and NaN were written in their JSON
  form, which the typed read of the key then refused.
- A transaction that failed and was rolled back no longer comes back through
  the spool: `SpooledBackend::recover_pending` doesn't replay transaction
  records, locks or the keys a `txn::run` batch creates. Other writes,
  including those of an already committed `run_update`, are still replayed.
- Recovery no longer reverts writes newer than a `run_update`, rolls back only
  what the transaction itself wrote, stops a swept transaction from
  committing, and frees leftover records and locks.
- Recovery of a `txn::run` left unfinished by v0.6.3 or older no longer deletes
  any key. It took every key holding the value of the batch for its own, and
  could delete somebody else's. The leftovers of such a batch have to be
  cleaned up by hand, see Upgrading and compatibility.
- `txn::recover_stale` removes a record that a v0.6.3 sweep claimed and left
  behind. It used to stay for good, and `reencrypt` skipped its keys.
- `txn::recover_stale` and `recover_stale_updates` go on after a record they
  can't read or finish, and return the first error at the end. One damaged
  record kept every later transaction unfinished and its keys locked.
  `txn::run` no longer turns a conflict into an error because of such a record.
- `run_update` and `txn::run` refuse an empty key. `run_update` used to panic
  after storing its record, and every later `recover_stale_updates` panicked on
  it, leaving the ones after it unfinished; `txn::run` left a record that
  `recover_stale` could never roll back. Such records are now cleaned up.
- A `txn::run` stalled for longer than `max_age` could create one more key after
  `txn::recover_stale` had rolled it back, and die, leaving half a batch for
  good. The record of what a call rolled back now stays until one at least
  `max_age` later, and if the `run` never returned, a small object with its keys
  then stays under `.conf/txn-aborted/`. Every call checks those keys and
  deletes what such a `run` created. Update every process that calls
  `recover_stale`: an older one forgets the transactions it rolls back.
- `Collection::delete` and purge retries delete only the version they
  archived; history listings leave out nested names.
- `Collection::restore` and `gc::sweep` no longer remove the tombstone of a delete
  made while they run, which left that delete impossible to undo. A slow
  `delete` no longer makes `restore` bring back a value older than the last one
  deleted.
- An entry that v0.6.3 or older deleted and created again on a `local` engine can
  have the etag its earlier value is archived under. Deleting or overwriting it no
  longer leaves the current value out of the history, where `restore` brought back
  the earlier one. Both are kept: the earlier one becomes version `<etag>.2`.
- `ReadSnapshot::get` no longer returns a value written while it was reading, nor
  the one written after it when an earlier attempt to replace or delete the entry
  had failed. `put_versioned` and `delete` change nothing and return an error when
  the time the old version was archived can't be recorded.
- `ReadSnapshot::get` returns `None` for an entry that was deleted at that moment
  and created again, or restored, afterwards; it used to return the new value.
  `Collection::created_at` is still the first creation. Entries created again by
  v0.6.3, or with plain `put`, can't be told apart. Archiving a version takes one
  more read.
- `gc::sweep` goes on past a tombstone it can't read, keeping that entry's
  history, and returns the first such error at the end. One damaged record kept
  every other delete from being retried.
- `Blob::delete` keeps nested blobs, and the parts of a blob being created under
  the same name at the same time.
- `Blob::put` no longer deletes the parts of the blob it has just stored when a
  retried write conflicts with itself: that is now `Cas::Ok`.
- TTL: a later sweep finishes an expiry that failed halfway, and one failing
  entry no longer stops the sweep.
- TTL: reusing a name whose expiry was left half done no longer deletes the new
  entry, and `set_expiry` works on it at once. An entry rewritten after a sweep
  that died before deleting it is also kept, and needs a new deadline.
- TTL: setting again a deadline that was just being replaced, cancelled or swept
  could lose its marker, and the entry never expired. `set_expiry` now makes up
  to three more requests, and a sweep up to four more per due entry.
- TTL: an entry whose deadline was set to `u64::MAX` ("never") can be given
  another one. `set_expiry` took it for an expiry in progress and refused.
- TTL: `clear_expiry` fails while a sweep is deleting the entry. It used to
  return `Ok`, and the entry was deleted all the same.
- `ShardedIndex` claims stay unique across a rebalance.
- `ShardedIndex` returns an error when a rebalanced index has lost its
  `.shard-epoch.json`, instead of offering its claims again: restore that object
  from a backup. An index that was never rebalanced takes one more listing every
  five seconds of use.
- `ShardedIndex` reports a shard layout record with impossible values as an
  error. Rebalances and `occupancy` could list 2^31 shards because of one.
- `ShardedIndex::release` no longer deletes a claim somebody else made after the
  one it was asked to release was already gone.
- `ShardedIndex::resolve` could report a claimed value as free for up to 5
  seconds after a rebalance began, having looked in the old layout only, and
  `release` could return `Ok` leaving the moved claim in place. Both now read the
  shard layout again before answering: one more request per lookup, hit or miss,
  which a cache in the stack can answer.
- A `ShardedIndex` rebalance that failed or died could bring back a claim
  released meanwhile, for good. What it copies is now provisional until it has
  seen the old key again, and a claim takes the place of a copy left behind.
  Moving an entry takes 8 requests instead of 3.
- `ShardedIndex` claims, releases and rebalances no longer decide on cached
  reads. Behind a `CachedBackend`, a claim could be acknowledged on a layout
  another process had already abandoned, giving one value two owners.
- `resolve_range` compares its bounds with the raw values; inverted bounds
  return nothing.
- `#[derive(Entity)]` works with raw identifier fields (`r#type`).

### Backups

- Restoring a backup brings back when each entry was created and when it expires. A
  restored entry used to lose its deadline and never expire. Backups taken before
  this still restore, without either.
- `restore_collection` reads the whole backup before its first write. A missing or
  damaged object used to leave the collection half restored, and closed to the
  restore of any other backup.
- `restore_collection` no longer adds the backup's tombstone to an entry created
  again since, which left it live and deleted at once.
- `restore_collection` removes the tombstone of an entry deleted after the backup
  when it brings that entry back; it used to stay beside the live entry. The
  deleted value is still among its archived versions.
- `restore_collection` records when it brought a deleted entry back, as
  `Collection::restore` does, so `ReadSnapshot::get` no longer returns it for a
  moment when it was deleted.
- Restoring a backup brings back the archived versions, so an entry deleted before
  the backup can be restored in a bucket that never had it. They are added to the
  history already there: one whose etag names another value becomes version
  `<etag>.2`.

### Migrations

- A resumed migration neither skips nor transforms an entry twice, and starting
  a second runner takes over from the first, which fails. The record now keeps a
  digest of each rewrite before it is made (`PendingRewrite::new_digests`), so a
  resume knows whether it landed; it used to save its place once per 200 entries,
  and transformed again those rewritten after the last save.
- An entry that keeps losing to a conflicting writer now stops the migration,
  which reports it in `conflicted` and isn't recorded as applied: run it again.
  It used to go past the entry and record itself as applied, leaving that entry
  unmigrated.
- `migrate_history` refuses if an earlier migration's history pass was skipped
  and archives from before it remain.
- Writers have to keep the old shape until the migration is recorded as applied:
  a value in the new shape written over the entry an interrupted run stopped at
  is transformed again.

### LSM tables

- Fixes for rows lost or unreadable: failed or in-progress flushes, torn or
  partly written WAL tails, failed WAL writes, WAL directory sync, typed JSON
  nulls, deeply nested rows, and filtered scans returning replaced values.
- A damaged end of the log an interrupted flush left (`<wal>.rotating`) is
  reported as a warning. The rows in it were dropped silently. The damaged file
  is kept as `<wal>.damaged-<n>`, which the warning names, instead of being
  deleted; nothing reads it again, so remove it by hand once examined.
- Keys over 4 KiB from an older version no longer block every flush: the manifest
  records a shorter bound for them, which v0.6.3 reads too.
- A full manifest is detected before uploading, and maintenance compacts and
  flushes again.
- Cached read-only tables keep working after a compaction.
- Writer lease: an interrupted renewal no longer loses it, and a holder can't
  adopt a lease taken over from it.
- `LeaseRecord::acquired_at_ms` keeps the time the lease was acquired; renewals
  used to reset it.
- A table whose renewal finds its lease taken over stops writing at once, not
  when its last renewal expires, and doesn't publish a flush already under way.
  `Table::release_lease` waits for a flush under way.
- Releasing a lease that another process took over under the same holder id no
  longer frees that process's lease.

### Encryption

- Compression never produces an object that `open` would refuse.
- Opening a keyring bucket as a single-key one, or the reverse, says so.
- Rotation and passphrase changes that landed but reported a conflict are
  recognised.
- `scan_key_usage` counts stream-sealed objects.

### Performance

- LSM blocks are also cut at about 1 MiB, whatever `rows_per_block` says.
- The empty-bucket check before initialising encryption lists one page only.

### Tools and metrics

- `s3db-inspect verify` checks SSTables block by block; large stream-sealed
  objects are listed, not checked.
- Prometheus output has one `# TYPE` line per metric and escaped label values.
- A clock set before 1970 no longer panics.

### Packaging

- Each published crate carries the license text and a README, and has keywords,
  categories and the repository URL.

## v0.6.3

### Backend drivers

- `Backend::delete_cas(key, expected_etag)`: a compare-and-delete that
  removes a key only while it still holds the version the caller read, and
  returns `Cas::Conflict` otherwise (a missing key included). A
  read-modify-delete no longer discards a write that landed between its
  read and its delete.
- `local` (both engines) checks and deletes under the same lock or
  transaction as `put_cas`. `s3`/`r2` send `DeleteObject` with `If-Match`:
  an S3-compatible endpoint that ignores that header deletes
  unconditionally and the client can't tell, so check the endpoint
  (a `DELETE` with a wrong `If-Match` must answer `412`).
- A `Backend` implemented outside this crate gets an error from
  `delete_cas` until it implements it, never a silent unconditional delete.

### Resilience

- `RetryBackend` retries `delete_cas` like `put_cas`: when a retry
  conflicts and the key is gone, the first attempt landed and the call
  returns `Ok`.
- `SpooledBackend::delete_cas` drops this instance's queued writes to the
  key only when the delete lands, so a later sweep can't recreate it; on a
  conflict they stay queued. The conditional delete is never spooled itself.

## v0.6.2

### Resilience

- `spool::SpooledBackend::recover_pending` no longer replays an intent whose
  `put_cas` is still in flight in the same process: each op id is claimed
  by its writer before the intent is recorded and by a sweep before a
  replay. A sweep racing a write could land it first, hand the writer a
  `Cas::Conflict` for its own write, and make a read-modify-write retry
  (`Collection::update`, a counter) apply it twice.
- `SpooledBackend::put_cas` reads the key back when the remote call fails:
  if it holds the exact body just sent, the write landed with its reply
  lost, the intent is cleared and the call returns `Ok(Cas::Ok)`.
- `recover_pending` checks the key before replaying: one already holding
  the intent's exact body is cleared without a write.
- `SpooledBackend::delete`/`delete_many` drop this instance's queued writes
  to those keys before deleting, so a later replay of a "must not exist"
  (`expected_etag = None`) write can't recreate a deleted key.
- Still undetectable (documented in `spool`): a write whose outcome stayed
  unknown (remote call and read-back both failed, crash, cancellation) that
  did land, and whose key another process deleted before the next sweep.

### Security

- `spool` and `cache` `redb` files are owner-only (`0600`); they were left
  at the umask mode, exposing key names to other accounts.
- `local` files driver: `validate_key` allow-lists normal path components,
  closing a Windows drive-prefix/root escape from the bucket directory.
- `rest`: 500 responses no longer echo the error chain to the (unauthenticated)
  client; a malformed `?after=` is a 400.

### Dependencies

- Everything updated to latest, including `redb` 5 and `lru` 0.19.

## v0.6.1

### Resilience

- `spool::SpooledBackend`: one `redb` file per instance
  (`<spool_root>/<random>.redb`) instead of a fixed `spool.redb`. `redb`
  locks its file exclusively, so a second backend on the same directory —
  in the same process or another one — failed every `put_cas` with
  "Database already open".
- `SpooledBackend::recover_pending` also adopts sibling files nobody holds
  open and older than `MIN_ORPHAN_AGE` (60 s), replays them onto its own
  `inner`, and deletes each once drained. Picks up a pre-0.6.1
  `spool.redb` the same way.
- `WriteSpool` removes its own file on drop when nothing is pending.
- `ResilienceConfig::local_dir`: documented as one directory per backend.

## v0.6.0

### Backend drivers

- Dropped the Azure and GCS drivers: `azure.rs`, `gcs.rs`,
  `BackendConfig::Azure`/`::Gcs`, `AzureParams`/`GcsParams`, and their
  crate dependencies are gone. `local`, `s3` (and `r2`, the same driver)
  remain.

### Local storage

- `local::FilesBackend`: closed the live-race half of its two-file CAS
  tear — reads now take a shared flock, writes an exclusive one, so a
  concurrent reader can no longer observe a data file and its rev
  sidecar mid-update. The crash-only tear (a kill between the two writes)
  is unchanged; only `RedbBackend` closes that one.
- `local::RedbBackend`: the bucket directory and `s3db.redb` are now
  created owner-only (0700/0600).
- `bin/s3db-local-migrate`: added a verify pass — every migrated key is
  read back from the new `redb` file and compared byte-for-byte against
  the original before the tool reports success.

### Transactions

- `txn_update::apply`: `already_ours` now decrypts and compares
  plaintext instead of comparing ciphertext, which was never equal
  across two seals of the same value (each seal uses a fresh random
  nonce) — recovery re-running an already-applied op no longer
  spuriously conflicts with its own prior write.

### Resilience

- `resilience::build_resilient_backend` now returns a `ResilientBackend`
  exposing the `SpooledBackend` handle it wires in, so callers can drive
  `recover_pending()` themselves.
- `wal::put_cas_with_wal` is deprecated in favor of
  `spool::SpooledBackend`, which retries automatically instead of only
  diagnosing.

### Performance

- `collection::put_versioned` now writes the archived version's body and
  its `archive_history_timestamp` concurrently; the live put still runs
  strictly after both, since `ReadSnapshot::get` falls back to the live
  value when no archived version is retired yet.

### Logging

- Replaced bare `eprintln!`/`println!` call sites with structured
  `tracing::warn!`, one target per module (`cache.rs`, `s3.rs`,
  `collection.rs`, `local/files.rs`, `local/redb_backend.rs`).

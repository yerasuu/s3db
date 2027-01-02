# Transactions

[Wiki index](README.md)

These are transactions over collections and indexes. A [database](databases.md) of `s3db::db` commits its batches whole
by itself, and shares nothing with them.

S3 has no multi-object transaction; `s3db` builds two protocols out of conditional writes. On the `redb` engine both
use one native transaction instead.

| Call | Writes | Result |
|---|---|---|
| `txn::run` | creates only | `Cas::Conflict` if any key already exists; nothing left behind |
| `run_update` | creates and updates | `UpdateReport` |

**Only the ops of `Collection::put_op` keep [history](#history).**

## Create-only batches

```rust
use s3db::{SecondaryIndex, Segment, txn};
use s3db::txn::TxnOp;
use std::time::Duration;

let by_title = SecondaryIndex::new("notes.index", "title", Segment::Raw);
let ops = vec![
    TxnOp::create(NOTES.key("t1")?, &note)?,
    by_title.claim_op("hello", &"t1".to_string())?,
];
let outcome = txn::run(b, &cipher, ops).await?;

// At startup and periodically: roll back what a crashed process left.
let rolled_back = txn::recover_stale(b, &cipher, Duration::from_secs(300)).await?;
```

`txn::run_with_publisher` also sends a `ChangeEvent` per write to a `ChangePublisher`, only after the whole batch
committed (delivery is fire-and-forget). `Entity::create_op`, `<field>_claim_op` and `MultiIndex::add_op` build ops
for derived entities and indexes.

## Batches with updates

```rust
use s3db::{recover_stale_updates, run_update};

let (_, etag) = NOTES.get::<Note>(b, &cipher, "t1").await?;
let ops = vec![
    NOTES.put_op("t1", &Note { text: "new".into() }, etag.as_deref())?, // over the version read
    NOTES.put_op("t2", &note, None)?,                                   // must not exist yet
];
let report = run_update(b, &cipher, ops).await?;
assert!(report.is_committed());

recover_stale_updates(b, &cipher, Duration::from_secs(300)).await?;
```

`report.state` is `NotApplied` (a key was locked or had moved on), `Applied`, or `Unfinished`: committed, with some
writes still to be made by recovery. Don't run an `Unfinished` batch again.

| Op | For |
|---|---|
| `Collection::put_op`, `Entity::put_op` | An entry, with its history |
| `SecondaryIndex::put_op`, `MultiIndex::put_op` | The entry of an index. No op of an entry writes its indexes |
| `UpdateOp::create`, `UpdateOp::update` | Any other key, such as that of a `Singleton`. `update` [refuses that of an entry](#history) |

What to know:

- Atomic against other `run_update` calls, **not isolated against plain writes**: a `Collection::put` doesn't see the
  locks. The transaction wins: a key overwritten that way is listed in `report.overwrote_unlocked`, or in the report of
  `recover_stale_updates` if that was what wrote it, and in a warning in the log. The value it had is kept, see
  [below](#values-that-a-transaction-replaced).
- A crashed transaction leaves locks; only `recover_stale_updates` frees them. Run it at startup and periodically,
  with a `max_age` well above the longest pause a live process can have.
- A committed value that can never be stored is kept under `.conf/txn-update-aborted/` for a person to resolve.

### History

`Collection::put_op` does what `put` does: the value it replaces is archived, a creation has its time recorded, and the
deadline of the entry stays as it is. A `put` or `update` that got no answer so finds that its value was stored, also if a
transaction read it and replaced it before the retry. A recovery keeps the same history.

- It costs what it does in `put`: two reads and two writes per value replaced, less the read that the transaction makes
  anyway, and a write per creation. `without_history()` turns it off. Up to eight entries are archived at a time.
- It archives with the locks held and before committing. If a value can't be archived, `run_update` fails and nothing is
  written. Readers see the batch half written for no longer than without it. A snapshot opened while the transaction
  runs can read the old value first and the new one later.
- **`UpdateOp::update` on the key of an entry is refused** with `ErrorKind::InvalidInput`, and nothing of the batch is
  written: it would keep none, and [a write without an answer](entities-and-collections.md#create-read-compare-and-swap)
  could be made twice. `op.key` changed afterwards has the same effect. The record of when the entry was created
  (`<prefix>/.created/`), which says its key, is what tells. It is looked for under every prefix and name that the key can
  be made of, so each `UpdateOp::update` takes some reads more: two for `notes/a.json`, five for `app/notes/a.json`, 20 for
  one with five `/`. More dots, and a part that looks like a hash prefix, add some. No other op does.
- **Some entries can't be told from other objects, and there it still goes ahead and keeps nothing.** Use `put_op` for
  them too:
  - those without that record: created `without_history()`, by `txn::run` or `UpdateOp::create`, or by `put` or `update`
    before 0.8.0;
  - in a collection with a hash prefix or another suffix than `.json`, those that a release before 0.9 created, until
    they are deleted and created again or restored, and those whose record such a release has written again since;
  - those with a suffix that begins with neither `.` nor `/`, such as `-v2.json`;
  - in a collection with a hash prefix or another suffix, those with a key of more than some twenty `/`.
- If a release before 0.9 created an entry `x` in a collection with a hash prefix or another suffix, a key
  `<prefix>/x.json` of your own is refused as well: write it with
  `Collection::new("<prefix>").without_history().put_op("x", ..)`, or use another key.
- An op of a collection `without_history()` that was serialized and read back is judged by its key too. Build it
  where you run it if other handles of the collection keep history.
- `UpdateOp::create` and `txn::run`, which replace nothing, don't record when they create an entry.
- **Build the ops with a collection as the rest of the application has it**, `without_history()` or not.
- A release before 0.9 that finishes the transaction of a process that died keeps the values, archived by then, but
  records no creation.

### Values that a transaction replaced

A plain write that lands while a `run_update` is writing the same key was told that it was stored. Before the
transaction overwrites it, it stores a copy under `.conf/txn-update-replaced/`, and leaves the key as it is while that
can't be confirmed (`Unfinished`). It costs one write more, and only when this happens. `report.kept_copies` has the keys of
the copies:

```rust
#[derive(Default, serde::Deserialize)]
struct Replaced {
    key: String,
    value: Note,
}

for copy in &report.kept_copies {
    let (replaced, _) = s3db::get_json::<Replaced>(b, copy, &cipher).await?;
    // Merge `replaced.value` into what is at `replaced.key`, if it still matters.
    s3db::delete_object(b, copy).await?;
}
```

- **Nothing deletes the copies but you**: neither `gc::sweep` nor another transaction. If plain writes and transactions
  often meet at the same keys, look at them regularly, or do those writes with `run_update` too.
- `recover_stale_updates` returns the same two lists for what it overwrote. If it returns an error, or the process dies
  first, what is under the prefix is the whole account. `s3db-inspect ls .conf/txn-update-replaced/` lists it,
  `s3db-inspect get` shows a copy, and `compat::check` reports `ReplacedValues`.
- What an op of `Collection::put_op` overwrites like this is also in the history of the entry. The copy is there all the same.
- A copy also has `txn_id` and `replaced_at_ms`. That of the entry of a hashed index has all of it in `raw`, for
  `HashedEntry::parse`. An object that wasn't a value has a null `value`, and is in `raw`, or in `sealed` if the
  cipher didn't open it.
- `Collection::put` and `update` look for a copy when an attempt of theirs
  [got no answer](entities-and-collections.md#create-read-compare-and-swap). Delete one only once the write of that value has returned.
- A key deleted meanwhile is written again, and listed without a copy.

## What readers see meanwhile

Except on `redb`, a transaction is all-or-nothing in how it ends, **not in what others read while it runs**. No read
looks at the records or locks of a transaction: not `get`, listings, index lookups, snapshots or backups.

| While it runs, or after a crash until its recovery | `txn::run` | `run_update` |
|---|---|---|
| Some keys of the batch without the others | yes | yes, once committed |
| Values that are undone later | **yes**, if the batch conflicts, fails or crashes | no |
| Ends with | `txn::recover_stale` | `recover_stale_updates` |

- Keep values that must always be read together in one entry.
- Don't act on a key that `txn::run` may be creating (an e-mail sent, a payment made) before that call returns
  `Cas::Ok`. If readers can't know, use `run_update` with `UpdateOp::create` only: it writes nothing before
  committing (or `Collection::put_op` with no etag). In exchange, a plain write that creates one of its keys at the same time can be overwritten, and is
  then listed in `report.overwrote_unlocked`, with a copy kept; `txn::run` would give way to it.
- Run both recoveries at startup and periodically: they end what a crash left in sight.
- A backup taken meanwhile keeps the half it saw, and no recovery completes it where it is restored.

On `redb` a batch appears all at once. Two reads are still two instants, with a whole transaction possibly in between,
and `list_all` or an index lookup followed by its entry are several reads.

## Stores without conditional deletes

On R2 or MinIO, undoing a `txn::run` or freeing a lock never takes what somebody else has just written there: the
object is replaced on condition that it hasn't changed, by a [marker](configuration-and-backends.md#conditional-deletes)
that counts as no object. A `Backend` of your own gives that guarantee with its `delete_cas`.

If that one always refuses, a failed `txn::run` couldn't be undone and the keys of a `run_update` would stay locked. So
both fail with `ErrorKind::Refused` and write nothing. That goes too for a decorator of your own that forwards `delete_cas`
to the `s3` or `r2` driver from another task, on an endpoint without conditional deletes. To find out, they ask for an
object that isn't there to be deleted, `.conf/txn/.delete-check.json` or `.conf/txn-update/.delete-check.json`: one
`delete_cas` for each transaction on a `Backend` of your own (a second one if the first answers `Cas::Ok`, which can't be
true, as when a retry decorator takes a refusal for a delete that was done), and none with the drivers and decorators of
this crate. A `Backend` with a [native transaction](#one-native-transaction-redb) isn't asked, since it needs none of
this. Yours is asked only until it answers if it [keeps a `DeleteCasCheck`](configuration-and-backends.md#asked-once-about-conditional-deletes).

## One native transaction (`redb`)

`Backend::as_atomic()` returns the capability when the backend has it. `put_with_index` writes an entry and its index
pointer together; `AtomicBackend::commit_batch` takes `BatchOp::put` / `BatchOp::delete` on raw keys with sealed
bodies.

```rust
use s3db::{PointerPut, RowPut, put_with_index};

if let Some(atomic) = backend.as_atomic() {
    let outcome = put_with_index(
        atomic,
        &cipher,
        RowPut::new(&NOTES, "t3", &note, None),
        PointerPut::new(&by_title, "third", &"t3".to_string(), None),
    )
    .await?;
}
```

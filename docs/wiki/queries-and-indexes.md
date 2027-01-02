# Queries and indexes

[Wiki index](README.md)

There is no query language and no server-side filtering. You read by name, list a collection, or keep an index. For
range queries over many rows see [LSM tables](lsm-tables.md).

## Listing

```rust
let names = USERS.list_names(b).await?;                          // all, sorted
let (page, next) = USERS.list_names_page(b, None, 100).await?;   // pass `next` as `after` for the following page
let all: Vec<User> = USERS.list_all(&backend, &cipher).await?;   // unordered
let active: Vec<User> = USERS.find_all(&backend, &cipher, |u: &User| u.logins > 0).await?;
let many = USERS.get_many::<User>(b, &cipher, &names, s3db::MemoryBudget::default()).await; // one Result per name
```

`list_all` and `find_all` take `&Arc<dyn Backend>` and `&Arc<Cipher>`; they fetch the whole collection on every call,
so keep them for small collections and admin tools. They fail with `ErrorKind::Refused`, and return nothing, if the values
that they return take more than `max_list_bytes` (1 GiB if not set): for more, go over `list_names_page` and load each page
with `get_many`. `list_names_page` follows key order, which differs from name order
when one name starts with another or the collection uses a hash prefix. `BatchLoader::load_many` does the bounded
fan-out over raw keys; `MemoryBudget` (default 64 objects of 256 KiB) sets the concurrency.

Keys sort as bytes, so `"10"` comes before `"9"`. `s3db::ordinal::encode_u64` / `encode_i64` give fixed-width names
whose order is numeric.

## Unique index: `SecondaryIndex`

One object per value, at `<root>/<kind>/<segment(value)>.json`, holding whatever pointer you store.

| `Segment` | Key holds | Accepts |
|---|---|---|
| `Raw` | the value itself | a single safe path component |
| `Base64` | URL-safe base64 (reversible, not secret) | any non-empty string |
| `Hashed(hasher)` | keyed hash of the value | any string; no range queries |

A claim and the entry it points to are two objects. The safe order is: claim with `claim_self_healing`, write the
entry, then `confirm_claim`.

```rust
use s3db::{SecondaryIndex, Segment};

const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("users.index", "email", Segment::Raw);

#[derive(Serialize, Deserialize, Default, PartialEq)]
struct Pointer {
    user: String,
}

let me = Pointer { user: "alice".into() };
let c = &cipher; // a reference, so that the `async move` block below doesn't take the cipher
let claimed = BY_EMAIL
    .claim_self_healing(b, c, "alice@example.org", &me, |holder: Pointer| async move {
        // Is the existing claim still backed by an entry that holds this value?
        let (user, _) = USERS.get::<User>(b, c, &holder.user).await?;
        Ok(user.is_some_and(|u| u.email == "alice@example.org"))
    })
    .await?;
// ... write the entry ...
let still_mine = BY_EMAIL.confirm_claim(b, &cipher, "alice@example.org", &me).await?;

let (pointer, _etag) = BY_EMAIL.resolve::<Pointer>(b, &cipher, "alice@example.org").await?;
BY_EMAIL.release_if_held_by(b, &cipher, "alice@example.org", &me).await?;
```

Also: `claim_once` (one attempt, `false` if taken), `release` (frees it whoever holds it), `release_if_unused`,
`claim_inline` / `resolve_inline` (store a copy of the value in the pointer, one read instead of two; you keep it
fresh), and `claim_once_typed` / `resolve_typed` / `release_typed` for `IndexKey` types (`str`, `String`, `[u8]`,
`u64`, `u128`). To claim inside a transaction use `claim_op` or `put_op` ([transactions](transactions.md)).

A claim can outlive the value (a release was skipped or failed): check that the entry you resolve still holds it.

## One-to-many: `MultiIndex`

One object per `(value, member)` pair, at `<root>/<kind>/<value>/<member>.json`.

```rust
use s3db::MultiIndex;

const BY_STATE: MultiIndex = MultiIndex::new("jobs.index", "state", Segment::Raw);

BY_STATE.add_member(b, &cipher, "queued", "job-1").await?;
BY_STATE.add(b, &cipher, "queued", "job-2", &"title".to_string()).await?; // with a payload
let members = BY_STATE.members(b, &cipher, "queued").await?;
let yes = BY_STATE.contains(b, &cipher, "queued", "job-1").await?;
let n = BY_STATE.count(b, &cipher, "queued").await?;
BY_STATE.remove(b, "queued", "job-1").await?;
```

`members`, `count` and `contains` open each entry they count. `members_unverified` and `count_unverified` go by key
names only, which anyone with write access to the bucket can create: **never decide on access with them**.
`members_with` returns payloads, `clear` drops all members of a value, and refuses (`ErrorKind::Refused`) if there is a
database of `s3db::db` among them.

`members`, `members_with` and `members_unverified` hold all the names in memory, and fail with `ErrorKind::Refused` if
those take more than `max_list_bytes` (1 GiB if not set), or if the payloads of `members_with` do. `count`, `count_unverified` and `clear`
go page by page and have no limit.

## Hot unique index: `ShardedIndex`

A `SecondaryIndex` spread over 2^n shards, rebalanced online in two phases.

```rust
use s3db::{InMemoryMetrics, ShardedIndex};

let hot = ShardedIndex::new("events.index", "id", Segment::Raw);
hot.claim_once(b, &cipher, "evt-1", &me).await?;
let (found, _etag) = hot.resolve::<Pointer>(b, &cipher, "evt-1").await?;
hot.begin_rebalance(b, &cipher).await?;   // or maybe_rebalance(.., threshold) from periodic maintenance
hot.complete_rebalance(b, &cipher).await?;
let per_shard: Vec<usize> = hot.occupancy(b, &cipher, &InMemoryMetrics::default()).await?;
hot.release(b, &cipher, "evt-1").await?;
```

`complete_rebalance` waits for a claim in the old layout that its caller gave up on. While one that a shutdown cut off may
still land there, or one is [queued](cache-and-spool.md#write-spool), it fails with `ErrorKind::Conflict` and the
rebalance stays in flight, with every claim reachable: call `recover_pending`, or wait, and call it again.

A caller that claims a value just as a rebalance ends, and dies before it is told of the new layout, leaves its claim in the
old one. It was never acknowledged and nothing finds it. `complete_rebalance` deletes such claims once it is over, which
takes one more listing of the index, and `maybe_rebalance` those it comes across; `occupancy` counts them until then. On a
store that hides keys, as MinIO, one whose value isn't claimed in the layout in use stays, with a warning, since releases
up to 0.8.x could leave good claims behind there: run `reindex` and delete it with `Backend::delete`. An object that isn't a
claim of the index stays anywhere, with a warning too.

Keep in the pointer who owns the value. If a rebalance ends during a `claim_once`, and the value is then claimed for an equal
pointer that may be of this call or of another one, it fails with `ErrorKind::Unconfirmed`: only the pointer can tell whose it
is.

Rebalancing works on every built-in driver; a `Backend` of your own needs a `delete_cas` that doesn't refuse. Behind a cache, `resolve`
can lag another process by up to the cache TTL; claims and releases read past the cache.

## Range queries

`resolve_range(start, end)` returns the entries with `start <= value < end`, in order. It needs `Segment::Raw` and the
`redb` engine; other backends return an error.

```rust
let range: Vec<(String, Pointer)> = BY_EMAIL.resolve_range(b, &cipher, "a", "c").await?;
```

The entries are held in memory together. If they have more than `max_get_bytes` in all (256 MiB if not set), the call fails
with `ErrorKind::Refused` and returns none: ask for shorter ranges, or raise the limit. It counts them as they are stored
and once more decompressed.

## Hashed indexes

`Segment::Hashed` names each entry by a keyed hash of its value (HMAC-SHA256, 43 characters whatever the value's
length) under a secret of the bucket, the `IndexHasher`, kept sealed at `.conf/index-hash.json`:

```rust
let hasher = IndexHasher::get_or_create(b, &cipher).await?; // setting the bucket up
let hasher = IndexHasher::open(b, &cipher).await?;          // every later start: never creates one
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher.clone()));
```

With `#[entity(index(segment = "hashed"))]` the generated methods take the hasher after the cipher
(`user.claim_email(b, &cipher, &hasher)`), and `User::email_index(&hasher)` takes the place of `EMAIL_INDEX`.
What it does not hide:

- that two entries of one index have the same value, how many values there are and how many members each has: enough
  to recognise the values of a field that has few of them, such as a state or a role;
- member names and entry names, and when each entry was written, which ties a hash to the entry written with it;
- the hash of a value to whoever can make the application index one of their choice and watch the bucket;
- roughly how long a value is: the entry holds it, padded to a multiple of 256 bytes, so the size shows how many of
  those blocks it takes;
- anything to whoever holds the data key, since the secret and the values are sealed under it. After a data key leaked,
  rotate it and then replace the secret, as below.

A hashed index has no `resolve_range`. A passphrase change doesn't touch the secret, and after a key rotation
`reencrypt` writes it again under the new key. A backup doesn't include it, as it doesn't include indexes. Without it
no hashed entry can be found, so keep a copy of that object, and a new one after each rehash or key
rotation. If it goes missing, both `IndexHasher::open` and `get_or_create` fail rather than use another one over the
entries there are: put the copy back. On MinIO, which may not list those entries, `get_or_create` creates a secret only
in a bucket that holds nothing but its encryption config. To hash the first index of any other, call
`get_or_create_unchecked`.
With no copy every hashed index is lost: stop the writers, delete everything under the `.h1/` and `.h1-<n>/` directories
of every index, call `get_or_create`, and make the indexes again with `reindex`.

An index that already has entries moves in two steps, with its writers stopped: `copy_to_hashed`, on the hashed
`SecondaryIndex` or `MultiIndex`, copies every entry to its hashed name, and once the application reads the hashed
index, `clear_unhashed` deletes the old ones that have their copy. Both can be run again after an interruption.

```rust
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
// The segment the entries have now, and a value one of them is known to have.
let report = by_email.copy_to_hashed(b, &cipher, Segment::Raw, "ana@example.org").await?;
// Later, with the same two:
let report = by_email.clear_unhashed(b, &cipher, Segment::Raw, "ana@example.org").await?;
```

Nothing stored says how the names were made, and with the wrong segment every value would be hashed wrong and every
lookup would miss. So the copy is refused, with nothing written, unless the entry of the known value is found under the
name that segment gives it. Take the value from the application's data, not from a listing, which shows names and not
values. The entries of `claim_once_typed` are base64 whatever the segment: pass `Segment::Base64` and the typed value.
The copy also refuses `Segment::Raw` when every name is one `Segment::Base64` could have given; an index whose values
really look like that is made again with `reindex`. One under `Segment::Raw` that mixes typed keys and text takes two
copies, since a name doesn't say which it is and neither copy can tell: from `Segment::Raw` with a text as the known
value, and from `Segment::Base64` with a typed key. The second reports as `skipped` the texts that aren't base64.

The copy leaves the old entries as they were. Before `clear_unhashed`, which can't be undone, check that:

1. the report `is_complete()` and `checked` is about the number of entries the index should have;
2. the hashed index resolves several values taken from the application's data (`resolve`, `resolve_typed`, or `members`
   for a `MultiIndex`), of each kind it holds, and gives for each what the old index does.

If a lookup misses, don't clear: the old index is intact, and what the copy made is all under `<root>/<kind>/.h1/`
(`.h1-<n>/` after a rehash). Make the hashed index with `reindex` instead, once that directory is emptied.

`clear_unhashed` deletes nothing unless the hashed index has the known value, and then only the entries whose value it
has with the same stored for it. The others are left and listed in the report: `missing` (never copied, or released
since), `conflicts` (it has the value with something else) and `skipped` (not entries of this index, or they don't open,
or their name doesn't say which value it is). Don't run the copy again for a value released since, which would bring it
back. Once you know that none is needed, pass the `kept()` keys of each list to `Backend::delete_many`. A list keeps 1000
at most: while its `omitted()` isn't 0, run `clear_unhashed` again for the others.

Under `Segment::Raw`, a name that is also valid base64, as every UUID and most hexadecimal digests are, can be a text
or a typed key. In a `SecondaryIndex` it is deleted only if the hashed index has both, as after the two copies above,
and is `skipped` otherwise. If nothing was ever claimed in the index with `claim_once_typed`, say so by calling
`clear_unhashed_untyped` instead, which deletes those too once the hashed index has them.

An old entry that a writer changes while it is being cleared is compared again and not lost. One that is still on its way
to the store is waited for, or refused with `ErrorKind::Conflict` if a shutdown cut it off, and one that is
[queued](cache-and-spool.md#write-spool) counts in `unconfirmed` until `recover_pending` has delivered it.

After a rehash, each old entry is compared with the new one by the value it holds; `from` doesn't matter for them. Those
without their value (see below) are deleted when the new index has at least as many entries that hold the same, and
otherwise all of those are listed in `missing`. Equal counts don't prove that the values are the same ones, so resolve
several first. Clear before the writers are back if you can: what they release or change is reported from then on.
`clear_unhashed` refuses to start while a rehash is under way, and leaves alone the entries of one that begins, or even
ends, while it runs.

A hashed entry holds its value inside the sealed object, which `index_hash::HashedEntry::parse` tells apart from what
was stored for it. Entries of a 0.8.0 build from before that don't have it, nor do those written with `put_json` or
`TxnOp::create` at the index's `key`: use `claim_op`, `add_op` or `put_op` of the index in a transaction instead. They
resolve like any other. `reindex`, `copy_to_hashed` or writing them again through the index gives them their value, and
`compat::check` with `sealed_formats` reports them as `Issue::HashedWithoutValue`.

A new secret moves the entries by itself, those that no collection can give back included. With the writers stopped:

```rust
let next = IndexHasher::begin_rehash(b, &cipher).await?;
// The same for every hashed index: nothing in the bucket says which there are.
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(next.clone()));
let report = by_email.rehash(b, &cipher).await?;
// Once every index was moved and each report `is_complete()`:
let hasher = IndexHasher::complete_rehash(b, &cipher, &next).await?;
// The entries of the old secret:
let report = by_email.clear_unhashed(b, &cipher, Segment::Raw, "ana@example.org").await?;
```

Until `complete_rehash` the old entries go on answering and nothing has changed for readers, so an interrupted rehash is
simply run again. `complete_rehash` and `abandon_rehash` take the hasher so as never to end a rehash that somebody else
began. What can't be moved is listed and stays where it is: `without_value` has to be claimed again, with `reindex` or
your own claims, in the index of the new secret before completing. The `index_hash::rehash` module docs have all the
steps.

To move from the names in the clear, a `ShardedIndex` is made again with `reindex` instead, then `clear_unhashed`. The
old names stay in the provider's logs and in the old versions of a versioned bucket.

## Rebuilding indexes

Backups don't contain indexes. After a restore, call `reindex` on each index (`reindex_<field>` for derived ones)
until `report.is_complete()`, **before letting writers in**. An entry that is
[queued](cache-and-spool.md#write-spool) isn't indexed, nor is it when it is delivered: call `recover_pending` first.

```rust
let report = BY_EMAIL
    .reindex(b, &cipher, &USERS, |name: &str, user: &User| {
        Some((user.email.clone(), Pointer { user: name.to_string() }))
    })
    .await?;
```

`report.conflicts` lists values two entries claim, `report.unreadable` the damaged objects. Each keeps the first 1000
and counts the rest in `omitted()`.

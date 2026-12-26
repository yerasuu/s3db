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
so keep them for small collections and admin tools. `list_names_page` follows key order, which differs from name order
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
`members_with` returns payloads, `clear` drops all members of a value.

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

Rebalancing works on every built-in driver; a `Backend` of your own needs `delete_cas` for it. Behind a cache, `resolve`
can lag another process by up to the cache TTL.

## Range queries

`resolve_range(start, end)` returns the entries with `start <= value < end`, in order. It needs `Segment::Raw` and the
`redb` engine; other backends return an error.

```rust
let range: Vec<(String, Pointer)> = BY_EMAIL.resolve_range(b, &cipher, "a", "c").await?;
```

## Hashed indexes

With `Segment::Hashed` the object name is an HMAC of the value under a per-bucket secret kept at
`.conf/index-hash.json`. It hides the values; it does **not** hide which entries share a value, how many values or
members there are, or member names.

```rust
use s3db::IndexHasher;

let hasher = IndexHasher::get_or_create(b, &cipher).await?; // when setting the bucket up
let hasher = IndexHasher::open(b, &cipher).await?;          // every later start: never creates one
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher.clone()));
```

**Keep a copy of `.conf/index-hash.json`** (a new one after each rotation or rehash): backups don't include it, and
without it no hashed entry can be found.

To convert an index that already has entries, stop its writers, then:

```rust
// The segment the entries have now, and a value one of them is known to have.
let report = by_email.copy_to_hashed(b, &cipher, Segment::Raw, "alice@example.org").await?;
assert!(report.is_complete());
// Once the application reads the hashed index and you have checked several lookups:
let report = by_email.clear_unhashed(b, &cipher, Segment::Raw, "alice@example.org").await?;
```

`clear_unhashed` can't be undone. Replacing the secret after a leak (`IndexHasher::begin_rehash`, `rehash` on every
index, `complete_rehash`, `clear_unhashed`) is described step by step in the `index_hash::rehash` rustdoc.

## Rebuilding indexes

Backups don't contain indexes. After a restore, call `reindex` on each index (`reindex_<field>` for derived ones)
until `report.is_complete()`, **before letting writers in**.

```rust
let report = BY_EMAIL
    .reindex(b, &cipher, &USERS, |name: &str, user: &User| {
        Some((user.email.clone(), Pointer { user: name.to_string() }))
    })
    .await?;
```

`report.conflicts` lists values two entries claim, `report.unreadable` the damaged objects.

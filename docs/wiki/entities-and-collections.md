# Entities and collections

[Wiki index](README.md)

## `Collection`

A `Collection` is a set of entries under one prefix, one object per entry, at `<prefix>/<name><suffix>`. It holds no
connection and no type: it can be a `const`, and each call names the type it reads or writes. Values are serialized as
MessagePack with serde; reading needs `Deserialize + Default`.

```rust
use s3db::{Collection, Singleton};

const USERS: Collection = Collection::new("users");                      // users/<name>.json
const COUNTERS: Collection = Collection::new("counters").without_history();
const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
const EVENTS: Collection = Collection::new("events").with_hash_prefix(256); // events/00xx/<name>.json
const SETTINGS: Singleton = Singleton::new("settings.json");             // exactly one object
```

`Collection::new_owned(String)` builds one for a prefix known only at run time. A name may contain `/`
(`"acme/web"`), subject to the [naming limits](configuration-and-backends.md#all-drivers). `with_hash_prefix` spreads
keys over several S3 partitions; it changes the keys, so don't add it to a collection that already has entries.

Use `without_history()` for counters and other values rewritten all the time.

## Create, read, compare-and-swap

```rust
use s3db::{Cas, Collection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct User {
    email: String,
    logins: u64,
}

const USERS: Collection = Collection::new("users");

let alice = User { email: "alice@example.org".into(), logins: 0 };
assert_eq!(USERS.put(b, &cipher, "alice", &alice, None).await?, Cas::Ok);      // create only
let (value, etag) = USERS.get::<User>(b, &cipher, "alice").await?;             // None if absent
let outcome = USERS.put(b, &cipher, "alice", &alice, etag.as_deref()).await?;  // only if unchanged
```

`get_or_default` returns `T::default()` instead of `None` for an absent entry. `put` returns `Cas::Conflict`, not an
error, when the etag no longer matches.

An `Err` from a write may mean it was applied and only the reply was lost. `Cas::Conflict` from the `put` of a collection
or a singleton means that it wasn't, also when a retry layer repeated the write. If an attempt got no answer and the next
one found another value there, `put` looks for its own in the history of the entry, one to three reads more: it returns
`Cas::Ok` if it was stored and replaced or deleted since, and `Cas::Conflict` if not. **Where the history can't tell, it is `ErrorKind::Unconfirmed`**:

- `without_history()`, and a `Singleton`, which has none;
- etags that aren't the MD5 of the body: S3 with SSE-KMS or SSE-C, and the `local` engines;
- an entry that is gone by then, with no copy of what was written;
- a history that can't be read.

A `run_update` archives what the ops of `Collection::put_op` replace, so `put` finds it as after any other write. A value
that it overwrites without having expected it goes to [a copy](transactions.md#values-that-a-transaction-replaced), and
`put` looks there too: it is then `Cas::Ok`, also in the cases above. An op of `UpdateOp::update` on the key of an entry
is refused, since it would leave no trace. **[Some entries can't be told](transactions.md#history)**, those of a collection with a
hash prefix among them. There a write that was stored, and then read and replaced by such an op, can end as a
`Cas::Conflict`, and `update` makes its change twice: use `put_op`.

## Read-modify-write

```rust
use s3db::Update;

let user: User = USERS
    .update(b, &cipher, "alice", |user: &mut User| {
        user.logins += 1;
        Ok(Update::Write) // or Update::Keep to leave it as it is
    })
    .await?;

// Never creates the entry.
let missing = USERS
    .update_existing(b, &cipher, "nobody", |_: &mut User| Ok(Update::Write))
    .await?;
assert!(missing.is_none());
```

`update` retries up to `MAX_UPDATE_ATTEMPTS` (8) with jittered backoff, and creates the entry from `T::default()` when
absent. The closure runs once per attempt, so it must depend only on the value it is given. If a reply is lost and
another writer gets in, it only runs again once the history shows that the change wasn't stored. If nothing can tell (see
above), `update` and `update_existing` fail with `ErrorKind::Unconfirmed`, and **calling them again could apply the change
twice**. Read the value first, or store an operation id in it and return `Update::Keep` when it is already there.

## Delete and restore

```rust
let state = USERS.delete(b, &cipher, "alice").await?;   // PurgeState::Purged, or Pending
USERS.restore::<User>(b, &cipher, "alice").await?;
USERS.delete_without_archive(b, &cipher, "alice").await?; // for good
```

`delete` keeps a copy; it is not erasure, not even with `without_history()`: after deleting a secret call
`forget_deleted_history`. See [history, expiry and GC](history-ttl-gc.md). On stores without
conditional deletes see [that section](configuration-and-backends.md#conditional-deletes).

## `Singleton`

```rust
let (mut max_users, etag): (u32, _) = SETTINGS.get(b, &cipher).await?; // default when never written
max_users += 10;
SETTINGS.put(b, &cipher, &max_users, etag.as_deref()).await?;
SETTINGS
    .update(b, &cipher, |n: &mut u32| {
        *n += 1;
        Ok(Update::Write)
    })
    .await?;
```

A singleton keeps no history, so both fail with `ErrorKind::Unconfirmed` if an attempt got no answer and the next one
found another value there.

## `#[derive(Entity)]`

For a struct stored under one of its own fields:

```rust
mod model {
    use s3db::Entity;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Default, Entity)]
    #[entity(collection = "accounts")]
    pub struct Account {
        #[entity(key)]
        pub username: String,
        #[entity(index)]
        pub email: Option<String>,
        #[entity(index(segment = "hashed"))]
        pub tax_id: String,
    }
}
```

```rust
use model::{Account, AccountIndexes}; // AccountIndexes: the generated trait with the index methods
use s3db::{Cas, Entity, IndexHasher};  // Entity: both the trait and the macro

let hasher = IndexHasher::get_or_create(b, &cipher).await?;
let account = Account { username: "ana".into(), email: Some("ana@example.org".into()), tax_id: "X123".into() };

assert_eq!(account.put(b, &cipher, None).await?, Cas::Ok);
assert!(account.claim_email(b, &cipher).await?);
assert!(account.claim_tax_id(b, &cipher, &hasher).await?);
let found = Account::find_by_email(b, &cipher, "ana@example.org").await?;
let found = Account::find_by_tax_id(b, &cipher, &hasher, "X123").await?;
assert!(account.release_email(b, &cipher).await?);
let report = Account::reindex_email(b, &cipher).await?;
let keys = Account::list_keys(b).await?;
let (one, etag) = Account::get(b, &cipher, "ana").await?;
Account::delete(b, &cipher, "ana").await?;
```

- The `Entity` trait gives `get`, `put`, `create_op`, `put_op`, `delete`, `list_keys`, `write_key` and the constant `COLLECTION`.
- **`put` and `delete` don't maintain indexes.** Claim after writing, release before changing a value or deleting.
  `release_<field>` leaves a value another entity holds alone and returns `false`; `reindex_<field>` claims the field
  for every stored entity.
- `UserIndexes` has to be imported only outside the struct's module.
- Attributes: `collection` (required), `suffix`, `without_history`; `key` on one field; `index` on any field, with
  `segment` (`"raw"`, `"base64"`, `"hashed"`), `root`, `kind` and `pointer_field`. By default an index lives at
  `<collection>.index/<field>/`.
- Key and index fields must offer `as_str()`; an index field may be an `Option`. The struct must be `Serialize`,
  `Deserialize`, `Default`, `Send` and `Sync`.
- A method of your own with the same name wins; call `Entity::put(&value, ..)` for the trait's.

## Changing the shape of a value

Adding or removing an `Option` or `#[serde(default)]` field needs nothing. Renaming or retyping fields needs a
[migration](backup-restore-migration.md#schema-migrations).

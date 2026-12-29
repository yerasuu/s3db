# s3db-macros

`#[derive(Entity)]` for [`s3db`](https://crates.io/crates/s3db): it implements the `s3db::Entity` trait for a struct
and generates a second trait with the claim, find, release and reindex methods of its unique secondary indexes, from
field attributes.

**Don't depend on this crate directly.** `s3db` re-exports the macro as `s3db::Entity`, next to the trait of that
name. The generated code refers to `::s3db`, so the crate using it must depend on `s3db` under that name.

## Is it for you?

Good for a struct stored under one of its own fields, with lookups by other fields that must be unique.

Not good for one-to-many indexes (`MultiIndex`), sharded indexes, several-field keys, enums or tuple structs: use
`s3db::Collection` and the index types directly. It is not an ORM: writing doesn't maintain indexes.

## Install

```sh
cargo add s3db@0.8 anyhow
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread
```

No cargo features. **Rust 1.97** or newer.

## Example

```rust
use s3db::{BackendConfig, Cas, Entity, LocalEngine, LocalParams, build_backend};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default, Entity)]
#[entity(collection = "accounts")]
struct Account {
    #[entity(key)]
    username: String,
    #[entity(index)]
    email: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let backend = build_backend(&BackendConfig::Local(LocalParams::new("./data", LocalEngine::Redb)))?;
    let cipher = s3db::bootstrap::get_or_create_cipher(backend.as_ref(), "a long passphrase").await?;
    let b = backend.as_ref();

    let ana = Account { username: "ana".into(), email: Some("ana@example.org".into()) };
    if ana.put(b, &cipher, None).await? == Cas::Conflict {
        println!("ana already exists");
    }
    ana.claim_email(b, &cipher).await?; // `false` if it was claimed already
    let found = Account::find_by_email(b, &cipher, "ana@example.org").await?;
    assert_eq!(found.map(|a| a.username), Some("ana".to_string()));
    Ok(())
}
```

In a module other than the struct's, import both traits: `use crate::model::{Account, AccountIndexes};` and
`use s3db::Entity;`.

## Attributes

| Attribute | On | Meaning |
|---|---|---|
| `#[entity(collection = "...")]` | struct, required | prefix of the entries |
| `suffix = "..."` | struct | object suffix, `.json` by default |
| `without_history` | struct | don't archive replaced values |
| `#[entity(key)]` | one field, required | the entry's name |
| `#[entity(index)]` | any field | unique index; optional `segment` (`"raw"`, the default, `"base64"`, `"hashed"`), `root`, `kind`, `pointer_field` |

Key and index fields must offer `as_str()`; an index field may be an `Option`. The struct must be `Serialize`,
`Deserialize`, `Default`, `Send` and `Sync`.

## What you get

- From the `Entity` trait: `get`, `put`, `delete`, `list_keys`, `create_op`, `write_key`, `entity_key` and the
  constant `COLLECTION`.
- For an indexed field `email`, on the generated `AccountIndexes`: `EMAIL_INDEX`, `claim_email`, `find_by_email`,
  `release_email`, `reindex_email` and `email_claim_op` (for a transaction).
- With `segment = "hashed"`: `email_index(hasher)` instead of the constant, and every method takes an
  `s3db::IndexHasher` (after `cipher`; in `email_claim_op`, after `&self`).

A method of your own with the same name wins; `Entity::put(&value, ..)` is then the trait's.

## Before you use it

- **`put` and `delete` don't maintain indexes.** `find_by_email` finds nothing until `claim_email` has run. Release
  before changing an indexed value or deleting. `release_email` leaves a value another entity holds alone and returns
  `false`.
- A claim and its entry are two writes, not one: a crash between them leaves one without the other. To write both
  together use `create_op` and `email_claim_op` in `s3db::txn::run`.
- **Indexed values are visible** in object names to whoever can list the bucket, unless the segment is `"hashed"`,
  which still shows which entries share a value. Entry names are always visible.
- Backups don't include indexes: run `reindex_<field>` after a restore, before letting writers in.
- Changing `collection`, `suffix`, `root`, `kind` or `segment` changes the keys: stored data isn't moved.

## Links

- [`s3db` on crates.io](https://crates.io/crates/s3db), [API reference](https://docs.rs/s3db)
- [Entities and collections](https://github.com/yerasuu/s3db/blob/v0.8.0/docs/wiki/entities-and-collections.md)
- [Queries and indexes](https://github.com/yerasuu/s3db/blob/v0.8.0/docs/wiki/queries-and-indexes.md)
- [Changelog](https://github.com/yerasuu/s3db/blob/v0.8.0/CHANGELOG.md)

## Licence

[MPL-2.0](https://github.com/yerasuu/s3db/blob/v0.8.0/LICENSE). Versions up to 0.7.1 were published under
AGPL-3.0-or-later.

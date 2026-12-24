# s3db-macros

`#[derive(Entity)]` for [`s3db`](https://crates.io/crates/s3db): implements the `s3db::Entity` trait for a struct and generates a trait with the claim, resolve, release and reindex methods of its secondary indexes, from field attributes.

Don't depend on this crate directly. `s3db` re-exports the macro as `s3db::Entity`, next to the trait of that name, and the generated code refers to `::s3db`.

```rust,ignore
#[derive(Serialize, Deserialize, Default, s3db::Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    id: String,
    #[entity(index)]
    email: String,
}
// `use s3db::Entity;` for `get`, `put`, `delete`...
// `UserIndexes`, generated here, for `claim_email`, `find_by_email`...
```

## License

AGPL-3.0-or-later. See `LICENSE`.

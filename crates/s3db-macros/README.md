# s3db-macros

`#[derive(Entity)]` for [`s3db`](https://crates.io/crates/s3db): generates a struct's `Collection`, its secondary indexes and their claim, resolve, release and reindex methods from field attributes.

Don't depend on this crate directly. `s3db` re-exports the macro as `s3db::Entity`, and the generated code refers to `s3db`.

```rust,ignore
#[derive(Serialize, Deserialize, Default, s3db::Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    id: String,
    #[entity(index)]
    email: String,
}
```

## License

AGPL-3.0-or-later. See `LICENSE`.

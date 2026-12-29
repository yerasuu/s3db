# Getting started

[Wiki index](README.md)

## Install

Requires Rust 1.97 or newer and a Tokio runtime.

```sh
cargo add s3db anyhow toml
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread
```

Optional cargo features, both off by default:

| Feature | Adds |
|---|---|
| `streaming` | `Backend::put_stream` / `get_stream` / `get_stream_to` for [large objects](blobs-and-streaming.md#streaming) |
| `rest` | `s3db::rest::serve`, the [REST browser](rest-browser.md) |

## Open a bucket, read and write

```rust
use s3db::{BackendConfig, Cas, Collection, build_backend};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
struct User {
    email: String,
}

const USERS: Collection = Collection::new("users"); // users/<name>.json

async fn set_email(config_text: &str, passphrase: &str, email: &str) -> anyhow::Result<()> {
    let config: BackendConfig = toml::from_str(config_text)?;
    let backend = build_backend(&config)?;
    let cipher = s3db::bootstrap::get_or_create_cipher(backend.as_ref(), passphrase).await?;

    let (user, etag) = USERS.get::<User>(backend.as_ref(), &cipher, "alice").await?;
    let mut user = user.unwrap_or_default();
    user.email = email.to_string();
    if USERS.put(backend.as_ref(), &cipher, "alice", &user, etag.as_deref()).await? == Cas::Conflict {
        anyhow::bail!("alice changed since it was read");
    }
    Ok(())
}
```

With a local directory the config text is:

```toml
driver = "local"
bucket = "data"
engine = "redb"
```

## What happened

- [`build_backend`](configuration-and-backends.md) turned the config into an `Arc<dyn Backend>`. Everything above that
  trait is the same for every driver.
- [`get_or_create_cipher`](encryption-and-key-rotation.md) set up encryption on the first run and opened it on later
  ones. **After the first run, prefer `open_cipher` or `open_pinned_cipher`**, which never initialize an empty bucket
  again.
- `get` returned the value and its **etag**, the version token. `put` with that etag writes only if nobody else wrote
  meanwhile; `put` with `None` writes only if the entry doesn't exist.

For read-modify-write, `Collection::update` does the retry loop for you; see
[entities and collections](entities-and-collections.md#read-modify-write).

## Next

- On S3 or R2, wrap the backend in the [resilience stack](cache-and-spool.md) (retries, cache, an optional write queue). The bare
  driver gives a conditional write a single attempt, so an `Err` may still have been applied: read before retrying.
- Schedule [maintenance](history-ttl-gc.md#maintenance): history grows without bound until you set a maximum age.

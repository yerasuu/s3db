# REST browser

[Wiki index](README.md)

A read-only JSON server for looking at data by hand, behind the `rest` cargo feature.

```sh
cargo add s3db --features rest
```

```rust
s3db::rest::serve(backend, cipher, "127.0.0.1:8080".parse()?).await
```

`serve` runs until it fails or its future is dropped. `cipher` is taken by value.

**It has no authentication and serves decrypted data. Bind it to loopback.** It answers only requests whose `Host` is
`localhost` or a loopback address (against DNS rebinding); binding another address also accepts that address, or any
IP address for a wildcard bind. Host names other than `localhost` are refused.

| Route | Returns |
|---|---|
| `GET /collections` | `{"collections": [..]}` |
| `GET /collections/{name}?after=<entry>&limit=<n>` | `{"entries": [..], "next_after": ..}`; `limit` 1 to 500 |
| `GET /collections/{name}/{entry}` | the value as JSON; bytes appear as `"base64:..."` |

Errors are `{"error": "..."}` with status 400, 403, 404, 409, 500 or 503; details go to the log only.

Limits:

- Collections are discovered as the first path segment of every key that doesn't start with `.`, so index roots such
  as `users.index` are listed too, and `/collections` scans the whole bucket.
- Every collection is read as `Collection::new(name)`: suffix `.json`, no hash prefix, single-segment prefix. Others
  are listed wrongly or not at all.
- Entry names containing `/` must be percent-encoded.

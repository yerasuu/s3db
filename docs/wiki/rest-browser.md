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
| `GET /clock` | whether [the clocks](history-ttl-gc.md#a-wrong-clock) are right: `{"is_skewed": .., "message": "..", "status": {..}}`, always with a 200 |
| `GET /collections` | `{"collections": [..]}` |
| `GET /collections/{name}?after=<entry>&limit=<n>` | `{"entries": [..], "next_after": ..}`; `limit` 1 to 500 |
| `GET /collections/{name}/{entry}` | the value as JSON; bytes appear as `"base64:..."` |

A JSON object's keys are text, so a map key that isn't a string is written as one: `1`, `true`, `null` (also a NaN or
infinite float), bytes as `"base64:..."` including the quotes, and an array or map as `<array key N>` or `<map key N>`,
`N` being its place in the stored map, from 0.

Keys that then read the same, such as the integer `1` and the string `"1"`, are all kept. The first string key keeps the
text (the first key, if none is a string); the others get ` <2>`, ` <3>` and so on, skipping any text another key of the
map already has. A name ending that way may also be a stored string, so don't parse it to recover the key.

Errors are `{"error": "..."}` with status 400, 403, 404, 409, 500 or 503; details go to the log only.

Limits:

- Collections are discovered as the first path segment of every key that doesn't start with `.`, and `/collections`
  scans the whole bucket.
- Databases of `s3db::db` can't be browsed, and a segment that holds nothing else is left out of `/collections`. Their
  objects are not leftovers: see [copying a database](backup-restore-migration.md#copying-a-database-of-s3dbdb).
- Index roots are left out of `/collections`: a segment ending in `.index` with no `<segment>/<name>.json` right under
  it. An index with a root named otherwise is listed. A collection of yours named `*.index` is wrongly left out if none
  of its entries sits right under it: all its names contain `/`, or it uses hash prefixes, or it has no live entry.
  Its routes by name work all the same.
- Every collection is read as `Collection::new(name)`: suffix `.json`, no hash prefix, single-segment prefix. Others
  are listed wrongly or not at all.
- Entry names containing `/` must be percent-encoded.

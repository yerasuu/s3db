//! Opt-in, read-only JSON REST server for browsing collections by hand —
//! the same read path `s3db-inspect` walks from a terminal, over HTTP
//! instead of argv, for whoever wants a "just show me the data" view
//! without a CLI. Behind the `rest` cargo feature (off by default): a
//! storage library has no business linking axum unless a caller actually
//! asks for it.
//!
//! **No authentication.** [`serve`] decrypts and serves plaintext JSON on
//! whatever socket it's told to bind, with nothing else in front of it —
//! binding `127.0.0.1` is what keeps that off the network; a caller that
//! binds anywhere else is choosing, deliberately, to expose decrypted data.
//!
//! Loopback alone doesn't keep out a web page open in a local browser: its own
//! domain can be made to resolve to `127.0.0.1` (DNS rebinding) and then read
//! every entry as same-origin. So [`serve`] answers only requests whose `Host`
//! is `localhost` or a loopback address. A caller that binds another address
//! also gets that address accepted, or any IP address for a wildcard bind;
//! names stay refused, since a name is what rebinding needs.
//!
//! Collections are discovered, not registered: `discover_collections`
//! walks every key once and takes the top-level path segment as a
//! collection name, skipping anything starting with `.` (this crate's own
//! bookkeeping — `.conf`, and every collection's own `.history`/`.deleted`/
//! `.created`, which live one level deeper and never surface here anyway).
//! A collection name arriving from a URL is still run through the same
//! `crate::naming::validate_path` every entity name gets, since nothing
//! about coming from discovery instead of the network makes that check
//! unnecessary to repeat at this edge.
//!
//! Every collection is read as a plain [`Collection::new`] one (`.json` suffix,
//! no hash prefix), so one declared otherwise is listed wrongly or not at all.
//! A root starting with `.` (`.conf/users`, say) never appears, nor does one
//! taken for an index root, see `discover_collections`. Reading by name is not
//! restricted that way.
//!
//! The objects of a database of [`crate::db`] are told by the form of their keys and
//! don't make a collection.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::clock_skew;
use crate::collection::Collection;
use crate::db::is_database_key;
use crate::error::ErrorKind;
use crate::gathered::Gathered;
use crate::naming::validate_path;
use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::uri::Authority;
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

/// Page size for both collection discovery and entry listing. Not
/// caller-configurable: this is an admin/debug endpoint, not a tuned hot
/// path, and one constant is one fewer knob to document.
const PAGE: usize = 500;

#[derive(Clone)]
struct AppState {
    backend: Arc<dyn Backend>,
    cipher: Cipher,
}

#[derive(Serialize)]
struct CollectionsBody {
    collections: Vec<String>,
}

#[derive(Serialize)]
struct EntriesBody {
    entries: Vec<String>,
    next_after: Option<String>,
}

#[derive(Deserialize)]
struct PageQuery {
    after: Option<String>,
    limit: Option<usize>,
}

enum ApiError {
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    Internal(anyhow::Error),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            ApiError::BadRequest(message) => (StatusCode::BAD_REQUEST, message),
            ApiError::Forbidden(message) => (StatusCode::FORBIDDEN, message),
            ApiError::NotFound(message) => (StatusCode::NOT_FOUND, message),
            // The full chain can carry object keys and backend/endpoint details; this server has no
            // auth, so log it and hand the client nothing to enumerate.
            // The class only picks the status and a fixed text: it tells a client whether to
            // retry or change the request, and nothing about what is stored or where.
            ApiError::Internal(err) => {
                tracing::error!(target: "s3db::rest", cause = %crate::redact::cause(err.as_ref()), "request failed");
                let (status, message) = match ErrorKind::of(&err) {
                    ErrorKind::InvalidInput => (StatusCode::BAD_REQUEST, "invalid request"),
                    ErrorKind::NotFound => (StatusCode::NOT_FOUND, "not found"),
                    ErrorKind::Conflict => (StatusCode::CONFLICT, "conflict"),
                    ErrorKind::Unconfirmed | ErrorKind::Unavailable => {
                        (StatusCode::SERVICE_UNAVAILABLE, "store unavailable")
                    }
                    _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
                };
                (status, message.to_string())
            }
        };
        (status, Json(serde_json::json!({ "error": message }))).into_response()
    }
}

/// Builds the router without binding anything — split out from [`serve`] so
/// tests can drive it directly with `tower::ServiceExt::oneshot` instead of
/// racing a real socket.
fn router(state: AppState) -> Router {
    Router::new()
        .route("/clock", get(clock))
        .route("/collections", get(list_collections))
        .route("/collections/{name}", get(list_entries))
        .route("/collections/{name}/{item}", get(get_entry))
        .with_state(state)
}

/// Whether the clocks are right, see [`clock_skew::status`]. Always a 200: the server works with a wrong one too.
async fn clock(State(state): State<AppState>) -> Json<serde_json::Value> {
    let status = clock_skew::status(state.backend.as_ref());
    Json(serde_json::json!({
        "is_skewed": status.is_skewed(),
        "message": status.to_string(),
        "status": status,
    }))
}

/// Serves the REST API on `addr` until the listener fails or the returned
/// future is dropped — same "runs forever, caller decides how to host it"
/// shape as any other long-running server; wrap it in `tokio::spawn` for a
/// background admin port, or `.await` it directly if it's the whole
/// process.
///
/// **No authentication, and it serves decrypted data:** bind it to loopback.
/// See the module docs.
pub async fn serve(backend: Arc<dyn Backend>, cipher: Cipher, addr: SocketAddr) -> Result<()> {
    // Layered here rather than in `router` because what is acceptable depends
    // on the address being bound.
    let app = router(AppState { backend, cipher }).layer(middleware::from_fn(
        move |request: axum::extract::Request, next: Next| async move {
            if hosts_are_allowed(&request, addr.ip()) {
                next.run(request).await
            } else {
                ApiError::Forbidden("this server is not reachable under that host name".to_string()).into_response()
            }
        },
    ));

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding s3db REST listener to {addr}"))?;
    axum::serve(listener, app).await.context("s3db REST server")
}

/// Whether every host `request` names is one [`host_is_allowed`] accepts, and it
/// names one.
///
/// HTTP/2 carries it in the URI and usually has no `Host` header. Nothing here
/// asks for HTTP/2, but the server speaks it as soon as any other crate in the
/// build turns that feature of its HTTP stack on, as the S3 client does.
fn hosts_are_allowed(request: &axum::extract::Request, bound: IpAddr) -> bool {
    let mut named = request
        .headers()
        .get_all(header::HOST)
        .iter()
        .map(|value| value.to_str().ok())
        .chain(request.uri().authority().map(|authority| Some(authority.as_str())))
        .peekable();
    named.peek().is_some() && named.all(|host| host.is_some_and(|host| host_is_allowed(host, bound)))
}

/// Whether `host`, a `Host` header or a URI's authority, names this server in a way a DNS record
/// can't forge. `bound` is the address being listened on.
fn host_is_allowed(host: &str, bound: IpAddr) -> bool {
    let Ok(authority) = host.parse::<Authority>() else {
        return false;
    };
    let name = authority.host();
    let name = name.strip_suffix('.').unwrap_or(name);
    if name.eq_ignore_ascii_case("localhost") {
        return true;
    }
    // IPv6 literals keep their brackets in an authority.
    name.trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback() || ip == bound || bound.is_unspecified())
}

/// The bucket's top-level path segments, minus anything starting with `.`, minus
/// index roots and minus those that hold nothing but databases of [`crate::db`].
///
/// An index root is told by its name, ending in `.index` as the derive macro
/// names it, and by holding no `<root>/<name>.json`: indexes only write under
/// `<root>/<kind>/`, while a collection someone named `users.index` has its
/// entries right under it. The walk sees every page before judging, so an entry
/// listed after the index-like keys still counts, at no further request.
///
/// Walks every key in the bucket once per call — acceptable for an
/// admin/debug endpoint, wrong for anything called often, which this isn't.
async fn discover_collections(backend: &dyn Backend) -> Result<Vec<String>> {
    // Each segment, with whether an entry sits right under it.
    let mut roots = BTreeMap::new();
    let mut gathered = Gathered::new(backend, "the names of the collections in this bucket");
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page("", after.as_deref(), PAGE).await?;
        for (key, _size) in &page.entries {
            let (top, rest) = key.split_once('/').unwrap_or((key, ""));
            if top.is_empty() || top.starts_with('.') {
                continue;
            }
            // A database has nothing to browse, and listed as an empty collection it reads
            // as leftovers that are safe to delete.
            if is_database_key(key) {
                continue;
            }
            let direct = !rest.contains('/') && !rest.starts_with('.') && rest.ends_with(".json");
            if let Some(has_direct) = roots.get_mut(top) {
                *has_direct |= direct;
            } else {
                gathered.take(top)?;
                roots.insert(top.to_string(), direct);
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok(roots
        .into_iter()
        .filter(|(name, direct)| *direct || !name.ends_with(".index"))
        .map(|(name, _)| name)
        .collect())
}

async fn list_collections(State(state): State<AppState>) -> Result<Json<CollectionsBody>, ApiError> {
    let collections = discover_collections(state.backend.as_ref())
        .await
        .map_err(ApiError::Internal)?;
    Ok(Json(CollectionsBody { collections }))
}

async fn list_entries(
    State(state): State<AppState>,
    UrlPath(name): UrlPath<String>,
    Query(page): Query<PageQuery>,
) -> Result<Json<EntriesBody>, ApiError> {
    validate_path(&name, "collection name").map_err(|e| ApiError::BadRequest(e.to_string()))?;
    // A page of zero entries has no last name to resume after, and the
    // listing underneath panics on it.
    let limit = page.limit.unwrap_or(PAGE).clamp(1, PAGE);
    let collection = Collection::new_owned(name);
    if let Some(after) = page.after.as_deref() {
        collection.key(after).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    }
    let (entries, next_after) = collection
        .list_names_page(state.backend.as_ref(), page.after.as_deref(), limit)
        .await
        .map_err(ApiError::Internal)?;
    Ok(Json(EntriesBody { entries, next_after }))
}

async fn get_entry(
    State(state): State<AppState>,
    UrlPath((name, item)): UrlPath<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_path(&name, "collection name").map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let collection = Collection::new_owned(name);
    let key = collection.key(&item).map_err(|e| ApiError::BadRequest(e.to_string()))?;

    let (sealed, etag) = state.backend.get(&key).await.map_err(ApiError::Internal)?;
    if etag.is_none() {
        return Err(ApiError::NotFound(format!("{item:?} not found")));
    }
    let plain = state
        .cipher
        .open(&key, &sealed)
        .with_context(|| format!("decrypting {key}"))
        .map_err(ApiError::Internal)?;
    // `rmpv::Value` and not `serde_json::Value` directly: MessagePack has a
    // binary type JSON lacks, and plenty of real entities carry one without
    // the caller having asked for it -- a `Uuid`, say, serializes as a string
    // in JSON but as raw bytes in any non-human-readable format (see
    // `Serializer::is_human_readable`), MessagePack among them. Decoding
    // straight into `serde_json::Value` made reading ANY entity with such a
    // field fail with "not JSON-representable": accurate, but useless for what
    // this endpoint is for (looking at the data), so it is converted
    // (`rmpv_to_json`) instead of requiring the whole value to be pure JSON.
    let raw = crate::msgpack::from_slice_up_to(crate::payload::MAX_DEPTH, &plain)
        .with_context(|| format!("{key} is not a valid MessagePack value, or is nested too deeply"))
        .map_err(ApiError::Internal)?;
    Ok(Json(rmpv_to_json(raw)))
}

/// Converts any `rmpv::Value` to a `serde_json::Value`. The two types JSON
/// lacks are encoded as strings instead of failing the whole conversion:
/// - `Binary` → `"base64:<...>"` (the real case: a `Uuid` or another field
///   that serializes as raw bytes in MessagePack).
/// - `Ext` (type, bytes) → `"ext:<type>:base64:<...>"` — this crate writes
///   no msgpack extensions today, but a generic reader shouldn't assume
///   that forever.
///
/// An integer outside the `i64`/`u64` range (possible in theory; msgpack
/// goes up to a full u64 and that is already covered) falls back to its text
/// form rather than silently losing precision by rounding to `f64`.
///
/// Map keys become text, named by [`key_names`].
fn rmpv_to_json(value: rmpv::Value) -> serde_json::Value {
    use rmpv::Value as V;
    use serde_json::Value as J;

    match value {
        V::Nil => J::Null,
        V::Boolean(b) => J::Bool(b),
        V::Integer(i) => i
            .as_i64()
            .map(J::from)
            .or_else(|| i.as_u64().map(J::from))
            .unwrap_or_else(|| J::String(i.to_string())),
        V::F32(f) => serde_json::Number::from_f64(f as f64).map(J::Number).unwrap_or(J::Null),
        V::F64(f) => serde_json::Number::from_f64(f).map(J::Number).unwrap_or(J::Null),
        // The bytes are taken whole so that a string that isn't UTF-8 is shown
        // as binary, with nothing assumed about where the value came from.
        V::String(s) => J::String(
            String::from_utf8(s.into_bytes()).unwrap_or_else(|e| format!("base64:{}", BASE64.encode(e.into_bytes()))),
        ),
        V::Binary(bytes) => J::String(format!("base64:{}", BASE64.encode(bytes))),
        V::Array(items) => J::Array(items.into_iter().map(rmpv_to_json).collect()),
        V::Map(entries) => J::Object(
            key_names(&entries)
                .into_iter()
                .zip(entries)
                .map(|(name, (_, v))| (name, rmpv_to_json(v)))
                .collect(),
        ),
        V::Ext(tag, bytes) => J::String(format!("ext:{tag}:base64:{}", BASE64.encode(bytes))),
    }
}

/// The name of each entry's key in the JSON object, in the same order.
///
/// Keys MessagePack tells apart can read the same as text (`1` and `"1"`), and it
/// allows one twice, while a JSON object would keep only the last. The first
/// string key with a given text keeps it, or the first key if none is a string;
/// the others get ` <2>`, ` <3>`... skipping any text another key reads as, so a
/// key that clashes with nothing is never renamed.
fn key_names(entries: &[(rmpv::Value, rmpv::Value)]) -> Vec<String> {
    use rmpv::Value as V;

    let texts: Vec<(String, bool)> = entries
        .iter()
        .enumerate()
        .map(|(position, (key, _))| match key {
            V::String(s) => (s.as_str().unwrap_or("<non-utf8 key>").to_string(), true),
            // Rendered as JSON, a key inside a key would be escaped again at
            // every level, doubling the answer each time.
            V::Array(_) => (format!("<array key {position}>"), false),
            V::Map(_) => (format!("<map key {position}>"), false),
            other => (rmpv_to_json(other.clone()).to_string(), false),
        })
        .collect();
    let reserved: HashSet<&str> = texts.iter().map(|(text, _)| text.as_str()).collect();
    let mut names = vec![String::new(); texts.len()];
    // The last number given to each text. It only grows, so however many keys
    // clash, naming them all takes linear time.
    let mut last: HashMap<&str, usize> = HashMap::with_capacity(reserved.len());
    for strings in [true, false] {
        for ((text, is_string), name) in texts.iter().zip(&mut names) {
            if *is_string != strings {
                continue;
            }
            *name = match last.entry(text) {
                Entry::Vacant(free) => {
                    free.insert(1);
                    text.clone()
                }
                Entry::Occupied(mut taken) => loop {
                    *taken.get_mut() += 1;
                    let numbered = format!("{text} <{}>", taken.get());
                    if !reserved.contains(numbered.as_str()) {
                        break numbered;
                    }
                },
            };
        }
    }
    names
}

#[cfg(test)]
#[path = "../tests/unit/rest.rs"]
mod tests;

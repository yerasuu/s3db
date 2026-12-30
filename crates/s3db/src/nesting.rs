//! Stores that hold an object below another one's key and leave it out of their listings,
//! as MinIO does with `p/par.json/kid.json` next to `p/par.json`, whichever came first and
//! with any prefix that would match it.
//!
//! Everything here that goes over a bucket goes by listings. So
//! [`crate::key_rotation::forget_key`] would drop the key such an entry still needs, and a
//! backup would be without it, neither with a sign that anything is missing. Nothing can
//! ask the store which ones it leaves out.
//!
//! Hence the entry is refused, there and nowhere else, and by its name alone. Looking at
//! what is stored instead would let through two entries created at once, and once the
//! upper one is there the lower one can't be found any more.

use crate::backend::{Backend, Cas, ListPage, clash, is_clash};
use crate::gathered::Gathered;
use crate::payload::delete_confirmed;
use anyhow::{Context, Result};

/// What the keys of entries end in unless their collection says otherwise, and those of
/// the records about them always.
pub(crate) const ENTRY_SUFFIX: &str = ".json";

/// Below here so that credentials limited to some prefixes need no other for this probe,
/// and [`crate::compat`] of any release knows what one that was cut short left behind.
pub(crate) const PROBE_PREFIX: &str = ".conf/s3-delete-probe";

/// What the objects of [`probe`] hold. Stores have some from earlier releases, which a key
/// rotation tells by this: another text has to be added to this one, not replace it.
pub(crate) const PROBE_BODY: &[u8] = b"s3db listing probe";

/// Keys listed at a time.
pub(crate) const PAGE_KEYS: usize = 1000;

/// Whether an entry of `name` under `prefix` would be below the key another entry can have,
/// with `suffix` being what the collection ends its keys in.
pub(crate) fn may_nest(prefix: &str, name: &str, suffix: &str) -> bool {
    prefixes_above(prefix, suffix).next().is_some() || names_above(name, suffix).next().is_some()
}

/// What `prefix` is below of, or is itself, that the key of another entry can be.
pub(crate) fn prefixes_above<'a>(prefix: &'a str, suffix: &'a str) -> impl Iterator<Item = &'a str> {
    // Nobody's entries are at the root, nor among the backups, where one whose id ends in
    // `.json` is a directory like any other.
    let ends = prefix.match_indices('/').map(|(end, _)| end).chain([prefix.len()]);
    ends.skip(1)
        .filter(|_| !prefix.starts_with(".conf/backups/"))
        .map(|end| &prefix[..end])
        // Without a suffix any name is a key, but a prefix is what the application chose, and
        // refusing every entry under it would help nobody.
        .filter(move |above| {
            let part = above.rsplit('/').next().unwrap_or(above);
            part.ends_with(ENTRY_SUFFIX) || (!suffix.is_empty() && part.ends_with(suffix))
        })
}

/// The beginnings of `name` that, after the same prefix, the key of another entry can end in.
pub(crate) fn names_above<'a>(name: &'a str, suffix: &'a str) -> impl Iterator<Item = &'a str> {
    name.match_indices('/')
        .map(|(end, _)| &name[..end])
        .filter(move |above| above.ends_with(ENTRY_SUFFIX) || above.ends_with(suffix))
}

/// [`may_nest`] for the members of the index `root`/`kind`, or for its values if `member`
/// is empty. Never because of the value: that is one part of the key, and what is above it
/// is the application's own.
pub(crate) fn index_may_nest(root: &str, kind: &str, member: &str) -> bool {
    may_nest(&format!("{root}/{kind}"), member, ENTRY_SUFFIX)
}

/// Before an index is copied or moved by what the store lists of it.
///
/// # Errors
///
/// As [`ensure_listed`]: the entries left out would be lost with the old layout.
pub(crate) async fn ensure_index_listed(backend: &dyn Backend, root: &str, kind: &str) -> Result<()> {
    if index_may_nest(root, kind, "") {
        ensure_listed(backend, &format!("{root}/{kind}/")).await?;
    }
    Ok(())
}

/// [`may_nest`] for a key whose collection isn't known.
pub(crate) fn key_may_nest(key: &str) -> bool {
    // Applications have collections there too.
    let key = key.strip_prefix(".conf/").unwrap_or(key);
    if below_own_suffix(key) {
        return true;
    }
    key.match_indices('/').any(|(end, _)| {
        let above = &key[..end];
        above.ends_with(ENTRY_SUFFIX)
            // No name has a component starting with a dot: `.history/a.json/` is of the entry
            // `a.json`, and `a.json/.conf/config.json` is that entry under another suffix.
            && !key[end + 1..].starts_with('.')
            && !above.split('/').any(|component| component.starts_with('.'))
    })
}

/// Whether `key` is below one that ends as it does itself, which is what a collection with
/// that suffix refuses. Its last extension stands for the suffix: longer ones end in it too.
/// A suffix without a dot can't be told from the name.
fn below_own_suffix(key: &str) -> bool {
    // The first part is of the prefix, where a collection takes any.
    let Some((_, key)) = key.split_once('/') else {
        return false;
    };
    let Some((parents, last)) = key.rsplit_once('/') else {
        return false;
    };
    // No name has a component starting with a dot, so with one the suffix begins there or
    // before, and no part of a name ends in it.
    if key.split('/').any(|component| component.starts_with('.')) {
        return false;
    }
    let Some((_, extension)) = last.rsplit_once('.') else {
        return false;
    };
    // `v1.0/v2.0` are versions.
    extension.contains(|c: char| c.is_ascii_alphabetic())
        && parents
            .split('/')
            .any(|part| part.strip_suffix(extension).is_some_and(|rest| rest.ends_with('.')))
}

/// Call it before creating `key`, for which one of the above is `true`. [`Cas::Conflict`]
/// if it is there already, and then it must not be written: were it deleted meanwhile,
/// that would create it.
///
/// # Errors
///
/// A [`clash`] if the store would leave it out of its listings. Also when that can't be
/// told.
pub(crate) async fn may_create(backend: &dyn Backend, key: &str) -> Result<Cas> {
    let Err(refused) = ensure_listed(backend, key).await else {
        return Ok(Cas::Ok);
    };
    if is_clash(&refused) && backend.get_uncached(key).await?.1.is_some() {
        return Ok(Cas::Conflict);
    }
    Err(refused)
}

/// [`may_create`] for a key that is of no use where it isn't listed, there already or not.
pub(crate) async fn ensure_listed(backend: &dyn Backend, key: &str) -> Result<()> {
    let hides = backend.hides_nested_keys().await;
    if hides.with_context(|| format!("couldn't tell whether the store would list {key:?}, so it wasn't written"))? {
        return Err(clash(anyhow::anyhow!(
            "can't create {key:?}: a part of it before a \"/\" ends as the key of an entry does, and this store, as \
             MinIO does, leaves an object below another one's key out of its listings, so backups, reencrypt and \
             forget_key would never see it. Use another name"
        )));
    }
    Ok(())
}

/// Warns that `what`, about to go by the listings of `backend`, may miss some objects.
/// `false` if it can't.
pub(crate) async fn warn_if_hidden(backend: &dyn Backend, what: &'static str) -> bool {
    match backend.hides_nested_keys().await {
        Ok(false) => return false,
        Ok(true) => tracing::warn!(
            target: "s3db::nesting",
            "this store leaves objects below another one's key out of its listings: {what} doesn't see entries \
             stored by earlier versions under a name such as `a.json/b`"
        ),
        Err(error) => {
            tracing::debug!(target: "s3db::detail", error = %format!("{error:#}"), "full error of the next report");
            tracing::warn!(
                target: "s3db::nesting",
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't tell whether this store leaves objects below another one's key out of its listings; if it \
                 does, {what} doesn't see them"
            );
        }
    }
    true
}

/// What the name begins with, right below a directory, of the object that [`visit_whole`] leaves there while it
/// lists it. It begins with the last character that any key can have, so that a listing
/// which gets to it has gone past everything else. Without `.json`: no index takes it for
/// an entry.
const WITNESS: &str = "\u{10fffd}s3db-listing-witness-";
/// What it holds. As with [`PROBE_BODY`], another one can't take its place.
pub(crate) const WITNESS_BODY: &[u8] = b"s3db listing witness";

/// Whether `key` is what a [`visit_whole`] that died left behind, or one under way has there.
pub(crate) fn is_witness(key: &str) -> bool {
    // A value or a member can be called so too, and its entry isn't to be passed over.
    key.rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with(WITNESS) && !name.ends_with(ENTRY_SUFFIX))
}

/// [`visit_whole`], with the keys in memory together. `None` if the store left some of them out,
/// or may have.
pub(crate) async fn list_whole(
    backend: &dyn Backend,
    directory: &str,
    after: Option<&str>,
) -> Result<Option<Vec<String>>> {
    let mut keys = Vec::new();
    let mut gathered = Gathered::new(backend, "the keys in this directory");
    let is_whole = visit_whole(backend, directory, after, |key| {
        gathered.take(&key)?;
        keys.push(key);
        Ok(())
    });
    Ok(is_whole.await?.then_some(keys))
}

/// Whether there is nothing under `directory`, which ends in `/`. `false` too if the store left
/// something out, or may have.
pub(crate) async fn is_empty(backend: &dyn Backend, directory: &str) -> Result<bool> {
    let mut has_keys = false;
    let is_whole = visit_whole(backend, directory, None, |_| {
        has_keys = true;
        Ok(())
    });
    Ok(is_whole.await? && !has_keys)
}

/// Calls `visit` with each key under `directory`, which ends in `/`, after `after`. `false` if the
/// store left some of them out, or may have. The first error of `visit` ends it.
///
/// An object at `directory` itself, without the `/`, hides all of it, and a listing
/// then ends as that of an empty directory does. Looking for such an object doesn't tell: it can
/// have come and gone meanwhile, and what is left of a deleted one hides as much and reads as
/// absent. So this puts an object of its own at the end. All pages but the last show
/// something, and are whole for that, and the last one is if it has got there.
///
/// Only for a caller that may write, and where [`Backend::hides_nested_keys`] may be `true`.
pub(crate) async fn visit_whole(
    backend: &dyn Backend,
    directory: &str,
    after: Option<&str>,
    visit: impl FnMut(String) -> Result<()> + Send,
) -> Result<bool> {
    // Of its own, or another call could delete it before this one has seen it.
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).context("generating a witness id")?;
    let witness = format!("{directory}{WITNESS}{:032x}", u128::from_be_bytes(id));
    let listed = match backend.put_cas(&witness, WITNESS_BODY.to_vec(), None).await {
        // A conflict can only be with this write itself, sent again by something underneath.
        Ok(Cas::Ok | Cas::Conflict) => list_to_witness(backend, directory, after, &witness, visit).await,
        Err(error) => Err(error.context(format!(
            "couldn't write an object to check the listing of {directory:?} with"
        ))),
    };
    // Also after an error, which may come from a write that did land. A plain delete, since a
    // conditional one could leave a marker there.
    if let Err(error) = delete_confirmed(backend, &witness).await {
        tracing::warn!(target: "s3db::nesting", key = %crate::redact::key(&witness), cause = %crate::redact::cause(error.as_ref()), "couldn't delete an object written to check a listing");
    }
    listed
}

async fn list_to_witness(
    backend: &dyn Backend,
    directory: &str,
    after: Option<&str>,
    witness: &str,
    mut visit: impl FnMut(String) -> Result<()> + Send,
) -> Result<bool> {
    let mut is_whole = false;
    let mut after = after.map(str::to_string);
    loop {
        let page = backend.list_page(directory, after.as_deref(), PAGE_KEYS).await?;
        for (key, _size) in page.entries {
            if key == witness {
                is_whole = true;
            } else if !is_witness(&key) {
                visit(key)?;
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(is_whole),
        }
    }
}

/// The directories, that of `all` (which ends in `/`) included, with keys that `page`, the one after
/// `after` of its listing, passed over, or may have. `matters` says of one below `all` whether
/// anything is lost if what is in it isn't seen.
///
/// Where [`Backend::hides_nested_keys`], an object at a directory hides what is in it. In
/// the page that would show it, that object is listed, for the caller to report. One created once the
/// listing had gone past its key isn't, and the rest of its directory is missing with no other sign.
/// So each directory that could be so, and of which `page` shows nothing, is looked at again.
pub(crate) async fn hidden_from_page(
    backend: &dyn Backend,
    all: &str,
    after: Option<&str>,
    page: &ListPage,
    matters: impl Fn(&str) -> bool + Send,
) -> Result<Vec<String>> {
    let mut unseen = Vec::new();
    if page.entries.is_empty() {
        unseen.push(all.to_string());
    }
    let last = page.entries.last().map(|(key, _size)| key.as_str());
    let passed = after.and_then(|after| Some((after, after.strip_prefix(all)?)));
    if let Some((after, name)) = passed {
        // The keys that `after` begins with and that come before the end of their directory: the one
        // it is in, and also `a` if it is in `a-b/`, which sorts between `a` and `a/`.
        let ends = name.char_indices().filter(|(end, c)| *end > 0 && *c <= '/');
        for (end, _) in ends {
            let directory = format!("{}/", &after[..all.len() + end]);
            let is_ahead = page.next_after.is_some() && last.is_some_and(|last| last < directory.as_str());
            let is_shown = page.entries.iter().any(|(key, _size)| key.starts_with(&directory));
            if !is_ahead && !is_shown && matters(&directory) {
                unseen.push(directory);
            }
        }
    }
    if unseen.is_empty() || matches!(backend.hides_nested_keys().await, Ok(false)) {
        return Ok(Vec::new());
    }
    let mut hidden = Vec::new();
    for directory in unseen {
        // A page without keys that isn't the last one leaves those after its cursor to the next.
        let is_passed = |key: &String| page.next_after.as_ref().is_none_or(|next| key <= next);
        let mut has_passed = false;
        let is_whole = visit_whole(backend, &directory, after, |key| {
            has_passed |= is_passed(&key);
            Ok(())
        });
        if !is_whole.await? || has_passed {
            hidden.push(directory);
        }
    }
    Ok(hidden)
}

/// The page after `after` of the listing of `directory`, for `what`, which would take a key that
/// isn't there for one that doesn't exist. `matters` as in [`hidden_from_page`].
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if the store left out keys that go in it, or may have.
pub(crate) async fn list_shown_page(
    backend: &dyn Backend,
    directory: &str,
    after: Option<&str>,
    what: &str,
    matters: impl Fn(&str) -> bool + Send,
) -> Result<ListPage> {
    let page = backend.list_page(directory, after, PAGE_KEYS).await?;
    match hidden_from_page(backend, directory, after, &page, matters)
        .await?
        .first()
    {
        Some(hidden) => Err(left_out(what, hidden)),
        None => Ok(page),
    }
}

/// `what` can't go on, since the store leaves out what is in `directory`.
pub(crate) fn left_out(what: &str, directory: &str) -> anyhow::Error {
    crate::error::ErrorKind::Refused.tag(anyhow::anyhow!(
        "{what} isn't complete: this store, as MinIO does, leaves an object below another one's key out of its \
         listings, and it leaves out what is in {directory:?}, or did a moment ago. Delete the object at {:?}, also \
         if it seems to be gone, since what a conditional delete leaves there hides as much, and run this again",
        directory.trim_end_matches('/')
    ))
}

/// [`Backend::hides_nested_keys`] by trying it: stores an object and one below it, and
/// lists them.
pub(crate) async fn probe<B: Backend + ?Sized>(backend: &B) -> Result<bool> {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).context("generating a probe id")?;
    let above = format!("{PROBE_PREFIX}/{:032x}", u128::from_be_bytes(id));
    let below = format!("{above}/below");
    let hides = try_both(backend, &above, &below).await;
    // Also after an error, which may come from a write that did land. Best-effort: one
    // left behind is harmless, and safe to delete.
    for key in [&below, &above] {
        if let Err(error) = backend.delete(key).await {
            tracing::warn!(target: "s3db::nesting", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete a probe object");
        }
    }
    hides
}

async fn try_both<B: Backend + ?Sized>(backend: &B, above: &str, below: &str) -> Result<bool> {
    for key in [above, below] {
        // A conflict can only be with this write itself, sent again by something underneath.
        match backend.put_cas(key, PROBE_BODY.to_vec(), None).await {
            Ok(Cas::Ok | Cas::Conflict) => {}
            // It can't hold both, so it has none to hide.
            Err(error) if key == below && is_clash(&error) => return Ok(false),
            Err(error) => return Err(error.context("couldn't write an object to check the listings with")),
        }
    }
    let listed = backend.list_prefix(above).await?;
    let has = |key: &str| listed.iter().any(|(listed, _)| listed == key);
    match (has(above), has(below)) {
        (true, true) => Ok(false),
        (false, false) => crate::error::fail!(
            Unconfirmed,
            "the store listed neither of the two objects just written to check its listings with"
        ),
        _ => Ok(true),
    }
}

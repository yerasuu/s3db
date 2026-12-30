//! Migrates a `local` driver bucket from the `Files` engine's one-file-
//! per-key layout to a single `redb` database, per `docs/s3db-local-mode.md`.
//!
//! Deliberately a separate, explicitly-invoked binary rather than an
//! automatic upgrade path a server takes at startup: a format change this
//! size (`.s3dbrev`/`.s3dblock` sidecars scattered across a directory tree
//! -> one `s3db.redb` file) should never happen without the operator
//! choosing the moment, and being able to inspect the result before
//! flipping `engine` in config and restarting anything that reads this
//! bucket.
//!
//! Reads every real key with [`FilesBackend`] (its own `list_prefix`
//! already skips the CAS sidecars), leaves out what it lists that was never a
//! key (temporary files, a database file), reads each of the rest once to name
//! those that can't be, and hands them to [`RedbBackend::migrate_files`]: a
//! single write transaction -- either every key lands, or none do -- after
//! which every key is read back out of that fresh `redb` file and checked,
//! etag included, against the SHA-256 of what was read from `Files`, so a
//! successful run means "confirmed identical," not just "the write transaction
//! committed." Old per-key files are left untouched; this tool only ever adds `s3db.redb`, never
//! deletes anything, so a failed or aborted run leaves the bucket exactly
//! as it found it. With `--dry-run` it reads all that a real run would, and names
//! every key that can't be read, but writes nothing.
//!
//! **Stop every writer first**, and keep them stopped until they have been
//! switched to `engine = "redb"`. A write made while this runs can be missing
//! from `s3db.redb` although the run reports success: the verification compares
//! with what was read, not with the directory as it is by then. It takes no
//! lock against writers. Its memory grows with the number of keys and the size
//! of the largest object, not with the size of the bucket. Going back to `files`
//! afterwards loses whatever was written through `redb`.

mod shared;

use anyhow::{Context, Result, anyhow, bail};
use s3db::{Backend, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use shared::printable;

const USAGE: &str = "usage: s3db-local-migrate <bucket-directory> [--dry-run]";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = args.next().context(USAGE)?;
    let dry_run = match args.next().as_deref() {
        None => false,
        Some("--dry-run") => true,
        Some(other) => bail!("unrecognized argument {other:?}\n{USAGE}"),
    };

    // An error names keys and paths found in the directory, in this file's
    // messages and in the library's alike.
    migrate(&root, dry_run)
        .await
        .map_err(|error| anyhow!(printable(&format!("{error:#}"))))
}

async fn migrate(root: &str, dry_run: bool) -> Result<()> {
    // This tool's whole job is reading the deprecated format to migrate off it.
    #[allow(deprecated)]
    let mut params = LocalParams::new(root.to_string(), LocalEngine::Files);
    // The migration takes objects of any size, so none is to be reported as unreadable for its own.
    params.max_get_bytes = u64::MAX;
    // Nor is there another way to list them: this tool keeps every key.
    params.max_list_bytes = u64::MAX;
    let files = FilesBackend::new(&params);
    let mut keys = files.list_prefix("").await.context("listing existing keys")?;
    keys.retain(|(key, _size)| {
        let leftover = is_local_leftover(key);
        if leftover {
            println!(
                "leaving out {}: a database file or a temporary file, not a key",
                printable(key)
            );
        }
        !leftover
    });
    println!("found {} key(s) under {root}", keys.len());
    if keys.is_empty() {
        println!("nothing to migrate");
        return Ok(());
    }

    // All of them before giving up, and before there is a database: each has to be
    // repaired or removed by hand. One body at a time, here and below.
    let mut unreadable = 0;
    for (key, _size) in &keys {
        let read = files.get(key).await.and_then(|(_, etag)| {
            // Without an etag nothing is there: it would be stored as an empty object.
            etag.map(drop)
                .context("listed, but no object can be read under this name")
        });
        if let Err(error) = read.with_context(|| format!("reading {key}")) {
            unreadable += 1;
            eprintln!("{}", printable(&format!("{error:#}")));
        }
    }
    if unreadable > 0 {
        bail!(
            "{unreadable} of {} key(s) can't be read, nothing was migrated",
            keys.len()
        );
    }

    if dry_run {
        files.etag_floor().await.context("reading the etag floor")?;
        println!(
            "dry run: would migrate {} key(s) into {root}/s3db.redb, nothing written",
            keys.len()
        );
        return Ok(());
    }

    let redb = RedbBackend::new(&LocalParams::new(root.to_string(), LocalEngine::Redb));
    let migrated = redb
        .migrate_files(keys.into_iter().map(|(key, _size)| key).collect())
        .await?;

    println!("migrated and verified {migrated} key(s) into {root}/s3db.redb, byte-for-byte identical to the original");
    println!(
        "old per-key files under {root} were left untouched -- set `engine = \"redb\"`, verify it works, then \
         remove them yourself. To roll back instead, move s3db.redb out of {root} and set `engine = \"files\"` again \
         (writes made through redb stay behind in that file)"
    );
    Ok(())
}

/// What a `files` directory lists that was never written as a key.
fn is_local_leftover(key: &str) -> bool {
    key == "s3db.redb"
        || key
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(".s3db-tmp-"))
}

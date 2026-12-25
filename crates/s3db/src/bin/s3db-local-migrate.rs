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
//! key (temporary files, a database file), hands the rest to
//! [`RedbBackend::bulk_load_with_etags`] for a single write transaction --
//! either every key lands, or none do -- then reads every key back out of
//! that fresh `redb` file and compares it byte-for-byte, etag included, against
//! what was just read from `Files`, so a successful run means "confirmed
//! identical," not just "the write transaction committed." Old per-key
//! files are left untouched; this tool only ever adds `s3db.redb`, never
//! deletes anything, so a failed or aborted run leaves the bucket exactly
//! as it found it. With `--dry-run` it reads all that a real run would, and names
//! every key that can't be read, but writes nothing.
//!
//! **Stop every writer first**, and keep them stopped until they have been
//! switched to `engine = "redb"`. A write made while this runs can be missing
//! from `s3db.redb` although the run reports success: the verification compares
//! with what was read, not with the directory as it is by then. It takes no
//! lock against writers, and holds two copies of the bucket in memory. Going
//! back to `files` afterwards loses whatever was written through `redb`.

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
    let files = FilesBackend::new(&LocalParams::new(root.to_string(), LocalEngine::Files));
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

    // All of them before giving up: each has to be repaired or removed by hand.
    let mut entries = Vec::with_capacity(if dry_run { 0 } else { keys.len() });
    let mut unreadable = 0;
    for (key, _size) in &keys {
        match files.get(key).await.with_context(|| format!("reading {key}")) {
            // Only counted by a dry run, which so takes no more memory than one object.
            Ok(_) if dry_run => {}
            Ok((body, etag)) => {
                // An object that has no counter (lost, or a crash came before it) has an
                // etag that isn't a number, and `redb` can only go on from one: it gives
                // a new one.
                let etag = etag.filter(|etag| etag.parse::<u64>().is_ok());
                entries.push((key.clone(), body, etag));
            }
            Err(error) => {
                unreadable += 1;
                eprintln!("{}", printable(&format!("{error:#}")));
            }
        }
    }
    if unreadable > 0 {
        bail!(
            "{unreadable} of {} key(s) can't be read, nothing was migrated",
            keys.len()
        );
    }
    let etag_floor = files.etag_floor().await.context("reading the etag floor")?;

    if dry_run {
        println!(
            "dry run: would migrate {} key(s) into {root}/s3db.redb, nothing written",
            keys.len()
        );
        return Ok(());
    }

    let redb = RedbBackend::new(&LocalParams::new(root.to_string(), LocalEngine::Redb));
    let migrated = redb
        .bulk_load_with_etags(entries.clone(), etag_floor)
        .await
        .context("bulk-loading into redb")?;

    for (key, original_body, original_etag) in &entries {
        let (migrated_body, etag) = redb
            .get(key)
            .await
            .with_context(|| format!("reading back {key} from the migrated redb file"))?;
        let etag_kept = etag.is_some() && (original_etag.is_none() || &etag == original_etag);
        if !etag_kept || &migrated_body != original_body {
            bail!(
                "verification failed: {key} doesn't read back identical from {root}/s3db.redb -- \
                 old per-key files under {root} were left untouched, nothing was deleted, do not \
                 switch `engine` to \"redb\" yet: move s3db.redb out of {root} to keep using them"
            );
        }
    }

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

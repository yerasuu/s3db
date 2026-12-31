//! Filling a database from the `files` engine's objects in the same directory, without
//! having them all in memory: what `s3db-local-migrate` runs.

use super::{FilesData, RedbBackend, load};
use crate::config::{LocalEngine, LocalParams};
use crate::local::FilesBackend;
use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;

/// What is kept of an object to check what was stored, instead of its body.
struct Read {
    key: String,
    digest: [u8; 32],
    etag: Option<String>,
}

impl RedbBackend {
    /// Copies `keys`, objects that the `files` engine has in this directory, into this
    /// database in one write transaction, then reads each back and checks it, etag
    /// included, against what was read from its file. Memory grows with the number of
    /// keys and the size of the largest object, not with their total.
    ///
    /// Etags are kept, as [`Self::bulk_load_with_etags`] does; an object that lost its
    /// version counter gets a new one, above [`FilesBackend::etag_floor`]. The files are
    /// left as they are. Nothing may write to them meanwhile.
    ///
    /// # Errors
    ///
    /// A database that already has rows, or a key with no object that can be read: nothing is
    /// loaded then. One that doesn't read back identical: the database is committed, and
    /// has to be moved out of the directory to keep using the files.
    pub async fn migrate_files(&self, keys: Vec<String>) -> Result<usize> {
        #[allow(deprecated)] // reading the deprecated format to move off it
        let files = FilesBackend::new(&LocalParams::new(
            self.root.to_string_lossy().into_owned(),
            LocalEngine::Files,
        ));
        // `max_get_bytes` isn't for these reads: leaving out the objects over it would lose them.
        let limit = u64::MAX;
        let etag_floor = files.etag_floor().await.context("reading the etag floor")?;
        let db = self.open_to_write(FilesData::Migrating).await?;
        let runtime = Handle::current();
        let migrated = db.run(move |db, given_up| -> Result<(usize, Vec<Read>)> {
            let mut read = Vec::with_capacity(keys.len());
            // Lazy: each object is read as the transaction asks for it.
            let entries = keys.into_iter().map(|key| {
                let (body, etag) = runtime
                    .block_on(files.read_object(&key, limit))
                    .with_context(|| format!("reading {key}"))?;
                // What is listed but not there (a link to nothing, say) reads as
                // absent, which must not be stored as an empty object.
                if etag.is_none() {
                    bail!("reading {key}: listed, but no object can be read under this name");
                }
                // An object that has no counter (lost, or a crash came before it) has an
                // etag that isn't a number, and `redb` can only go on from one.
                let etag = etag.filter(|etag| etag.parse::<u64>().is_ok());
                read.push(Read {
                    key: key.clone(),
                    digest: Sha256::digest(&body).into(),
                    etag: etag.clone(),
                });
                Ok((key, body, etag))
            });
            let loaded = load(db, given_up, etag_floor, entries).context("bulk-loading into redb")?;
            Ok((loaded, read))
        });
        let (loaded, read) = migrated.await?;

        for Read {
            key,
            digest,
            etag: original,
        } in read
        {
            let (body, etag) = self
                .read(&key, limit)
                .await
                .with_context(|| format!("reading back {key} from the migrated redb file"))?;
            let etag_kept = etag.is_some() && (original.is_none() || etag == original);
            if !etag_kept || <[u8; 32]>::from(Sha256::digest(&body)) != digest {
                let root = self.root.display();
                bail!(
                    "verification failed: {key} doesn't read back identical from {root}/s3db.redb -- \
                     old per-key files under {root} were left untouched, nothing was deleted, do not \
                     switch `engine` to \"redb\" yet: move s3db.redb out of {root} to keep using them"
                );
            }
        }
        Ok(loaded)
    }
}

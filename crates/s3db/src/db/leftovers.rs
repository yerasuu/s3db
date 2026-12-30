//! What is left of a database that lost its `FORMAT`, section 9.1 of `docs/s3db-commit-log.md`: which one it
//! was, as the objects of its log tell, or the others if nothing is left of the log. Nothing here writes.

use super::bin::Id;
use super::checkpoint::{PAGE_KEYS, check_is_of, database_of_checkpoint};
use super::format::{FIRST_LSN, Place};
use super::forms::root_of_data;
use super::patience::insist;
use super::record::{Opened, is_remnant};
use super::sst::database_of_sst;
use super::trim::open_remnant;
use crate::error::{ErrorKind, check, is_corrupt};
use anyhow::Result;
use futures::future::try_join_all;

/// How many objects are read at once.
const MAX_READS: usize = 16;

impl Place<'_> {
    /// The database that everything in the log is of, for a root without `FORMAT`. It is what confirms that all
    /// of it can go, so one object that can't be read, or that is of another database, is an error.
    ///
    /// Without a log, the checkpoints and the SSTs tell, and then each of them has to.
    pub(super) async fn database_by_leftovers(&self) -> Result<Id> {
        let found = self.look_for_database().await;
        let found = found.map_err(|error| match is_corrupt(&error) {
            true => error.context(format!(
                "{} is missing, and what is left doesn't tell for sure which database it was: restore it from a backup",
                self.root.format()
            )),
            false => error,
        })?;
        match found {
            Some(database) => Ok(database),
            None => Err(self.absence().await?),
        }
    }

    async fn look_for_database(&self) -> Result<Option<Id>> {
        // By name too, since some stores leave keys out of listings.
        let mut found = self.said_at(FIRST_LSN).await?;
        let records = self.root.records();
        let mut from = Some(records.clone());
        while let Some(after) = from {
            let page = insist(&records, || self.backend.list_page(&records, Some(&after), PAGE_KEYS)).await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.root.record_of(key));
            for some in listed.collect::<Vec<_>>().chunks(MAX_READS) {
                let said = try_join_all(some.iter().map(|lsn| self.said_at(*lsn))).await?;
                for (lsn, database) in some.iter().zip(said) {
                    check!(
                        Corrupt,
                        found.is_none() || database.is_none() || found == database,
                        "{} is of another database than what is before it",
                        self.root.log(*lsn)
                    );
                    found = found.or(database);
                }
            }
            from = page.next_after;
        }
        match found {
            Some(database) => self.check_checkpoints(database).await?,
            None => found = self.database_without_log().await?,
        }
        Ok(found)
    }

    /// The database that all the objects outside of the log say that they are of. `None` if there are none.
    ///
    /// Each one is asked, unlike with a log: it may be what is left of two databases that were here one after
    /// another, and nothing else would tell. So one that doesn't say it is an error.
    async fn database_without_log(&self) -> Result<Option<Id>> {
        let [_, others @ ..] = self.root.directories();
        let mut found = None;
        for directory in others {
            let mut from = Some(directory.clone());
            while let Some(after) = from {
                let page = insist(&directory, || {
                    self.backend.list_page(&directory, Some(&after), PAGE_KEYS)
                })
                .await?;
                let listed = page.entries.iter();
                let listed = listed.filter(|(key, _)| root_of_data(key) == Some(self.root.as_str()));
                for some in listed.collect::<Vec<_>>().chunks(MAX_READS) {
                    let said = try_join_all(some.iter().map(|(key, len)| self.said_in(key, *len))).await?;
                    for ((key, _), database) in some.iter().zip(said) {
                        check!(
                            Corrupt,
                            found.is_none() || database.is_none() || found == database,
                            "{key} is of another database than what is before it"
                        );
                        found = found.or(database);
                    }
                }
                from = page.next_after;
            }
        }
        Ok(found)
    }

    /// The database that the object of `len` bytes at `key`, which is outside of the log, says that it is of. `None`
    /// if it isn't there any more.
    async fn said_in(&self, key: &str, len: u64) -> Result<Option<Id>> {
        if let Some(lsn) = self.root.checkpoint_of(key) {
            let (stored, etag) = insist(key, || self.backend.get_uncached(key)).await?;
            return match etag {
                Some(_) => database_of_checkpoint(self.cipher, key, &stored, lsn).map(Some),
                None => Ok(None),
            };
        }
        check!(
            Corrupt,
            key.ends_with(".sst"),
            "{key} doesn't say which database it is of"
        );
        match insist(key, || database_of_sst(self.backend, self.cipher, key, len)).await {
            Ok(database) => Ok(Some(database)),
            Err(error) if ErrorKind::of(&error) == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The database that the object at the position `lsn` of the log says that it is of. `None` if there is none.
    async fn said_at(&self, lsn: u64) -> Result<Option<Id>> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        let database = match is_remnant(&stored) {
            true => open_remnant(self.cipher, &key, &stored, lsn)?.database,
            false => Opened::new(&key, &stored, self.cipher)?.database_at(lsn)?,
        };
        Ok(Some(database))
    }

    /// The other objects that say so. The rest go by their names alone, as in any database.
    async fn check_checkpoints(&self, database: Id) -> Result<()> {
        let checkpoints = self.root.checkpoints();
        let mut from = Some(checkpoints.clone());
        while let Some(after) = from {
            let page = insist(&checkpoints, || {
                self.backend.list_page(&checkpoints, Some(&after), PAGE_KEYS)
            })
            .await?;
            let listed = page.entries.iter().map(|(key, _)| key);
            for key in listed.filter(|key| self.root.checkpoint_of(key).is_some()) {
                let (stored, etag) = insist(key, || self.backend.get_uncached(key)).await?;
                if etag.is_some() {
                    check_is_of(self.cipher, key, &stored, database)?;
                }
            }
            from = page.next_after;
        }
        Ok(())
    }
}

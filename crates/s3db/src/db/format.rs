//! `FORMAT`, the object that makes a root a database: sections 4.1 and 4.6 of
//! `docs/s3db-commit-log.md`.

use super::NewDatabase;
use super::bin::Id;
use super::keys::Root;
use super::patience::{MAX_TURNS, gave_up, is_definitive, pause};
use crate::backend::{Backend, Cas, for_database, is_permanent};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail};
use crate::msgpack;
use crate::resilience::in_doubt;
use anyhow::{Context, Result};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;
pub(super) const FIRST_LSN: u64 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Format {
    format: u32,
    pub(super) database: Id,
    pub(super) key_window: u64,
    retention: u64,
}

/// What every version of `FORMAT` has, whatever else a newer one adds.
#[derive(Deserialize)]
struct AnyFormat {
    format: u32,
}

impl Format {
    fn seal(&self, key: &str, cipher: &Cipher) -> Result<Vec<u8>> {
        let plain = rmp_serde::to_vec_named(self).with_context(|| format!("encoding {key}"))?;
        cipher
            .seal(key, &plain, CompressionStrategy::None)
            .with_context(|| format!("sealing {key}"))
    }

    fn open(key: &str, sealed: &[u8], cipher: &Cipher) -> Result<Self> {
        let plain = cipher
            .open(key, sealed)
            .with_context(|| format!("couldn't open {key}: it is damaged, or sealed under another key"))
            .map_err(|e| ErrorKind::Corrupt.tag(e))?;
        // Before the strict decoding, which would take a field of a newer version for damage.
        let AnyFormat { format } = decode(key, &plain)?;
        check!(
            Config,
            format <= VERSION,
            "{key}: this database has format {format}, and this version of s3db knows up to {VERSION}: open it \
             with a newer one"
        );
        let stored: Format = decode(key, &plain)?;
        check!(
            Corrupt,
            stored.format == VERSION && stored.key_window > 0 && stored.retention > 0,
            "{key} has a value out of range: it is damaged"
        );
        Ok(stored)
    }
}

/// Whether `sealed`, stored at `key`, may be the `FORMAT` of a database: also one of a newer
/// version, or that can't be read. `false` only for what certainly is something else, as an
/// entry called `FORMAT` of a collection that adds nothing to its names.
pub(super) fn may_be_format(key: &str, sealed: &[u8], cipher: &Cipher) -> bool {
    cipher
        .open(key, sealed)
        .map_or(true, |plain| may_be_opened_format(key, &plain))
}

/// [`may_be_format`] for one that is open.
pub(super) fn may_be_opened_format(key: &str, plain: &[u8]) -> bool {
    // Without encryption, damage opens as well, and an entry is always a whole value.
    decode::<AnyFormat>(key, plain).is_ok() || decode::<IgnoredAny>(key, plain).is_err()
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(key: &str, plain: &[u8]) -> Result<T> {
    msgpack::from_slice(plain).map_err(|e| ErrorKind::Corrupt.context(e, format!("{key} is damaged")))
}

/// Who created the database that [`Place::load`] found.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Creator {
    /// This call, a moment ago: nobody had written to it.
    ThisCall,
    /// Maybe this call, with a write whose reply was lost.
    Unknown,
    SomebodyElse,
}

/// Where `FORMAT` is, or is about to be.
pub(super) struct Place<'a> {
    pub(super) backend: &'a dyn Backend,
    pub(super) cipher: &'a Cipher,
    pub(super) root: &'a Root,
}

impl Place<'_> {
    /// The `FORMAT` of the database, creating it if there is none and `new` is given.
    ///
    /// Everything is looked at again on each turn: whoever else is creating the same
    /// database may win at any point, and a write without an answer may have landed.
    pub(super) async fn load(&self, new: Option<&NewDatabase>) -> Result<(Format, Creator)> {
        let mut unanswered = false;
        let mut turn = 0;
        loop {
            let error = match self.turn(new, &mut unanswered).await {
                Ok(Some((format, Creator::SomebodyElse))) if unanswered => return Ok((format, Creator::Unknown)),
                Ok(Some(found)) => return Ok(found),
                Ok(None) => anyhow::anyhow!("the store says that it exists, and then doesn't have it"),
                // A refusal reads as "nothing was written", and an earlier write may still land.
                Err(error) if unanswered && is_refusal(&error) => return Err(creation_in_doubt(self.root, &error)),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            turn += 1;
            if turn == MAX_TURNS {
                return Err(match unanswered {
                    true => creation_in_doubt(self.root, &error),
                    false => gave_up(error, &self.root.format()),
                });
            }
            pause(turn - 1).await;
        }
    }

    /// `None` if somebody else created it meanwhile.
    async fn turn(&self, new: Option<&NewDatabase>, unanswered: &mut bool) -> Result<Option<(Format, Creator)>> {
        if let Some(format) = self.read().await? {
            return Ok(Some((format, Creator::SomebodyElse)));
        }
        if self.has_data().await? {
            // Somebody may have created the database, and written to it, since that read.
            // `FORMAT` goes first, so it is there by now unless it was lost.
            let Some(format) = self.read().await? else {
                fail!(
                    Corrupt,
                    "{} is missing, and the database has data: restore it from a backup",
                    self.root.format()
                );
            };
            return Ok(Some((format, Creator::SomebodyElse)));
        }
        let Some(new) = new else {
            fail!(NotFound, "there is no database at {:?}", self.root.as_str());
        };
        self.refuse_objects_above().await?;

        let format = Format {
            format: VERSION,
            database: Id::random()?,
            key_window: new.key_window,
            retention: new.retention,
        };
        let key = self.root.format();
        let sealed = format.seal(&key, self.cipher)?;
        match self.backend.put_cas(&key, sealed, None).await {
            Ok(Cas::Ok) => Ok(Some((format, Creator::ThisCall))),
            Ok(Cas::Conflict) => Ok(None),
            Err(error) => {
                *unanswered |= !is_definitive(&error);
                Err(error)
            }
        }
    }

    async fn read(&self) -> Result<Option<Format>> {
        let key = self.root.format();
        let (sealed, etag) = for_database(self.backend.get_uncached(&key)).await?;
        etag.map(|_| Format::open(&key, &sealed, self.cipher)).transpose()
    }

    /// Whether the log or the checkpoints have anything. The log is listed too: an age-based
    /// lifecycle rule or a partial restore can take the first record along with `FORMAT` and
    /// leave later ones, which a new database would run into. The first record is still asked
    /// for by name, since some stores leave keys out of listings.
    async fn has_data(&self) -> Result<bool> {
        let (_, first) = self.backend.get_uncached(&self.root.log(FIRST_LSN)).await?;
        if first.is_some() {
            return Ok(true);
        }
        let checkpoints = self.backend.list_page(&self.root.checkpoints(), None, 1).await?;
        if !checkpoints.entries.is_empty() {
            return Ok(true);
        }
        let records = self.backend.list_page(&self.root.records(), None, 1).await?;
        Ok(!records.entries.is_empty())
    }

    /// Some stores leave the objects below another one out of listings.
    async fn refuse_objects_above(&self) -> Result<()> {
        for key in self.root.and_parents() {
            let (_, etag) = self.backend.get_uncached(key).await?;
            check!(
                Refused,
                etag.is_none(),
                "can't create a database at {:?}: there is an object at {key:?}",
                self.root.as_str()
            );
        }
        Ok(())
    }
}

pub(super) fn creation_in_doubt(root: &Root, error: &anyhow::Error) -> anyhow::Error {
    in_doubt(&format!("the creation of {}", root.format()), error)
}

/// Whether `error` says that a request was turned down, not what is stored.
pub(super) fn is_refusal(error: &anyhow::Error) -> bool {
    is_permanent(error) || ErrorKind::of(error) == ErrorKind::Refused
}

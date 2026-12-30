//! `FORMAT`, the object that makes a root a database: sections 4.1 and 4.6 of
//! `docs/s3db-commit-log.md`.

use super::NewDatabase;
use super::bin::{Digest, Id, digested};
use super::checkpoint::PAGE_KEYS;
use super::forms::{before_digest, format_number, root_in_format, root_of_data};
use super::keys::Root;
use super::patience::{MAX_TURNS, gave_up, insist, is_definitive, pause};
use super::record::destroyed;
use super::sst::open_as;
use crate::backend::{Backend, Cas, for_database, is_permanent};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail};
use crate::msgpack;
use crate::nesting::is_witness;
use crate::resilience::in_doubt;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;
/// The format of [`Destroyed`]. A database that can be opened never has it.
const DESTROYED: u32 = 2;
/// That of a [`Format`] while the database is being made out of a copy, and lacks some of it. Nor this one.
const ADOPTING: u32 = 3;
pub(super) const FIRST_LSN: u64 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Format {
    format: u32,
    pub(super) database: Id,
    root: String,
    pub(super) key_window: u64,
    pub(super) retention: u64,
    /// Of one that was made out of a copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) origin: Option<Origin>,
}

impl Format {
    /// Of the database that is being made at `root` out of a copy of `origin`, whose `FORMAT` is `copied`.
    pub(super) fn adopting(root: &Root, copied: &Format, origin: Origin) -> Result<Self> {
        Ok(Format {
            format: ADOPTING,
            database: Id::random()?,
            root: root.as_str().to_string(),
            origin: Some(origin),
            ..*copied
        })
    }

    /// The same, once nothing is missing.
    pub(super) fn adopted(self) -> Self {
        Format {
            format: VERSION,
            ..self
        }
    }
}

/// What a database was made out of: the one that was copied, as of its last record then, and the digest of that
/// record. The same three are the same database, to the last byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Origin {
    pub(super) database: Id,
    pub(super) lsn: u64,
    pub(super) digest: Digest,
}

/// What takes the place of [`Format`] once the database is being destroyed, and stays unless nothing is to be
/// left.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Destroyed {
    format: u32,
    pub(super) database: Id,
    root: String,
    /// The position of the fence that ends its log. Whoever goes on destroying it can't tell it from the
    /// log once that is being deleted.
    pub(super) end: u64,
}

impl Destroyed {
    pub(super) fn new(database: Id, root: &Root, end: u64) -> Self {
        Destroyed {
            format: DESTROYED,
            database,
            root: root.as_str().to_string(),
            end,
        }
    }

    pub(super) fn seal(&self, key: &str, cipher: &Cipher) -> Result<Vec<u8>> {
        seal(self, key, cipher)
    }
}

/// `value` as the object `key` is stored. [`unseal`] and [`decode`] are the way back.
pub(super) fn seal(value: &impl Serialize, key: &str, cipher: &Cipher) -> Result<Vec<u8>> {
    let plain = rmp_serde::to_vec_named(value).with_context(|| format!("encoding {key}"))?;
    let sealed = cipher.seal(key, &plain, CompressionStrategy::None);
    sealed.map(digested).with_context(|| format!("sealing {key}"))
}

/// What is inside the seal of the object `stored` at `key`, which is sealed whole.
pub(super) fn unseal(cipher: &Cipher, key: &str, stored: &[u8]) -> Result<Vec<u8>> {
    let Some(sealed) = before_digest(stored) else {
        fail!(Corrupt, "{key} isn't what was stored there: it is damaged");
    };
    open_as(cipher, key, key, sealed)
}

/// What there is at `FORMAT`.
pub(super) enum Stored {
    Live(Format),
    /// See [`Format::adopting`].
    Adopting(Format),
    Destroyed(Destroyed),
}

impl Stored {
    pub(super) fn database(&self) -> Id {
        match self {
            Stored::Live(format) | Stored::Adopting(format) => format.database,
            Stored::Destroyed(gone) => gone.database,
        }
    }

    fn open(root: &Root, stored: &[u8], cipher: &Cipher) -> Result<Self> {
        let key = &root.format();
        let plain = unseal(cipher, key, stored)?;
        // Before the strict decoding, which would take a field of a newer version for damage.
        let format = format_number(&plain).map_err(|e| damaged(key, e))?;
        check!(
            Config,
            format <= ADOPTING,
            "{key}: this database has format {format}, and this version of s3db knows up to {ADOPTING}: open it \
             with a newer one"
        );
        // With encryption a copy doesn't open at all, as it is sealed under its key. Without it, this is all that
        // tells: two databases with the same id would each go their own way, and a commit of one could be settled
        // on the other.
        if let Some(of) = root_in_format(&plain).filter(|of| of != root.as_str()) {
            fail!(
                Corrupt,
                "{key} is of the database at {of:?}: it was copied from there, and a copy only opens at the root that \
                 it was made of. `Database::adopt` makes a database of its own out of it"
            );
        }
        if format == DESTROYED {
            let gone: Destroyed = decode(key, &plain)?;
            check!(
                Corrupt,
                (FIRST_LSN..u64::MAX).contains(&gone.end),
                "{key} has a value out of range: it is damaged"
            );
            return Ok(Stored::Destroyed(gone));
        }
        let stored: Format = decode(key, &plain)?;
        check!(
            Corrupt,
            stored.key_window > 0 && stored.retention > 0,
            "{key} has a value out of range: it is damaged"
        );
        match (format, stored.origin) {
            (VERSION, _) => Ok(Stored::Live(stored)),
            (ADOPTING, Some(_)) => Ok(Stored::Adopting(stored)),
            _ => fail!(Corrupt, "{key} has a value out of range: it is damaged"),
        }
    }
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(key: &str, plain: &[u8]) -> Result<T> {
    msgpack::from_slice(plain).map_err(|e| damaged(key, e))
}

fn damaged(key: &str, error: rmp_serde::decode::Error) -> anyhow::Error {
    ErrorKind::Corrupt.context(error, format!("{key} is damaged"))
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

    /// An error if a new database can't be created here.
    pub(super) async fn refuse_what_is_there(&self) -> Result<()> {
        if self.has_data().await? {
            return Err(self.lost());
        }
        self.refuse_objects_above().await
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
                return Err(self.lost());
            };
            return Ok(Some((format, Creator::SomebodyElse)));
        }
        let Some(new) = new else {
            return Err(self.nothing());
        };
        self.refuse_objects_above().await?;

        let format = Format {
            format: VERSION,
            database: Id::random()?,
            root: self.root.as_str().to_string(),
            key_window: new.key_window,
            retention: new.retention,
            origin: None,
        };
        let key = self.root.format();
        let sealed = seal(&format, &key, self.cipher)?;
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
        match self.look().await? {
            Some((Stored::Live(format), _)) => Ok(Some(format)),
            Some((Stored::Adopting(_), _)) => fail!(
                Refused,
                "the database at {:?} is being made out of a copy, and it isn't whole yet: call `Database::adopt` \
                 again with that copy, or `Database::destroy` to give it up",
                self.root.as_str()
            ),
            Some((Stored::Destroyed(_), _)) => Err(destroyed(&self.root.format())),
            None => Ok(None),
        }
    }

    /// What is there, whatever it says, with its etag.
    pub(super) async fn look(&self) -> Result<Option<(Stored, String)>> {
        let (stored, etag) = for_database(self.backend.get_uncached(&self.root.format())).await?;
        etag.map(|etag| Ok((Stored::open(self.root, &stored, self.cipher)?, etag)))
            .transpose()
    }

    /// [`Self::look`], insisting.
    pub(super) async fn stored(&self) -> Result<Option<(Stored, String)>> {
        insist(&self.root.format(), || self.look()).await
    }

    /// Whether the database `of` is still there, for whoever has read its `FORMAT` before. An error if it
    /// says that it was destroyed.
    pub(super) async fn still_has(&self, of: Id) -> Result<bool> {
        let format = insist(&self.root.format(), || self.read()).await?;
        Ok(format.is_some_and(|format| format.database == of))
    }

    /// The error for a root without `FORMAT`.
    pub(super) async fn absence(&self) -> Result<anyhow::Error> {
        let has_data = insist(self.root.as_str(), || self.has_data()).await?;
        Ok(if has_data { self.lost() } else { self.nothing() })
    }

    fn lost(&self) -> anyhow::Error {
        ErrorKind::Corrupt.tag(anyhow::anyhow!(
            "{} is missing, and the database has data: restore it from a backup",
            self.root.format()
        ))
    }

    fn nothing(&self) -> anyhow::Error {
        ErrorKind::NotFound.tag(anyhow::anyhow!("there is no database at {:?}", self.root.as_str()))
    }

    /// Whether the log or the checkpoints have anything, or there is an SST. The log is listed too:
    /// an age-based lifecycle rule or a partial restore can take the first record along with `FORMAT`
    /// and leave later ones, which a new database would run into. The first record is still asked for
    /// by name, since some stores leave keys out of listings.
    ///
    /// What a listing was checked with, and nobody deleted, is nothing of a database. It is listed after
    /// everything else.
    async fn has_data(&self) -> Result<bool> {
        let (_, first) = self.backend.get_uncached(&self.root.log(FIRST_LSN)).await?;
        if first.is_some() {
            return Ok(true);
        }
        let checkpoints = self.backend.list_page(&self.root.checkpoints(), None, 1).await?;
        if checkpoints.entries.iter().any(|(key, _)| !is_witness(key)) {
            return Ok(true);
        }
        let records = self.backend.list_page(&self.root.records(), None, 1).await?;
        if records.entries.iter().any(|(key, _)| !is_witness(key)) {
            return Ok(true);
        }
        has_ssts(self.backend, self.root).await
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

/// Whether there is an object that only a database which had a record can have: it is stored for a
/// table, and creating the table was a record. By its whole name, as the SSTables of `s3db::lsm` may
/// be in the same place.
pub(super) async fn has_ssts(backend: &dyn Backend, root: &Root) -> Result<bool> {
    let page = backend.list_page(&root.ssts(), None, PAGE_KEYS).await?;
    Ok(page.entries.iter().any(|(key, _)| root_of_data(key).is_some()))
}

pub(super) fn creation_in_doubt(root: &Root, error: &anyhow::Error) -> anyhow::Error {
    in_doubt(&format!("the creation of {}", root.format()), error)
}

/// Whether `error` says that a request was turned down, not what is stored.
pub(super) fn is_refusal(error: &anyhow::Error) -> bool {
    is_permanent(error) || ErrorKind::of(error) == ErrorKind::Refused
}

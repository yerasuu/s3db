//! The tables of the database, and what has to be the same in all of them.
//!
//! `redb` has a value in the page of its key and reads that page whole, so looking a key up, or going over a range,
//! takes every value there into memory before it tells how long it is. So the lengths have a table of their own, which
//! is all that a listing reads, and that tells an object over the limit without reading it.
//!
//! It is only as good as it is complete. A version that doesn't know of it would leave the length of what it replaces, so
//! none may write once it is there: the record of the highest version deleted, which they all open first to write
//! (from 0.7.0 on), has another type then, and `redb` refuses to open it as what it was. They can still read. Up to 0.6.3
//! there was no such record. What those create or delete mostly shows in the number of rows, and the lengths are recorded
//! again; what they replace doesn't show.

use crate::local::{MAX_VERSION, clock_version, next_version};
use crate::pulse::GivenUp;
use crate::redb_file::{begin_write, commit};
use anyhow::{Context, Result};
use redb::{
    Database, ReadOnlyTable, ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table,
    TableDefinition, TableError, WriteTransaction,
};

/// The version and the body of an object.
type Row = (u64, &'static [u8]);

const TABLE: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("s3db");
/// How many bytes the body of each row of [`TABLE`] has.
const LENGTHS: TableDefinition<&str, u64> = TableDefinition::new("s3db_lengths");
const FLOOR_TABLE: TableDefinition<&str, u64> = TableDefinition::new("s3db_etag_floor");
const FLOOR_ROW: &str = "highest_deleted";
/// What [`FLOOR_TABLE`] is in a database without lengths.
const OLD_FLOOR_TABLE: TableDefinition<(), u64> = TableDefinition::new("s3db_etag_floor");

/// From how many bytes on a body gets a page of its own, see [`Rows::insert`].
const LARGE_BODY_BYTES: usize = 1024 * 1024;
/// Two pages of `redb`: what is next to it in a page is less than half of what both take.
const PLACEHOLDER: [u8; 8 * 1024] = [0; 8 * 1024];

/// `None` if nothing was ever committed to it.
fn existing<T>(opened: Result<T, TableError>) -> Result<Option<T>> {
    match opened {
        Ok(table) => Ok(Some(table)),
        Err(TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(e).context("opening redb table"),
    }
}

/// Whether anything was ever committed to `db`'s object table.
pub(in crate::local) fn has_table(db: &impl ReadableDatabase) -> Result<bool> {
    let read_txn = db.begin_read().context("beginning redb read transaction")?;
    // Without a type, as with one it reads the first page, which is an object if there is only that one.
    Ok(existing(read_txn.open_untyped_table(TABLE))?.is_some())
}

/// The lengths, if every row has one.
fn lengths(read_txn: &ReadTransaction) -> Result<Option<ReadOnlyTable<&'static str, u64>>> {
    let Some(lengths) = existing(read_txn.open_table(LENGTHS))? else {
        return Ok(None);
    };
    let rows = existing(read_txn.open_untyped_table(TABLE))?.map_or(Ok(0), |rows| rows.len());
    let is_complete = lengths.len().context("counting redb rows")? == rows.context("counting redb rows")?;
    Ok(is_complete.then_some(lengths))
}

/// The objects as one read transaction sees them.
pub(super) struct Stored {
    read_txn: ReadTransaction,
    lengths: Option<ReadOnlyTable<&'static str, u64>>,
}

impl Stored {
    pub(super) fn read(db: &Database) -> Result<Self> {
        let read_txn = db.begin_read().context("beginning redb read transaction")?;
        let lengths = lengths(&read_txn)?;
        Ok(Stored { read_txn, lengths })
    }

    /// Whether it tells how long an object is without reading it. Not in a database that only older versions have
    /// written to.
    pub(super) fn has_lengths(&self) -> bool {
        self.lengths.is_some()
    }

    fn rows(&self) -> Result<Option<ReadOnlyTable<&'static str, Row>>> {
        existing(self.read_txn.open_table(TABLE))
    }

    /// Calls `found` with the version and body of `key`, if it is there. `accept` is asked about its length first, and
    /// before reading it if that is on record.
    pub(super) fn with_row<T>(
        &self,
        key: &str,
        accept: impl Fn(u64) -> Result<()>,
        found: impl FnOnce(u64, &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        if let Some(lengths) = &self.lengths {
            match lengths.get(key).context("reading from redb")? {
                Some(length) => accept(length.value())?,
                None => return Ok(None),
            }
        }
        let Some(rows) = self.rows()? else {
            return Ok(None);
        };
        let Some(row) = rows.get(key).context("reading from redb")? else {
            return Ok(None);
        };
        let (version, body) = row.value();
        accept(body.len() as u64)?;
        found(version, body).map(Some)
    }

    pub(super) fn holds(&self, key: &str) -> Result<bool> {
        match &self.lengths {
            Some(lengths) => Ok(lengths.get(key).context("reading from redb")?.is_some()),
            None => Ok(self.with_row(key, |_| Ok(()), |_, _| Ok(()))?.is_some()),
        }
    }

    /// Calls `visit` with each key from `start` on, in order, and its length, for as long as it returns `true`.
    pub(super) fn visit_from(&self, start: &str, mut visit: impl FnMut(&str, u64) -> Result<bool>) -> Result<()> {
        if let Some(lengths) = &self.lengths {
            for entry in lengths.range(start..).context("scanning redb")? {
                let (key, length) = entry.context("reading redb range entry")?;
                if !visit(key.value(), length.value())? {
                    break;
                }
            }
            return Ok(());
        }
        let Some(rows) = self.rows()? else {
            return Ok(());
        };
        for entry in rows.range(start..).context("scanning redb")? {
            let (key, row) = entry.context("reading redb range entry")?;
            if !visit(key.value(), row.value().1.len() as u64)? {
                break;
            }
        }
        Ok(())
    }

    /// Calls `visit` with each key from `start` up to `end`, in order, and its body.
    pub(super) fn visit_rows(
        &self,
        start: &str,
        end: &str,
        mut visit: impl FnMut(&str, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let Some(rows) = self.rows()? else {
            return Ok(());
        };
        for entry in rows.range(start..end).context("scanning redb")? {
            let (key, row) = entry.context("reading redb range entry")?;
            visit(key.value(), row.value().1)?;
        }
        Ok(())
    }
}

/// Begins a transaction to write objects, for [`Rows::open`]. Fails if the call was given up.
pub(super) fn begin(db: &Database, given_up: &GivenUp) -> Result<WriteTransaction> {
    record_lengths(db)?;
    let write_txn = begin_write(db)?;
    // Only now that nobody else can write: until then, one that began after the drop could be done first, and this would
    // undo it. From here on that one waits for the commit.
    given_up.refuse()?;
    Ok(write_txn)
}

/// Gives a database of an older version its lengths. In a transaction of its own, so that it isn't undone, to be done
/// again by the next one, with a write that is refused.
fn record_lengths(db: &Database) -> Result<()> {
    let is_recorded = || -> Result<bool> { Ok(Stored::read(db)?.lengths.is_some() || !has_table(db)?) };
    if is_recorded()? {
        return Ok(());
    }
    let write_txn = begin_write(db)?;
    // Another one may have, while this one waited for its turn.
    if is_recorded()? {
        return write_txn.abort().context("aborting redb write");
    }
    let floor = match write_txn.open_table(OLD_FLOOR_TABLE) {
        Ok(old) => recorded(old.get(()))?,
        Err(TableError::TableTypeMismatch { .. }) => recorded(
            write_txn
                .open_table(FLOOR_TABLE)
                .context("opening redb floor table")?
                .get(FLOOR_ROW),
        )?,
        Err(e) => return Err(e).context("opening redb floor table"),
    };
    write_txn
        .delete_table(OLD_FLOOR_TABLE)
        .context("replacing the redb floor table")?;
    write_txn.delete_table(LENGTHS).context("replacing the redb lengths")?;
    let objects = {
        let mut floors = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
        floors.insert(FLOOR_ROW, floor).context("writing the redb etag floor")?;
        let rows = write_txn.open_table(TABLE).context("opening redb table")?;
        let mut lengths = write_txn.open_table(LENGTHS).context("opening redb table")?;
        for entry in rows.iter().context("scanning redb")? {
            let (key, row) = entry.context("reading redb range entry")?;
            lengths
                .insert(key.value(), row.value().1.len() as u64)
                .context("writing to redb")?;
        }
        lengths.len().context("counting redb rows")?
    };
    commit(write_txn, "recording the length of every object")?;
    tracing::info!(target: "s3db::local::redb", objects, "recorded the length of every object");
    Ok(())
}

fn recorded(floor: Result<Option<redb::AccessGuard<'_, u64>>, redb::StorageError>) -> Result<u64> {
    Ok(floor
        .context("reading the redb etag floor")?
        .map_or(0, |row| row.value()))
}

/// The objects in a transaction of [`begin`]. Every change to one goes through here, so none can leave out its length, nor
/// a removal the floor.
pub(super) struct Rows<'txn> {
    rows: Table<'txn, &'static str, Row>,
    lengths: Table<'txn, &'static str, u64>,
    floor: Table<'txn, &'static str, u64>,
}

impl<'txn> Rows<'txn> {
    pub(super) fn open(write_txn: &'txn WriteTransaction) -> Result<Self> {
        Ok(Rows {
            rows: write_txn.open_table(TABLE).context("opening redb table")?,
            lengths: write_txn.open_table(LENGTHS).context("opening redb table")?,
            floor: write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?,
        })
    }

    pub(super) fn len(&self) -> Result<u64> {
        self.rows.len().context("reading redb table size")
    }

    pub(super) fn holds(&self, key: &str) -> Result<bool> {
        Ok(self.lengths.get(key).context("reading from redb")?.is_some())
    }

    /// From the row itself, which `redb` reads anyway to replace or remove it.
    pub(super) fn version(&self, key: &str) -> Result<Option<u64>> {
        Ok(self
            .rows
            .get(key)
            .context("reading from redb")?
            .map(|row| row.value().0))
    }

    /// Whether `expected` is the etag of `key`, or `None` and it isn't there.
    pub(super) fn has_etag(&self, key: &str, expected: Option<&str>) -> Result<bool> {
        match expected {
            None => Ok(!self.holds(key)?),
            Some(expected) => Ok(self
                .version(key)?
                .is_some_and(|version| version.to_string() == expected)),
        }
    }

    /// The version the next write of `key` gets. A row can have one above [`MAX_VERSION`] from
    /// a damaged counter of the `files` engine: the version before the damage was one of the
    /// clock's, or of the floor's.
    fn next_version(&self, key: &str) -> Result<u64> {
        match self.version(key)?.filter(|version| *version <= MAX_VERSION) {
            Some(version) => next_version(version),
            None => next_version(self.read_floor()?),
        }
    }

    /// Stores `body` under a new version.
    pub(super) fn put(&mut self, key: &str, body: &[u8]) -> Result<()> {
        let version = self.next_version(key)?;
        self.insert(key, version, body)
    }

    /// A page that has got too full is split in two and no more, so a large body put between small ones ends up in one page
    /// with those before it, and whoever reads one of them reads it too. With something there already that is larger than
    /// all of those, it is the last one of its page, and then the split leaves it alone in the second. `redb` puts
    /// nothing else in the page of a large value afterwards.
    pub(super) fn insert(&mut self, key: &str, version: u64, body: &[u8]) -> Result<()> {
        if body.len() >= LARGE_BODY_BYTES {
            self.rows
                .insert(key, (version, PLACEHOLDER.as_slice()))
                .context("writing to redb")?;
        }
        self.rows.insert(key, (version, body)).context("writing to redb")?;
        self.lengths.insert(key, body.len() as u64).context("writing to redb")?;
        Ok(())
    }

    /// A missing key isn't an error: "this key is gone" is the outcome either way.
    pub(super) fn remove(&mut self, key: &str) -> Result<()> {
        let removed = self.rows.remove(key).context("removing from redb")?;
        let version = removed.map(|row| row.value().0);
        self.lengths.remove(key).context("removing from redb")?;
        version.map_or(Ok(()), |version| self.raise_floor(version))
    }

    /// The clock stands in for a floor above [`MAX_VERSION`], as the delete of a row with such a
    /// version left it: nothing could be created any more.
    fn read_floor(&self) -> Result<u64> {
        let recorded = self.recorded_floor()?;
        Ok(if recorded <= MAX_VERSION {
            recorded
        } else {
            clock_version()
        })
    }

    fn recorded_floor(&self) -> Result<u64> {
        recorded(self.floor.get(FLOOR_ROW))
    }

    pub(super) fn raise_floor(&mut self, version: u64) -> Result<()> {
        // What the version was before the damage can't be told, only that the clock is above it.
        let version = if version <= MAX_VERSION {
            version
        } else {
            clock_version()
        };
        let raised = version.max(self.read_floor()?);
        if raised != self.recorded_floor()? {
            self.floor
                .insert(FLOOR_ROW, raised)
                .context("writing the redb etag floor")?;
        }
        Ok(())
    }
}

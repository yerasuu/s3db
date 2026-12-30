//! An SST as section 4.7 of `docs/s3db-commit-log.md` describes it, to read those that the crate
//! writes and to write those that it can't.

use crate::commit::{WAIT, read, with_table};
use crate::log::{Edit, Sst, append, records, txn};
use crate::open::{open, stored_id};
use crate::store::{cipher, put};
use s3db::db::{Batch, Database};
use s3db::{Backend, CompressionStrategy, ErrorKind};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Table, key, position, index and value.
pub type Row = (u32, ByteBuf, u64, u32, Option<ByteBuf>);
type Place = (u32, ByteBuf);

const NAME: &str = "00000000000000000002-0123456789abcdef0123456789abcdef.sst";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Index {
    format: u32,
    database: ByteBuf,
    rows: u64,
    blocks: Vec<Block>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Block {
    first: Place,
    last: Place,
    offset: u64,
    len: u32,
    digest: ByteBuf,
}

pub fn key(name: &str) -> String {
    format!("app/main/sst/{name}")
}

fn digest(bytes: &[u8]) -> ByteBuf {
    ByteBuf::from(Sha256::digest(bytes).to_vec())
}

pub fn row(key: &str, version: (u64, u32), value: Option<&str>) -> Row {
    let bytes = |text: &str| ByteBuf::from(text.as_bytes());
    (1, bytes(key), version.0, version.1, value.map(bytes))
}

/// The SSTs that the records name, in the order of the log.
pub async fn named(backend: &dyn Backend) -> Vec<Sst> {
    let edits = records(backend).await.into_iter().flat_map(|record| record.edits);
    edits
        .flat_map(|edit| match edit {
            Edit::Tables { add, .. } => add,
            _ => Vec::new(),
        })
        .collect()
}

/// What an SST has behind its footer: the length of it, and the SHA-256 of both.
pub const TAIL: usize = 8 + 32;

/// The rows of each block, after checking all that the document says.
pub async fn blocks(backend: &dyn Backend, sst: &Sst) -> Vec<Vec<Row>> {
    let key = key(&sst.name);
    let (object, etag) = backend.get(&key).await.unwrap();
    assert!(etag.is_some(), "{key} isn't there");
    assert_eq!(object.len() as u64, sst.bytes);
    let (body, tail) = object.split_at(object.len() - TAIL);
    assert_eq!(tail[..8], u64::from(sst.footer).to_le_bytes());
    assert_eq!(
        tail[8..],
        digest(&object[body.len() - sst.footer as usize..][..sst.footer as usize + 8])[..]
    );
    let (mut body, footer) = body.split_at(body.len() - sst.footer as usize);
    assert_eq!(digest(footer), sst.digest);
    let plain = cipher().open(&format!("{key}#footer"), footer).unwrap();
    let (len, plain) = plain.split_at(4);
    let (bloom, index) = plain.split_at(u32::from_le_bytes(len.try_into().unwrap()) as usize);
    assert_eq!(&bloom[..8], b"s3dbblm1");
    let index: Index = rmp_serde::from_slice(index).unwrap();
    assert_eq!((index.format, index.rows), (1, sst.rows));

    let mut found = Vec::new();
    let mut offset = 0;
    for (number, block) in index.blocks.iter().enumerate() {
        let (len, rest) = body.split_at(4);
        let (sealed, rest) = rest.split_at(u32::from_le_bytes(len.try_into().unwrap()) as usize);
        assert_eq!((block.offset, block.len as usize), (offset + 4, sealed.len()));
        assert_eq!(block.digest, digest(sealed));
        offset += 4 + sealed.len() as u64;
        body = rest;
        let plain = cipher().open(&format!("{key}#block{number}"), sealed).unwrap();
        let rows: Vec<Row> = rmp_serde::from_slice(&plain).unwrap();
        let place = |row: &Row| (row.0, row.1.clone());
        assert_eq!(
            (&block.first, &block.last),
            (&place(&rows[0]), &place(rows.last().unwrap()))
        );
        found.push(rows);
    }
    assert!(body.is_empty());
    let all: Vec<&Row> = found.iter().flatten().collect();
    assert!(all.is_sorted_by(|a, b| (a.0, &a.1) < (b.0, &b.1)));
    let version = |row: &&Row| (row.2, row.3);
    assert_eq!(all.len() as u64, sst.rows);
    assert_eq!(all.iter().map(version).min(), Some(sst.oldest));
    assert_eq!(all.iter().map(version).max(), Some(sst.newest));
    found
}

/// What is wrong with an SST that is authentic all the same.
#[derive(Default)]
pub struct Wrong {
    pub index: Option<fn(&mut Index)>,
    /// Of the filter and the index, before sealing them.
    pub footer: Option<fn(&mut Vec<u8>)>,
    pub sst: Option<fn(&mut Sst)>,
}

/// An SST with `blocks` and a filter that lets every key through.
pub async fn forged(backend: &dyn Backend, name: &str, blocks: &[Vec<Row>], wrong: &Wrong) -> (Vec<u8>, Sst) {
    let id = stored_id(backend).await;
    let id: Vec<u8> = (0..16)
        .map(|at| u8::from_str_radix(&id[2 * at..2 * at + 2], 16).unwrap())
        .collect();
    let key = key(name);
    let seal = |what: &str, plain: &[u8]| {
        let aad = format!("{key}#{what}");
        cipher().seal(&aad, plain, CompressionStrategy::None).unwrap()
    };
    let mut object = Vec::new();
    let mut index = Index {
        format: 1,
        database: ByteBuf::from(id),
        rows: blocks.iter().map(Vec::len).sum::<usize>() as u64,
        blocks: Vec::new(),
    };
    let place = |row: &Row| (row.0, row.1.clone());
    for (number, rows) in blocks.iter().enumerate() {
        let sealed = seal(&format!("block{number}"), &rmp_serde::to_vec(rows).unwrap());
        object.extend((sealed.len() as u32).to_le_bytes());
        index.blocks.push(Block {
            first: place(&rows[0]),
            last: place(rows.last().unwrap()),
            offset: object.len() as u64,
            len: sealed.len() as u32,
            digest: digest(&sealed),
        });
        object.extend(sealed);
    }
    let all = || blocks.iter().flatten();
    let versions = || all().map(|row| (row.2, row.3));
    let (min, max) = (place(all().next().unwrap()), place(all().last().unwrap()));
    let rows = index.rows;
    if let Some(alter) = wrong.index {
        alter(&mut index);
    }
    let bloom = [
        b"s3dbblm1".as_slice(),
        &64_u64.to_le_bytes(),
        &1_u32.to_le_bytes(),
        &[0xff; 8],
    ]
    .concat();
    let mut footer = (bloom.len() as u32).to_le_bytes().to_vec();
    footer.extend(bloom);
    footer.extend(rmp_serde::to_vec_named(&index).unwrap());
    if let Some(alter) = wrong.footer {
        alter(&mut footer);
    }
    let sealed = seal("footer", &footer);
    object.extend(&sealed);
    object.extend((sealed.len() as u64).to_le_bytes());
    let tail_digest = digest(&object[object.len() - sealed.len() - 8..]);
    object.extend(tail_digest.iter());
    let mut sst = Sst {
        name: name.to_string(),
        level: 0,
        bytes: object.len() as u64,
        footer: sealed.len() as u32,
        digest: digest(&sealed),
        rows,
        min,
        max,
        oldest: versions().min().unwrap(),
        newest: versions().max().unwrap(),
    };
    if let Some(alter) = wrong.sst {
        alter(&mut sst);
    }
    (object, sst)
}

/// A database where the rows of position 2 (`a`, `b` and `c`) were moved to an SST with `blocks`.
async fn with_forged(blocks: &[Vec<Row>], wrong: &Wrong) -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_table().await;
    let rows = txn(&[(1, "a", Some("1")), (1, "b", Some("2")), (1, "c", Some("3"))]);
    append(backend.as_ref(), vec![rows], Vec::new()).await;
    let (object, sst) = forged(backend.as_ref(), NAME, blocks, wrong).await;
    put(backend.as_ref(), &key(NAME), &object).await;
    let flush = Edit::Tables {
        from: 0,
        to: 2,
        remove: Vec::new(),
        add: vec![sst],
    };
    append(backend.as_ref(), Vec::new(), vec![flush]).await;
    (dir, backend, database)
}

fn sound() -> Vec<Vec<Row>> {
    vec![
        vec![row("a", (2, 0), Some("1")), row("b", (2, 0), Some("2"))],
        vec![row("c", (2, 0), Some("3"))],
    ]
}

#[tokio::test]
async fn an_sst_is_stored_as_documented() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("s", WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch
        .put("s", "a", "of the other table")
        .put("t", "b", "")
        .put("t", "a", "old")
        .delete("t", "c");
    database.commit(batch, WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch.put("t", "a", "new");
    database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());

    let record = records(backend.as_ref()).await.pop().unwrap();
    assert!(record.txns.is_empty());
    let [Edit::Tables { from, to, remove, add }] = record.edits.as_slice() else {
        panic!("{:?}", record.edits);
    };
    assert_eq!((*from, *to, remove.len(), add.len()), (0, 4, 0, 1));
    let sst = &add[0];
    assert!(sst.name.starts_with("00000000000000000004-"), "{}", sst.name);
    let place = |table: u32, key: &str| (table, ByteBuf::from(key.as_bytes()));
    assert_eq!((&sst.min, &sst.max), (&place(1, "a"), &place(2, "a")));
    assert_eq!((sst.level, sst.rows, sst.oldest, sst.newest), (0, 4, (3, 0), (4, 0)));
    let mut other_table = row("a", (3, 0), Some("of the other table"));
    other_table.0 = 2;
    let expected = vec![
        row("a", (4, 0), Some("new")),
        row("b", (3, 0), Some("")),
        row("c", (3, 0), None),
        other_table,
    ];
    assert_eq!(blocks(backend.as_ref(), sst).await, [expected]);
}

/// One with several versions of a row, as a later version of the crate may write.
#[tokio::test]
async fn an_sst_of_another_writer_is_read() {
    let mut rows = vec![row("a", (2, 0), Some("1")), row("b", (2, 0), Some("2"))];
    let more = vec![row("b", (1, 3), Some("older")), row("c", (2, 0), Some("3"))];
    let (_dir, backend, database) = with_forged(&[rows.clone(), more], &Wrong::default()).await;
    for snapshot in [
        database.latest().await.unwrap(),
        open(Arc::clone(&backend)).await.unwrap().snapshot(),
    ] {
        for (key, value) in [("a", Some("1")), ("b", Some("2")), ("bb", None), ("c", Some("3"))] {
            assert_eq!(read(&snapshot, "t", key).await.as_deref(), value, "{key}");
        }
        assert_eq!(snapshot.get("t", "b").await.unwrap().unwrap().version.lsn(), 2);
    }

    // A block may have nothing but versions of the same row, and it may be deleted by the last one.
    rows[1] = row("b", (2, 0), None);
    let more = vec![row("b", (1, 1), Some("x")), row("b", (1, 0), Some("y"))];
    let last = vec![row("b", (1, 0), Some("z")), row("c", (2, 0), Some("3"))];
    let (_dir, _, database) = with_forged(&[rows, more, last], &Wrong::default()).await;
    let snapshot = database.latest().await.unwrap();
    assert_eq!(read(&snapshot, "t", "b").await, None);
    assert_eq!(read(&snapshot, "t", "c").await.unwrap(), "3");
}

/// Authentic, and the digests are right: whoever wrote it was wrong. Reading any of its rows, or a
/// row that would be in it, is an error.
#[tokio::test]
async fn an_sst_that_breaks_the_rules_is_damage() {
    let index = |alter| Wrong {
        index: Some(alter),
        ..Wrong::default()
    };
    let footer = |alter| Wrong {
        footer: Some(alter),
        ..Wrong::default()
    };
    let sst = |alter| Wrong {
        sst: Some(alter),
        ..Wrong::default()
    };
    let wrongs: [(&str, ErrorKind, Wrong); 17] = [
        ("newer format", ErrorKind::Config, index(|index| index.format = 2)),
        ("format 0", ErrorKind::Corrupt, index(|index| index.format = 0)),
        (
            "other database",
            ErrorKind::Corrupt,
            index(|index| {
                index.database = ByteBuf::from([3; 16]);
            }),
        ),
        ("row count", ErrorKind::Corrupt, index(|index| index.rows = 4)),
        ("no blocks", ErrorKind::Corrupt, index(|index| index.blocks.clear())),
        (
            "a block left out",
            ErrorKind::Corrupt,
            index(|index| {
                index.blocks.pop();
            }),
        ),
        ("a gap", ErrorKind::Corrupt, index(|index| index.blocks[1].offset += 1)),
        (
            "an offset out of range",
            ErrorKind::Corrupt,
            index(|index| {
                index.blocks[0].offset = u64::MAX;
            }),
        ),
        (
            "a huge block",
            ErrorKind::Corrupt,
            index(|index| index.blocks[1].len = u32::MAX),
        ),
        (
            "blocks that overlap",
            ErrorKind::Corrupt,
            index(|index| {
                index.blocks[0].last = (1, ByteBuf::from("d"));
            }),
        ),
        (
            "no filter",
            ErrorKind::Corrupt,
            footer(|footer| {
                footer[4..12].copy_from_slice(b"s3dbblm0");
            }),
        ),
        (
            "a filter longer than the footer",
            ErrorKind::Corrupt,
            footer(|footer| {
                footer[..4].copy_from_slice(&u32::MAX.to_le_bytes());
            }),
        ),
        ("an empty footer", ErrorKind::Corrupt, footer(Vec::clear)),
        ("bytes left over", ErrorKind::Corrupt, footer(|footer| footer.push(0))),
        (
            "a footer longer than the object",
            ErrorKind::Corrupt,
            sst(|sst| {
                sst.footer = u32::MAX;
            }),
        ),
        (
            "a huge object",
            ErrorKind::Corrupt,
            sst(|sst| {
                (sst.bytes, sst.footer) = (u64::MAX, u32::MAX);
            }),
        ),
        ("a longer object", ErrorKind::Corrupt, sst(|sst| sst.bytes += 1)),
    ];
    for (what, expected, wrong) in wrongs {
        let (_dir, backend, database) = with_forged(&sound(), &wrong).await;
        unreadable(&database, &backend, what, &["a", "b", "bb", "c"], expected).await;
    }

    type Blocks = Vec<Vec<Row>>;
    let blocks: [(&str, &[&str], Blocks); 5] = [
        (
            "unsorted",
            &["b"],
            vec![vec![
                row("a", (2, 0), Some("1")),
                row("c", (2, 0), Some("3")),
                row("b", (2, 0), Some("2")),
                row("c", (1, 0), Some("3")),
            ]],
        ),
        (
            "versions unsorted",
            &["b"],
            vec![vec![
                row("a", (2, 0), Some("1")),
                row("b", (1, 0), Some("older")),
                row("b", (2, 0), Some("2")),
                row("c", (2, 0), Some("3")),
            ]],
        ),
        (
            "a row twice",
            &["b"],
            vec![vec![
                row("a", (2, 0), Some("1")),
                row("b", (2, 0), Some("2")),
                row("b", (2, 0), Some("x")),
                row("c", (2, 0), Some("3")),
            ]],
        ),
        ("other versions than it says", &["a", "b"], sound()),
        ("other ends than it says", &["a"], sound()),
    ];
    for (what, keys, blocks) in blocks {
        let wrong = match what {
            "other versions than it says" => sst(|sst| sst.oldest = (2, 0)),
            "other ends than it says" => index(|index| index.blocks[0].last = (1, ByteBuf::from("bb"))),
            _ => Wrong::default(),
        };
        let mut blocks = blocks;
        if what == "other versions than it says" {
            blocks[0][0].2 = 1;
        }
        let (_dir, backend, database) = with_forged(&blocks, &wrong).await;
        unreadable(&database, &backend, what, keys, ErrorKind::Corrupt).await;
    }
}

async fn unreadable(database: &Database, backend: &Arc<dyn Backend>, what: &str, keys: &[&str], expected: ErrorKind) {
    let opened = open(Arc::clone(backend)).await.unwrap();
    for snapshot in [database.latest().await.unwrap(), opened.snapshot()] {
        for key in keys {
            let error = snapshot.get("t", key).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), expected, "{what}, {key}: {error:#}");
        }
        // One that it can't have needs no request.
        assert_eq!(snapshot.get("t", "z").await.unwrap(), None);
    }
    let mut batch = Batch::new();
    batch.put("t", "new", "v").require_absent("t", keys[0]);
    let error = database.commit(batch, WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), expected, "{what}: {error:#}");
}

//! The bytes of a record, both ways: those the crate writes, and what it makes of others that
//! `docs/s3db-commit-log.md` allows or forbids.

use crate::commit::{WAIT, read, with_table};
use crate::log::{Data, Edit, IdempotencyKey, Record, Sst, Txn, append, create_table, key, next, records, sealed, txn};
use crate::open::{open, stored_id};
use crate::store::{cipher, put, redb};
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::{Backend, CompressionStrategy, ErrorKind};
use serde::Serialize;
use serde_bytes::ByteBuf;
use std::sync::Arc;

const SST: &str = "00000000000000000002-0123456789abcdef0123456789abcdef.sst";
const PART: &str = "00000000000000000002-0123456789abcdef0123456789abcdef";

fn sst(name: &str) -> Sst {
    Sst {
        name: name.to_string(),
        level: 0,
        bytes: 100,
        footer: 10,
        digest: ByteBuf::from([1; 32]),
        rows: 1,
        min: (1, ByteBuf::from("a")),
        max: (1, ByteBuf::from("b")),
        oldest: (1, 0),
        newest: (1, 0),
    }
}

fn data() -> Data {
    Data {
        name: SST.to_string(),
        bytes: 100,
        footer: 10,
        digest: ByteBuf::from([1; 32]),
        tables: vec![(1, ByteBuf::from("a"), ByteBuf::from("b"), 2)],
    }
}

fn keyed(key: IdempotencyKey, value: &str) -> Txn {
    Txn {
        key: Some(key),
        ..txn(&[(1, "k", Some(value))])
    }
}

fn own(id: u8) -> IdempotencyKey {
    IdempotencyKey::Own {
        id: ByteBuf::from([id; 16]),
        created: 0,
    }
}

fn client(id: u8) -> IdempotencyKey {
    IdempotencyKey::Client {
        id: ByteBuf::from([id; 16]),
        request: ByteBuf::from([5; 16]),
    }
}

#[tokio::test]
async fn a_record_is_stored_as_documented() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("s", WAIT).await.unwrap();
    let mut batch = Batch::new();
    // Tables go by their identifier and not by their name.
    batch
        .put("s", "a", "1")
        .put("t", "b", "")
        .put("t", "a", "2")
        .delete("t", "ab");
    database.commit(batch, WAIT).await.unwrap();

    let found = records(backend.as_ref()).await;
    assert_eq!(found[0].edits, [create_table("t")]);
    assert_eq!(found[1].edits, [create_table("s")]);
    assert!(found[0].txns.is_empty() && found[2].edits.is_empty());
    let expected = txn(&[
        (1, "a", Some("2")),
        (1, "ab", None),
        (1, "b", Some("")),
        (2, "a", Some("1")),
    ]);
    assert_eq!(found[2].txns, [expected]);
    let id = stored_id(backend.as_ref()).await;
    for record in &found {
        let database: String = record.database.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(database, id);
        assert_eq!(record.id.len(), 16);
        let (stored, _) = backend.get(&key(record.lsn)).await.unwrap();
        let plain = cipher().open(&key(record.lsn), &stored).unwrap();
        assert_eq!(
            plain,
            rmp_serde::to_vec_named(record).unwrap(),
            "the documented encoding"
        );
    }
    assert_ne!(found[0].id, found[1].id);

    // Byte by byte, so that these tests and the crate can't be wrong in the same way.
    let (stored, _) = backend.get(&key(1)).await.unwrap();
    let plain = cipher().open(&key(1), &stored).unwrap();
    let mut expected = b"\x87\xa8requires\x01\xa8database\xc4\x10".to_vec();
    expected.extend_from_slice(&found[0].database);
    expected.extend_from_slice(b"\xa3lsn\x01\xa2id\xc4\x10");
    expected.extend_from_slice(&found[0].id);
    expected.extend_from_slice(b"\xa8previous\xc4\x20");
    expected.extend_from_slice(&[0; 32]);
    expected.extend_from_slice(b"\xa4txns\x90\xa5edits\x91\x81\xaccreate_table\x81\xa4name\xa1t");
    assert_eq!(plain, expected);
}

#[tokio::test]
async fn a_record_of_another_writer_is_applied_whole() {
    let (_dir, backend, database) = with_table().await;
    let backend = backend.as_ref();
    // One transaction may write to a table of the same record, and over an earlier one.
    append(
        backend,
        vec![
            txn(&[(1, "k", Some("first")), (2, "k", Some("new table"))]),
            txn(&[(1, "gone", Some("x"))]),
            txn(&[(1, "gone", None), (1, "k", Some("last"))]),
            Txn::default(),
        ],
        vec![create_table("u"), Edit::Noop],
    )
    .await;
    let snapshot = database.latest().await.unwrap();
    let row = snapshot.get("t", "k").await.unwrap().unwrap();
    assert_eq!(
        (row.value.as_slice(), row.version.lsn(), row.version.index()),
        (b"last".as_slice(), 2, 2)
    );
    assert_eq!(snapshot.get("u", "k").await.unwrap().unwrap().version.index(), 0);
    assert_eq!(read(&snapshot, "t", "gone").await, None);

    // Changes that don't hold are passed over, and leave everything as it was.
    append(
        backend,
        vec![txn(&[(3, "k", Some("w"))])],
        vec![
            create_table("t"),
            create_table("v"),
            Edit::Options {
                key_window: 0,
                retention: 1,
            },
            Edit::Tables {
                from: 1,
                to: 1,
                remove: Vec::new(),
                add: vec![sst(SST)],
            },
            Edit::Tables {
                from: 0,
                to: 3,
                remove: Vec::new(),
                add: vec![sst(SST)],
            },
            Edit::Tables {
                from: 0,
                to: 1,
                remove: vec![SST.to_string()],
                add: Vec::new(),
            },
            Edit::Candidates {
                names: vec![PART.to_string(), SST.to_string()],
            },
        ],
    )
    .await;
    let snapshot = database.latest().await.unwrap();
    assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "last");
    assert_eq!(read(&snapshot, "v", "k").await.unwrap(), "w");

    // A name and a key past the limits of this version: a later one may have raised them.
    let long = "n".repeat(3000);
    append(
        backend,
        vec![txn(&[(1, "", Some("no key")), (4, &long, Some("x"))])],
        vec![create_table("a b")],
    )
    .await;
    let snapshot = database.latest().await.unwrap();
    assert_eq!(read(&snapshot, "t", "").await.unwrap(), "no key");
    assert_eq!(read(&snapshot, "a b", &long).await.unwrap(), "x");
}

#[tokio::test]
async fn a_record_that_breaks_the_rules_is_damage() {
    type Forge = fn(&mut Record);
    type Alter = fn(&mut Sst);
    let other_database: Forge = |record| record.database = ByteBuf::from([3; 16]);
    let other_position: Forge = |record| record.lsn = 3;
    let other_past: Forge = |record| record.previous = ByteBuf::from([3; 32]);
    let old: Forge = |record| record.requires = 0;
    let short_id: Forge = |record| record.id = ByteBuf::from([3; 15]);
    let no_such_table: Forge = |record| record.txns = vec![txn(&[(2, "k", None)])];
    let table_zero: Forge = |record| record.txns = vec![txn(&[(0, "k", None)])];
    let twice: Forge = |record| record.txns = vec![txn(&[(1, "k", None), (1, "k", Some("v"))])];
    let unsorted: Forge = |record| record.txns = vec![txn(&[(1, "b", None), (1, "a", None)])];
    let same_key: Forge = |record| record.txns = vec![keyed(own(1), "a"), keyed(own(1), "b")];
    let data_and_writes: Forge = |record| {
        record.txns = vec![Txn {
            data: Some(data()),
            ..txn(&[(1, "k", None)])
        }];
    };
    let data_unsorted: Forge = |record| {
        let mut data = data();
        data.tables.push(data.tables[0].clone());
        record.txns = vec![Txn {
            data: Some(data),
            ..Txn::default()
        }];
    };
    let names_unsorted: Forge = |record| {
        record.edits = vec![Edit::Candidates {
            names: vec![SST.to_string(), PART.to_string()],
        }];
    };
    let added_twice: Forge = |record| {
        record.edits = vec![Edit::Tables {
            from: 0,
            to: 1,
            remove: Vec::new(),
            add: vec![sst(SST), sst(SST)],
        }];
    };
    let names_a_path: Forge = |record| {
        record.edits = vec![Edit::Candidates {
            names: vec![format!("../{SST}")],
        }];
    };
    let adds = |alter: Alter| {
        move |record: &mut Record| {
            let mut added = sst(SST);
            alter(&mut added);
            record.edits = vec![Edit::Tables {
                from: 0,
                to: 1,
                remove: Vec::new(),
                add: vec![added],
            }];
        }
    };
    let adds_a_part: Forge = |record| {
        record.edits = vec![Edit::Tables {
            from: 0,
            to: 1,
            remove: Vec::new(),
            add: vec![sst(PART)],
        }];
    };
    let forgeries: [(&str, Forge); 16] = [
        ("other database", other_database),
        ("other position", other_position),
        ("other past", other_past),
        ("version 0", old),
        ("short id", short_id),
        ("no such table", no_such_table),
        ("table 0", table_zero),
        ("a key twice", twice),
        ("writes unsorted", unsorted),
        ("an idempotency key twice", same_key),
        ("rows here and elsewhere", data_and_writes),
        ("tables of the data twice", data_unsorted),
        ("names unsorted", names_unsorted),
        ("an SST twice", added_twice),
        ("a path for a name", names_a_path),
        ("a part for an SST", adds_a_part),
    ];
    let (_dir, backend, database) = with_table().await;
    let sound = next(backend.as_ref(), vec![txn(&[(1, "k", Some("v"))])], Vec::new()).await;
    for (what, forge) in forgeries {
        let mut record = sound.clone();
        forge(&mut record);
        refused(&backend, &database, what, sealed(&key(2), &record), ErrorKind::Corrupt).await;
    }

    #[derive(Serialize)]
    struct Extended<'a> {
        #[serde(flatten)]
        known: &'a Record,
        shard: Option<u8>,
    }
    let extended = |requires| {
        let record = Record {
            requires,
            ..sound.clone()
        };
        let extended = Extended {
            known: &record,
            shard: None,
        };
        sealed(&key(2), &extended)
    };
    // What would make a read pass over an SST that has the row.
    let descriptions: [(&str, Alter); 5] = [
        ("an SST without rows", |sst| sst.rows = 0),
        ("an SST with its keys the other way round", |sst| {
            std::mem::swap(&mut sst.min, &mut sst.max);
        }),
        ("an SST with its versions the other way round", |sst| {
            sst.oldest = (1, 1)
        }),
        ("an SST with a version 0", |sst| sst.oldest = (0, 0)),
        ("an SST with later rows than it says", |sst| sst.newest = (2, 0)),
    ];
    for (what, alter) in descriptions {
        let mut record = sound.clone();
        adds(alter)(&mut record);
        refused(&backend, &database, what, sealed(&key(2), &record), ErrorKind::Corrupt).await;
    }
    // The same for the object of a transaction.
    type AlterData = fn(&mut Data);
    let descriptions: [(&str, AlterData); 7] = [
        ("rows of no table", |data| data.tables.clear()),
        ("a table without rows", |data| data.tables[0].3 = 0),
        ("a table with its keys the other way round", |data| {
            let (_, min, max, _) = &mut data.tables[0];
            std::mem::swap(min, max);
        }),
        ("more rows than can be counted", |data| {
            data.tables[0].3 = u64::MAX;
            data.tables.push((2, ByteBuf::from("a"), ByteBuf::from("a"), 1));
        }),
        ("rows of a table that doesn't exist", |data| data.tables[0].0 = 2),
        ("a part for the rows", |data| data.name = PART.to_string()),
        ("a path for the rows", |data| data.name = format!("../{SST}")),
    ];
    for (what, alter) in descriptions {
        let mut data = data();
        alter(&mut data);
        let mut record = sound.clone();
        record.txns = vec![Txn {
            data: Some(data),
            ..Txn::default()
        }];
        refused(&backend, &database, what, sealed(&key(2), &record), ErrorKind::Corrupt).await;
    }
    refused(&backend, &database, "unknown field", extended(1), ErrorKind::Corrupt).await;
    refused(&backend, &database, "newer", extended(2), ErrorKind::Config).await;

    // A key as a list of numbers, a row of four, and bytes after the end.
    let plain = rmp_serde::to_vec_named(&sound).unwrap();
    let row = b"\x93\x01\xc4\x01k\xc4\x01v";
    let at = plain.windows(row.len()).position(|window| window == row).unwrap();
    for (what, instead) in [
        ("a list for bytes", b"\x93\x01\x91\x6b\xc4\x01v".as_slice()),
        ("text for bytes", b"\x93\x01\xa1k\xc4\x01v"),
        ("a longer row", b"\x94\x01\xc4\x01k\xc4\x01v\x01"),
        ("a shorter row", b"\x92\x01\xc4\x01k"),
    ] {
        let forged = [&plain[..at], instead, &plain[at + row.len()..]].concat();
        let body = cipher().seal(&key(2), &forged, CompressionStrategy::None).unwrap();
        refused(&backend, &database, what, body, ErrorKind::Corrupt).await;
    }
    let trailing = [plain.as_slice(), &[0]].concat();
    let body = cipher().seal(&key(2), &trailing, CompressionStrategy::None).unwrap();
    refused(&backend, &database, "bytes left over", body, ErrorKind::Corrupt).await;

    put(backend.as_ref(), &key(2), &sealed(&key(2), &sound)).await;
    assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "v");
}

/// With `body` as the second record nothing is applied, and the error doesn't quote it.
async fn refused(backend: &Arc<dyn Backend>, database: &Database, what: &str, body: Vec<u8>, expected: ErrorKind) {
    put(backend.as_ref(), &key(2), &body).await;
    for error in [
        database.latest().await.unwrap_err(),
        open(Arc::clone(backend)).await.unwrap_err(),
    ] {
        assert_eq!(ErrorKind::of(&error), expected, "{what}: {error:#}");
    }
    assert_eq!(database.snapshot().lsn(), 1, "{what}");
    let _ = backend.delete(&key(2)).await.unwrap();
}

/// A transaction with a key that is remembered is never written again, so finding it twice
/// means that the log isn't what its writers saw. Once forgotten, it is a new one.
#[tokio::test]
async fn idempotency_keys_are_remembered_for_the_window() {
    let window_of = async |window: u64| {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let new = NewDatabase::new(window, 1);
        let opened = Database::open_or_create(Arc::clone(&backend), cipher(), "app/main", new, Options::default());
        let database = opened.await.unwrap();
        database.create_table("t", WAIT).await.unwrap();
        (dir, backend, database)
    };
    // How far the repetition is, with a window of 3: position 2 is forgotten by position 5.
    for (between, expected) in [(0, false), (2, false), (3, true), (4, true)] {
        let (_dir, backend, database) = window_of(3).await;
        append(backend.as_ref(), vec![keyed(own(1), "a")], Vec::new()).await;
        // Neither the same key of a client, nor another one.
        append(
            backend.as_ref(),
            vec![keyed(client(1), "b"), keyed(own(2), "c")],
            Vec::new(),
        )
        .await;
        for _ in 1..between {
            append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
        }
        if between == 0 {
            append(backend.as_ref(), vec![keyed(client(1), "again")], Vec::new()).await;
        } else {
            append(backend.as_ref(), vec![keyed(own(1), "again")], Vec::new()).await;
        }
        let read = database.latest().await;
        assert_eq!(read.is_ok(), expected, "{between}");
        if let Err(error) = read {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        }
    }

    // A smaller window forgets at once, and a larger one doesn't bring anything back.
    let (_dir, backend, database) = window_of(100).await;
    append(backend.as_ref(), vec![keyed(own(1), "a")], Vec::new()).await;
    for key_window in [1, 100] {
        let options = Edit::Options {
            key_window,
            retention: 1,
        };
        append(backend.as_ref(), Vec::new(), vec![options]).await;
    }
    append(backend.as_ref(), vec![keyed(own(1), "again")], Vec::new()).await;
    assert_eq!(
        read(&database.latest().await.unwrap(), "t", "k").await.unwrap(),
        "again"
    );
    append(backend.as_ref(), vec![keyed(own(1), "once more")], Vec::new()).await;
    assert_eq!(ErrorKind::of(&database.latest().await.unwrap_err()), ErrorKind::Corrupt);
}

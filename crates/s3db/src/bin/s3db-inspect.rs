//! Reads a bucket by hand: list, count, decrypt, verify.
//!
//! Every object in an `s3db` bucket is encrypted MessagePack, which is the
//! point, and which means that when something looks wrong there is no
//! equivalent of opening a `psql` shell. A caller migrating off a relational
//! database gives that up on the day of the cutover; this gives it back.
//!
//! Read-only apart from `rm`, `destroy-database`, `adopt-database`, `rebind`, `migrate-bootstrap`,
//! `repair-counters`, `clock --set`, `clock stored --apply` and `compat apply`. `clock --set` writes nothing in the bucket, it sets the clock of
//! the system. `destroy-database` deletes a database of
//! `s3db::db` and needs its id. `adopt-database` writes a new one at a root with nothing. The others need `--yes` or `--apply`: `rm` deletes an
//! object, `rebind` writes one back re-sealed, `migrate-bootstrap` rewrites
//! `.conf/encryption.json` and `repair-counters` writes version counters. `compat apply` runs the steps of
//! [`s3db::compat::apply`], and deletes only with `--delete`. `hidden --probe` writes and
//! removes objects of its own, and touches no other.
//!
//! The commands that decrypt open single-key buckets and `key_rotation` ones,
//! told apart by their `.conf/encryption.json`. A bucket without that object is
//! refused unless `--unencrypted` says that it never had one: a mistyped path
//! must fail, not become a freshly initialized empty bucket whose encryption
//! config was written by a command that was only meant to look at it, and a
//! bucket that lost its config must not be written to in the clear.
//!
//! The passphrases, which `rebind` and `migrate-bootstrap` need too, come from
//! `S3DB_PASSPHRASE` and `S3DB_RETIRED_PASSPHRASES` and never from an argument:
//! an argument lands in shell history and in every `ps` listing on the machine.

#[path = "shared/clock.rs"]
mod clock;
#[path = "shared/compat.rs"]
mod compat;
#[path = "../decode_error.rs"]
mod decode_error;
#[path = "../db/forms.rs"]
mod forms;
#[path = "../msgpack.rs"]
mod msgpack;
mod shared;
#[path = "shared/utc.rs"]
mod utc;
#[path = "shared/verify_log.rs"]
mod verify_log;
#[path = "shared/verify_sst.rs"]
mod verify_sst;
#[path = "shared/verify_state.rs"]
mod verify_state;

use anyhow::{Context, Result, anyhow, bail};
use s3db::db::{Database, DatabaseId};
use s3db::{
    Backend, BackendConfig, Cipher, CipherAlgorithm, Collection, EncryptionMode, ErrorKind, LocalBackend, build_backend,
};
use shared::printable;
use std::collections::HashMap;
use std::sync::Arc;
use verify_sst::Checked;
use verify_state::Finding;

const USAGE: &str = "\
usage: s3db-inspect (--local <dir> | --config <file.json>) [--unencrypted] <command> [args]

commands:
  ls <prefix> [limit]     list keys and sizes under a prefix
  count <prefix>          how many objects, and how many bytes
  get <key>               decrypt one object and print it as JSON
  names <collection>      entry names of a Collection (skips its bookkeeping)
  hidden <collection> [--name <name>]... [--probe]
                          entries that a store such as MinIO leaves out of its
                          listings (`par.json/kid` once there is `par`), and
                          those that it would. <collection> as for --collection
                          below, or the prefix of a Blob. Such a store only tells
                          of a hidden entry by its name, so not all can be found:
                          it tries each --name, and those it still finds in
                          archived versions and other records. It only reads.
                          With --probe it first finds out whether the store hides
                          any, for which it writes a few small objects under
                          .conf/s3-delete-probe/ and removes them. Exits with 0
                          only if it hides none, 1 if it found any entry or
                          failed, 2 if it found none and there may be some
  schema <collection>     a Collection's migration bookkeeping
  verify <prefix>         try to decrypt everything under a prefix, report what fails
                          (large stream-sealed objects are listed, not checked).
                          Of a database of s3db::db it also reports what is missing:
                          records of its log, but not the ones after the last there
                          is, FORMAT, and objects with rows. And a trimmed one that
                          can't be opened from two checkpoints, as `trim` leaves it.
                          For that it looks at the whole database, also if the
                          prefix only takes a part.
                          Exits with 0 only if all was verified, 1 if anything
                          failed, and 2 if nothing did but something wasn't
                          verified (large stream-sealed objects, newer formats)
  rm <key> --yes          delete one object. Refused for one of a database of
                          s3db::db, which it would break. One called FORMAT is
                          opened to tell, and needs S3DB_PASSPHRASE
  destroy-database <root> [--id <id>] [--leave-nothing]
                          delete a database of s3db::db with all that it has, for
                          good. Without --id it only prints the id, which has to
                          be given to go on. If it is cut short, run it again. It
                          leaves an object of some 200 bytes for each commit, so
                          that no process that still has the database open can
                          write to it, and the root can't be used again.
                          --leave-nothing deletes those too: only once no process
                          has it open, or its commits would be lost and damage a
                          new database there
  adopt-database <copy> --copied-from <root> --into <new-root>
                          make a database of s3db::db of its own, with a new id,
                          at <new-root>, out of the objects at <copy>, which were
                          copied there from the database at <root>. The copy is
                          only read. If it is cut short, run it again
  rebind <key> --from <old-key> [--apply]
                          re-seal an object that was moved without being
                          re-sealed: opens it under <old-key> as AAD and
                          writes it back sealed under its current key, with
                          the algorithm it had. Refused for one of a database of
                          s3db::db, which it would break: move those back
  migrate-bootstrap [--apply]
                          rewrap a bucket bootstrapped before the data key was
                          wrapped: same key, no object re-encrypted. Prints the
                          current config (keep a copy) unless --apply is given
  repair-counters [--apply]
                          only with the `files` engine: list the objects whose
                          version counter (<key>.s3dbrev) is damaged or missing,
                          and with --apply give them a new version. Changes no
                          object, and the application can be running
  clock [--set [--yes]]   which clock is wrong, if any: this machine's or the store's.
                          Without AWS or R2 it takes `time_servers` in the config
                          to tell. Every time is UTC. Exits with 0 if they agree, 1
                          if one is wrong or it failed, 2 if nothing tells.
                          --set prints what the clock of this machine would be set
                          to, and with --yes sets it, for which it has to be root
                          with CAP_SYS_TIME. That is the clock of the host, and of
                          every container and pod on it
  clock stored [--apply] [--allow-due] [--history-max-age-secs N]
               [--tombstone-purge-age-secs N] [--store-always-right]
               [--algorithm <name>]
               [--clock-behind-secs N | --clock-ahead-secs N --from T --to T
                [--unsaid-deadlines]]
                          the times in the bucket that a clock that was ahead has
                          written, compared with when the store says that it stored
                          them. --apply corrects those that are proven wrong, but not
                          those by which a sweep would then delete something at once:
                          for them --allow-due too. Give the ages your application
                          sweeps with (0 for history that is never pruned), or all
                          count as such. --store-always-right says that the clock of
                          your own store never was wrong, which is known only of AWS
                          and R2. Exits with 1 if a wrong time stays, 0 if none does.
                          A clock that was behind leaves no proof. If you know of
                          one, say by how much, and in which period, by the right
                          time: with a Z for UTC (2026-12-31T23:59:59Z), or what the
                          zone is from UTC (+01:00). What was stored in it, and is
                          that much too early, is corrected too. What was stored
                          again since is listed and stays. --unsaid-deadlines moves
                          also all the deadlines stored in it that don't say what
                          they were counted from, those of 0.8.1 or older and those
                          given as a date, right or wrong. No time is corrected twice
  compat check [--quick] [--collections p,q] [--collection <spec>]...
               [--spool <dir>]
                          which releases wrote what is in the bucket and what it
                          needs. Writes nothing. Without S3DB_PASSPHRASE, only
                          what needs no key; --quick skips reading the start of
                          every object, and with it the sealed formats.
                          --collections compares the fields of the first entries
                          of these for a migration that v0.6.3 or older left
                          halfway without a record
  compat apply [--steps a,b] [--collections p,q] [--collection <spec>]...
               [--index <index>]... [--algorithm <name>] [--max-age-secs N]
               [--max-object-bytes N] [--spool <dir>] [--delete]
                          run the steps (default: all but move-times, remove-wal
                          and hash-indexes): recover-transactions,
                          recover-updates, settle-deletes (on the collections
                          given), move-tombstones, move-times (for a bucket of
                          the `files` engine copied to another store: run it on
                          the copy before using that), reseal, remove-wal (needs
                          --delete),
                          hash-indexes (copies the --index ones to names made
                          with a keyed hash, deletes nothing, and creates
                          .conf/index-hash.json if the bucket has none and
                          nothing blocks the step).
                          Transactions younger than --max-age-secs (default 300)
                          are left, and block the rest. reseal leaves objects over
                          --max-object-bytes (default 67108864). --algorithm is
                          what writes are sealed with, so give the one the
                          application uses: x_cha_cha20_poly1305 (default) or
                          aes256_gcm
  compat config <file.json>
                          print a JSON config with the keys of older releases
                          renamed; the file isn't changed

collections:
  --collections p,q       by prefix, for entries at <prefix>/<name>.json
  --collection <spec>     one with another layout, as the application defines it:
                          <prefix>[,suffix=<suffix>][,hash-buckets=<n>]
                          e.g. repos,suffix=/.conf/config.json or
                          users,hash-buckets=256
                          In both, a comma that is part of a name is written \\,
                          and a backslash \\\\ (quote them for the shell)

spool:
  --spool <dir>           the directory where the application's spool keeps its
                          files (the `spool` one in its `local_dir`), to look
                          also at the writes it set aside, which reseal seals
                          again, and at the queued ones, which the application
                          has to take out: recover_pending. Without it neither is
                          looked at. Stop the application over a minute before,
                          and run this as its user: a file in use, or that just
                          changed, can't be looked into and is reported. With
                          `local`, the directory has to be of this bucket's alone

indexes, for hash-indexes:
  --index <index>         secondary:<root>/<kind>,from=<raw|base64>,known=<value>
                          or multi:<root>/<kind>,from=<raw|base64>,known=<value>,
                          where from is the segment its entries have now and known
                          a value it has now, everything after the =,
                          e.g. secondary:idx/email,from=base64,known=ana@x.org
                          Nothing is copied unless its entry is found, because
                          nothing else tells a wrong from or path. Take it from
                          the application's data, not from the names `ls` shows.
                          known-hex=<digits> gives the bytes of a typed key, for a
                          u64 its 16 digits: known-hex=000000000000002a

backend:
  --local <dir>           a `local` driver directory, of either engine
  --config <file.json>    a serialized BackendConfig ({\"driver\": \"s3\", ...})
  --unencrypted           the bucket was written with encryption disabled. Refused
                          if it has a .conf/encryption.json. Nothing in such a
                          bucket shows whether an object was altered, so `verify`
                          only tells that each can be read

environment:
  S3DB_PASSPHRASE         the bucket's passphrase, for every command that opens
                          objects: get, schema, verify, destroy-database,
                          adopt-database, rebind, migrate-bootstrap and compat
                          apply. In a bucket with key rotation, that of
                          the active key
  S3DB_RETIRED_PASSPHRASES
                          with key rotation, those of the retired keys the bucket
                          still lists: {\"<key id>\": \"<passphrase>\", ...}
";

/// Whether the bucket is encrypted, as the caller says: without its config, one
/// that isn't looks like one that lost it.
#[derive(Clone, Copy, PartialEq)]
enum Encryption {
    Enabled,
    Disabled,
}

/// The exit status of a `verify` that found nothing wrong but didn't look at everything, so that a script doesn't
/// take it for verified.
const INCOMPLETE: i32 = 2;

/// Keys per page while listing or verifying.
const PAGE: usize = 500;

#[tokio::main]
async fn main() -> Result<()> {
    // An error names keys and paths found in the bucket, in this file's
    // messages and in the library's alike.
    run()
        .await
        .map_err(|error| anyhow!(printable_error(&format!("{error:#}"))))
}

/// [`printable`], except for the usage text some errors end in, which is this
/// program's own and keeps its lines.
fn printable_error(text: &str) -> String {
    match text.strip_suffix(USAGE) {
        Some("") => USAGE.to_string(),
        Some(said) => format!("{}\n{USAGE}", printable(said.strip_suffix('\n').unwrap_or(said))),
        None => printable(text),
    }
}

async fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // The one command that reads a file instead of a bucket.
    if let [command, sub, path] = args.as_slice()
        && command == "compat"
        && sub == "config"
    {
        return compat::convert_config(path);
    }
    let (backend, rest) = parse_backend(&args).await?;
    let (encryption, rest) = match rest.split_first() {
        Some((flag, rest)) if flag == "--unencrypted" => (Encryption::Disabled, rest),
        _ => (Encryption::Enabled, rest),
    };
    let Some((command, operands)) = rest.split_first() else {
        bail!("{USAGE}");
    };

    match command.as_str() {
        "ls" => ls(&backend, operands).await,
        "count" => count(&backend, operands).await,
        "get" => get(&backend, encryption, operands).await,
        "names" => names(&backend, operands).await,
        "hidden" => hidden(&backend, operands).await,
        "schema" => schema(&backend, encryption, operands).await,
        "verify" => verify(&backend, encryption, operands).await,
        "rm" => rm(&backend, encryption, operands).await,
        "destroy-database" => destroy_database(&backend, encryption, operands).await,
        "adopt-database" => adopt_database(&backend, encryption, operands).await,
        "rebind" => rebind(&backend, encryption, operands).await,
        "migrate-bootstrap" => migrate_bootstrap(&backend, operands).await,
        "repair-counters" => repair_counters(&backend, operands).await,
        "clock" => clock::run(&backend, encryption, operands).await,
        "compat" => compat::run(&backend, encryption, operands).await,
        "--help" | "-h" | "help" => {
            println!("{USAGE}");
            Ok(())
        }
        other => bail!("unrecognized command {other:?}\n{USAGE}"),
    }
}

/// Builds the backend from the leading flags and returns whatever is left.
async fn parse_backend(args: &[String]) -> Result<(Arc<dyn Backend>, &[String])> {
    match args.split_first().map(|(head, tail)| (head.as_str(), tail)) {
        Some(("--local", tail)) => {
            let (dir, rest) = tail.split_first().context("--local needs a directory")?;
            Ok((local_backend(dir).await?, rest))
        }
        Some(("--config", tail)) => {
            let (path, rest) = tail.split_first().context("--config needs a file")?;
            let text = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
            let config: BackendConfig = serde_json::from_str(&text)
                .map_err(without_credential)
                .with_context(|| format!("parsing {path}"))?;
            Ok((build_backend(&config)?, rest))
        }
        _ => bail!("{USAGE}"),
    }
}

/// `error` without the value it quotes, which may be a credential. The name of a
/// key or a driver isn't one, and is what the user has to correct.
fn without_credential(error: serde_json::Error) -> serde_json::Error {
    if error.to_string().starts_with("invalid ") {
        decode_error::json(error)
    } else {
        error
    }
}

/// The driver for a local directory, with the engine its data belongs to.
///
/// `s3db.redb` being there doesn't settle it: a migration that never committed
/// leaves one beside the live files. The `files` engine knows the difference
/// and refuses every operation when the data is in the database.
async fn local_backend(dir: &str) -> Result<Arc<dyn Backend>> {
    let open = |engine| {
        let mut params = s3db::LocalParams::new(dir.to_string(), engine);
        // A directory given by its path has no config to raise the limit in.
        params.max_list_bytes = u64::MAX;
        build_backend(&BackendConfig::Local(params))
    };
    #[allow(deprecated)]
    let files = open(s3db::LocalEngine::Files)?;
    let has_database = std::path::Path::new(dir).join("s3db.redb").is_file();
    // A damaged counter is an error of the `files` engine too, but about its own data.
    let is_refused = |error: &anyhow::Error| ErrorKind::of(error) != ErrorKind::Corrupt;
    if has_database
        && files
            .get(s3db::bootstrap::ENCRYPTION_META_KEY)
            .await
            .is_err_and(|error| is_refused(&error))
    {
        return open(s3db::LocalEngine::Redb);
    }
    Ok(files)
}

/// Opens the bucket's cipher. Separate from [`parse_backend`] because half
/// these commands never need it, and a listing shouldn't fail for want of a
/// passphrase.
async fn cipher_for(backend: &Arc<dyn Backend>, encryption: Encryption) -> Result<Cipher> {
    cipher_with(backend, encryption, CipherAlgorithm::default()).await
}

/// [`cipher_for`], sealing what it writes with `algorithm` where the bucket
/// allows a choice: one with key rotation doesn't, and [`Cipher::mode`] tells.
async fn cipher_with(backend: &Arc<dyn Backend>, encryption: Encryption, algorithm: CipherAlgorithm) -> Result<Cipher> {
    if encryption == Encryption::Disabled {
        // With this mode it creates nothing, and refuses a bucket with a config.
        return s3db::bootstrap::get_or_create_cipher_for(backend.as_ref(), EncryptionMode::Disabled, "").await;
    }
    let passphrase = std::env::var("S3DB_PASSPHRASE")
        .context("S3DB_PASSPHRASE is not set (it is read from the environment, never from an argument)")?;
    let (config, etag) = backend.get(s3db::bootstrap::ENCRYPTION_META_KEY).await?;
    if etag.is_none() {
        bail!(
            "this bucket has no {}: it was never bootstrapped, the path is wrong, or it was deleted. Only if it was written with \
             encryption disabled, give --unencrypted before the command",
            s3db::bootstrap::ENCRYPTION_META_KEY
        );
    }
    let has_key_rotation =
        serde_json::from_slice::<serde_json::Value>(&config).is_ok_and(|config| config.get("keys").is_some());
    if has_key_rotation {
        return keyring_cipher(backend, &passphrase).await;
    }
    s3db::bootstrap::open_cipher_with_algorithm(backend.as_ref(), algorithm, &passphrase).await
}

/// The cipher of a bucket with key rotation, whose config was just read. Hence
/// `get_or_create_keyring` finds it, and if it went in between it refuses to make
/// another over the objects.
async fn keyring_cipher(backend: &Arc<dyn Backend>, passphrase: &str) -> Result<Cipher> {
    const RETIRED: &str = "S3DB_RETIRED_PASSPHRASES";
    let retired: HashMap<String, String> = match std::env::var(RETIRED) {
        // The error would quote what is there, which is a passphrase.
        Ok(json) => serde_json::from_str(&json)
            .map_err(|_| anyhow!("{RETIRED} isn't a JSON object of passphrases by key id"))?,
        Err(std::env::VarError::NotPresent) => HashMap::new(),
        Err(std::env::VarError::NotUnicode(_)) => bail!("{RETIRED} isn't valid UTF-8"),
    };
    let ring = s3db::key_rotation::get_or_create_keyring(backend.as_ref(), passphrase, &retired)
        .await
        .with_context(|| format!("opening a bucket with key rotation (retired passphrases come from {RETIRED})"))?;
    ring.cipher()
}

fn operand<'a>(operands: &'a [String], index: usize, what: &str) -> Result<&'a str> {
    operands
        .get(index)
        .map(String::as_str)
        .with_context(|| format!("missing {what}\n{USAGE}"))
}

/// [`printable`] for a document whose own line breaks have to stay.
fn printable_lines(text: &str) -> String {
    text.split('\n').map(printable).collect::<Vec<_>>().join("\n")
}

async fn ls(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let prefix = operand(operands, 0, "<prefix>")?;
    let limit: usize = match operands.get(1) {
        Some(raw) => raw.parse().with_context(|| format!("limit {raw:?} is not a number"))?,
        None => usize::MAX,
    };

    let mut shown = 0usize;
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page(prefix, after.as_deref(), PAGE).await?;
        for (key, size) in &page.entries {
            if shown == limit {
                println!("... (limit reached)");
                return Ok(());
            }
            println!("{size:>12}  {}", printable(key));
            shown += 1;
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    println!("{shown} object(s)");
    Ok(())
}

async fn count(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let prefix = operand(operands, 0, "<prefix>")?;
    let usage = s3db::count_prefix(backend.as_ref(), prefix).await?;
    println!("{} object(s), {} byte(s) under {prefix:?}", usage.objects, usage.bytes);
    Ok(())
}

async fn get(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let key = operand(operands, 0, "<key>")?;
    let (sealed, etag) = backend.get(key).await?;
    if etag.is_none() {
        bail!("{key} does not exist");
    }
    // `.conf/encryption.json` is unencrypted plain JSON on purpose -- the one
    // object meant to be read by hand during an incident, which is exactly
    // what this tool is for.
    if key == s3db::bootstrap::ENCRYPTION_META_KEY {
        println!("{}", printable_lines(&String::from_utf8_lossy(&sealed)));
        return Ok(());
    }

    // Told by the key, before the first bytes: without encryption they could look like anything.
    if let Some(root) = forms::root_of_data(key) {
        let what = match key.strip_prefix(root) {
            Some(rest) if rest.starts_with("/sst/") => Some("an SST, sealed block by block,"),
            Some(rest) if rest.starts_with("/blob/") => Some("a part of a large value"),
            _ => None,
        };
        if let Some(what) = what {
            bail!(
                "{key} is {what} of the s3db::db database at {root:?} ({} bytes): this command doesn't decrypt it. \
                 Check it with `verify {key}`",
                sealed.len()
            );
        }
    }

    // A large object (a release asset, a pack) is sealed chunk by chunk by
    // `seal_stream`, a different on-disk format from the one `open` reads.
    // Without this the tool reports it as a decrypt failure, which reads
    // exactly like corruption or a wrong passphrase -- and sends whoever is
    // mid-incident chasing the wrong thing.
    if s3db::Cipher::is_stream_sealed(&sealed) {
        bail!(
            "{key} is stream-sealed ({} bytes): a large object written chunk by chunk, \
             not the single-blob format this command decrypts. It is not corrupt.",
            sealed.len()
        );
    }

    let cipher = cipher_for(backend, encryption).await?;
    let opened = match verify_log::is_value(key) {
        true => open_value(&cipher, key, &sealed),
        false => cipher.open(key, &sealed),
    };
    let plain = opened.with_context(|| {
        // An SSTable of `s3db::lsm` never opens as one object, and by its name alone it can't be
        // told from an entry that ends the same.
        match key.ends_with(".sst") {
            true => format!(
                "decrypting {key}: if it is an SSTable of s3db::lsm it is sealed block by block, and `verify {key}` \
                 checks it"
            ),
            false => format!("decrypting {key}"),
        }
    })?;
    // An entry of a hashed index, whose value its name doesn't show.
    let (indexed, plain) = match s3db::index_hash::HashedEntry::parse(&plain) {
        Ok(entry) => (entry.indexed, entry.stored),
        Err(_) => (None, plain.as_slice()),
    };
    if let Some(indexed) = indexed {
        eprintln!(
            "note: {key} is the index entry of {}",
            printable(&String::from_utf8_lossy(indexed))
        );
    }
    match msgpack::from_slice::<serde_json::Value>(plain) {
        Ok(value) => println!("{}", printable_lines(&serde_json::to_string_pretty(&value)?)),
        // Not every MessagePack value maps onto JSON (a `bytes` field is the
        // common one). Say so and dump what's there rather than pretending the
        // object is unreadable.
        Err(e) => {
            eprintln!("note: {key} decrypted but is not JSON-representable ({e}); showing raw MessagePack");
            println!("{}", hex_dump(plain));
        }
    }
    Ok(())
}

async fn names(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let prefix = operand(operands, 0, "<collection>")?;
    let collection = Collection::new_owned(prefix.trim_end_matches('/').to_string());
    let mut after: Option<String> = None;
    let mut total = 0usize;
    loop {
        let (names, next) = collection
            .list_names_page(backend.as_ref(), after.as_deref(), PAGE)
            .await?;
        for name in &names {
            println!("{}", printable(name));
            total += 1;
        }
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    println!("{total} entry name(s)");
    if total == 0 {
        note_database(backend, &format!("{}/", collection.prefix)).await?;
    }
    Ok(())
}

/// Says if what is under `directory` is of a database of `s3db::db`: it has no entries to
/// name, and a bare 0 reads as leftovers that are safe to delete.
async fn note_database(backend: &Arc<dyn Backend>, directory: &str) -> Result<()> {
    let mut after: Option<String> = None;
    // By its name alone an entry of the application can be a `FORMAT` too, so any other
    // object of a database is looked for first.
    let mut format = None;
    loop {
        let page = backend.list_page(directory, after.as_deref(), PAGE).await?;
        for (key, _size) in &page.entries {
            if let Some(root) = forms::root_of_data(key) {
                println!(
                    "it holds a database of s3db::db at {root:?}, or what is left of one: not leftovers, don't delete it"
                );
                return Ok(());
            }
            if format.is_none() && forms::root_of_format(key).is_some() {
                format = Some(key.clone());
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    if let Some(key) = format {
        println!("{key:?} may be the FORMAT of a database of s3db::db: don't delete it as a leftover");
    }
    Ok(())
}

/// See [`Collection::find_hidden`].
async fn hidden(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let collection = compat::described_collection(operand(operands, 0, "<collection>")?)?;
    let mut names = Vec::new();
    // The `local` engines know the answer without writing anything.
    let mut asks = backend.as_any().is::<LocalBackend>();
    let mut flags = operands[1..].iter();
    while let Some(flag) = flags.next() {
        match flag.as_str() {
            "--name" => names.push(flags.next().context("--name needs a value")?.as_str()),
            "--probe" => asks = true,
            other => bail!("hidden doesn't take {other:?}\n{USAGE}"),
        }
    }
    let store_hides = match asks {
        true => Some(backend.hides_nested_keys().await?),
        false => None,
    };
    let report = collection.find_hidden(backend.as_ref(), &names, store_hides).await?;
    if report.is_clean() {
        println!("nothing to check: this store lists every object");
        return Ok(());
    }
    for name in &report.hidden {
        println!("HIDDEN {}", printable(name));
    }
    for entry in &report.at_risk {
        println!(
            "AT RISK {}: hidden by an object at {}",
            printable(&entry.name),
            printable(&entry.hidden_by.join(" or "))
        );
    }
    println!("{} hidden, {} at risk", report.hidden.len(), report.at_risk.len());
    println!(
        "{}",
        match report.store_hides {
            Some(true) =>
                "NOT CONCLUSIVE: this store hides entries, and there may be others whose name nothing here tells",
            _ =>
                "NOT CONCLUSIVE: it isn't known whether this store hides entries (--probe finds out). If it does, there \
                 may be others whose name nothing here tells",
        }
    );
    let found = !report.hidden.is_empty() || !report.at_risk.is_empty();
    std::process::exit(if found { 1 } else { 2 });
}

async fn schema(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let prefix = operand(operands, 0, "<collection>")?;
    let cipher = cipher_for(backend, encryption).await?;
    let collection = Collection::new_owned(prefix.trim_end_matches('/').to_string());
    let state = s3db::migrate::schema_state(backend.as_ref(), &cipher, &collection).await?;
    println!("version: {}", state.version);
    for applied in &state.applied {
        println!(
            "  applied v{} {:?} at {}ms, {} entries rewritten",
            applied.version, applied.name, applied.applied_at_ms, applied.entries_rewritten
        );
    }
    match &state.in_progress {
        Some(progress) => println!(
            "  IN PROGRESS v{} {:?}, cursor {:?}, {} rewritten so far",
            progress.version, progress.name, progress.last_name, progress.entries_rewritten
        ),
        None => println!("  no migration in progress"),
    }
    Ok(())
}

async fn verify(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let prefix = operand(operands, 0, "<prefix>")?;
    let cipher = cipher_for(backend, encryption).await?;

    let mut checked = 0u64;
    let mut failed = 0u64;
    let mut skipped = 0u64;
    // Those of the skipped whose content nothing looked at. The rest are no objects of the bucket, or no longer.
    let mut unverified = 0u64;
    let mut trimmed = 0u64;
    let mut holes = 0u64;
    let mut unformatted = 0u64;
    let mut lost = 0u64;
    let mut exposed = 0u64;
    let mut unfinished = 0u64;
    let mut states = verify_state::States::default();
    let mut log = verify_log::Holes::new(prefix);
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page(prefix, after.as_deref(), PAGE).await?;
        for (key, _size) in &page.entries {
            // The unencrypted config would obviously fail an AEAD open; it is
            // not a finding.
            if key == s3db::bootstrap::ENCRYPTION_META_KEY {
                continue;
            }
            if is_local_leftover(key) {
                println!(
                    "SKIP {}: a database file or a temporary file, not an object",
                    printable(key)
                );
                skipped += 1;
                continue;
            }
            // What a database that nobody ended making lacks was never lost: its `FORMAT` says so, once.
            if let Some((root, is_first)) = states.unfinished(backend.as_ref(), &cipher, key).await? {
                let format = format!("{root}/FORMAT");
                // Where the prefix leaves that out.
                if is_first && !format.starts_with(prefix) {
                    println!("FAIL {}: {}", printable(&format), verify_state::UNFINISHED);
                    unfinished += 1;
                }
            } else {
                if let Some(lost) = log.lost_format(backend.as_ref(), key).await? {
                    println!("FAIL {}", printable(&lost));
                    unformatted += 1;
                }
                if let Some(lost) = log.lost_log(backend.as_ref(), key).await? {
                    println!("FAIL {}", printable(&lost));
                    holes += 1;
                }
                if let Some(lost) = log.lost_tail(backend.as_ref(), key).await? {
                    println!("FAIL {}", printable(&lost));
                    holes += 1;
                }
                if let Some(hole) = log.before(backend.as_ref(), key).await? {
                    println!("FAIL {}", printable(&hole));
                    holes += 1;
                }
                for finding in states.of(backend.as_ref(), &cipher, key).await? {
                    let (what, text, count) = match finding {
                        Finding::LostRows(text) => ("FAIL", text, &mut lost),
                        Finding::FewCheckpoints(text) => ("FAIL", text, &mut exposed),
                        Finding::Trimmed(text) => ("FAIL", text, &mut trimmed),
                        Finding::Unchecked(text) => {
                            skipped += 1;
                            ("SKIP", text, &mut unverified)
                        }
                    };
                    println!("{what} {}", printable(&text));
                    *count += 1;
                }
            }
            if states.has_read(key) {
                checked += 1;
                continue;
            }
            let (sealed, etag) = backend.get(key).await?;
            // A trim or a sweep may be deleting as this goes. A record of a log is never deleted, and one that
            // is gone stays a failure.
            if etag.is_none() && !verify_log::is_record(key) {
                println!("SKIP {}: deleted since it was listed", printable(key));
                skipped += 1;
                continue;
            }
            if is_check_leftover(key, &sealed) {
                println!(
                    "SKIP {}: what a check of how the store behaves left behind, safe to delete",
                    printable(key)
                );
                skipped += 1;
                continue;
            }
            // By its key alone, before anything that goes by the first bytes: without encryption the
            // whole of one could open as a single object, with none of its blocks looked at.
            let is_database_sst = key.ends_with(".sst") && forms::root_of_data(key).is_some();
            // Checking one means writing its plaintext to disk, which a
            // read-only check has no business doing.
            if !is_database_sst && s3db::Cipher::is_stream_sealed(&sealed) {
                println!("SKIP {}: stream-sealed, not verified", printable(key));
                skipped += 1;
                unverified += 1;
                continue;
            }
            let opened = match sealed.strip_prefix(forms::REMNANT) {
                _ if is_database_sst => verify_sst::database(&cipher, key, &sealed),
                // What a trimmed record leaves: a header in the clear, and the rest sealed
                // under a name of its own (section 4.3 of `docs/s3db-commit-log.md`).
                Some(_) if forms::root_of_data(key).is_some() => verify_state::unaltered(&sealed)
                    .and_then(|object| object.strip_prefix(forms::REMNANT).context("too short"))
                    .and_then(|object| cipher.open(&format!("{key}#remnant"), object))
                    .and_then(|plain| verify_log::whole(&plain))
                    .map(|()| Checked::Whole),
                _ if verify_log::is_value(key) => open_value(&cipher, key, &sealed).and_then(|plain| {
                    verify_log::whole(&plain)?;
                    verify_state::is_made(key, &plain)?;
                    let newer = forms::root_of_format(key).and_then(|_| verify_state::newer_format(&plain));
                    let newer_record = verify_state::newer_requirement(key, &plain).map(Checked::NewerRecord);
                    Ok(newer
                        .map(Checked::NewerDatabase)
                        .or(newer_record)
                        .unwrap_or(Checked::Whole))
                }),
                _ => match cipher.open(key, &sealed) {
                    Ok(_) => Ok(Checked::Whole),
                    // An SSTable seals its parts one by one, never the object as a whole.
                    Err(_) if key.ends_with(".sst") => verify_sst::table(&cipher, key, &sealed),
                    Err(e) => Err(e),
                },
            };
            let newer = match opened {
                Ok(Checked::NewerFormat(format)) => Some(format!("an SST of format {format}")),
                Ok(Checked::NewerDatabase(format)) => Some(format!("a database of format {format}")),
                Ok(Checked::NewerRecord(format)) => Some(format!("a record or checkpoint of format {format}")),
                _ => None,
            };
            if let Some(newer) = newer {
                println!(
                    "SKIP {}: {newer}, not verified: use a newer s3db-inspect",
                    printable(key)
                );
                skipped += 1;
                unverified += 1;
                continue;
            }
            checked += 1;
            if let Err(e) = opened {
                failed += 1;
                // The error quotes the key too.
                println!("FAIL {}: {}", printable(key), printable(&format!("{e:#}")));
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    println!("checked {checked} object(s), {failed} failed to decrypt, {skipped} skipped");
    if holes > 0 {
        println!("{holes} hole(s) in the log of a database");
    }
    if unformatted > 0 {
        println!("{unformatted} database(s) without FORMAT");
    }
    if lost > 0 {
        println!("{lost} object(s) with rows of a database missing");
    }
    if exposed > 0 {
        println!("{exposed} database(s) without two checkpoints to open from");
    }
    if unfinished > 0 {
        println!("{unfinished} database(s) being made out of a copy");
    }
    if trimmed > 0 {
        println!("{trimmed} record(s) of a log trimmed before a flush took their rows out");
    }
    if unverified > 0 {
        println!("INCOMPLETE: {unverified} of the skipped were not verified");
    }
    // A nonzero exit so this is usable from a cron job or a CI step without parsing the output.
    if failed + holes + unformatted + lost + exposed + unfinished + trimmed > 0 {
        std::process::exit(1);
    }
    if unverified > 0 {
        std::process::exit(INCOMPLETE);
    }
    Ok(())
}

/// What is inside the seal of the object `stored` at `key`, which is a `FORMAT`, a record or a checkpoint by its key.
/// An entry of the application can have the key of a `FORMAT` too, and it has no digest.
fn open_value(cipher: &s3db::Cipher, key: &str, stored: &[u8]) -> Result<Vec<u8>> {
    if forms::root_of_data(key).is_some() || forms::before_digest(stored).is_some() {
        return verify_state::open_whole(cipher, key, stored);
    }
    let plain = cipher.open(key, stored)?;
    if forms::may_be_format(&plain) {
        bail!("not what was stored: it is damaged");
    }
    Ok(plain)
}

/// What `s3db` writes in the clear to find out how a store behaves, and couldn't delete afterwards: an object at the
/// end of a directory, to see whether its listing gets there, or one of those under `.conf/s3-delete-probe/`.
///
/// Also by what it holds: an entry can have any name, and one that is damaged has to be reported.
fn is_check_leftover(key: &str, stored: &[u8]) -> bool {
    if key.starts_with(".conf/s3-delete-probe/") {
        let probes = ["listing", "conditional write", "conditional delete"];
        return probes
            .iter()
            .any(|what| stored.starts_with(format!("s3db {what} probe").as_bytes()));
    }
    let name = key.rsplit('/').next().unwrap_or(key);
    name.starts_with("\u{10fffd}s3db-listing-witness-") && stored == b"s3db listing witness"
}

/// What a `files` directory lists that was never written as a key.
fn is_local_leftover(key: &str) -> bool {
    key == "s3db.redb"
        || key
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(".s3db-tmp-"))
}

async fn rm(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let key = operand(operands, 0, "<key>")?;
    if operands.get(1).map(String::as_str) != Some("--yes") {
        bail!("refusing to delete {key} without --yes");
    }
    refuse_database(backend, encryption, key).await?;
    let outcome = backend.delete(key).await?;
    println!(
        "delete {key}: attempted {}, confirmed {}",
        outcome.attempted, outcome.confirmed
    );
    Ok(())
}

/// See [`Database::adopt`].
async fn adopt_database(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let copy = operand(operands, 0, "<copy>")?;
    let (mut copied_from, mut into) = (None, None);
    let mut flags = operands[1..].iter();
    while let Some(flag) = flags.next() {
        let value = match flag.as_str() {
            "--copied-from" => &mut copied_from,
            "--into" => &mut into,
            other => bail!("adopt-database doesn't take {other:?}\n{USAGE}"),
        };
        *value = Some(flags.next().with_context(|| format!("{flag} needs a value"))?);
    }
    let copied_from = copied_from.context("adopt-database needs --copied-from, the root that the copy was made of")?;
    let root = into.context("adopt-database needs --into, the root for the new database")?;
    let cipher = Arc::new(cipher_for(backend, encryption).await?);
    let id = Database::adopt(Arc::clone(backend), cipher, root, copy, copied_from).await?;
    println!("database {id} is at {root:?}, with what {copy:?} has");
    println!("{copy:?} stays as it was: delete it once it isn't needed any more");
    Ok(())
}

/// See [`Database::destroy`]. The id is the confirmation: one that was read from the bucket on the same
/// run would confirm nothing.
async fn destroy_database(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let root = operand(operands, 0, "<root>")?;
    let (mut id, mut leaves_nothing) = (None, false);
    let mut flags = operands[1..].iter();
    while let Some(flag) = flags.next() {
        match flag.as_str() {
            "--id" => id = Some(flags.next().context("--id needs a value")?.parse::<DatabaseId>()?),
            "--leave-nothing" => leaves_nothing = true,
            other => bail!("destroy-database doesn't take {other:?}\n{USAGE}"),
        }
    }
    let cipher = cipher_for(backend, encryption).await?;
    let Some(id) = id else {
        let found = Database::id_at(backend.as_ref(), &cipher, root).await?;
        println!("the database at {root:?} has the id {found}");
        println!(
            "nothing was changed: to delete it with all that it has, for good, run this again with --id and that id"
        );
        return Ok(());
    };
    let (backend, cipher) = (Arc::clone(backend), Arc::new(cipher));
    let (destroyed, left) = match leaves_nothing {
        true => (
            Database::destroy_leaving_nothing(backend, cipher, root, id).await,
            "nothing of it is left",
        ),
        false => (
            Database::destroy(backend, cipher, root, id).await,
            "what is left keeps anybody from writing to it",
        ),
    };
    destroyed.with_context(|| format!("destroying the database at {root:?}"))?;
    println!("database {id} at {root:?} destroyed: {left}");
    Ok(())
}

/// Fails if `key` is of a database of `s3db::db`: without one of its objects it can't be
/// opened, or opens without part of what it had.
async fn refuse_database(backend: &Arc<dyn Backend>, encryption: Encryption, key: &str) -> Result<()> {
    if let Some(root) = forms::root_of_data(key) {
        bail!(
            "refusing to delete {key}: it is part of the s3db::db database at {root:?}, or of what is left of it. \
             `destroy-database {root}` deletes one whole"
        );
    }
    let Some(root) = forms::root_of_format(key) else {
        return Ok(());
    };
    let (sealed, etag) = backend.get_uncached(key).await?;
    if etag.is_none() {
        return Ok(());
    }
    // An entry of the application can be called so too, and only its value tells.
    let cipher = cipher_for(backend, encryption).await.with_context(|| {
        format!(
            "refusing to delete {key}: it may be the FORMAT of an s3db::db database at {root:?}, and has to be opened"
        )
    })?;
    if forms::may_be_stored_format(&sealed, |object| cipher.open(key, object)) {
        bail!(
            "refusing to delete {key}: it is the FORMAT of an s3db::db database at {root:?}, or can't be told from one"
        );
    }
    Ok(())
}

/// Enough of a hex dump to recognize what an object holds when it can't be
/// rendered as JSON.
fn hex_dump(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for (offset, chunk) in bytes.chunks(16).enumerate() {
        let _ = write!(out, "{:08x}  ", offset * 16);
        for byte in chunk {
            let _ = write!(out, "{byte:02x} ");
        }
        for _ in chunk.len()..16 {
            out.push_str("   ");
        }
        out.push(' ');
        for byte in chunk {
            out.push(if byte.is_ascii_graphic() || *byte == b' ' {
                *byte as char
            } else {
                '.'
            });
        }
        out.push('\n');
    }
    out
}

/// Rewrites a pre-wrapping `.conf/encryption.json` in place — see
/// [`s3db::bootstrap::migrate_unwrapped_meta`] for why this re-derives and
/// wraps the *existing* data key rather than minting a new one, and so
/// leaves every object in the bucket untouched.
///
/// Without `--apply` this only prints the config as it stands, which is the
/// copy an operator should keep before running the real thing: the write is
/// CAS-guarded but not undoable.
async fn migrate_bootstrap(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let apply = operands.iter().any(|a| a == "--apply");
    let passphrase = std::env::var("S3DB_PASSPHRASE")
        .context("S3DB_PASSPHRASE is not set (it is read from the environment, never from an argument)")?;

    let (current, etag) = backend.get(s3db::bootstrap::ENCRYPTION_META_KEY).await?;
    if etag.is_none() {
        bail!(
            "{} doesn't exist: this bucket was never bootstrapped",
            s3db::bootstrap::ENCRYPTION_META_KEY
        );
    }
    if !apply {
        println!("{}", printable_lines(&String::from_utf8_lossy(&current)));
        println!(
            "\n(dry run -- keep the JSON above, then re-run with --apply. \
             Objects are not re-encrypted either way.)"
        );
        return Ok(());
    }

    match s3db::bootstrap::migrate_unwrapped_meta(backend.as_ref(), &passphrase, Default::default()).await? {
        s3db::bootstrap::MigrationOutcome::AlreadyWrapped => {
            println!("already wrapped -- nothing written");
        }
        s3db::bootstrap::MigrationOutcome::Migrated => {
            println!(
                "{} rewritten: same data key, now wrapped and authenticated. \
                 Every object stays readable.",
                s3db::bootstrap::ENCRYPTION_META_KEY
            );
        }
        other => println!("{other:?}"),
    }
    Ok(())
}

/// Lists the version counters that need repair, and with `--apply` repairs them: see
/// [`s3db::FilesBackend::repair_counters`].
async fn repair_counters(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
    let apply = match operands {
        [] => false,
        [flag] if flag == "--apply" => true,
        _ => bail!("repair-counters only takes --apply\n{USAGE}"),
    };
    let local = backend
        .as_any()
        .downcast_ref::<LocalBackend>()
        .context("only a `local` bucket has version counters")?;
    let report = if apply {
        local.repair_counters().await?
    } else {
        local.check_counters().await?
    };
    for key in &report.damaged {
        println!("DAMAGED {}", printable(key));
    }
    for key in &report.missing {
        println!("MISSING {}", printable(key));
    }
    for (what, omitted) in [
        ("DAMAGED", report.damaged.omitted()),
        ("MISSING", report.missing.omitted()),
    ] {
        if omitted > 0 {
            println!("{what} {omitted} more, not listed");
        }
    }
    if report.floor {
        println!("FLOOR the bucket's record of the highest version deleted");
    }
    for failure in &report.failures {
        println!("FAIL {}: {}", printable(&failure.key), printable(&failure.error));
    }
    if report.failures.omitted() > 0 {
        println!("FAIL {} more, not listed", report.failures.omitted());
    }
    let found = report.damaged.total() + report.missing.total() + u64::from(report.floor);
    if apply {
        println!("{found} counter(s) repaired, {} failed", report.failures.total());
    } else {
        println!(
            "{found} counter(s) to repair, {} couldn't be checked",
            report.failures.total()
        );
        if found > 0 {
            println!("(dry run -- re-run with --apply)");
        }
    }
    if !report.failures.is_empty() {
        std::process::exit(1);
    }
    Ok(())
}

/// What sealed an object, so that it is written back with the same: nothing in
/// the bucket says which algorithm the application uses.
fn algorithm_of(sealed: &[u8]) -> CipherAlgorithm {
    use s3db::cipher::SealedWith;
    match Cipher::sealed_format(sealed).map(|format| format.sealed_with) {
        Some(SealedWith::Aes256Gcm | SealedWith::Aes256GcmLooseNonce) => CipherAlgorithm::Aes256Gcm,
        _ => CipherAlgorithm::default(),
    }
}

/// Re-seals an object whose ciphertext was copied to a new key without
/// going through decrypt-and-reseal.
///
/// Every object is sealed with its own S3 key as associated data, so a
/// server-side copy or rename produces bytes that authenticate against a
/// key they no longer live at: the object reads as corrupt, with the same
/// error a wrong passphrase gives. This opens it under the key it *was*
/// sealed at and writes it back sealed under the one it is at now.
///
/// The objects of a database of `s3db::db` are left as they are: each record of its log has
/// the digest of the one before as it was stored, so sealing one again breaks it for good.
///
/// Dry run unless `--apply`: it reports whether the object opens under the
/// old key, which is also the check that the old key was guessed right.
async fn rebind(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let key = operand(operands, 0, "<key>")?;
    let from = operands
        .iter()
        .position(|a| a == "--from")
        .and_then(|i| operands.get(i + 1))
        .map(String::as_str)
        .context("rebind needs --from <old-key>")?;
    let apply = operands.iter().any(|a| a == "--apply");
    if let Some(root) = [key, from].into_iter().find_map(forms::root_of_data) {
        return Err(not_rebound(key, root));
    }

    let (sealed, etag) = backend.get(key).await?;
    let etag = etag.with_context(|| format!("{key} doesn't exist"))?;
    if let Some(root) = [key, from].into_iter().find_map(forms::root_of_format)
        && forms::before_digest(&sealed).is_some()
    {
        return Err(not_rebound(key, root));
    }
    let cipher = cipher_with(backend, encryption, algorithm_of(&sealed)).await?;
    if cipher.open(key, &sealed).is_ok() {
        println!("{key}: already sealed under its own key, nothing to do");
        return Ok(());
    }
    let plaintext = cipher.open(from, &sealed).with_context(|| {
        format!("{key} doesn't open under {from} either -- wrong --from, or the object is genuinely corrupt")
    })?;
    if let Some(root) = [key, from].into_iter().find_map(forms::root_of_format)
        && forms::may_be_format(&plaintext)
    {
        return Err(not_rebound(key, root));
    }
    if !apply {
        println!(
            "{key}: opens under {from} ({} bytes) -- re-run with --apply to re-seal",
            plaintext.len()
        );
        return Ok(());
    }

    let resealed = cipher.seal(key, &plaintext, s3db::CompressionStrategy::None)?;
    match backend.put_cas(key, resealed, Some(&etag)).await? {
        s3db::Cas::Ok => println!("{key}: re-sealed"),
        s3db::Cas::Conflict => bail!("{key} changed while re-sealing it; nothing written"),
    }
    Ok(())
}

fn not_rebound(key: &str, root: &str) -> anyhow::Error {
    anyhow!(
        "refusing to re-seal {key}: by its key or the one given it is of an s3db::db database at {root:?}, or can't be \
         told from one, and sealing it again would break the log for good. If its objects were moved, move all of them \
         back to the keys they had, as they are"
    )
}

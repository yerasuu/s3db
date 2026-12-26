//! `s3db-inspect compat`: [`s3db::compat`] from a shell.

use super::Encryption;
use super::shared::printable;
use anyhow::{Context, Result, bail};
use s3db::cipher::SealedWith;
use s3db::compat::{
    ApplyOptions, ApplyReport, CheckOptions, CheckReport, HashedIndex, Step, StepOutcome, apply, check, config,
};
use s3db::index::Segment;
use s3db::{
    Backend, Cipher, CipherAlgorithm, Collection, EncryptionMode, IndexHasher, MultiIndex, SecondaryIndex,
    SpooledBackend,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// Which command a flag is given to: one that doesn't take it is an error, since
/// a mistyped flag that is ignored would leave `apply` writing with a default.
#[derive(Clone, Copy, PartialEq)]
enum Command {
    Check,
    Apply,
}

/// An `--index`, until there is a bucket secret to build the index with.
struct IndexSpec {
    is_multi: bool,
    root: String,
    kind: String,
    from: Segment,
    known: Vec<u8>,
}

enum Index {
    Secondary(SecondaryIndex, Segment, Vec<u8>),
    Multi(MultiIndex, Segment, Vec<u8>),
}

#[derive(Default)]
struct Args {
    quick: bool,
    delete: bool,
    steps: Option<Vec<Step>>,
    collections: Vec<Collection>,
    indexes: Vec<IndexSpec>,
    algorithm: Option<CipherAlgorithm>,
    max_age: Option<Duration>,
    max_object_bytes: Option<u64>,
    spool: Option<PathBuf>,
}

pub async fn run(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    let (command, flags) = operands.split_first().context("compat needs check, apply or config")?;
    let command = match command.as_str() {
        "check" => Command::Check,
        "apply" => Command::Apply,
        other => bail!("unrecognized compat command {other:?}"),
    };
    // Before the key is derived, so that a mistake costs nothing.
    let args = parse(command, flags)?;
    // What is written outside `apply` goes to `store` itself: the spool would keep what
    // fails in a file of whoever runs this, which the application may not be able to read.
    let store = backend;
    let backend = over_spool(store, args.spool.as_deref())?;
    let has_key = encryption == Encryption::Disabled || std::env::var_os("S3DB_PASSPHRASE").is_some();
    match command {
        // It also works without the key, on what needs none.
        Command::Check => {
            let cipher = match has_key {
                true => Some(super::cipher_for(store, encryption).await?),
                false => None,
            };
            let options = CheckOptions::default()
                .with_sealed_formats(!args.quick)
                .with_collections(&args.collections);
            let report = check(backend.as_ref(), cipher.as_ref(), &options).await?;
            print_check(&report);
            Ok(())
        }
        Command::Apply => {
            if !has_key {
                bail!("S3DB_PASSPHRASE is not set: compat apply needs the bucket's key");
            }
            let cipher = super::cipher_with(store, encryption, args.algorithm.unwrap_or_default()).await?;
            if let Some(algorithm) = args.algorithm
                && cipher.mode() != (EncryptionMode::Enabled { algorithm })
            {
                bail!(
                    "--algorithm can't be chosen for this bucket: one with key rotation is always sealed with \
                     x_cha_cha20_poly1305, and an unencrypted one with nothing"
                );
            }
            if cipher.mode() == EncryptionMode::Disabled {
                ensure_nothing_encrypted(store.as_ref()).await?;
            }
            apply_steps(store.as_ref(), backend.as_ref(), &cipher, args).await
        }
    }
}

/// `backend` with the spool in `dir` over it, through which the library finds it.
fn over_spool(backend: &Arc<dyn Backend>, dir: Option<&Path>) -> Result<Arc<dyn Backend>> {
    let Some(dir) = dir else {
        return Ok(backend.clone());
    };
    // One that isn't there would pass for a spool with nothing in it.
    if !dir.is_dir() {
        bail!("--spool {} isn't a directory", dir.display());
    }
    Ok(Arc::new(SpooledBackend::new(backend.clone(), dir)))
}

/// An encrypted bucket that lost its config looks like an unencrypted one, and
/// the steps would leave records in the clear in it.
async fn ensure_nothing_encrypted(backend: &dyn Backend) -> Result<()> {
    /// Enough of an object to tell its format.
    const HEAD_LEN: u64 = 64;
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page("", after.as_deref(), super::PAGE).await?;
        for (key, size) in &page.entries {
            // An SSTable is sealed by parts, so its first bytes aren't a format.
            if *size == 0 || key.ends_with(".sst") || super::is_local_leftover(key) {
                continue;
            }
            let head = backend.get_range(key, 0, HEAD_LEN.min(*size)).await?;
            if Cipher::sealed_format(&head).is_some_and(|format| format.sealed_with != SealedWith::Nothing) {
                bail!(
                    "{key} is encrypted, so this isn't an unencrypted bucket: if it lost its {}, restore that first",
                    s3db::bootstrap::ENCRYPTION_META_KEY
                );
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

fn parse(command: Command, flags: &[String]) -> Result<Args> {
    let mut args = Args::default();
    let mut flags = flags.iter();
    while let Some(flag) = flags.next() {
        let mut value = || {
            flags
                .next()
                .map(String::as_str)
                .with_context(|| format!("{flag} needs a value"))
        };
        match (command, flag.as_str()) {
            (Command::Check, "--quick") => args.quick = true,
            (_, "--collections") => {
                for prefix in split_commas(value()?) {
                    args.collections.push(collection(&prefix)?);
                }
            }
            (_, "--collection") => args.collections.push(described_collection(value()?)?),
            (_, "--spool") => args.spool = Some(value()?.into()),
            (Command::Apply, "--delete") => args.delete = true,
            (Command::Apply, "--steps") => {
                let steps = value()?.split(',').map(str::parse).collect::<Result<Vec<Step>>>()?;
                args.steps.get_or_insert_default().extend(steps);
            }
            (Command::Apply, "--index") => args.indexes.push(index(value()?)?),
            (Command::Apply, "--algorithm") => {
                let name = value()?;
                // The names a config file has for them.
                let algorithm = serde_json::from_value(serde_json::Value::String(name.to_string()))
                    .with_context(|| format!("unknown algorithm {name:?}: x_cha_cha20_poly1305 or aes256_gcm"))?;
                args.algorithm = Some(algorithm);
            }
            (Command::Apply, "--max-age-secs") => {
                let seconds = value()?.parse().context("--max-age-secs takes a number of seconds")?;
                args.max_age = Some(Duration::from_secs(seconds));
            }
            (Command::Apply, "--max-object-bytes") => {
                let bytes = value()?.parse().context("--max-object-bytes takes a number of bytes")?;
                args.max_object_bytes = Some(bytes);
            }
            _ => bail!("unrecognized argument {flag:?}\n{}", super::USAGE),
        }
    }
    Ok(args)
}

fn collection(prefix: &str) -> Result<Collection> {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        bail!("a collection needs a prefix");
    }
    Ok(Collection::new_owned(prefix.to_string()))
}

/// The parts of `list`, where a comma that belongs to a name is written `\,` and
/// a backslash before a comma `\\`. Any other backslash stands for itself.
fn split_commas(list: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let mut chars = list.chars().peekable();
    while let Some(char) = chars.next() {
        if char == ',' {
            parts.push(String::new());
            continue;
        }
        let escaped = match char {
            '\\' => chars.next_if(|next| matches!(next, ',' | '\\')),
            _ => None,
        };
        if let Some(part) = parts.last_mut() {
            part.push(escaped.unwrap_or(char));
        }
    }
    parts
}

/// `<prefix>[,suffix=<suffix>][,hash-buckets=<n>]`.
fn described_collection(spec: &str) -> Result<Collection> {
    let mut parts = split_commas(spec).into_iter();
    let mut collection = collection(&parts.next().unwrap_or_default())?;
    for part in parts {
        match part.split_once('=') {
            Some(("suffix", suffix)) if !suffix.is_empty() => {
                // A collection's suffix is `'static`, and this lives as long as the process.
                collection.suffix = suffix.to_string().leak();
            }
            Some(("hash-buckets", buckets)) => {
                // None at all would divide by zero when a key is built.
                let buckets = buckets
                    .parse()
                    .ok()
                    .filter(|buckets| *buckets > 0)
                    .context("hash-buckets takes a number above 0")?;
                collection = collection.with_hash_prefix(buckets);
            }
            _ => bail!("{part:?} in --collection {spec:?} is neither suffix=<suffix> nor hash-buckets=<n>"),
        }
    }
    Ok(collection)
}

/// `secondary:<root>/<kind>,from=raw|base64,known=<value>`, or `multi:` for a
/// `MultiIndex`, and `known-hex=` for a value that isn't text.
fn index(spec: &str) -> Result<IndexSpec> {
    let wrong = || format!("--index {spec:?} isn't secondary|multi:<root>/<kind>,from=raw|base64,known=<value>");
    // The root, the kind and the value can hold commas, so the first place where
    // all of what goes between them is found is where it is.
    let (at, from, known) = spec
        .match_indices(",from=")
        .find_map(|(at, separator)| {
            let (from, known) = spec[at + separator.len()..].split_once(',')?;
            let from = match from {
                "raw" => Segment::Raw,
                "base64" => Segment::Base64,
                _ => return None,
            };
            known.starts_with("known").then_some((at, from, known))
        })
        .with_context(wrong)?;
    let known = match known.split_once('=') {
        Some(("known", text)) => text.as_bytes().to_vec(),
        Some(("known-hex", digits)) => hex_bytes(digits).context("known-hex takes pairs of hexadecimal digits")?,
        _ => bail!(wrong()),
    };
    if known.is_empty() {
        bail!("--index {spec:?} needs a value the index has now after known=");
    }
    let name = &spec[..at];
    let (shape, path) = name.split_once(':').with_context(wrong)?;
    let is_multi = match shape {
        "secondary" => false,
        "multi" => true,
        _ => bail!(wrong()),
    };
    let (root, kind) = path.rsplit_once('/').with_context(wrong)?;
    // An empty or dotted component would name another part of the bucket.
    if path.split('/').any(|part| part.is_empty() || part.starts_with('.')) {
        bail!(wrong());
    }
    Ok(IndexSpec {
        is_multi,
        root: root.to_string(),
        kind: kind.to_string(),
        from,
        known,
    })
}

fn hex_bytes(digits: &str) -> Option<Vec<u8>> {
    // `from_str_radix` also takes a leading `+`.
    if !digits.len().is_multiple_of(2) || !digits.bytes().all(|digit| digit.is_ascii_hexdigit()) {
        return None;
    }
    let pairs = digits.as_bytes().chunks(2);
    pairs
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect()
}

async fn apply_steps(store: &dyn Backend, backend: &dyn Backend, cipher: &Cipher, args: Args) -> Result<()> {
    let mut options = ApplyOptions::default()
        .with_collections(&args.collections)
        .with_allow_delete(args.delete);
    if let Some(steps) = args.steps {
        options = options.with_steps(steps);
    }
    if let Some(max_age) = args.max_age {
        options = options.with_transaction_max_age(max_age);
    }
    if let Some(bytes) = args.max_object_bytes {
        options = options.with_max_object_bytes(bytes);
    }

    let hashes_indexes = options.steps.contains(&Step::HashIndexes);
    if hashes_indexes && args.indexes.is_empty() {
        bail!("the hash-indexes step needs the indexes to copy: give each one with --index");
    }
    if !hashes_indexes && !args.indexes.is_empty() {
        bail!("--index is for the hash-indexes step, which only runs when --steps names it");
    }
    if hashes_indexes && cipher.mode() == EncryptionMode::Disabled {
        bail!("the hash-indexes step needs an encrypted bucket: in this one its secret would be stored in the clear");
    }

    let mut report = apply(backend, cipher, &options).await?;
    // That step was refused in the run above, having no indexes, so the bucket's
    // hash secret is only created once nothing blocks using it.
    if hashes_indexes && report.blocked_by.is_empty() {
        report.steps.retain(|(step, _)| *step != Step::HashIndexes);
        match hash_indexes(store, cipher, options, args.indexes).await {
            Ok(hashed) => {
                report.steps.extend(hashed.steps);
                report.unmigrated.extend(hashed.unmigrated);
            }
            // What the steps before it did still has to be printed.
            Err(error) => report.steps.push((
                Step::HashIndexes,
                StepOutcome::Failed {
                    error: format!("{error:#}"),
                },
            )),
        }
    }
    print_applied(&report)
}

async fn hash_indexes(
    backend: &dyn Backend,
    cipher: &Cipher,
    options: ApplyOptions<'_>,
    specs: Vec<IndexSpec>,
) -> Result<ApplyReport> {
    let hasher = IndexHasher::get_or_create(backend, cipher).await?;
    let indexes: Vec<Index> = specs
        .into_iter()
        .map(|spec| {
            let segment = Segment::Hashed(hasher.clone());
            if spec.is_multi {
                Index::Multi(
                    MultiIndex::new_owned(spec.root, spec.kind, segment),
                    spec.from,
                    spec.known,
                )
            } else {
                // As the suffix of a collection: `'static`, for one run.
                let index = SecondaryIndex::new(spec.root.leak(), spec.kind.leak(), segment);
                Index::Secondary(index, spec.from, spec.known)
            }
        })
        .collect();
    let options = options
        .with_steps([Step::HashIndexes])
        .with_hashed_indexes(indexes.iter().map(|index| match index {
            Index::Secondary(index, from, known) => HashedIndex::Secondary {
                index,
                from: from.clone(),
                known,
            },
            Index::Multi(index, from, known) => HashedIndex::Multi {
                index,
                from: from.clone(),
                known,
            },
        }));
    apply(backend, cipher, &options).await
}

/// What the library says, in terms of this command: it names its own options,
/// which nobody can set from a shell.
fn in_flags(text: &str) -> String {
    [
        ("ApplyOptions::collections", "--collections or --collection"),
        ("ApplyOptions::allow_delete", "--delete"),
        ("ApplyOptions::max_object_bytes", "--max-object-bytes"),
        ("Segment::Base64", "from=base64"),
        ("Segment::Raw", "from=raw"),
    ]
    .iter()
    .fold(printable(text), |text, (option, flag)| text.replace(option, flag))
}

fn print_applied(report: &ApplyReport) -> Result<()> {
    for (step, outcome) in &report.steps {
        match outcome {
            StepOutcome::Done { changed } => println!("{:<22} done, {changed} changed", step.name()),
            StepOutcome::Refused { reason } => println!("{:<22} REFUSED: {}", step.name(), in_flags(reason)),
            StepOutcome::Failed { error } => println!("{:<22} FAILED: {}", step.name(), in_flags(error)),
            _ => println!("{:<22} {outcome:?}", step.name()),
        }
    }
    for left in &report.unmigrated {
        println!(
            "left by {}: {} ({})",
            left.step.name(),
            printable(&left.key),
            in_flags(&left.reason)
        );
    }
    if !report.is_complete() {
        bail!("not everything was brought up to date: run `compat check`, then this again");
    }
    Ok(())
}

fn print_check(report: &CheckReport) {
    let detection = &report.detection;
    println!("{} objects", detection.objects);
    if !detection.records_read {
        println!("(no S3DB_PASSPHRASE: records weren't opened)");
    }
    println!("\nwritten by:");
    for evidence in &detection.evidence {
        println!(
            "  {:<20} {:<18} {:>7}  {}",
            format!("{:?}", evidence.family),
            evidence.era.to_string(),
            evidence.count,
            evidence.mark
        );
    }
    match (detection.written_at_or_before(), detection.written_at_or_after()) {
        (Some(before), Some(after)) if detection.is_mixed() => {
            println!("  => several releases wrote here: one at or before {before}, one at or after {after}");
        }
        (Some(before), _) => println!("  => a release at or before {before} wrote here"),
        _ => println!("  => everything is in a format this release writes"),
    }
    if report.findings.is_empty() {
        println!("\nnothing to do");
        return;
    }
    println!("\nfindings:");
    for finding in &report.findings {
        let scope = if finding.scope.is_empty() {
            String::new()
        } else {
            format!(" in {}", printable(&finding.scope))
        };
        let step = finding
            .fixed_by
            .map(|step| format!(" [compat apply --steps {}]", step.name()))
            .unwrap_or_default();
        println!(
            "  {:?}: {:?}{scope}, {}{step}",
            finding.severity, finding.issue, finding.count
        );
        println!("      {}", finding.advice);
        for example in &finding.examples {
            println!("      - {}", printable(example));
        }
    }
}

/// `compat config`, which needs no bucket.
pub fn convert_config(path: &str) -> Result<()> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
    let mut tree: serde_json::Value = serde_json::from_str(&text).with_context(|| format!("parsing {path}"))?;
    let upgrade = config::upgrade_tree(&mut tree);
    println!("{}", serde_json::to_string_pretty(&tree)?);
    for change in &upgrade.changes {
        eprintln!("renamed {} to {} in {:?}", change.from, change.to, change.path);
    }
    for path in &upgrade.ambiguous {
        eprintln!("left {path}: rename it to ttl_ms by hand if it belongs to a CacheConfig");
    }
    for path in &upgrade.conflicts {
        eprintln!("left {path}: the section has the new key too, remove one");
    }
    for path in &upgrade.dropped_drivers {
        eprintln!("{path:?} names a driver that was dropped in v0.6.0");
    }
    Ok(())
}

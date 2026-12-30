//! G3: no wall clock takes part in what is newer, who may write or what is valid. Nobody can tell from
//! outside that a clock was read, so this looks for it in the code.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// What the time of day is read or kept with, here or in the libraries that there are for it. `Instant`
/// isn't one: it only tells how long something took, and nobody can set it.
const CLOCKS: [&str; 11] = [
    "SystemTime",
    "UNIX_EPOCH",
    "clock",
    "now_ms",
    "chrono",
    "jiff",
    "OffsetDateTime",
    "UtcDateTime",
    "DateTime",
    "Utc",
    "modified",
];

fn source(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join(path)
}

/// The code of a file, without its comments.
fn code(path: &Path) -> String {
    let text = std::fs::read_to_string(path).unwrap();
    let lines = text.lines().map(|line| line.split("//").next().unwrap());
    lines.collect::<Vec<_>>().join("\n")
}

fn clocks_in(code: &str) -> Vec<&'static str> {
    let words = code.split(|c: char| !c.is_alphanumeric() && c != '_');
    let names: BTreeSet<&str> = words.collect();
    CLOCKS.into_iter().filter(|clock| names.contains(clock)).collect()
}

fn files(directory: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(directory).unwrap().map(|entry| entry.unwrap().path());
    entries
        .flat_map(|path| match path.is_dir() {
            true => files(&path),
            false => vec![path],
        })
        .collect()
}

#[test]
fn the_engine_reads_no_wall_clock() {
    let files = files(&source("db"));
    assert!(files.len() > 20, "{files:?}");
    for file in files {
        assert_eq!(clocks_in(&code(&file)), Vec::<&str>::new(), "{}", file.display());
    }
}

/// Nor through the rest of the crate: these are the modules that the engine uses, and a new one has to
/// be looked at here first.
#[test]
fn nor_does_what_it_uses_of_the_crate() {
    let mut used = BTreeSet::new();
    for file in files(&source("db")) {
        let code = code(&file);
        for path in code.split("crate::").skip(1) {
            let end = path.find(|c: char| !c.is_alphanumeric() && c != '_');
            used.insert(path[..end.unwrap_or(path.len())].to_string());
        }
    }
    let known = [
        "backend",
        "cipher",
        // Only the type `Collection`, to refuse one that would take a database for entries.
        "collection",
        "error",
        // Its filters. `lsm/sstable.rs` does name objects by the time.
        "lsm",
        "msgpack",
        "nesting",
        "payload",
        // Its waits are in time of the system, and go by `Instant`.
        "pulse",
        // The engine takes its waits.
        "resilience",
    ];
    assert_eq!(used, known.map(str::to_string).into());
    for file in [
        "backend.rs",
        "lsm/bloom.rs",
        "msgpack.rs",
        "nesting.rs",
        "payload.rs",
        "pulse.rs",
    ] {
        assert_eq!(clocks_in(&code(&source(file))), Vec::<&str>::new(), "{file}");
    }
}

#[test]
fn a_clock_is_found_however_it_is_named() {
    for code in [
        "let now = std::time::SystemTime::now();",
        "use std::time::{Duration, SystemTime};",
        "use std::time::{\n    Duration,\n    SystemTime as Time,\n};",
        "let at = crate::clock::now_ms();",
        "file.metadata()?.modified()?",
    ] {
        assert!(!clocks_in(code).is_empty(), "{code}");
    }
    for code in [
        "use std::time::{Duration, Instant};",
        "let start = tokio::time::Instant::now();",
    ] {
        assert_eq!(clocks_in(code), Vec::<&str>::new(), "{code}");
    }
}

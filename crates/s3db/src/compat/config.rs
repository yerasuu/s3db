//! Brings a configuration file written for an older release to the names this
//! one reads.
//!
//! The config types take any `serde` format and belong to sections the
//! application names, so this works on the parsed tree: a
//! [`serde_json::Value`], which a `toml::Value` or a YAML one converts to and
//! from with `serde`. Nothing is read from or written to a file here.

use serde_json::{Map, Value};

/// A config type whose keys changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Section {
    /// [`crate::GcConfig`].
    Gc,
    /// [`crate::ResilienceConfig`].
    Resilience,
    /// [`crate::CircuitBreakerConfig`].
    CircuitBreaker,
    /// [`crate::CacheConfig`].
    Cache,
    /// [`crate::ExpiryConfig`].
    Expiry,
}

/// The duration keys that v0.8.0 named after their unit. The values were
/// milliseconds already.
const RENAMED: [(Section, &str, &str); 6] = [
    (Section::Gc, "tombstone_retry_age", "tombstone_retry_age_ms"),
    (Section::Gc, "tombstone_purge_age", "tombstone_purge_age_ms"),
    (Section::Gc, "history_max_age", "history_max_age_ms"),
    (Section::Resilience, "base_backoff", "base_backoff_ms"),
    (Section::CircuitBreaker, "open_duration", "open_duration_ms"),
    (Section::Cache, "ttl", "ttl_ms"),
];

/// The other keys of [`crate::CacheConfig`]: `ttl` is too common a name to
/// rename wherever it shows up, so [`upgrade_tree`] wants one of these next to it.
const CACHE_KEYS: [&str; 3] = ["max_entries", "max_bytes", "backing"];

/// The drivers v0.6.0 dropped.
const DROPPED_DRIVERS: [&str; 2] = ["azure", "gcs"];

/// One change made to a config tree.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfigChange {
    /// Where the section is, as its keys from the root joined by `.`; empty for
    /// the root.
    pub path: String,
    pub from: String,
    pub to: String,
}

/// What [`upgrade_tree`] did, and what it left for a person.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfigUpgrade {
    pub changes: Vec<ConfigChange>,
    /// Sections with both the old key and the new one, as `path.key`. Left as
    /// they are: this release refuses them until one of the two is removed.
    pub conflicts: Vec<String>,
    /// A `ttl` key that may be a [`crate::CacheConfig`]'s or the application's
    /// own, as its path. Call [`upgrade_section`] on it if it is the former.
    pub ambiguous: Vec<String>,
    /// Sections naming a storage driver that no longer exists (`azure`, `gcs`),
    /// as their paths.
    pub dropped_drivers: Vec<String>,
}

impl ConfigUpgrade {
    /// Whether the tree needs nothing else before this release reads it, as far
    /// as this can tell.
    pub fn is_clean(&self) -> bool {
        self.conflicts.is_empty() && self.ambiguous.is_empty() && self.dropped_drivers.is_empty()
    }
}

/// Renames the old keys of one section, given as the map a config type is read
/// from. For [`Section::Expiry`] it writes `soft = false` where the key is
/// missing instead: that was the default up to v0.7.1 and is `true` now, so a
/// file that left it out would start keeping expired values.
///
/// A section with both the old and the new key is left alone and reported in
/// [`ConfigUpgrade::conflicts`]. A `section` that isn't a map is left alone
/// too.
pub fn upgrade_section(section: Section, config: &mut Value) -> ConfigUpgrade {
    let mut upgrade = ConfigUpgrade::default();
    if let Value::Object(map) = config {
        upgrade_map(Some(section), map, "", &mut upgrade);
    }
    upgrade
}

/// [`upgrade_section`] for a whole configuration, wherever the application
/// keeps each section: every map in the tree gets the old keys it has renamed.
///
/// `ttl` is only renamed in a map that also has another key of
/// [`crate::CacheConfig`]; elsewhere it is reported as ambiguous. The default of
/// `soft` isn't written, since nothing tells an [`crate::ExpiryConfig`] with no
/// keys from any other map: use [`upgrade_section`] for it.
pub fn upgrade_tree(config: &mut Value) -> ConfigUpgrade {
    let mut upgrade = ConfigUpgrade::default();
    walk(config, "", &mut upgrade);
    upgrade
}

fn walk(value: &mut Value, path: &str, upgrade: &mut ConfigUpgrade) {
    match value {
        Value::Object(map) => {
            upgrade_map(None, map, path, upgrade);
            for (key, child) in map.iter_mut() {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                walk(child, &child_path, upgrade);
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                walk(item, &format!("{path}[{index}]"), upgrade);
            }
        }
        _ => {}
    }
}

/// `section` is what the map is known to be, or `None` when it has to be told
/// by its keys.
fn upgrade_map(section: Option<Section>, map: &mut Map<String, Value>, path: &str, upgrade: &mut ConfigUpgrade) {
    let at = |key: &str| {
        if path.is_empty() {
            key.to_string()
        } else {
            format!("{path}.{key}")
        }
    };
    if map
        .get("driver")
        .and_then(Value::as_str)
        .is_some_and(|driver| DROPPED_DRIVERS.contains(&driver))
    {
        upgrade.dropped_drivers.push(path.to_string());
    }
    for (owner, old, new) in RENAMED {
        if section.is_some_and(|section| section != owner) || !map.contains_key(old) {
            continue;
        }
        if map.contains_key(new) {
            upgrade.conflicts.push(at(old));
            continue;
        }
        let looks_like_cache = CACHE_KEYS.iter().any(|key| map.contains_key(*key));
        if section.is_none() && owner == Section::Cache && !looks_like_cache {
            upgrade.ambiguous.push(at(old));
            continue;
        }
        if let Some(value) = map.remove(old) {
            map.insert(new.to_string(), value);
            upgrade.changes.push(ConfigChange {
                path: path.to_string(),
                from: old.to_string(),
                to: new.to_string(),
            });
        }
    }
    if section == Some(Section::Expiry) && !map.contains_key("soft") {
        map.insert("soft".to_string(), Value::Bool(false));
        upgrade.changes.push(ConfigChange {
            path: path.to_string(),
            from: String::new(),
            to: "soft".to_string(),
        });
    }
}

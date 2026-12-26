// SPDX-License-Identifier: BUSL-1.1

//! A composite (multi-field) KV secondary index.

use std::collections::BTreeMap;

use super::coverage::IndexCoverage;
use super::field::KvIndexTree;

/// A composite secondary index on multiple value fields.
///
/// Maps concatenated field values → set of primary keys. The composite key
/// is built by joining individual field value bytes with a null separator.
/// Supports prefix-based lookups (e.g., `WHERE a = X` on a `(a, b)` index).
#[derive(Debug)]
pub struct KvCompositeIndex {
    /// Field names in index order.
    fields: Vec<String>,
    /// Field positions in the schema column list.
    field_positions: Vec<usize>,
    /// composite_key_bytes → set of primary_key_bytes.
    tree: KvIndexTree,
    /// Which rows the index holds; only a complete index answers a probe.
    coverage: IndexCoverage,
}

impl KvCompositeIndex {
    pub fn new(fields: Vec<String>, field_positions: Vec<usize>, coverage: IndexCoverage) -> Self {
        Self {
            fields,
            field_positions,
            tree: BTreeMap::new(),
            coverage,
        }
    }

    pub fn fields(&self) -> &[String] {
        &self.fields
    }

    pub fn coverage(&self) -> IndexCoverage {
        self.coverage
    }

    pub fn field_positions(&self) -> &[usize] {
        &self.field_positions
    }

    /// The whole index, keyed by the already-built composite key.
    ///
    /// The checkpoint persists these keys as-is instead of the field values they
    /// were built from: `build_key` joins values with `\0`, and splitting that
    /// back apart is ambiguous for any value that itself contains a null byte.
    /// Round-tripping the built key through [`KvCompositeIndex::insert_raw`]
    /// cannot lose that way.
    pub fn entries(&self) -> &KvIndexTree {
        &self.tree
    }

    /// Build a composite key from individual field values.
    ///
    /// Values are concatenated with `\0` separator. This preserves
    /// lexicographic ordering for prefix scans on leading fields.
    ///
    /// **Limitation:** field values must not contain null bytes (`\0`), as they
    /// are used as separators. This holds for typical KV keys (strings, UUIDs,
    /// integers encoded as big-endian bytes).
    fn build_key(values: &[&[u8]]) -> Vec<u8> {
        let mut key = Vec::new();
        for (i, v) in values.iter().enumerate() {
            if i > 0 {
                key.push(0); // Null separator.
            }
            key.extend_from_slice(v);
        }
        key
    }

    /// Insert a composite entry.
    pub fn insert(&mut self, field_values: &[&[u8]], primary_key: Vec<u8>) {
        let key = Self::build_key(field_values);
        self.tree.entry(key).or_default().insert(primary_key);
    }

    /// Insert an entry under an already-built composite key.
    ///
    /// The checkpoint restore path's counterpart to [`KvCompositeIndex::entries`]
    /// — it reinstalls exactly the key that was exported, with no rebuild step
    /// that could reinterpret it.
    pub fn insert_raw(&mut self, composite_key: Vec<u8>, primary_key: Vec<u8>) {
        self.tree
            .entry(composite_key)
            .or_default()
            .insert(primary_key);
    }

    /// Remove a composite entry.
    pub fn remove(&mut self, field_values: &[&[u8]], primary_key: &[u8]) -> bool {
        let key = Self::build_key(field_values);
        if let Some(keys) = self.tree.get_mut(&key) {
            let removed = keys.remove(primary_key);
            if keys.is_empty() {
                self.tree.remove(&key);
            }
            removed
        } else {
            false
        }
    }

    /// Whether the index contains the composite (field_values, primary_key) pair.
    pub(crate) fn contains(&self, field_values: &[&[u8]], primary_key: &[u8]) -> bool {
        let key = Self::build_key(field_values);
        self.tree
            .get(&key)
            .is_some_and(|keys| keys.contains(primary_key))
    }

    /// Exact-match lookup on all fields.
    pub fn lookup_eq(&self, field_values: &[&[u8]]) -> Vec<&[u8]> {
        let key = Self::build_key(field_values);
        self.tree
            .get(&key)
            .map(|keys| keys.iter().map(|k| k.as_slice()).collect())
            .unwrap_or_default()
    }

    /// Prefix lookup: match on leading fields only.
    ///
    /// E.g., on a `(region, status)` index, `lookup_prefix(&[b"us-east"])`
    /// returns all keys where `region = "us-east"` regardless of status.
    ///
    /// Uses `starts_with()` on the B-Tree range to avoid false matches from
    /// the `0xFF` upper-bound trick, which breaks if field values contain
    /// bytes >= `0xFF`.
    pub fn lookup_prefix(&self, prefix_values: &[&[u8]]) -> Vec<&[u8]> {
        if prefix_values.is_empty() {
            return self
                .tree
                .values()
                .flat_map(|pks| pks.iter().map(Vec::as_slice))
                .collect();
        }
        let prefix = Self::build_key(prefix_values);
        let full_key = prefix_values.len() >= self.fields.len();
        let mut results = Vec::new();
        for (composite_key, primary_keys) in self.tree.range(prefix.clone()..) {
            if !composite_key.starts_with(&prefix) {
                break;
            }
            let tail = &composite_key[prefix.len()..];
            if full_key {
                if !tail.is_empty() {
                    break;
                }
            } else if !tail.is_empty() && tail[0] != 0 {
                break;
            }
            for pk in primary_keys {
                results.push(pk.as_slice());
            }
        }
        results
    }

    /// Total number of index entries.
    pub fn entry_count(&self) -> usize {
        self.tree.values().map(|s| s.len()).sum()
    }

    /// Clear all entries.
    pub fn clear(&mut self) {
        self.tree.clear();
    }
}

#[cfg(test)]
#[path = "composite_tests.rs"]
mod tests;

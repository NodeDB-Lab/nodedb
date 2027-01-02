// SPDX-License-Identifier: BUSL-1.1

//! Applying redaction rules to already-decoded values.
//!
//! [`redacted_value`] is the single definition of what each [`RedactionMode`]
//! turns a field into; both the whole-document `RedactionStore::apply` and the
//! per-row [`RedactionStore::apply_flat_row`] go through it, so the mask / hash
//! / null semantics exist exactly once.
//!
//! `apply_flat_row` (JSON cells) and `apply_flat_row_typed` (typed
//! `nodedb_types::Value` cells) are the SELECT-path entry points: each
//! rewrites one already flattened result row, whose columns may come from
//! several source collections at once (a join), rather than one document
//! belonging to a single collection. Both share one rule-resolution body
//! through [`FlatRow`], and a typed cell hashes through the same JSON text
//! its wire rendering produces, so the two cannot drift.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::RenamedColumn;
use nodedb_query::expr::{COMPUTED_KEY_MARK, is_relation_row_key};
use nodedb_types::Value;
use serde_json::{Map, Value as JsonValue};

use crate::control::planner::computed_row_key::computed_display_name;
use crate::util::wire_json::value_to_wire_json;

use super::store::RedactionStore;
use super::types::{RedactionMode, RedactionRule, policy_key};

/// The value `mode` produces for a field whose present value is `current`.
pub(super) fn redacted_value(mode: &RedactionMode, current: Option<&JsonValue>) -> JsonValue {
    match mode {
        RedactionMode::Mask(mask) => JsonValue::String(mask.clone()),
        RedactionMode::Hash => JsonValue::String(hash_value(current.unwrap_or(&JsonValue::Null))),
        // Writes an explicit null instead of removing the key: a redacted
        // column must still appear in a `SELECT *` result — valued null —
        // rather than disappearing from the derived column union.
        RedactionMode::Null => JsonValue::Null,
    }
}

/// SHA-256 hash for pseudonymization.
///
/// Hashes the raw scalar value, not its JSON-serialized form — a string
/// field hashes its bytes directly (not `"quoted"`), matching what an
/// operator expects `hash(email)` to mean.
fn hash_value(value: &JsonValue) -> String {
    use sha2::{Digest, Sha256};

    let digest = match value {
        JsonValue::String(s) => Sha256::digest(s.as_bytes()),
        JsonValue::Null => Sha256::digest(b""),
        other => Sha256::digest(other.to_string().as_bytes()),
    };
    format!("hash:{digest:x}")
}

/// The value `mode` produces for a typed field whose present value is
/// `current`. A mask or hash renders through the JSON path: the hash input
/// is the cell's wire JSON, exactly what the JSON row would have held.
pub(super) fn redacted_typed_value(mode: &RedactionMode, current: Option<&Value>) -> Value {
    match mode {
        RedactionMode::Mask(mask) => Value::String(mask.clone()),
        RedactionMode::Hash => {
            let wire = current.map(value_to_wire_json);
            Value::String(hash_value(wire.as_ref().unwrap_or(&JsonValue::Null)))
        }
        RedactionMode::Null => Value::Null,
    }
}

/// One flattened result row, whatever its cell type.
///
/// The rule-resolution body in `RedactionStore::apply_flat_row_impl` is
/// written once against this trait; the JSON and typed row maps each
/// implement it.
trait FlatRow {
    fn is_empty(&self) -> bool;
    fn keys(&self) -> impl Iterator<Item = &str>;
    /// Rewrite `self[key]` per `mode`, if the row actually carries that key.
    fn redact_key(&mut self, key: &str, mode: &RedactionMode);
}

impl FlatRow for Map<String, JsonValue> {
    fn is_empty(&self) -> bool {
        Map::is_empty(self)
    }

    fn keys(&self) -> impl Iterator<Item = &str> {
        Map::keys(self).map(String::as_str)
    }

    fn redact_key(&mut self, key: &str, mode: &RedactionMode) {
        if !self.contains_key(key) {
            return;
        }
        let value = redacted_value(mode, self.get(key));
        self.insert(key.to_string(), value);
    }
}

impl FlatRow for BTreeMap<String, Value> {
    fn is_empty(&self) -> bool {
        BTreeMap::is_empty(self)
    }

    fn keys(&self) -> impl Iterator<Item = &str> {
        BTreeMap::keys(self).map(String::as_str)
    }

    fn redact_key(&mut self, key: &str, mode: &RedactionMode) {
        if !self.contains_key(key) {
            return;
        }
        let value = redacted_typed_value(mode, self.get(key));
        self.insert(key.to_string(), value);
    }
}

/// Whether `key` is an internal key whose sources `renames` lists.
///
/// The node that writes such a key at the top of the row also lists it. A
/// qualified key is not accepted: the coordinator makes those per row, and
/// an entry of a nested node can have the same text.
fn has_known_source(key: &str, renames: &[RenamedColumn]) -> bool {
    key.starts_with(COMPUTED_KEY_MARK) && renames.iter().any(|renamed| renamed.output == key)
}

/// Whether `key` carries the qualifier of a source: that qualifier, then a dot.
fn carries_qualifier(key: &str, qualifier: &str) -> bool {
    !qualifier.is_empty()
        && key
            .strip_prefix(qualifier)
            .is_some_and(|rest| rest.starts_with('.'))
}

/// How many of the plan's sources a row-map key can be attributed to.
///
/// A key belongs to a source when it carries that source's qualifier.
/// Anything else, a bare name or a prefix matching two sources, is
/// unattributable and handled by the fail-closed pass.
fn attribution_count(key: &str, sources: &[(&str, Vec<&RedactionRule>)]) -> usize {
    sources
        .iter()
        .filter(|(qualifier, _)| carries_qualifier(key, qualifier))
        .count()
}

impl RedactionStore {
    /// Redact one already-flattened SELECT result row of JSON cells in place.
    ///
    /// `collections` lists the plan's source collections as
    /// `(qualifier, collection)`, where `qualifier` is the prefix that appears
    /// on that collection's keys in the row map: empty for a single-collection
    /// plan, and the join alias (or the collection name when there is no
    /// alias) for each side of a join.
    ///
    /// Matching differs by shape, and the difference is load-bearing:
    ///
    /// - **One source.** Row keys are bare field names, so a rule's `field`
    ///   matches the bare key.
    /// - **More than one source.** A rule matches ONLY the qualified key
    ///   `"{qualifier}.{field}"`. Matching the bare name here would redact the
    ///   wrong side of a join whenever both sides carry an identically named
    ///   column (`SELECT w.id, b.id`).
    /// - **Keys that cannot be attributed to exactly one source.** These are
    ///   redacted if ANY of the plan's collections has a rule for that bare
    ///   field name. This deliberately over-redacts: when the row map cannot
    ///   say which collection a column came from, delivering it in the clear
    ///   would be a policy bypass, so the ambiguous case fails closed.
    pub fn apply_flat_row(
        &self,
        tenant_id: u64,
        roles: &[String],
        collections: &[(String, String)],
        row: &mut Map<String, JsonValue>,
    ) {
        self.apply_flat_row_impl(tenant_id, roles, collections, &[], row);
    }

    /// Redact one already-flattened SELECT result row of typed cells in
    /// place. Same matching rules as [`RedactionStore::apply_flat_row`]; a
    /// `Null` mode writes `Value::Null`, a mask or hash writes the same text
    /// the JSON path writes.
    pub fn apply_flat_row_typed(
        &self,
        tenant_id: u64,
        roles: &[String],
        collections: &[(String, String)],
        row: &mut BTreeMap<String, Value>,
    ) {
        self.apply_flat_row_impl(tenant_id, roles, collections, &[], row);
    }

    /// Redact one typed row of a query: the cells that hold a stored column
    /// under another name, then the cells under their stored names.
    ///
    /// An internal key that `renames` names has known sources. No rule of
    /// another collection masks it.
    pub fn apply_query_row_typed(
        &self,
        tenant_id: u64,
        roles: &[String],
        collections: &[(String, String)],
        renames: &[RenamedColumn],
        row: &mut BTreeMap<String, Value>,
    ) {
        self.apply_renamed_impl(tenant_id, roles, renames, row);
        self.apply_flat_row_impl(tenant_id, roles, collections, renames, row);
    }

    /// [`RedactionStore::apply_query_row_typed`] for a row of JSON cells.
    pub fn apply_query_row(
        &self,
        tenant_id: u64,
        roles: &[String],
        collections: &[(String, String)],
        renames: &[RenamedColumn],
        row: &mut Map<String, JsonValue>,
    ) {
        self.apply_renamed_impl(tenant_id, roles, renames, row);
        self.apply_flat_row_impl(tenant_id, roles, collections, renames, row);
    }

    fn apply_renamed_impl<R: FlatRow>(
        &self,
        tenant_id: u64,
        roles: &[String],
        renames: &[RenamedColumn],
        row: &mut R,
    ) {
        if roles.is_empty() || renames.is_empty() || row.is_empty() {
            return;
        }
        let policies = self.lock_read();
        // Each cell is masked once: a second hash would not match the hash
        // of the same value read under its stored name.
        let mut masked: BTreeMap<String, RedactionMode> = BTreeMap::new();
        for renamed in renames {
            let mode = roles
                .iter()
                .filter_map(|role| policies.get(&policy_key(tenant_id, &renamed.collection, role)))
                .flat_map(|policy| policy.rules.iter())
                .find(|rule| rule.field == renamed.column)
                .map(|rule| &rule.mode);
            let Some(mode) = mode else {
                continue;
            };
            let holds =
                |key: &&str| renamed.is_under(key) || renamed.is_under(&computed_display_name(key));
            for key in row.keys().filter(holds) {
                masked.entry(key.to_owned()).or_insert_with(|| mode.clone());
            }
        }
        for (key, mode) in &masked {
            row.redact_key(key, mode);
        }
    }

    fn apply_flat_row_impl<R: FlatRow>(
        &self,
        tenant_id: u64,
        roles: &[String],
        collections: &[(String, String)],
        renames: &[RenamedColumn],
        row: &mut R,
    ) {
        if roles.is_empty() || collections.is_empty() || row.is_empty() {
            return;
        }

        let policies = self.lock_read();
        let mut sources: Vec<(&str, Vec<&RedactionRule>)> = Vec::with_capacity(collections.len());
        for (qualifier, collection) in collections {
            let mut rules: Vec<&RedactionRule> = Vec::new();
            for role in roles {
                if let Some(policy) = policies.get(&policy_key(tenant_id, collection, role)) {
                    rules.extend(policy.rules.iter());
                }
            }
            sources.push((qualifier.as_str(), rules));
        }
        if sources.iter().all(|(_, rules)| rules.is_empty()) {
            return;
        }

        if let [(_, rules)] = sources.as_slice() {
            // Every column comes from the one source, so a qualified key
            // (`a.ssn`, as a self-join or a gathered join body carries) is
            // that source's column too and matches by its column part.
            let qualified: Vec<(String, RedactionMode)> = row
                .keys()
                .filter_map(|key| {
                    let (_, column) = key.rsplit_once('.')?;
                    let shown = computed_display_name(column);
                    rules
                        .iter()
                        .find(|rule| rule.field == shown.as_ref())
                        .map(|rule| (key.to_owned(), rule.mode.clone()))
                })
                .collect();
            for rule in rules {
                row.redact_key(&rule.field, &rule.mode);
            }
            for (key, mode) in qualified {
                row.redact_key(&key, &mode);
            }
            return;
        }

        for (qualifier, rules) in &sources {
            for rule in rules {
                row.redact_key(&format!("{qualifier}.{}", rule.field), &rule.mode);
            }
        }
        // Two columns of one name in a named relation take an internal key
        // each, and the rule names the column inside that key.
        let shared: Vec<(String, RedactionMode)> = row
            .keys()
            .filter_map(|key| {
                let mode = sources.iter().find_map(|(qualifier, rules)| {
                    let column = key.strip_prefix(qualifier)?.strip_prefix('.')?;
                    if !is_relation_row_key(column) {
                        return None;
                    }
                    let shown = computed_display_name(column);
                    rules
                        .iter()
                        .find(|rule| rule.field == shown.as_ref())
                        .map(|rule| rule.mode.clone())
                })?;
                Some((key.to_owned(), mode))
            })
            .collect();
        for (key, mode) in &shared {
            row.redact_key(key, mode);
        }

        // Fail-closed pass over the keys no single source owns.
        let unattributed: Vec<String> = row
            .keys()
            .filter(|key| attribution_count(key, &sources) != 1)
            .filter(|key| !has_known_source(key, renames))
            .filter(|key| !shared.iter().any(|(masked, _)| masked == key))
            .map(str::to_owned)
            .collect();
        for key in unattributed {
            let bare = key.rfind('.').map_or(key.as_str(), |dot| &key[dot + 1..]);
            let shown = computed_display_name(bare);
            // Two collections under one qualifier share its keys. No other
            // source holds them, so no other rule applies.
            let is_shared = sources
                .iter()
                .any(|(qualifier, _)| carries_qualifier(&key, qualifier));
            let mode = sources
                .iter()
                .filter(|(qualifier, _)| !is_shared || carries_qualifier(&key, qualifier))
                .flat_map(|(_, rules)| rules.iter())
                .find(|rule| rule.field == shown.as_ref() || rule.field == key)
                .map(|rule| rule.mode.clone());
            if let Some(mode) = mode {
                row.redact_key(&key, &mode);
            }
        }
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;

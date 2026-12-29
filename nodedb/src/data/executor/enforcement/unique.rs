// SPDX-License-Identifier: BUSL-1.1

//! UNIQUE judged on the post-state of a write unit.
//!
//! A unit is every row write that lands together: one statement, one
//! committed redo record, one coalesced write batch. UNIQUE holds at the end
//! of the unit, so only the unit's post-state counts:
//!
//! * A value one row of the unit releases is free for another row of the
//!   unit, in whatever order the writes run. A swap is legal.
//! * Two rows of the post-state that claim one value are a violation.
//! * A committed row the unit leaves untouched still owns its values.
//!
//! A per-row probe of the committed index sees none of the unit's other
//! writes. It refuses a handover and admits two rows of one unit claiming
//! one value, so every multi-row unit judges here before its first write.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};

use nodedb_physical::physical_plan::{DeclaredColumn, StorageMode};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::maintained_indexes::MaintainedIndexes;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::enforcement::unique_paths::{UniqueTarget, judged_unique_paths};
use crate::data::executor::handlers::write_body;
use crate::data::executor::{doc_format, strict_format};
use crate::engine::document::store::{
    CollectionConfig, DocumentEngine, IndexPath, extract_index_values,
};
use crate::engine::sparse::btree::SparseEngine;
use crate::types::{DatabaseId, TenantId};

/// Who judges the UNIQUE claims of one row put.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum UniqueJudge {
    /// The put judges its own claims against the committed index. Correct
    /// only for a unit of one row.
    Row,
    /// The caller judged the post-state of the whole unit the row belongs to.
    Unit,
}

/// One row of a unit's post-state.
pub(in crate::data::executor) struct PostImage<'a> {
    pub surrogate: u32,
    /// The row after the unit. `None`: the unit removes the row.
    /// Each field is in its stored type.
    pub doc: Option<&'a nodedb_types::Value>,
    /// Whether this row's claims are judged. An unjudged row still blocks a
    /// judged row from claiming one of its values.
    pub judged: bool,
}

/// The collection a unit writes, and the committed index its claims meet.
pub(in crate::data::executor) struct UniqueScope<'a> {
    pub sparse: &'a SparseEngine,
    /// The paths this core maintains. A pinned UNIQUE path is judged only
    /// as [`judged_unique_paths`] decides.
    pub maintained: &'a MaintainedIndexes,
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The judged config's index paths.
    pub paths: &'a [IndexPath],
    /// `false` when the unit truncated the collection: no committed row
    /// survives it.
    pub base_visible: bool,
    /// Resolves SRIDs in partial-index predicates.
    pub crs: &'a nodedb_crs::CrsContext<'a>,
}

/// Refuse the unit when its post-state gives one unique value two owners.
///
/// When a row appears more than once in `rows`, its last entry is its
/// post-image. Every row in `rows` releases the values it holds committed.
/// A pinned `Ready` UNIQUE path this core does not maintain as unique
/// refuses the unit with `StalePinnedSchema` before any claim is judged.
pub(in crate::data::executor) fn check_unique_post_state(
    scope: &UniqueScope<'_>,
    rows: &[PostImage<'_>],
) -> crate::Result<()> {
    let paths = judged_unique_paths(
        scope.maintained,
        UniqueTarget {
            database_id: scope.database_id,
            tid: scope.tid,
            collection: scope.collection,
        },
        scope.paths,
    )?;
    if paths.is_empty() {
        return Ok(());
    }
    let last_write: HashMap<u32, usize> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| (row.surrogate, index))
        .collect();
    let doc_engine = DocumentEngine::new(scope.sparse, scope.database_id, scope.tid);
    for path in paths {
        // Value → (owning row, whether that row is judged).
        let mut claims: HashMap<String, (u32, bool)> = HashMap::new();
        // Judged claims in unit order, so every replica names the same value.
        let mut judged_claims: Vec<(String, u32)> = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            if last_write.get(&row.surrogate) != Some(&index) {
                continue;
            }
            let Some(doc) = row.doc else {
                continue;
            };
            for needle in claimed_values(doc, path, scope.crs) {
                match claims.entry(needle) {
                    Entry::Vacant(slot) => {
                        if row.judged {
                            judged_claims.push((slot.key().clone(), row.surrogate));
                        }
                        slot.insert((row.surrogate, row.judged));
                    }
                    // `claimed_values` is a set, so the owner is another row.
                    Entry::Occupied(slot) => {
                        if row.judged || slot.get().1 {
                            return Err(violation(scope.collection, path, slot.key()));
                        }
                    }
                }
            }
        }
        if !scope.base_visible {
            continue;
        }
        for (needle, owner) in judged_claims {
            let stored = doc_engine.index_lookup(scope.collection, &path.path, &needle, None)?;
            let foreign_owner = stored.iter().any(|key| {
                let holder = key.surrogate().as_u32();
                holder != owner && !last_write.contains_key(&holder)
            });
            if foreign_owner {
                return Err(violation(scope.collection, path, &needle));
            }
        }
    }
    Ok(())
}

/// The values `doc` claims under `path`: the stored, case-folded index keys.
/// A row the partial-index predicate rejects claims none.
pub(in crate::data::executor) fn claimed_values(
    doc: &nodedb_types::Value,
    path: &IndexPath,
    crs: &nodedb_crs::CrsContext<'_>,
) -> BTreeSet<String> {
    if let Some(predicate) = &path.predicate
        && !predicate.evaluate(doc, crs)
    {
        return BTreeSet::new();
    }
    extract_index_values(doc, &path.path, path.is_array)
        .into_iter()
        .map(|raw| {
            if path.case_insensitive {
                raw.to_lowercase()
            } else {
                raw
            }
        })
        .collect()
}

/// Strip internal v2 index encoding prefixes when formatting a conflict value
/// for user-facing unique-violation error messages.
fn display_index_value(needle: &str) -> &str {
    if let Some(text) = needle.strip_prefix("s:") {
        text
    } else if needle == "b:0" {
        "false"
    } else if needle == "b:1" {
        "true"
    } else {
        needle
    }
}

/// The refusal of a write that gives `needle` a second owner under `path`.
pub(in crate::data::executor) fn violation(
    collection: &str,
    path: &IndexPath,
    needle: &str,
) -> crate::Error {
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "unique index '{}' violation on field '{}' (value '{}')",
            path.name,
            path.path,
            display_index_value(needle)
        ),
    }
}

impl CoreLoop {
    /// The collection's config when it declares a UNIQUE index, as the
    /// judged config holds it. A UNIQUE claim is a verdict, so a pinned
    /// write judges it by its proposer's indexes, as a committed redo's
    /// validate does. The judged config decodes stored rows in the core's
    /// current storage mode. The probe judges the paths
    /// [`judged_unique_paths`] keeps against the core's maintained set.
    pub(in crate::data::executor) fn unique_config(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Option<&CollectionConfig> {
        self.judged_doc_config_of(DatabaseId::new(database_id), TenantId::new(tid), collection)
            .filter(|config| config.index_paths.iter().any(|path| path.unique))
    }

    /// Judge UNIQUE on the post-state of a unit's rows in one collection,
    /// against the committed index.
    pub(in crate::data::executor) fn check_unit_unique(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        rows: &[PostImage<'_>],
    ) -> crate::Result<()> {
        let Some(config) = self.unique_config(database_id, tid, collection) else {
            return Ok(());
        };
        check_unique_post_state(
            &UniqueScope {
                sparse: &self.sparse,
                maintained: &self.maintained_indexes,
                database_id,
                tid,
                collection,
                paths: &config.index_paths,
                base_visible: true,
                crs: &self.crs_context(),
            },
            rows,
        )
    }

    /// The document a submitted body is indexed as: typeguards injected and
    /// generated columns evaluated, as the put stores it. A body that does
    /// not decode is an
    /// error: its UNIQUE claims cannot be judged, so the unit is refused
    /// rather than let it take a value unseen.
    pub(in crate::data::executor) fn unique_image(
        &self,
        config: &CollectionConfig,
        body: &[u8],
    ) -> crate::Result<nodedb_types::Value> {
        let mut image = doc_format::decode_document_value(body)?;
        let nodedb_types::Value::Object(fields) = &mut image else {
            return Ok(image);
        };
        if write_body::rewrites_body(config) {
            let written = doc_format::decode_document(body)?;
            let derived = self.derived_document(config, body)?;
            take_derived_fields(fields, &written, derived);
        }
        type_by_declaration(config, fields);
        Ok(image)
    }

    /// The document `body` is stored as, rendered as JSON: typeguards injected
    /// and generated columns evaluated.
    pub(in crate::data::executor) fn derived_document(
        &self,
        config: &CollectionConfig,
        body: &[u8],
    ) -> crate::Result<serde_json::Value> {
        let mut doc = doc_format::decode_document(body)?;
        evaluate_generated(config, &mut doc, &self.crs_context())?;
        Ok(doc)
    }
}

/// Take each field `derived` changed from `written` into `fields`. A field the
/// derivation left alone keeps the type it was written in.
fn take_derived_fields(
    fields: &mut HashMap<String, nodedb_types::Value>,
    written: &serde_json::Value,
    derived: serde_json::Value,
) {
    let serde_json::Value::Object(derived) = derived else {
        return;
    };
    fields.retain(|name, _| derived.contains_key(name));
    for (name, value) in derived {
        if written.get(&name) != Some(&value) {
            fields.insert(name, nodedb_types::Value::from(value));
        }
    }
}

/// Re-type each declared field as the put stores it. A value its column
/// refuses stays as written: the write that stores it reports the refusal.
fn type_by_declaration(
    config: &CollectionConfig,
    fields: &mut HashMap<String, nodedb_types::Value>,
) {
    let mut retype = |column: &DeclaredColumn| {
        if let Some(slot) = fields.get_mut(&column.name)
            && let Ok(stored) = strict_format::coerce_declared(slot, column)
        {
            *slot = stored;
        }
    };
    match &config.storage_mode {
        StorageMode::Strict { schema } => schema
            .columns
            .iter()
            .filter_map(DeclaredColumn::from_column_def)
            .for_each(|column| retype(&column)),
        StorageMode::Schemaless => config.declared_columns.iter().for_each(retype),
    }
}

/// Derive `doc` as the put stores it: typeguards injected, then `config`'s
/// generated columns evaluated.
///
/// The guards only inject here: the write that stores the body judges them.
/// An error keeps its own code, as the put path reports it.
pub(in crate::data::executor) fn evaluate_generated(
    config: &CollectionConfig,
    doc: &mut serde_json::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    write_body::materialize_write_body(config, doc, GuardScope::InjectOnly, crs)
        .map_err(crate::Error::DataPlane)
}

#[cfg(test)]
#[path = "unique_tests.rs"]
mod tests;

// SPDX-License-Identifier: BUSL-1.1

//! Translate a stored collection descriptor into the CRDT constraint set the
//! commit-time validator enforces.
//!
//! Scope today: `UNIQUE` (from secondary indexes), `NOT NULL` (from strict /
//! KV typed schemas, columnar type strings, and schemaless type guards), and
//! `CHECK` (from schemaless type-guard predicates). Foreign keys are
//! deliberately out of scope here.
//!
//! Each constraint's `collection` is the stored name, `QualifiedCollection::new`
//! of the row's database. The validator installs and finds a constraint under
//! that name. A derived constraint name uses the bare name, as in
//! `{name}_{field}_notnull`.

use nodedb_crdt::{Constraint, ConstraintKind};
use nodedb_types::columnar::{ColumnDef, DocumentMode};
use nodedb_types::{CollectionType, QualifiedCollection};

use super::collection::StoredCollection;

/// Derive every `UNIQUE` / `NOT NULL` constraint implied by a catalog row.
///
/// The result is sorted by constraint name so two derivations of the same
/// catalog row encode byte-for-byte identically — the delivery path compares
/// encoded constraint sets to decide whether a re-publish is needed.
pub fn collection_constraints(stored: &StoredCollection) -> Vec<Constraint> {
    let mut out: Vec<Constraint> = Vec::new();
    let names = CollectionNames {
        stored: QualifiedCollection::new(stored.database_id, &stored.name),
        bare: stored.name.as_str(),
    };
    let collection = names.stored.as_str();

    // UNIQUE — one constraint per unique secondary index.
    //
    // A secondary index stores its field as an extraction path (`$.email` for a
    // top-level column), but the validator matches a constraint's field by exact
    // equality against the row's stored field names, which are the bare column
    // names (`email`). Strip the leading `$.` so a UNIQUE constraint keys the
    // same field identifier as the row data and the column-derived NOT NULL
    // constraints.
    for idx in &stored.indexes {
        if idx.unique {
            let field = idx.field.strip_prefix("$.").unwrap_or(&idx.field);
            out.push(Constraint {
                name: idx.name.clone(),
                collection: collection.to_string(),
                field: field.to_string(),
                kind: ConstraintKind::Unique,
            });
        }
    }

    // NOT NULL — typed schema (strict document + KV) carries structured
    // `ColumnDef`s and enforces NOT NULL on every non-nullable column including
    // primary keys. Schemaless document collections with a declared PRIMARY KEY
    // in `fields` allow absence in a merged CRDT row (materialization carries
    // the document id into the key column) while still rejecting explicit NULL.
    let is_schemaless_document = matches!(
        stored.collection_type,
        CollectionType::Document(DocumentMode::Schemaless)
    );
    match typed_schema_columns(&stored.collection_type) {
        Some(columns) => {
            for col in columns {
                if !col.nullable {
                    out.push(not_null(&names, &col.name));
                }
            }
        }
        None => {
            for (name, type_str) in &stored.fields {
                let (_, is_pk, is_not_null, _) =
                    nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
                if is_pk && is_schemaless_document {
                    out.push(not_null_if_present(&names, name));
                } else if is_not_null || is_pk {
                    out.push(not_null(&names, name));
                }
            }
        }
    }

    // NOT NULL / CHECK — schemaless type guards.
    for guard in &stored.type_guards {
        if guard.required {
            out.push(not_null(&names, &guard.field));
        }
        if let Some(expr) = &guard.check_expr {
            out.push(Constraint {
                name: format!("{}_{}_check", names.bare, guard.field),
                collection: collection.to_string(),
                field: guard.field.clone(),
                kind: ConstraintKind::Check {
                    expr: expr.clone(),
                    description: expr.clone(),
                },
            });
        }
    }

    // Determinism: identical catalog rows must encode identically.
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Structured column defs for engines that carry a typed schema (strict
/// document and key-value). Returns `None` for schemaless and columnar-family
/// collections, whose nullability lives elsewhere (`fields` / `type_guards`).
fn typed_schema_columns(collection_type: &CollectionType) -> Option<&[ColumnDef]> {
    match collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => Some(&schema.columns),
        CollectionType::KeyValue(config) => Some(&config.schema.columns),
        _ => None,
    }
}

/// The two names of the collection a constraint set derives from.
struct CollectionNames<'a> {
    /// The stored name each constraint's `collection` holds.
    stored: QualifiedCollection,
    /// The bare name each derived constraint name starts with.
    bare: &'a str,
}

/// Build a `NOT NULL` constraint with the canonical name scheme.
fn not_null(names: &CollectionNames<'_>, field: &str) -> Constraint {
    Constraint {
        name: format!("{}_{field}_notnull", names.bare),
        collection: names.stored.as_str().to_string(),
        field: field.to_string(),
        kind: ConstraintKind::NotNull,
    }
}

fn not_null_if_present(names: &CollectionNames<'_>, field: &str) -> Constraint {
    Constraint {
        name: format!("{}_{field}_notnull", names.bare),
        collection: names.stored.as_str().to_string(),
        field: field.to_string(),
        kind: ConstraintKind::NotNullIfPresent,
    }
}

#[cfg(test)]
#[path = "constraint_translate_tests.rs"]
mod tests;

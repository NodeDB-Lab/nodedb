// SPDX-License-Identifier: BUSL-1.1

//! The catalog record of a finished conversion.
//!
//! A conversion re-encodes the rows first and writes the record after. The
//! record can change in between: a type guard, a column, an index that turned
//! ready. The rows no longer hold the old encoding, so the record takes the
//! converted type, and it keeps every change the conversion does not decide.

use nodedb_types::TypeGuardFieldDef;

use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::types::CheckConstraintDef;

/// Move the conversion of `seen` into `converted` onto `row`, the current
/// record.
///
/// Returns the changes that committed during the conversion and that the
/// converted type does not follow, for a notice to the client.
///
/// A row that already carries this conversion, or a later one, stays: another
/// statement finished it.
pub(super) fn finish_conversion(
    row: &mut StoredCollection,
    seen: &StoredCollection,
    converted: StoredCollection,
) -> Vec<String> {
    if generation(row) >= generation(&converted) {
        return Vec::new();
    }
    let mut changed = changed_guards(&seen.type_guards, &row.type_guards);
    let columns_changed = row.collection_type != seen.collection_type
        || row.declared_primary_key != seen.declared_primary_key;
    if columns_changed {
        changed.push("its columns".to_string());
    }
    let to_schemaless = converted.collection_type.is_schemaless();
    if !to_schemaless {
        changed.extend(changed_columns(&seen.fields, &row.fields));
    }
    // A schemaless target records the fields the row lists, unless they name
    // columns the re-encoded rows do not hold.
    if !to_schemaless || columns_changed {
        row.fields = converted.fields;
    }
    row.collection_type = converted.collection_type;
    row.timeseries_config = converted.timeseries_config;
    row.storage_conversion = converted.storage_conversion;
    row.declared_primary_key = converted.declared_primary_key;
    if !to_schemaless {
        guards_to_checks(row);
    }
    changed
}

/// The generation of the last conversion `coll` records.
fn generation(coll: &StoredCollection) -> u64 {
    coll.storage_conversion
        .as_ref()
        .map_or(0, |conversion| conversion.generation)
}

/// The guards added, replaced or dropped between `before` and `after`.
fn changed_guards(before: &[TypeGuardFieldDef], after: &[TypeGuardFieldDef]) -> Vec<String> {
    let dropped = before
        .iter()
        .filter(|guard| after.iter().all(|other| other.field != guard.field));
    after
        .iter()
        .filter(|guard| !before.contains(guard))
        .chain(dropped)
        .map(|guard| format!("the type guard on '{}'", guard.field))
        .collect()
}

/// The columns added, retyped or dropped between `before` and `after`. A
/// schemaless collection records them in its field list alone.
fn changed_columns(before: &[(String, String)], after: &[(String, String)]) -> Vec<String> {
    let dropped = before
        .iter()
        .filter(|(name, _)| after.iter().all(|(other, _)| other != name));
    after
        .iter()
        .filter(|field| !before.contains(field))
        .chain(dropped)
        .map(|(name, _)| format!("the column '{name}'"))
        .collect()
}

/// Turn each guard's CHECK into a CHECK constraint, then drop the guards: a
/// strict or KV schema subsumes type checking. Their DEFAULT and VALUE already
/// reached the converted columns.
fn guards_to_checks(row: &mut StoredCollection) {
    for guard in std::mem::take(&mut row.type_guards) {
        let Some(check_sql) = guard.check_expr else {
            continue;
        };
        // Avoid duplicate names.
        let name = format!("_guard_{}", guard.field);
        if !row.check_constraints.iter().any(|c| c.name == name) {
            row.check_constraints.push(CheckConstraintDef {
                name,
                check_sql,
                has_subquery: false,
            });
        }
    }
}

#[cfg(test)]
#[path = "finish_tests.rs"]
mod tests;

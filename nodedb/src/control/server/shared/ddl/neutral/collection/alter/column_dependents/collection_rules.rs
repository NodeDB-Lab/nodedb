// SPDX-License-Identifier: BUSL-1.1

//! The rules a collection's own catalog entry and index records hold.

use crate::control::security::catalog::{FieldDefinition, IndexRecordState};
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::guard::{ColumnChange, Dependent};
use super::names::{
    expr_names_column, path_names_column, stored_tree_names_column, text_names_column,
};

/// The first rule of the collection itself that names the column.
pub(super) fn dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    if let Some(found) = index_dependent(state, change)? {
        return Ok(Some(found));
    }
    Ok(constraint_dependent(change)
        .or_else(|| computed_dependent(change))
        .or_else(|| declaration_dependent(change)))
}

fn index_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let release = |name: &str| format!("run DROP INDEX {name} first");

    let records = state
        .credentials
        .catalog()
        .list_index_records_for_collection(
            change.database_id.as_u64(),
            change.tenant_id,
            &coll.name,
        )
        .map_err(|e| DdlError::from_error(&e))?;
    let record = records.iter().find(|record| {
        record.is_active
            && record.state != IndexRecordState::Dropping
            && record
                .fields
                .iter()
                .any(|field| path_names_column(field, column))
    });
    if let Some(record) = record {
        return Ok(Some(Dependent::new(
            format!("{} index '{}'", record.kind.display_type(), record.name),
            release(&record.name),
        )));
    }

    Ok(coll
        .indexes
        .iter()
        .find(|index| {
            path_names_column(&index.field, column)
                || index
                    .predicate
                    .as_deref()
                    .is_some_and(|predicate| text_names_column(predicate, column))
        })
        .map(|index| Dependent::new(format!("index '{}'", index.name), release(&index.name))))
}

/// CHECK, state transition and transition check constraints.
fn constraint_dependent(change: &ColumnChange<'_>) -> Option<Dependent> {
    let ColumnChange { coll, column, .. } = *change;
    let constraint = |kind: &str, name: &str| {
        Dependent::new(
            format!("{kind} '{name}'"),
            format!("run DROP CONSTRAINT {name} ON {} first", coll.name),
        )
    };
    if let Some(check) = coll
        .check_constraints
        .iter()
        .find(|check| text_names_column(&check.check_sql, column))
    {
        return Some(constraint("CHECK constraint", &check.name));
    }
    if let Some(state) = coll
        .state_constraints
        .iter()
        .find(|state| state.column.eq_ignore_ascii_case(column))
    {
        return Some(constraint("state constraint", &state.name));
    }
    coll.transition_checks
        .iter()
        .find(|check| expr_names_column(&check.predicate, column))
        .map(|check| constraint("transition check", &check.name))
}

/// Generated columns, field definitions, type guards and events.
fn computed_dependent(change: &ColumnChange<'_>) -> Option<Dependent> {
    let ColumnChange {
        coll,
        schema,
        column,
        ..
    } = *change;

    let generated = schema.columns.iter().find(|other| {
        !other.name.eq_ignore_ascii_case(column)
            && (other
                .generated_deps
                .iter()
                .any(|dep| dep.eq_ignore_ascii_case(column))
                || other
                    .generated_expr
                    .as_deref()
                    .is_some_and(|expr| stored_tree_names_column(expr, column)))
    });
    if let Some(other) = generated {
        return Some(Dependent::new(
            format!("generated column '{}'", other.name),
            format!("drop column '{}' first", other.name),
        ));
    }

    if let Some(def) = coll
        .field_defs
        .iter()
        .find(|def| field_def_names_column(def, column))
    {
        return Some(Dependent::new(
            format!("field definition '{}'", def.name),
            format!(
                "run DEFINE FIELD {} ON {} without the clause that reads it first",
                def.name, coll.name
            ),
        ));
    }

    let guard = coll.type_guards.iter().find(|guard| {
        path_names_column(&guard.field, column)
            || [&guard.check_expr, &guard.default_expr, &guard.value_expr]
                .into_iter()
                .flatten()
                .any(|text| text_names_column(text, column))
    });
    if let Some(guard) = guard {
        return Some(Dependent::new(
            format!("type guard '{}'", guard.field),
            format!("run DROP TYPEGUARD ON {} first", coll.name),
        ));
    }

    coll.event_defs
        .iter()
        .find(|event| {
            text_names_column(&event.when_condition, column)
                || text_names_column(&event.then_action, column)
        })
        .map(|event| {
            Dependent::new(
                format!("event '{}'", event.name),
                format!("run REMOVE EVENT {} ON {} first", event.name, coll.name),
            )
        })
}

/// A definition of the column itself holds it through any clause. A definition
/// of another field holds it through an expression that reads it.
fn field_def_names_column(def: &FieldDefinition, column: &str) -> bool {
    if def.name.eq_ignore_ascii_case(column) {
        return !def.field_type.is_empty()
            || !def.default_expr.is_empty()
            || !def.value_expr.is_empty()
            || !def.assert_expr.is_empty()
            || def.readonly
            || def.sequence_name.is_some();
    }
    let value_reads = if def.is_generated {
        stored_tree_names_column(&def.value_expr, column)
    } else {
        text_names_column(&def.value_expr, column)
    };
    value_reads
        || def
            .generated_deps
            .iter()
            .any(|dep| dep.eq_ignore_ascii_case(column))
        || text_names_column(&def.default_expr, column)
        || text_names_column(&def.assert_expr, column)
}

/// Declarations that bind a column by name: balanced, period lock and the
/// vector-primary configuration.
fn declaration_dependent(change: &ColumnChange<'_>) -> Option<Dependent> {
    let ColumnChange { coll, column, .. } = *change;
    let is_column = |name: &str| name.eq_ignore_ascii_case(column);

    if let Some(balanced) = &coll.balanced
        && (is_column(&balanced.group_key_column)
            || is_column(&balanced.amount_column)
            || is_column(&balanced.entry_type_column))
    {
        return Some(Dependent::new(
            "the BALANCED constraint",
            "no statement removes it, so keep the column",
        ));
    }
    if let Some(lock) = &coll.period_lock
        && is_column(&lock.period_column)
    {
        return Some(Dependent::new(
            "the period lock",
            format!("run ALTER COLLECTION {} DROP PERIOD LOCK first", coll.name),
        ));
    }
    let primary = coll.vector_primary.as_ref()?;
    let holds = path_names_column(&primary.vector_field, column)
        || primary
            .payload_indexes
            .iter()
            .any(|(field, _)| path_names_column(field, column));
    holds.then(|| {
        Dependent::new(
            "the vector-primary configuration",
            "it is fixed at CREATE, so keep the column",
        )
    })
}

#[cfg(test)]
#[path = "collection_rules_tests.rs"]
mod tests;

// SPDX-License-Identifier: BUSL-1.1

//! The objects outside a collection's own rules that name one of its columns:
//! materialized sums, other collections' constraints, views, change streams and
//! triggers.

use std::collections::HashSet;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::guard::{ColumnChange, Dependent};
use super::names::{
    expr_names_column, path_names_column, text_has_wildcard, text_names_column,
    text_names_column_of, text_names_identifier, text_names_row_field,
};

/// The first related object that names the column.
pub(super) fn dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let collections = state
        .credentials
        .catalog()
        .load_collections_for_tenant(change.database_id, change.tenant_id)
        .map_err(|e| DdlError::from_error(&e))?;
    if let Some(found) = collection_dependent(&collections, change) {
        return Ok(Some(found));
    }
    if let Some(found) = view_dependent(state, change)? {
        return Ok(Some(found));
    }
    if let Some(found) = stream_dependent(state, change)? {
        return Ok(Some(found));
    }
    trigger_dependent(state, change)
}

/// Materialized sums of every collection, and the period locks, CHECK
/// constraints and events other collections hold on this one.
fn collection_dependent(
    collections: &[StoredCollection],
    change: &ColumnChange<'_>,
) -> Option<Dependent> {
    let ColumnChange { coll, column, .. } = *change;
    let is_coll = |name: &str| name.eq_ignore_ascii_case(&coll.name);
    let is_column = |name: &str| name.eq_ignore_ascii_case(column);

    for other in collections.iter().filter(|c| c.is_active) {
        let sum = other.materialized_sums.iter().find(|sum| {
            (is_coll(&sum.target_collection) && is_column(&sum.target_column))
                || (is_coll(&sum.source_collection)
                    && (is_column(&sum.join_column) || expr_names_column(&sum.value_expr, column)))
        });
        if let Some(sum) = sum {
            return Some(Dependent::new(
                format!(
                    "the materialized sum '{}.{}'",
                    sum.target_collection, sum.target_column
                ),
                "no statement removes it, so keep the column",
            ));
        }
        if let Some(lock) = &other.period_lock
            && is_coll(&lock.ref_table)
            && (is_column(&lock.ref_pk) || is_column(&lock.status_column))
        {
            return Some(Dependent::new(
                format!("the period lock on '{}'", other.name),
                format!("run ALTER COLLECTION {} DROP PERIOD LOCK first", other.name),
            ));
        }
        if other.name == coll.name {
            continue;
        }
        if let Some(check) = other
            .check_constraints
            .iter()
            .find(|check| text_names_column_of(&check.check_sql, &coll.name, column))
        {
            return Some(Dependent::new(
                format!("CHECK constraint '{}' on '{}'", check.name, other.name),
                format!("run DROP CONSTRAINT {} ON {} first", check.name, other.name),
            ));
        }
        if let Some(event) = other.event_defs.iter().find(|event| {
            text_names_column_of(&event.when_condition, &coll.name, column)
                || text_names_column_of(&event.then_action, &coll.name, column)
        }) {
            return Some(Dependent::new(
                format!("event '{}' on '{}'", event.name, other.name),
                format!("run REMOVE EVENT {} ON {} first", event.name, other.name),
            ));
        }
    }
    None
}

/// Materialized views over the collection, or over a query that reads it.
fn view_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let database = change.database_id.as_u64();
    let tenant = change.tenant_id;
    let committed = state
        .credentials
        .catalog()
        .list_materialized_views(database, tenant)
        .map_err(|e| DdlError::from_error(&e))?;
    let views = resolve_rows(
        committed,
        |view| (view.database_id, view.tenant_id, view.name.clone()),
        |entry| match entry {
            CatalogEntry::PutMaterializedView(view)
                if view.database_id == database && view.tenant_id == tenant =>
            {
                Some(RowChange::Put((**view).clone()))
            }
            CatalogEntry::DeleteMaterializedView {
                database_id,
                tenant_id,
                name,
                ..
            } => Some(RowChange::Delete((*database_id, *tenant_id, name.clone()))),
            _ => None,
        },
    );
    Ok(views
        .iter()
        .find(|view| {
            let query = &view.query_sql;
            if view.source == coll.name {
                text_names_column(query, column) || text_has_wildcard(query)
            } else {
                text_names_identifier(query, &coll.name)
                    && (text_names_column(query, column) || text_has_wildcard(query))
            }
        })
        .map(|view| {
            Dependent::new(
                format!("materialized view '{}'", view.name),
                format!("run DROP MATERIALIZED VIEW {} first", view.name),
            )
        }))
}

/// Change streams that compact on the column, and streaming views that read it
/// from a stream of the collection.
fn stream_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let database = change.database_id;
    let tenant = change.tenant_id;
    let catalog = state.credentials.catalog();

    let committed = catalog
        .load_all_change_streams()
        .map_err(|e| DdlError::from_error(&e))?;
    let streams = resolve_rows(
        committed,
        |stream| (stream.database_id, stream.tenant_id, stream.name.clone()),
        |entry| match entry {
            CatalogEntry::PutChangeStream(stream) => Some(RowChange::Put((**stream).clone())),
            CatalogEntry::DeleteChangeStream {
                database_id,
                tenant_id,
                name,
                ..
            } => Some(RowChange::Delete((
                nodedb_types::DatabaseId::new(*database_id),
                *tenant_id,
                name.clone(),
            ))),
            _ => None,
        },
    );
    let mut sources: HashSet<&str> = HashSet::from([coll.name.as_str()]);
    for stream in streams.iter().filter(|stream| {
        stream.database_id == database
            && stream.tenant_id == tenant
            && stream.matches_collection(&coll.name)
    }) {
        if stream.compaction.enabled && path_names_column(&stream.compaction.key_field, column) {
            return Ok(Some(Dependent::new(
                format!("the compaction key of change stream '{}'", stream.name),
                format!("run DROP CHANGE STREAM {} first", stream.name),
            )));
        }
        sources.insert(stream.name.as_str());
    }

    let committed = catalog
        .load_all_streaming_mvs()
        .map_err(|e| DdlError::from_error(&e))?;
    let views = resolve_rows(
        committed,
        |view| (view.database_id, view.tenant_id, view.name.clone()),
        |entry| match entry {
            CatalogEntry::PutStreamingMaterializedView(view) => {
                Some(RowChange::Put((**view).clone()))
            }
            CatalogEntry::DeleteStreamingMaterializedView {
                database_id,
                tenant_id,
                name,
            } => Some(RowChange::Delete((
                nodedb_types::DatabaseId::new(*database_id),
                *tenant_id,
                name.clone(),
            ))),
            _ => None,
        },
    );
    Ok(views
        .iter()
        .find(|view| {
            view.database_id == database
                && view.tenant_id == tenant
                && sources.contains(view.source_stream.as_str())
                && view
                    .group_by_columns
                    .iter()
                    .chain(view.aggregates.iter().map(|agg| &agg.input_expr))
                    .chain(view.filter_expr.iter())
                    .any(|text| text_names_column(text, column))
        })
        .map(|view| {
            Dependent::new(
                format!("streaming materialized view '{}'", view.name),
                format!("run DROP MATERIALIZED VIEW {} first", view.name),
            )
        }))
}

/// A trigger of the collection holds the column through `WHEN`, `NEW.` or
/// `OLD.`. Any trigger holds it through a body that reads the collection.
fn trigger_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let database = change.database_id;
    let tenant = change.tenant_id;
    let committed = state
        .credentials
        .catalog()
        .load_triggers_in_database(database, tenant)
        .map_err(|e| DdlError::from_error(&e))?;
    let triggers = resolve_rows(
        committed,
        |trigger| (trigger.database_id, trigger.tenant_id, trigger.name.clone()),
        |entry| match entry {
            CatalogEntry::PutTrigger(trigger)
                if trigger.database_id == database && trigger.tenant_id == tenant =>
            {
                Some(RowChange::Put((**trigger).clone()))
            }
            CatalogEntry::DeleteTrigger {
                database_id,
                tenant_id,
                name,
                ..
            } => Some(RowChange::Delete((*database_id, *tenant_id, name.clone()))),
            _ => None,
        },
    );
    Ok(triggers
        .iter()
        .find(|trigger| {
            let body = &trigger.body_sql;
            let when = trigger.when_condition.as_deref();
            if trigger.collection == coll.name {
                when.is_some_and(|when| text_names_column(when, column))
                    || text_names_row_field(body, column)
                    || text_names_column_of(body, &coll.name, column)
            } else {
                text_names_column_of(body, &coll.name, column)
                    || when.is_some_and(|when| text_names_column_of(when, &coll.name, column))
            }
        })
        .map(|trigger| {
            Dependent::new(
                format!("trigger '{}'", trigger.name),
                format!(
                    "run DROP TRIGGER {} ON {} first",
                    trigger.name, trigger.collection
                ),
            )
        }))
}

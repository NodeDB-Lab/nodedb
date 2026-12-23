// SPDX-License-Identifier: BUSL-1.1

//! Which triggers the writes of a target fire, per engine.
//!
//! - Document collections: every timing and execution mode.
//! - Columnar, timeseries, spatial and key-value collections, and the graph
//!   node-label stream: `AFTER` with `EXECUTION = ASYNC`. Their writes emit
//!   events that only an `ASYNC` body reads.
//! - Vector-primary collections and arrays: no trigger.
//!
//! `CREATE TRIGGER` and `CONVERT COLLECTION` refuse a trigger outside this
//! rule.

use nodedb_types::{CollectionType, PrimaryEngine};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerExecutionMode, TriggerTiming,
};
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::event::graph_cdc::GRAPH_LABEL_STREAM;
use crate::types::{DatabaseId, TenantId};

use super::super::super::result::DdlError;

/// The triggers the writes of a target fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerSupport {
    Every,
    AfterAsync,
    Nothing,
}

impl TriggerSupport {
    fn fires(self, timing: TriggerTiming, mode: TriggerExecutionMode) -> bool {
        match self {
            Self::Every => true,
            Self::AfterAsync => {
                timing == TriggerTiming::After && mode == TriggerExecutionMode::Async
            }
            Self::Nothing => false,
        }
    }
}

/// What a trigger names after `ON`: the engine and the triggers it fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    engine: &'static str,
    support: TriggerSupport,
}

impl Target {
    fn of_type(collection_type: &CollectionType) -> Self {
        let support = match collection_type {
            CollectionType::Document(_) => TriggerSupport::Every,
            CollectionType::Columnar(_) | CollectionType::KeyValue(_) => TriggerSupport::AfterAsync,
        };
        Self {
            engine: collection_type.as_str(),
            support,
        }
    }

    fn of_collection(collection: &StoredCollection) -> Self {
        if collection.primary == PrimaryEngine::Vector || collection.vector_primary.is_some() {
            return Self {
                engine: "vector",
                support: TriggerSupport::Nothing,
            };
        }
        Self::of_type(&collection.collection_type)
    }
}

/// The target `name` resolves to, through this connection's uncommitted DDL.
/// `None` when no collection, array or stream has the name.
fn resolve_target(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
) -> crate::Result<Option<Target>> {
    if name == GRAPH_LABEL_STREAM {
        return Ok(Some(Target {
            engine: "graph node-label stream",
            support: TriggerSupport::AfterAsync,
        }));
    }
    if let Some(collection) = catalog.get_collection(database_id, tenant_id.as_u64(), name)?
        && collection.is_active
    {
        return Ok(Some(Target::of_collection(&collection)));
    }
    let array = catalog.get_array_in_database(tenant_id, database_id, name)?;
    Ok(array.map(|_| Target {
        engine: "array",
        support: TriggerSupport::Nothing,
    }))
}

/// The timing of a trigger as a refusal names it. An `AFTER` trigger is named
/// with its execution mode, which decides whether it fires.
fn form_of(timing: TriggerTiming, mode: TriggerExecutionMode) -> String {
    match timing {
        TriggerTiming::After => format!("AFTER with EXECUTION = {}", mode.as_str()),
        TriggerTiming::Before | TriggerTiming::InsteadOf => timing.as_str().to_string(),
    }
}

/// Refuse a trigger on a name that nothing has (`42P01`), and a trigger the
/// target's writes do not fire (`0A000`).
pub fn check_trigger_target(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
    trigger: &str,
    collection: &str,
    timing: TriggerTiming,
    mode: TriggerExecutionMode,
) -> Result<(), DdlError> {
    let target = resolve_target(catalog, database_id, tenant_id, collection)
        .map_err(|e| DdlError::from_error_in_context("read collection metadata", &e))?;
    let Some(Target { engine, support }) = target else {
        return Err(DdlError::new(
            "42P01",
            format!(
                "trigger '{trigger}': collection '{collection}' does not exist; \
                 create it before the trigger"
            ),
        ));
    };
    if support.fires(timing, mode) {
        return Ok(());
    }
    let form = form_of(timing, mode);
    let instead = match support {
        TriggerSupport::Every | TriggerSupport::AfterAsync => {
            "Use AFTER with EXECUTION = ASYNC, or create the trigger on a document collection"
        }
        TriggerSupport::Nothing => {
            "No trigger fires on this engine. Create the trigger on a document collection"
        }
    };
    Err(DdlError::new(
        "0A000",
        format!(
            "trigger '{trigger}': {form} is not supported on '{collection}' \
             (engine {engine}). {instead}"
        ),
    ))
}

/// The tenant's triggers in `database_id`, through this connection's
/// uncommitted DDL.
fn visible_triggers(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
) -> crate::Result<Vec<StoredTrigger>> {
    let tenant = tenant_id.as_u64();
    let committed = catalog.load_triggers_in_database(database_id, tenant)?;
    Ok(resolve_rows(
        committed,
        |trigger| (trigger.database_id, trigger.tenant_id, trigger.name.clone()),
        |entry| match entry {
            CatalogEntry::PutTrigger(trigger)
                if trigger.database_id == database_id && trigger.tenant_id == tenant =>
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
    ))
}

/// Refuse to convert `collection` to `target` while it holds a trigger the
/// target engine does not fire (`2BP01`). A disabled trigger counts: `ALTER
/// TRIGGER ... ENABLE` turns it on again.
pub fn check_conversion_keeps_triggers(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    target: &CollectionType,
) -> Result<(), DdlError> {
    let Target { engine, support } = Target::of_type(target);
    let triggers = visible_triggers(catalog, database_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("read triggers", &e))?;
    let mut lost: Vec<String> = triggers
        .iter()
        .filter(|t| t.collection == collection && !support.fires(t.timing, t.execution_mode))
        .map(|t| format!("{} ({})", t.name, form_of(t.timing, t.execution_mode)))
        .collect();
    if lost.is_empty() {
        return Ok(());
    }
    lost.sort();
    Err(DdlError::new(
        "2BP01",
        format!(
            "cannot convert collection '{collection}' to {engine}: that engine does not fire \
             trigger(s) {}. Run DROP TRIGGER on each first",
            lost.join(", ")
        ),
    ))
}

#[cfg(test)]
#[path = "engine_support_tests.rs"]
mod tests;

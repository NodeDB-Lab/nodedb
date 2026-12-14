// SPDX-License-Identifier: BUSL-1.1

//! Copy the database-scoped catalog rows of a clone source into its target.
//!
//! `CLONE DATABASE` stamps a shadow descriptor for every source collection.
//! A descriptor carries the collection's shape, not the rows other catalog
//! tables hold about it:
//!
//! - vector index parameters
//! - vector model metadata
//! - column statistics
//! - index records
//! - version-history checkpoints
//! - RLS and redaction policies
//! - triggers
//! - retention policies
//! - alert rules
//! - sequences, definition and counter
//! - continuous aggregates
//! - materialized views
//! - streaming materialized views
//! - synonym groups
//! - custom types
//!
//! Synonym groups and custom types also live in memory. The `CloneDatabase`
//! post-apply lanes register them, and install each group into the FTS
//! backend of every core.
//!
//! Each row is keyed by `database_id` and stays in the source unless this
//! module copies it.
//!
//! A clone missing them answers queries differently from the source
//! database:
//!
//! - no vector index builds
//! - the planner costs every scan with no statistics
//! - row-level security stops filtering
//! - `SHOW VERSIONS` and `AT VERSION` resolve no named checkpoint
//! - a materialized view's target collection is stamped with no definition
//!   to maintain it
//!
//! Every write here is fatal on failure, for the same reason the shadow
//! stamp is. Nothing later re-copies a row that silently failed to land.

use std::collections::{HashMap, HashSet};

use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::{StoredOwner, SystemCatalog, UNASSIGNED_OID};

/// The collection names a clone stamps a descriptor for, per tenant.
///
/// Only active source collections are stamped. A row keyed on any other
/// collection lands in the target with no descriptor to belong to.
type StampedCollections = HashMap<u64, HashSet<String>>;

/// Copy every database-scoped catalog row of `source` into `target`.
///
/// Each row is rewritten to carry `target` before it is written. The copy
/// lands under the clone's own keys. The source rows stay untouched.
///
/// Call this after the target's shadow collection descriptors are stamped.
/// The per-collection policy tables are enumerated from the source's
/// collection list.
pub fn copy_database_metadata(
    catalog: &SystemCatalog,
    source: DatabaseId,
    target: DatabaseId,
) -> crate::Result<()> {
    let mut stamped = StampedCollections::new();
    for coll in catalog
        .load_all_collections(source)?
        .into_iter()
        .filter(|c| c.is_active)
    {
        stamped.entry(coll.tenant_id).or_default().insert(coll.name);
    }

    copy_collection_shape(catalog, source, target, &stamped)?;
    copy_scoped_objects(catalog, source, target)?;
    copy_collection_policies(catalog, source, target, &stamped)
}

/// Copy the rows describing the shape and history of a collection: vector
/// index build parameters, per-column embedding models, ANALYZE statistics,
/// the index identity registry, and named version-history checkpoints.
fn copy_collection_shape(
    catalog: &SystemCatalog,
    source: DatabaseId,
    target: DatabaseId,
    stamped: &StampedCollections,
) -> crate::Result<()> {
    let source_id = source.as_u64();
    let target_id = target.as_u64();

    for mut params in catalog
        .list_vector_index_params_in_database(source_id)?
        .into_iter()
        .filter(|p| is_stamped(stamped, p.tenant_id, &p.collection))
    {
        params.database_id = target_id;
        catalog.put_vector_index_params(&params).map_err(|e| {
            copy_err(
                "vector index params",
                &format!("{}.{}", params.collection, params.field_name),
                target,
                e,
            )
        })?;
    }

    for mut model in catalog
        .list_vector_models_in_database(source_id)?
        .into_iter()
        .filter(|m| is_stamped(stamped, m.tenant_id, &m.collection))
    {
        model.database_id = target_id;
        catalog.put_vector_model(&model).map_err(|e| {
            copy_err(
                "vector model",
                &format!("{}.{}", model.collection, model.column),
                target,
                e,
            )
        })?;
    }

    for mut stats in catalog
        .load_column_stats_in_database(source_id)?
        .into_iter()
        .filter(|s| is_stamped(stamped, s.tenant_id, &s.collection))
    {
        stats.database_id = target_id;
        catalog.put_column_stats(&stats).map_err(|e| {
            copy_err(
                "column stats",
                &format!("{}.{}", stats.collection, stats.column),
                target,
                e,
            )
        })?;
    }

    for mut record in catalog
        .list_index_records_in_database(source_id)?
        .into_iter()
        .filter(|r| r.is_active && is_stamped(stamped, r.tenant_id, &r.collection))
    {
        record.database_id = target_id;
        catalog
            .put_index_record(&record)
            .map_err(|e| copy_err("index record", &record.name, target, e))?;
    }

    // A checkpoint names a collection and a document the clone holds through
    // copy-up, and its version vector reads against the same oplog. Leaving it
    // behind makes `SHOW VERSIONS` and `AT VERSION` answer differently in the
    // clone than in the source.
    for (tenant_id, names) in stamped {
        for name in names {
            catalog
                .copy_checkpoints_for_collection(source_id, target_id, *tenant_id, name)
                .map_err(|e| copy_err("checkpoints", name, target, e))?;
        }
    }

    Ok(())
}

/// Copy the database-scoped objects that act on the clone's own collections:
/// triggers, retention policies, alert rules, sequences, materialized views,
/// continuous aggregates, and streaming materialized views.
///
/// Each object the integrity check pairs with an owner row gets that row here,
/// carrying the copied record's own in-band owner.
fn copy_scoped_objects(
    catalog: &SystemCatalog,
    source: DatabaseId,
    target: DatabaseId,
) -> crate::Result<()> {
    let source_id = source.as_u64();
    let target_id = target.as_u64();

    for mut group in catalog.load_synonym_groups_in_database(source_id)? {
        group.database_id = target_id;
        catalog
            .put_synonym_group(&group)
            .map_err(|e| copy_err("synonym group", &group.name, target, e))?;
    }

    for mut custom_type in catalog.load_custom_types_in_database(source_id)? {
        custom_type.database_id = target_id;
        // The copy takes its own OID. A shared one holds only while both
        // definitions match, and `ALTER TYPE ADD VALUE` ends that.
        custom_type.oid = UNASSIGNED_OID;
        catalog
            .put_custom_type_assigning_oid(&custom_type)
            .map_err(|e| copy_err("custom type", &custom_type.name, target, e))?;
    }

    for mut trigger in catalog.load_triggers_for_database(source)? {
        trigger.database_id = target;
        catalog
            .put_trigger(&trigger)
            .map_err(|e| copy_err("trigger", &trigger.name, target, e))?;
        copy_owner_row(
            catalog,
            object_type::TRIGGER,
            target,
            trigger.tenant_id,
            &trigger.name,
            &trigger.owner,
        )?;
    }

    // Schedules are deliberately absent. A trigger fires on a write to the
    // clone's own collection, so it belongs to collection shape. A schedule
    // fires on its own clock instead. Copying one makes the clone issue DML
    // nobody asked for, doubling every external effect the source produces.
    // A missing schedule shows up in `SHOW SCHEDULES` and is cheap to recreate.

    for mut policy in catalog.load_retention_policies_in_database(source_id)? {
        policy.database_id = target_id;
        catalog
            .put_retention_policy(&policy)
            .map_err(|e| copy_err("retention policy", &policy.name, target, e))?;
    }

    for mut rule in catalog.load_alert_rules_in_database(source_id)? {
        rule.database_id = target_id;
        catalog
            .put_alert_rule(&rule)
            .map_err(|e| copy_err("alert rule", &rule.name, target, e))?;
    }

    // A `SERIAL` column's descriptor names its sequence, so the clone stamps
    // collections that read a sequence the source owns. The counter travels
    // with the definition: a clone restarting at START reissues identifiers the
    // source already handed out, and rows copied up carry those identifiers.
    for mut sequence in catalog.load_sequences_in_database(source_id)? {
        let source_state =
            catalog.get_sequence_state(source_id, sequence.tenant_id, &sequence.name)?;
        sequence.database_id = target_id;
        catalog
            .put_sequence(&sequence)
            .map_err(|e| copy_err("sequence", &sequence.name, target, e))?;
        if let Some(mut state) = source_state {
            state.database_id = target_id;
            catalog
                .put_sequence_state(&state)
                .map_err(|e| copy_err("sequence state", &sequence.name, target, e))?;
        }
        copy_owner_row(
            catalog,
            object_type::SEQUENCE,
            target,
            sequence.tenant_id,
            &sequence.name,
            &sequence.owner,
        )?;
    }

    // The clone stamps a descriptor for the view's implementation-owned target
    // collection, so the definition must travel with it. Without it the clone
    // holds a target no refresh loop maintains, and a cascade over the source
    // collection finds no dependent view to drop.
    for mut view in catalog.list_materialized_views_in_database(source_id)? {
        view.database_id = target_id;
        catalog
            .put_materialized_view(&view)
            .map_err(|e| copy_err("materialized view", &view.name, target, e))?;
        copy_owner_row(
            catalog,
            object_type::MATERIALIZED_VIEW,
            target,
            view.tenant_id,
            &view.name,
            &view.owner,
        )?;
    }

    for mut cagg in catalog.list_continuous_aggregates_in_database(source_id)? {
        cagg.database_id = target_id;
        catalog
            .put_continuous_aggregate(&cagg)
            .map_err(|e| copy_err("continuous aggregate", &cagg.name, target, e))?;
        copy_owner_row(
            catalog,
            object_type::CONTINUOUS_AGGREGATE,
            target,
            cagg.tenant_id,
            &cagg.name,
            &cagg.owner,
        )?;
    }

    for mut mv in catalog.load_streaming_mvs_for_database(source)? {
        mv.database_id = target;
        catalog
            .put_streaming_mv(&mv)
            .map_err(|e| copy_err("streaming mv", &mv.name, target, e))?;
        copy_owner_row(
            catalog,
            object_type::STREAMING_MATERIALIZED_VIEW,
            target,
            mv.tenant_id,
            &mv.name,
            &mv.owner,
        )?;
    }

    Ok(())
}

/// Copy the RLS and redaction policies of every active source collection.
///
/// Both tables key on the database-qualified collection name rather than a
/// leading `database_id`, so each collection is enumerated by its own prefix
/// and the qualified name is rebuilt for the target.
fn copy_collection_policies(
    catalog: &SystemCatalog,
    source: DatabaseId,
    target: DatabaseId,
    stamped: &StampedCollections,
) -> crate::Result<()> {
    for (tenant_id, names) in stamped {
        for name in names {
            let source_name = QualifiedCollection::new(source, name);
            let target_name = QualifiedCollection::new(target, name);

            for mut policy in
                catalog.list_rls_policies_for_collection(*tenant_id, source_name.as_str())?
            {
                policy.database_id = target.as_u64();
                policy.collection = target_name.as_str().to_string();
                catalog
                    .put_rls_policy(&policy)
                    .map_err(|e| copy_err("rls policy", &policy.name, target, e))?;
            }

            for mut policy in
                catalog.list_redaction_policies_for_collection(*tenant_id, source_name.as_str())?
            {
                policy.collection = target_name.as_str().to_string();
                catalog
                    .put_redaction_policy(&policy)
                    .map_err(|e| copy_err("redaction policy", &policy.for_role, target, e))?;
            }
        }
    }

    Ok(())
}

/// Write the `StoredOwner` row for one copied object, keyed by the target
/// database.
///
/// The startup integrity check pairs collections, functions, procedures,
/// triggers, materialized views, streaming materialized views, sequences,
/// schedules, change streams, and continuous aggregates with an owner row
/// keyed by the object's own database. Ownership also gates DDL
/// authorization, so the row must land with the copy rather than wait for a
/// later pass.
fn copy_owner_row(
    catalog: &SystemCatalog,
    object_type: &str,
    target: DatabaseId,
    tenant_id: u64,
    object_name: &str,
    owner_username: &str,
) -> crate::Result<()> {
    catalog
        .put_owner(&StoredOwner {
            database_id: target.as_u64(),
            object_type: object_type.to_string(),
            object_name: object_name.to_string(),
            tenant_id,
            owner_username: owner_username.to_string(),
        })
        .map_err(|e| copy_err(&format!("{object_type} owner"), object_name, target, e))
}

/// Whether a row's `(tenant_id, collection)` names a collection the clone
/// stamps a descriptor for.
fn is_stamped(stamped: &StampedCollections, tenant_id: u64, collection: &str) -> bool {
    stamped
        .get(&tenant_id)
        .is_some_and(|names| names.contains(collection))
}

/// Wrap a failed row copy with the table and row it belongs to.
fn copy_err(kind: &str, name: &str, target: DatabaseId, cause: crate::Error) -> crate::Error {
    crate::Error::Storage {
        engine: "catalog".into(),
        detail: format!(
            "clone: copying {kind} '{name}' into database {} failed: {cause}",
            target.as_u64()
        ),
    }
}

#[cfg(test)]
#[path = "catalog_copy_tests.rs"]
mod tests;
